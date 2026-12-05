//! The exactly-once read-process-write loop every Rust job uses.
//!
//! Per batch:
//!   1. poll up to `batch_max_records` input records (read_committed, no auto-commit)
//!   2. run the job's [`Processor`] over them
//!   3. `begin_transaction` -> produce outputs -> `send_offsets_to_transaction(next offsets,
//!      group metadata)` -> `commit_transaction`
//!   4. on any error: `abort_transaction`, rewind the consumer to the batch start, roll back the
//!      processor, retry (fatal/fencing errors exit; the supervisor restarts us)
//!
//! Output records and the input offsets that produced them are committed atomically, so a
//! `read_committed` consumer sees every output exactly once even across `kill -9`.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, Context, Result};
use rdkafka::consumer::{Consumer, ConsumerGroupMetadata, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{BorrowedMessage, Message};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};
use tracing::{info, warn};

use crate::config::JobConfig;
use crate::kafka::{self, DrainTarget, TIMEOUT};
use crate::models::{Event, OutputRecord};
use crate::shutdown::Shutdown;

const MAX_RETRIES: u32 = 5;

/// A job's business logic. Must be deterministic: same input order in, same output out.
pub trait Processor {
    /// Handle one parsed input event, returning zero or more output records.
    fn process(&mut self, event: &Event) -> Vec<OutputRecord>;

    /// Called after a transaction committed. Stateful jobs make their in-memory state durable here.
    fn on_commit(&mut self) {}

    /// Called after a transaction aborted: restore state to the last commit, the batch is re-read.
    fn on_abort(&mut self) {}
}

#[derive(Debug, Default, Clone)]
pub struct RunStats {
    pub input_records: u64,
    pub output_records: u64,
    pub transactions: u64,
    pub aborted_transactions: u64,
    pub unparseable_records: u64,
}

struct Batch {
    outputs: Vec<OutputRecord>,
    /// partition -> (first offset, last offset) of input records in this batch.
    ranges: BTreeMap<i32, (i64, i64)>,
    inputs: u64,
    unparseable: u64,
    /// Group generation the batch was read under, captured when its first record arrived. If the group
    /// rebalances before commit, the broker rejects these offsets (stale generation, KIP-447), the
    /// transaction aborts, and records from revoked partitions are never committed by this instance.
    group: Option<ConsumerGroupMetadata>,
}

pub async fn run<P: Processor>(
    cfg: &JobConfig,
    processor: &mut P,
    shutdown: &Shutdown,
) -> Result<RunStats> {
    let consumer = kafka::consumer(cfg)?;
    let producer = kafka::producer(cfg)?;
    blocking(|| producer.init_transactions(TIMEOUT)).context("init_transactions")?;
    consumer
        .subscribe(&[&cfg.input_topic])
        .context("subscribe")?;
    let mut drain = if cfg.exit_when_drained {
        Some(DrainTarget::snapshot(&consumer, &cfg.input_topic)?)
    } else {
        None
    };
    info!(job = %cfg.job_name, input = %cfg.input_topic, output = %cfg.output_topic,
          transactional_id = %cfg.transactional_id, "started");

    let mut stats = RunStats::default();
    let mut retries = 0;
    loop {
        if shutdown.requested() {
            break;
        }
        if drain.as_ref().is_some_and(DrainTarget::drained) {
            info!("input drained");
            break;
        }
        let batch = poll_batch(&consumer, cfg, processor).await?;
        if batch.ranges.is_empty() {
            continue;
        }
        match commit_batch(cfg, &producer, &batch, stats.transactions + 1).await {
            Ok(()) => {
                retries = 0;
                processor.on_commit();
                stats.transactions += 1;
                stats.input_records += batch.inputs;
                stats.output_records += batch.outputs.len() as u64;
                stats.unparseable_records += batch.unparseable;
                if let Some(d) = drain.as_mut() {
                    for (p, (_, last)) in &batch.ranges {
                        d.record(*p, last + 1);
                    }
                }
            }
            Err(e) if is_fatal(&e) => return Err(e.context("fatal transactional error")),
            Err(e) => {
                warn!(error = %format!("{e:#}"), "transaction failed; aborting and retrying batch");
                stats.aborted_transactions += 1;
                if let Err(abort_err) = blocking(|| producer.abort_transaction(TIMEOUT)) {
                    return Err(anyhow!(abort_err).context("abort_transaction failed"));
                }
                processor.on_abort();
                rewind(&consumer, &cfg.input_topic, &batch.ranges)?;
                retries += 1;
                if retries > MAX_RETRIES {
                    bail!("giving up after {MAX_RETRIES} consecutive failed transactions");
                }
                tokio::time::sleep(Duration::from_millis(200 * u64::from(retries))).await;
            }
        }
    }
    info!(?stats, "stopped");
    Ok(stats)
}

async fn poll_batch<P: Processor>(
    consumer: &StreamConsumer,
    cfg: &JobConfig,
    processor: &mut P,
) -> Result<Batch> {
    let mut batch = Batch {
        outputs: Vec::new(),
        ranges: BTreeMap::new(),
        inputs: 0,
        unparseable: 0,
        group: None,
    };
    let deadline = Instant::now() + cfg.batch_max_wait;
    while (batch.inputs as usize) < cfg.batch_max_records {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let msg: BorrowedMessage<'_> = match tokio::time::timeout(remaining, consumer.recv()).await
        {
            Err(_) => break,
            Ok(m) => m.context("consumer error")?,
        };
        let range = batch
            .ranges
            .entry(msg.partition())
            .or_insert((msg.offset(), msg.offset()));
        range.1 = msg.offset();
        batch.inputs += 1;
        if batch.group.is_none() {
            batch.group = consumer.group_metadata();
        }
        match msg.payload().and_then(Event::parse) {
            Some(event) => batch.outputs.extend(processor.process(&event)),
            None => batch.unparseable += 1,
        }
    }
    Ok(batch)
}

async fn commit_batch(
    cfg: &JobConfig,
    producer: &FutureProducer,
    batch: &Batch,
    txn_no: u64,
) -> Result<()> {
    producer.begin_transaction().context("begin_transaction")?;
    let mut deliveries = Vec::with_capacity(batch.outputs.len());
    for rec in &batch.outputs {
        let fr = FutureRecord::to(&cfg.output_topic)
            .key(rec.key.as_bytes())
            .payload(&rec.value);
        deliveries.push(
            producer
                .send_result(fr)
                .map_err(|(e, _)| e)
                .context("enqueue output record")?,
        );
    }
    for d in deliveries {
        d.await
            .map_err(|_| anyhow!("delivery future cancelled"))?
            .map_err(|(e, _)| e)
            .context("deliver output")?;
    }
    info!(
        txn = txn_no,
        inputs = batch.inputs,
        outputs = batch.outputs.len(),
        "txn_produced"
    );
    if !cfg.txn_hold.is_zero() {
        tokio::time::sleep(cfg.txn_hold).await;
    }

    let mut offsets = TopicPartitionList::new();
    for (p, (_, last)) in &batch.ranges {
        offsets.add_partition_offset(&cfg.input_topic, *p, Offset::Offset(last + 1))?;
    }
    let group = batch
        .group
        .as_ref()
        .ok_or_else(|| anyhow!("consumer has no group metadata"))?;
    blocking(|| producer.send_offsets_to_transaction(&offsets, group, TIMEOUT))
        .context("send_offsets_to_transaction")?;
    blocking(|| producer.commit_transaction(TIMEOUT)).context("commit_transaction")?;
    info!(txn = txn_no, "txn_committed");
    Ok(())
}

fn rewind(
    consumer: &StreamConsumer,
    topic: &str,
    ranges: &BTreeMap<i32, (i64, i64)>,
) -> Result<()> {
    // Partitions revoked by a rebalance resume from their committed offset wherever they land next.
    let assigned = consumer.assignment().context("reading assignment")?;
    for (p, (first, _)) in ranges {
        if assigned.find_partition(topic, *p).is_none() {
            continue;
        }
        consumer
            .seek(topic, *p, Offset::Offset(*first), TIMEOUT)
            .context("rewinding consumer after abort")?;
    }
    Ok(())
}

/// Fenced (another instance owns our transactional.id) or otherwise unrecoverable: exit and let the
/// supervisor restart us, which re-runs init_transactions.
fn is_fatal(e: &anyhow::Error) -> bool {
    e.chain().any(|c| match c.downcast_ref::<KafkaError>() {
        Some(KafkaError::Transaction(rd)) => rd.is_fatal() || !rd.txn_requires_abort(),
        _ => false,
    })
}

fn blocking<T>(f: impl FnOnce() -> T) -> T {
    tokio::task::block_in_place(f)
}

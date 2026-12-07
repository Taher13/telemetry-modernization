//! Exactly-once consume -> transform -> produce loop.
//!
//! Per batch of input messages:
//!
//! 1. `begin_transaction`
//! 2. produce every output record and wait for the broker to acknowledge each one
//! 3. `send_offsets_to_transaction`: the input offsets (last offset + 1 per partition) become part of the
//!    SAME transaction, tagged with the consumer's group metadata so a zombie instance is fenced
//! 4. `commit_transaction`: outputs and input progress become visible atomically
//!
//! On a non-fatal error the transaction is aborted, the consumer is rewound to the start of the batch and
//! the batch is re-read and re-processed. A fatal error (e.g. this producer was fenced by a newer
//! instance with the same `transactional.id`) stops the job; the supervisor restarts it and
//! `init_transactions` aborts whatever this incarnation left open.
//!
//! Downstream consumers only get exactly-once if they read with `isolation.level=read_committed`.
//!
//! Spark comparison: Spark's Kafka sink is at-least-once (a retried micro-batch re-sends records), so this
//! is a guarantee the Rust port adds, verified by `make crash-test`, not something parity can check.

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::OwnedMessage;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{Message, Offset, TopicPartitionList};
use telemetry_common::config::JobConfig;
use telemetry_common::kafka;
use telemetry_common::shutdown::Shutdown;
use telemetry_common::vin::VinPseudonymiser;
use tracing::{info, warn};

use crate::transform::{transform, DtcLookup, OutputRecord};

const MAX_CONSECUTIVE_ABORTS: u32 = 5;
const CLIENT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RunStats {
    pub transactions_committed: u64,
    pub transactions_aborted: u64,
    pub input_messages: u64,
    pub output_records: u64,
}

pub async fn run(cfg: &JobConfig, mut shutdown: Shutdown) -> Result<RunStats> {
    let vin = VinPseudonymiser::new(&cfg.vin_hmac_key);
    let lookup = DtcLookup::bundled();
    let consumer = kafka::consumer(cfg)?;
    let producer = kafka::transactional_producer(cfg)?;

    // Fences any previous incarnation with the same transactional.id and aborts its open transaction.
    blocking(|| producer.init_transactions(CLIENT_TIMEOUT)).context("init_transactions")?;
    consumer
        .subscribe(&[&cfg.input_topic])
        .context("subscribe")?;

    // Replay mode: remember where the input ends now, stop once it is all committed.
    let drain_target = if cfg.until_drained {
        Some(drain_target(&consumer, &cfg.input_topic)?)
    } else {
        None
    };
    let mut committed: HashMap<i32, i64> = match &drain_target {
        Some(t) => kafka::committed_offsets(&consumer, &cfg.input_topic, t.keys().copied())?,
        None => HashMap::new(),
    };
    info!(job = %cfg.job_name, input = %cfg.input_topic, output = %cfg.output_topic,
          transactional_id = %cfg.transactional_id, until_drained = cfg.until_drained, "started");

    let mut stats = RunStats::default();
    let mut consecutive_aborts = 0u32;
    let mut batch_no = 0u64;
    loop {
        if let Some(target) = &drain_target {
            if is_drained(target, &committed) {
                info!("input drained");
                break;
            }
        }
        if shutdown.is_requested() {
            break;
        }

        let mut batch = next_batch(&consumer, cfg, &mut shutdown).await;
        if let Some(target) = &drain_target {
            // Replay is bounded by the end offsets seen at startup; newer records are left uncommitted.
            batch.retain(|m| {
                target
                    .get(&m.partition())
                    .is_some_and(|&end| m.offset() < end)
            });
        }
        if batch.is_empty() {
            if let Some(target) = &drain_target {
                committed =
                    kafka::committed_offsets(&consumer, &cfg.input_topic, target.keys().copied())?;
            }
            continue;
        }
        batch_no += 1;

        let outputs: Vec<OutputRecord> = batch
            .iter()
            .filter_map(|m| m.payload())
            .flat_map(|p| transform(p, &vin, &lookup))
            .collect();
        let next_offsets = next_offsets(&batch);

        match commit_batch(
            &producer,
            &consumer,
            cfg,
            batch_no,
            batch.len(),
            &outputs,
            &next_offsets,
        )
        .await
        {
            Ok(()) => {
                consecutive_aborts = 0;
                stats.transactions_committed += 1;
                stats.input_messages += batch.len() as u64;
                stats.output_records += outputs.len() as u64;
                for (p, o) in next_offsets {
                    committed.insert(p, o);
                }
            }
            Err(e) if is_fatal(&e) => {
                return Err(e).context("fatal transactional error (fenced?); restart the job");
            }
            Err(e) => {
                warn!(batch = batch_no, error = %e, "transaction failed, aborting and re-reading the batch");
                if let Err(abort_err) = blocking(|| producer.abort_transaction(CLIENT_TIMEOUT)) {
                    return Err(abort_err).context("abort_transaction failed");
                }
                stats.transactions_aborted += 1;
                consecutive_aborts += 1;
                if consecutive_aborts >= MAX_CONSECUTIVE_ABORTS {
                    bail!("{consecutive_aborts} consecutive aborted transactions, giving up: {e}");
                }
                rewind(&consumer, &batch)?;
                tokio::time::sleep(Duration::from_millis(200 * u64::from(consecutive_aborts)))
                    .await;
            }
        }
    }
    info!(?stats, "stopped");
    Ok(stats)
}

/// One transaction: outputs + input offsets, committed atomically.
async fn commit_batch(
    producer: &FutureProducer,
    consumer: &StreamConsumer,
    cfg: &JobConfig,
    batch_no: u64,
    inputs: usize,
    outputs: &[OutputRecord],
    next_offsets: &HashMap<i32, i64>,
) -> Result<(), KafkaError> {
    producer.begin_transaction()?;

    let mut deliveries = Vec::with_capacity(outputs.len());
    for rec in outputs {
        let mut record = FutureRecord::to(&cfg.output_topic)
            .key(rec.key.as_str())
            .payload(rec.value.as_slice());
        loop {
            match producer.send_result(record) {
                Ok(delivery) => {
                    deliveries.push(delivery);
                    break;
                }
                Err((
                    KafkaError::MessageProduction(rdkafka::types::RDKafkaErrorCode::QueueFull),
                    r,
                )) => {
                    record = r;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err((e, _)) => return Err(e),
            }
        }
    }
    for delivery in deliveries {
        match delivery.await {
            Ok(Ok(_)) => {}
            Ok(Err((e, _))) => return Err(e),
            Err(_canceled) => return Err(KafkaError::Canceled),
        }
    }

    let mut tpl = TopicPartitionList::new();
    for (&partition, &offset) in next_offsets {
        tpl.add_partition_offset(&cfg.input_topic, partition, Offset::Offset(offset))?;
    }
    // A rebalance during the batch may have handed some of its partitions to another instance, which will
    // re-process them from the committed offset: abort instead of committing them too.
    let assigned = consumer.assignment()?;
    if next_offsets
        .keys()
        .any(|&p| assigned.find_partition(&cfg.input_topic, p).is_none())
    {
        return Err(KafkaError::ConsumerCommit(
            rdkafka::types::RDKafkaErrorCode::IllegalGeneration,
        ));
    }
    let group = consumer.group_metadata().ok_or(KafkaError::Canceled)?;
    blocking(|| producer.send_offsets_to_transaction(&tpl, &group, CLIENT_TIMEOUT))?;

    info!(
        batch = batch_no,
        inputs,
        outputs = outputs.len(),
        "txn_open"
    );
    if !cfg.fault_pause_before_commit.is_zero() {
        tokio::time::sleep(cfg.fault_pause_before_commit).await;
    }
    blocking(|| producer.commit_transaction(CLIENT_TIMEOUT))?;
    info!(batch = batch_no, "txn_committed");
    Ok(())
}

/// Up to `batch_max_messages` messages, waiting at most `batch_max_wait` for the batch to fill.
async fn next_batch(
    consumer: &StreamConsumer,
    cfg: &JobConfig,
    shutdown: &mut Shutdown,
) -> Vec<OwnedMessage> {
    let mut batch = Vec::new();
    let deadline = tokio::time::Instant::now() + cfg.batch_max_wait;
    while batch.len() < cfg.batch_max_messages {
        tokio::select! {
            biased;
            _ = shutdown.requested() => break,
            received = tokio::time::timeout_at(deadline, consumer.recv()) => match received {
                Err(_elapsed) => break,
                Ok(Ok(msg)) => push_message(&mut batch, msg.detach(), |topic, partition| {
                    Ok(blocking(|| kafka::committed_offsets(consumer, topic, std::iter::once(partition)))?
                        .get(&partition)
                        .copied())
                }),
                Ok(Err(e)) => {
                    warn!(error = %e, "consumer error");
                    break;
                }
            },
        }
    }
    batch
}

/// Adds `msg` to the batch. A partition re-read from an earlier offset (revoked and re-assigned to this
/// instance mid-batch) resumed from its committed offset, or from the earliest retained offset if retention
/// removed that. The batch keeps only its records of that partition that are neither committed (by any
/// instance) nor about to be re-read, so no record is processed twice and none is skipped.
/// `committed` looks up the partition's committed offset (`None` = nothing committed yet).
fn push_message(
    batch: &mut Vec<OwnedMessage>,
    msg: OwnedMessage,
    committed: impl FnOnce(&str, i32) -> Result<Option<i64>>,
) {
    let (topic, partition, resume) = (msg.topic().to_owned(), msg.partition(), msg.offset());
    let same = |m: &OwnedMessage| m.topic() == topic && m.partition() == partition;
    if batch.iter().any(|m| same(m) && m.offset() >= resume) {
        let keep_from = match committed(&topic, partition) {
            Ok(c) => c.unwrap_or(0),
            Err(e) => {
                warn!(topic, partition, error = %e, "committed offset lookup failed");
                resume
            }
        };
        warn!(
            topic,
            partition, resume, keep_from, "partition re-read from an earlier offset"
        );
        batch.retain(|m| !same(m) || (keep_from..resume).contains(&m.offset()));
    }
    batch.push(msg);
}

/// End offsets to replay up to. A partition with no readable records (empty, or emptied by retention) has
/// nothing to commit, so it gets target 0 and does not block draining.
fn drain_target(consumer: &StreamConsumer, topic: &str) -> Result<HashMap<i32, i64>> {
    let mut ends = kafka::end_offsets(consumer, topic)?;
    for (&partition, end) in ends.iter_mut() {
        let (low, _) = consumer
            .fetch_watermarks(topic, partition, CLIENT_TIMEOUT)
            .with_context(|| format!("watermarks {topic}/{partition}"))?;
        if low >= *end {
            *end = 0;
        }
    }
    Ok(ends)
}

/// Offset to commit per partition: last consumed offset + 1.
fn next_offsets(batch: &[OwnedMessage]) -> HashMap<i32, i64> {
    let mut next = HashMap::new();
    for m in batch {
        let e = next.entry(m.partition()).or_insert(0);
        *e = (*e).max(m.offset() + 1);
    }
    next
}

/// Seek every partition in an aborted batch back to its first message, so the batch is re-read.
fn rewind(consumer: &StreamConsumer, batch: &[OwnedMessage]) -> Result<()> {
    let mut first: HashMap<(&str, i32), i64> = HashMap::new();
    for m in batch {
        let e = first.entry((m.topic(), m.partition())).or_insert(i64::MAX);
        *e = (*e).min(m.offset());
    }
    for ((topic, partition), offset) in first {
        if let Err(e) = consumer.seek(topic, partition, Offset::Offset(offset), CLIENT_TIMEOUT) {
            let still_owned = consumer
                .assignment()
                .map(|a| a.find_partition(topic, partition).is_some())
                .unwrap_or(true);
            if still_owned {
                // Continuing would commit past the aborted batch and lose it.
                return Err(e)
                    .with_context(|| format!("seek {topic}/{partition} to {offset} after abort"));
            }
            // Not assigned any more (rebalance): the new owner resumes from the committed offset.
            warn!(topic, partition, offset, error = %e, "seek after abort failed, partition revoked");
        }
    }
    Ok(())
}

fn is_drained(target: &HashMap<i32, i64>, committed: &HashMap<i32, i64>) -> bool {
    target
        .iter()
        .all(|(p, &end)| end == 0 || committed.get(p).is_some_and(|&c| c >= end))
}

fn is_fatal(e: &KafkaError) -> bool {
    matches!(e, KafkaError::Transaction(t) if t.is_fatal() || !t.txn_requires_abort() && !t.is_retriable())
}

/// librdkafka's transactional calls block; keep them off the async worker's hot path.
fn blocking<T>(f: impl FnOnce() -> T) -> T {
    tokio::task::block_in_place(f)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::message::{OwnedHeaders, Timestamp};

    fn msg(partition: i32, offset: i64) -> OwnedMessage {
        OwnedMessage::new(
            None,
            None,
            "t".into(),
            Timestamp::NotAvailable,
            partition,
            offset,
            None::<OwnedHeaders>,
        )
    }

    #[test]
    fn next_offsets_is_last_plus_one_per_partition() {
        let batch = vec![msg(0, 5), msg(1, 9), msg(0, 6), msg(1, 10)];
        assert_eq!(next_offsets(&batch), HashMap::from([(0, 7), (1, 11)]));
    }

    fn push_all(committed: Option<i64>, msgs: &[(i32, i64)]) -> Vec<(i32, i64)> {
        let mut batch = Vec::new();
        for &(p, o) in msgs {
            push_message(&mut batch, msg(p, o), |_, _| Ok(committed));
        }
        batch.iter().map(|m| (m.partition(), m.offset())).collect()
    }

    #[test]
    fn re_read_from_committed_offset_replaces_the_earlier_copies() {
        let got = push_all(
            Some(5),
            &[(0, 5), (1, 9), (0, 6), (0, 7), (1, 10), (0, 5), (0, 6)],
        );
        assert_eq!(got, vec![(1, 9), (1, 10), (0, 5), (0, 6)]);
    }

    #[test]
    fn re_read_after_retention_keeps_the_uncommitted_prefix() {
        // Committed 5, records 5..7 expired: the partition resumes at 7, 5 and 6 stay in the batch.
        let got = push_all(Some(5), &[(0, 5), (0, 6), (0, 7), (0, 8), (0, 7)]);
        assert_eq!(got, vec![(0, 5), (0, 6), (0, 7)]);
        assert_eq!(
            push_all(None, &[(0, 5), (0, 6), (0, 7), (0, 6)]),
            vec![(0, 5), (0, 6)]
        );
    }

    #[test]
    fn re_read_after_another_instance_committed_drops_its_records() {
        // Another instance committed up to 7 while it owned the partition: 5 and 6 are already done.
        let got = push_all(Some(7), &[(0, 5), (0, 6), (0, 7), (0, 8), (0, 7)]);
        assert_eq!(got, vec![(0, 7)]);
    }

    #[test]
    fn drained_only_when_every_non_empty_partition_is_committed() {
        let target = HashMap::from([(0, 10), (1, 0), (2, 5)]);
        assert!(!is_drained(&target, &HashMap::from([(0, 10)])));
        assert!(!is_drained(&target, &HashMap::from([(0, 10), (2, 4)])));
        assert!(is_drained(&target, &HashMap::from([(0, 10), (2, 5)])));
    }
}

//! Exactly-once consume -> process -> produce loop with transactional state.
//!
//! Micro-batches are planned exactly like Spark's Kafka source with `maxOffsetsPerTrigger`
//! (`MAX_OFFSETS_PER_TRIGGER`, default 1000 as in the Spark job): from the committed offsets up to the end
//! offsets, split across partitions by Spark's `rateLimit` formula. Batch boundaries decide when the
//! watermark moves, so they must match Spark's for parity, and they are a pure function of the committed
//! offsets, so a restarted job re-plans the same batches.
//!
//! Per batch, ONE Kafka transaction holds:
//!
//! 1. the closed sessions (output topic);
//! 2. the state changes (session state, de-duplication keys, watermark) on the compacted changelog topic
//!    `STATE_TOPIC` (default `<group>.state`);
//! 3. the input offsets (`send_offsets_to_transaction`, with the consumer's group metadata).
//!
//! After a crash, `init_transactions` aborts the open transaction; the state is rebuilt from the committed
//! changelog (read_committed) and processing resumes from the committed offsets, so no session is emitted
//! twice or lost. A batch whose transaction fails is aborted, the in-memory state is rolled back and the
//! batch is processed again.
//!
//! When the watermark would advance without new input, a no-data batch runs (as in Spark) so sessions time
//! out; in replay mode (`RUN_MODE=until-drained`) the job exits once no data and no such batch are left.
//!
//! Downstream consumers only get exactly-once if they read with `isolation.level=read_committed`.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::OwnedMessage;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{Message, Offset, TopicPartitionList};
use telemetry_common::config::JobConfig;
use telemetry_common::kafka;
use telemetry_common::shutdown::Shutdown;
use telemetry_common::vin::VinPseudonymiser;
use tracing::{info, warn};

use crate::state::{ChangelogRecord, Engine};
use crate::transform::{parse, OutputRecord};

const MAX_CONSECUTIVE_ABORTS: u32 = 5;
const CLIENT_TIMEOUT: Duration = Duration::from_secs(30);
const RESTORE_TIMEOUT: Duration = Duration::from_secs(120);
/// How long a planned partition may stay unassigned before the job assumes another instance owns it. A
/// single instance picks up new partitions at its next metadata refresh (librdkafka default: 5 min).
const UNASSIGNED_GRACE: Duration = Duration::from_secs(10 * 60);

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RunStats {
    pub transactions_committed: u64,
    pub transactions_aborted: u64,
    pub input_messages: u64,
    pub output_records: u64,
}

/// Settings specific to this stateful job (the shared ones are in `JobConfig`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateSettings {
    /// Spark's `maxOffsetsPerTrigger`: decides micro-batch boundaries, hence when the watermark moves.
    pub max_offsets_per_trigger: i64,
    /// Compacted changelog topic holding the job state; one per consumer group.
    pub state_topic: String,
    /// Replication factor used if the job has to create the state topic (-1 = broker default).
    pub state_topic_replication: i32,
}

impl StateSettings {
    pub fn from_env(cfg: &JobConfig) -> Result<Self> {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let max_offsets_per_trigger = match var("MAX_OFFSETS_PER_TRIGGER") {
            Some(v) => v.parse().context("invalid MAX_OFFSETS_PER_TRIGGER")?,
            None => 1000,
        };
        if max_offsets_per_trigger < 1 {
            bail!("MAX_OFFSETS_PER_TRIGGER must be >= 1");
        }
        Ok(Self {
            max_offsets_per_trigger,
            state_topic: var("STATE_TOPIC").unwrap_or_else(|| format!("{}.state", cfg.group_id)),
            state_topic_replication: match var("STATE_TOPIC_REPLICATION") {
                Some(v) => v.parse().context("invalid STATE_TOPIC_REPLICATION")?,
                None => -1,
            },
        })
    }
}

/// Input offset range `[from, until)` per partition for one micro-batch.
type Plan = BTreeMap<i32, (i64, i64)>;

pub async fn run(cfg: &JobConfig, shutdown: Shutdown) -> Result<RunStats> {
    let settings = StateSettings::from_env(cfg)?;
    run_with(cfg, &settings, shutdown).await
}

pub async fn run_with(
    cfg: &JobConfig,
    settings: &StateSettings,
    mut shutdown: Shutdown,
) -> Result<RunStats> {
    let vin = VinPseudonymiser::new(&cfg.vin_hmac_key);
    let consumer = kafka::consumer(cfg)?;
    let producer = kafka::transactional_producer(cfg)?;

    // Fences any previous incarnation with the same transactional.id and aborts its open transaction, so
    // the changelog read below only sees committed state.
    blocking(|| producer.init_transactions(CLIENT_TIMEOUT)).context("init_transactions")?;
    ensure_state_topic(cfg, settings).await?;
    let mut engine = blocking(|| restore_state(cfg, &settings.state_topic))?;
    consumer
        .subscribe(&[&cfg.input_topic])
        .context("subscribe")?;

    let ends = kafka::end_offsets(&consumer, &cfg.input_topic)?;
    // Replay mode: remember where the input ends now, stop once it is all committed.
    let drain_target = cfg.until_drained.then(|| ends.clone());
    let mut committed = start_offsets(&consumer, &cfg.input_topic, ends.keys().copied())?;
    info!(job = %cfg.job_name, input = %cfg.input_topic, output = %cfg.output_topic,
          state_topic = %settings.state_topic, transactional_id = %cfg.transactional_id,
          until_drained = cfg.until_drained, watermark = engine.watermark().batch_ms,
          open_sessions = engine.open_sessions(), "started");

    let mut buffered: HashMap<i32, VecDeque<OwnedMessage>> = HashMap::new();
    let mut stats = RunStats::default();
    let mut consecutive_aborts = 0u32;
    let mut batch_no = 0u64;
    loop {
        if shutdown.is_requested() {
            break;
        }
        let until = match &drain_target {
            Some(t) => t.clone(),
            None => kafka::end_offsets(&consumer, &cfg.input_topic)?,
        };
        for p in until.keys() {
            if !committed.contains_key(p) {
                // Partition added while running: Spark starts new partitions at earliest.
                let (lo, _) = consumer.fetch_watermarks(&cfg.input_topic, *p, CLIENT_TIMEOUT)?;
                committed.insert(*p, lo);
            }
        }
        let plan = rate_limit(settings.max_offsets_per_trigger, &committed, &until);

        let batch = if plan.is_empty() {
            if !engine.needs_no_data_batch() {
                if drain_target.is_some() {
                    info!("input drained");
                    break;
                }
                tokio::select! {
                    _ = shutdown.requested() => break,
                    _ = tokio::time::sleep(cfg.batch_max_wait) => continue,
                }
            }
            Vec::new()
        } else {
            match collect(&consumer, cfg, &plan, &mut buffered, &mut shutdown).await? {
                Some(b) => b,
                None => break, // shutdown: nothing committed for this batch, re-read on restart
            }
        };
        batch_no += 1;

        let snapshot = engine.clone();
        let parsed = batch
            .iter()
            .filter_map(|m| m.payload().and_then(|p| parse(p, &vin)))
            .collect();
        let result = engine
            .run_batch(parsed)
            .with_context(|| format!("processing batch {batch_no}"))?;
        let outputs: Vec<OutputRecord> = result.sessions.iter().map(|s| s.to_record()).collect();
        let next_offsets: HashMap<i32, i64> = plan.iter().map(|(&p, &(_, to))| (p, to)).collect();

        match commit_batch(
            &producer,
            &consumer,
            cfg,
            settings,
            batch_no,
            batch.len(),
            &outputs,
            &result.changelog,
            &next_offsets,
        )
        .await
        {
            Ok(()) => {
                consecutive_aborts = 0;
                stats.transactions_committed += 1;
                stats.input_messages += batch.len() as u64;
                stats.output_records += outputs.len() as u64;
                committed.extend(next_offsets);
            }
            Err(e) if is_fatal(&e) => {
                return Err(e).context("fatal transactional error (fenced?); restart the job");
            }
            Err(e) => {
                warn!(batch = batch_no, error = %e, "transaction failed, aborting and re-processing the batch");
                if let Err(abort_err) = blocking(|| producer.abort_transaction(CLIENT_TIMEOUT)) {
                    return Err(abort_err).context("abort_transaction failed");
                }
                engine = snapshot;
                unread(&mut buffered, batch);
                stats.transactions_aborted += 1;
                consecutive_aborts += 1;
                if consecutive_aborts >= MAX_CONSECUTIVE_ABORTS {
                    bail!("{consecutive_aborts} consecutive aborted transactions, giving up: {e}");
                }
                tokio::time::sleep(Duration::from_millis(200 * u64::from(consecutive_aborts)))
                    .await;
            }
        }
    }
    info!(?stats, "stopped");
    Ok(stats)
}

/// Spark's `KafkaMicroBatchStream.rateLimit`: share `limit` offsets across partitions in proportion to
/// their backlog (floored, but at least 1 per non-empty partition), capped at the end offset.
/// Only partitions with something to read are returned.
pub fn rate_limit(limit: i64, from: &HashMap<i32, i64>, until: &HashMap<i32, i64>) -> Plan {
    let sizes: BTreeMap<i32, i64> = until
        .iter()
        .filter_map(|(p, &end)| {
            let size = end - from.get(p).copied()?;
            (size > 0).then_some((*p, size))
        })
        .collect();
    let total = sizes.values().sum::<i64>() as f64;
    sizes
        .iter()
        .map(|(&p, &size)| {
            let begin = from[&p];
            let prorate = limit as f64 * (size as f64 / total);
            let prorate = if prorate < 1.0 {
                prorate.ceil()
            } else {
                prorate.floor()
            } as i64;
            (p, (begin, until[&p].min(begin.saturating_add(prorate))))
        })
        .collect()
}

/// Read exactly the planned offset ranges. Messages fetched beyond the plan are kept for later batches.
/// `None` if shutdown was requested first. Fails if the consumer group gave a planned partition to another
/// instance: the global watermark and the single state changelog need ONE instance owning every partition.
async fn collect(
    consumer: &StreamConsumer,
    cfg: &JobConfig,
    plan: &Plan,
    buffered: &mut HashMap<i32, VecDeque<OwnedMessage>>,
    shutdown: &mut Shutdown,
) -> Result<Option<Vec<OwnedMessage>>> {
    let mut next: HashMap<i32, i64> = plan.iter().map(|(&p, &(from, _))| (p, from)).collect();
    let mut batch = Vec::new();
    let mut unassigned_since: Option<Instant> = None;
    let take = |m: OwnedMessage,
                next: &mut HashMap<i32, i64>,
                batch: &mut Vec<OwnedMessage>,
                buffered: &mut HashMap<i32, VecDeque<OwnedMessage>>| {
        let p = m.partition();
        match (plan.get(&p), next.get(&p)) {
            (Some(&(_, until)), Some(&pos)) if m.offset() < until => {
                if m.offset() >= pos {
                    next.insert(p, m.offset() + 1);
                    batch.push(m);
                }
            }
            _ => buffer(buffered, m),
        }
    };
    for p in plan.keys() {
        let Some(queue) = buffered.get_mut(p) else {
            continue;
        };
        let mut ready = Vec::new();
        while queue.front().is_some_and(|m| m.offset() < plan[p].1) {
            ready.push(queue.pop_front().expect("non-empty"));
        }
        for m in ready {
            take(m, &mut next, &mut batch, buffered);
        }
    }
    loop {
        let pending: Vec<i32> = plan
            .iter()
            .filter(|(p, &(_, until))| next[*p] < until)
            .map(|(p, _)| *p)
            .collect();
        if pending.is_empty() {
            break;
        }
        tokio::select! {
            biased;
            _ = shutdown.requested() => return Ok(None),
            received = tokio::time::timeout(cfg.batch_max_wait, consumer.recv()) => match received {
                Ok(Ok(msg)) => take(msg.detach(), &mut next, &mut batch, buffered),
                Ok(Err(e)) => warn!(error = %e, "consumer error"),
                Err(_elapsed) => {
                    let assigned = consumer.assignment().context("consumer assignment")?;
                    let unassigned = pending
                        .iter()
                        .find(|&&p| assigned.find_partition(&cfg.input_topic, p).is_none());
                    match unassigned {
                        // Empty assignment: still joining or rebalancing.
                        Some(_) if assigned.count() == 0 => unassigned_since = None,
                        None => unassigned_since = None,
                        Some(p) => {
                            let since = *unassigned_since.get_or_insert_with(Instant::now);
                            if since.elapsed() < UNASSIGNED_GRACE {
                                warn!(partition = p, "planned partition not assigned yet, waiting for a rebalance");
                            } else {
                                bail!(
                                "partition {p} of {} is assigned to another consumer in group {}; \
                                 this stateful job must run as a single instance (replicas: 1)",
                                cfg.input_topic,
                                cfg.group_id
                                );
                            }
                        }
                    }
                    // Offsets without a deliverable message (transaction markers, aborted records): the
                    // consumer position moves past them without returning anything.
                    if let Ok(positions) = consumer.position() {
                        for p in pending {
                            if let Some(Offset::Offset(o)) = positions
                                .find_partition(&cfg.input_topic, p)
                                .map(|e| e.offset())
                            {
                                // Also covers ranges removed by retention: the consumer resets to the earliest
                                // retained offset and nothing in the range is left to read (Spark's
                                // failOnDataLoss=false skips it too).
                                if o >= plan[&p].1 {
                                    next.insert(p, plan[&p].1);
                                }
                            }
                        }
                    }
                }
            },
        }
    }
    batch.sort_by_key(|m| (m.partition(), m.offset()));
    Ok(Some(batch))
}

/// Keep a message for a later batch, in offset order (a re-fetch after a rebalance replaces what it repeats).
fn buffer(buffered: &mut HashMap<i32, VecDeque<OwnedMessage>>, m: OwnedMessage) {
    let queue = buffered.entry(m.partition()).or_default();
    while queue.back().is_some_and(|b| b.offset() >= m.offset()) {
        queue.pop_back();
    }
    queue.push_back(m);
}

/// Put an aborted batch back in front of the buffers so the same messages are processed again.
fn unread(buffered: &mut HashMap<i32, VecDeque<OwnedMessage>>, batch: Vec<OwnedMessage>) {
    let mut by_partition: BTreeMap<i32, Vec<OwnedMessage>> = BTreeMap::new();
    for m in batch {
        by_partition.entry(m.partition()).or_default().push(m);
    }
    for (p, msgs) in by_partition {
        let last = msgs.last().map_or(i64::MIN, |m| m.offset());
        let rest = buffered.remove(&p).unwrap_or_default();
        let mut queue: VecDeque<OwnedMessage> = msgs.into();
        queue.extend(rest.into_iter().filter(|m| m.offset() > last));
        buffered.insert(p, queue);
    }
}

/// One transaction: outputs + state changes + input offsets, committed atomically.
#[allow(clippy::too_many_arguments)]
async fn commit_batch(
    producer: &FutureProducer,
    consumer: &StreamConsumer,
    cfg: &JobConfig,
    settings: &StateSettings,
    batch_no: u64,
    inputs: usize,
    outputs: &[OutputRecord],
    changelog: &[ChangelogRecord],
    next_offsets: &HashMap<i32, i64>,
) -> Result<(), KafkaError> {
    producer.begin_transaction()?;

    let mut deliveries = Vec::with_capacity(outputs.len() + changelog.len());
    let records = outputs
        .iter()
        .map(|r| {
            (
                cfg.output_topic.as_str(),
                r.key.as_str(),
                Some(r.value.as_slice()),
            )
        })
        .chain(changelog.iter().map(|r| {
            (
                settings.state_topic.as_str(),
                r.key.as_str(),
                r.value.as_deref(),
            )
        }));
    for (topic, key, value) in records {
        let mut record = FutureRecord::to(topic).key(key);
        if let Some(v) = value {
            record = record.payload(v);
        }
        loop {
            match producer.send_result(record) {
                Ok(delivery) => {
                    deliveries.push(delivery);
                    break;
                }
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), r)) => {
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

    if !next_offsets.is_empty() {
        let mut tpl = TopicPartitionList::new();
        for (&partition, &offset) in next_offsets {
            tpl.add_partition_offset(&cfg.input_topic, partition, Offset::Offset(offset))?;
        }
        // A rebalance during the batch may have handed some of its partitions to another instance, which
        // will re-process them from the committed offset: abort instead of committing them too.
        let assigned = consumer.assignment()?;
        if next_offsets
            .keys()
            .any(|&p| assigned.find_partition(&cfg.input_topic, p).is_none())
        {
            return Err(KafkaError::ConsumerCommit(
                RDKafkaErrorCode::IllegalGeneration,
            ));
        }
        let group = consumer.group_metadata().ok_or(KafkaError::Canceled)?;
        blocking(|| producer.send_offsets_to_transaction(&tpl, &group, CLIENT_TIMEOUT))?;
    }

    info!(
        batch = batch_no,
        inputs,
        outputs = outputs.len(),
        state_changes = changelog.len(),
        "txn_open"
    );
    if !cfg.fault_pause_before_commit.is_zero() {
        tokio::time::sleep(cfg.fault_pause_before_commit).await;
    }
    blocking(|| producer.commit_transaction(CLIENT_TIMEOUT))?;
    info!(batch = batch_no, "txn_committed");
    Ok(())
}

/// Committed offset per partition, or the earliest available offset if the group has none (Spark's
/// `startingOffsets=earliest`).
fn start_offsets(
    consumer: &StreamConsumer,
    topic: &str,
    partitions: impl Iterator<Item = i32> + Clone,
) -> Result<HashMap<i32, i64>> {
    let committed = kafka::committed_offsets(consumer, topic, partitions.clone())?;
    partitions
        .map(|p| match committed.get(&p) {
            Some(&o) => Ok((p, o)),
            None => Ok((p, consumer.fetch_watermarks(topic, p, CLIENT_TIMEOUT)?.0)),
        })
        .collect()
}

/// Create the compacted single-partition changelog topic if it does not exist yet.
async fn ensure_state_topic(cfg: &JobConfig, settings: &StateSettings) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap)
        .create()
        .context("creating admin client")?;
    let topic = NewTopic::new(
        &settings.state_topic,
        1,
        TopicReplication::Fixed(settings.state_topic_replication),
    )
    .set("cleanup.policy", "compact");
    let results = admin
        .create_topics(
            &[topic],
            &AdminOptions::new().operation_timeout(Some(CLIENT_TIMEOUT)),
        )
        .await
        .context("creating state topic")?;
    for r in results {
        match r {
            Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((t, code)) => bail!("creating state topic {t}: {code}"),
        }
    }
    Ok(())
}

/// Rebuild the engine from the committed changelog (read_committed, from the beginning to the end).
fn restore_state(cfg: &JobConfig, topic: &str) -> Result<Engine> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap)
        .set("group.id", format!("{}-state-restore", cfg.group_id))
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .create()
        .context("creating state restore consumer")?;
    let metadata = consumer
        .fetch_metadata(Some(topic), CLIENT_TIMEOUT)
        .context("fetching state topic metadata")?;
    let partitions = metadata
        .topics()
        .iter()
        .find(|t| t.name() == topic)
        .map_or(0, |t| t.partitions().len());
    if partitions != 1 {
        bail!("state topic {topic} has {partitions} partitions; it must have exactly 1");
    }
    let mut engine = Engine::default();
    let (lo, hi) = consumer.fetch_watermarks(topic, 0, CLIENT_TIMEOUT)?;
    if hi <= lo {
        return Ok(engine);
    }
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Beginning)?;
    consumer.assign(&tpl)?;
    let deadline = Instant::now() + RESTORE_TIMEOUT;
    let mut records = 0u64;
    loop {
        if Instant::now() > deadline {
            bail!("timed out restoring state from {topic}");
        }
        match consumer.poll(Duration::from_millis(500)) {
            None => {}
            Some(Ok(m)) => {
                let key = m
                    .key()
                    .and_then(|k| std::str::from_utf8(k).ok())
                    .context("state record without a UTF-8 key")?;
                engine.apply_changelog(key, m.payload())?;
                records += 1;
            }
            Some(Err(KafkaError::PartitionEOF(_))) => break,
            Some(Err(e)) => warn!(error = %e, "state restore consumer error"),
        }
    }
    info!(
        topic,
        records,
        watermark = engine.watermark().batch_ms,
        open_sessions = engine.open_sessions(),
        "state restored"
    );
    Ok(engine)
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

    fn offsets(q: &VecDeque<OwnedMessage>) -> Vec<i64> {
        q.iter().map(|m| m.offset()).collect()
    }

    #[test]
    fn rate_limit_matches_spark_proration() {
        let from = HashMap::from([(0, 0), (1, 0), (2, 0), (3, 100)]);
        let until = HashMap::from([(0, 12_000), (1, 13_000), (2, 12_500), (3, 100)]);
        // total 37 500: 1000 * 12000/37500 = 320, 346.67 -> 346, 333.33 -> 333; empty partition skipped.
        assert_eq!(
            rate_limit(1000, &from, &until),
            Plan::from([(0, (0, 320)), (1, (0, 346)), (2, (0, 333))])
        );
    }

    #[test]
    fn rate_limit_never_starves_small_partitions_or_passes_the_end() {
        let from = HashMap::from([(0, 0), (1, 10)]);
        let until = HashMap::from([(0, 100_000), (1, 11)]);
        assert_eq!(
            rate_limit(1000, &from, &until),
            Plan::from([(0, (0, 999)), (1, (10, 11))])
        );
        let small = HashMap::from([(0, 5), (1, 11)]);
        assert_eq!(
            rate_limit(1000, &from, &small),
            Plan::from([(0, (0, 5)), (1, (10, 11))])
        );
        assert!(rate_limit(1000, &small, &small).is_empty());
    }

    #[test]
    fn buffer_keeps_offset_order_and_drops_refetched_tail() {
        let mut b = HashMap::new();
        for o in [5, 6, 7, 6, 7, 8] {
            buffer(&mut b, msg(0, o));
        }
        assert_eq!(offsets(&b[&0]), vec![5, 6, 7, 8]);
    }

    #[test]
    fn unread_puts_an_aborted_batch_back_in_front() {
        let mut b = HashMap::new();
        buffer(&mut b, msg(0, 3));
        buffer(&mut b, msg(0, 4));
        unread(&mut b, vec![msg(0, 0), msg(0, 1), msg(0, 2), msg(1, 7)]);
        assert_eq!(offsets(&b[&0]), vec![0, 1, 2, 3, 4]);
        assert_eq!(offsets(&b[&1]), vec![7]);
    }
}

//! Exactly-once consume -> aggregate -> produce loop.
//!
//! Per transaction:
//!
//! 1. `begin_transaction`
//! 2. feed input messages through [`AggState`] (Spark-equivalent micro-batches, see [`crate::state`]) and
//!    produce every window it closes to the output topic
//! 3. produce the state changes (open windows, half-processed micro-batch, watermark) to the compacted
//!    changelog topic, so state and output can never disagree after a crash
//! 4. `send_offsets_to_transaction` for the input processed, then `commit_transaction`
//!
//! On start-up `init_transactions` fences the previous incarnation and aborts its open transaction, then the
//! state is rebuilt from the changelog (read_committed) and the input resumes from the committed offsets.
//! On a non-fatal error the transaction is aborted, the in-memory state rolled back and the input rewound.
//!
//! Downstream consumers only get exactly-once if they read with `isolation.level=read_committed`.
//!
//! Spark's watermark is global, so the job runs as ONE instance owning every input partition (Helm
//! `replicas: 1`); the micro-batch plan covers all partitions of the input topic.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::OwnedMessage;
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{Message, Offset, TopicPartitionList};
use telemetry_common::config::JobConfig;
use telemetry_common::kafka;
use telemetry_common::shutdown::Shutdown;
use telemetry_common::vin::VinPseudonymiser;
use tracing::{info, warn};

use crate::state::{plan, AggState};
use crate::transform::{self, OutputRecord};

const MAX_CONSECUTIVE_ABORTS: u32 = 5;
const CLIENT_TIMEOUT: Duration = Duration::from_secs(30);
const RESTORE_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RunStats {
    pub transactions_committed: u64,
    pub transactions_aborted: u64,
    pub input_messages: u64,
    pub output_records: u64,
}

/// Job-specific settings on top of [`JobConfig`].
#[derive(Debug, Clone)]
pub struct Settings {
    /// Compacted changelog of the aggregation state. One per consumer group: it matches the group's offsets.
    pub state_topic: String,
    /// Spark's `maxOffsetsPerTrigger` (same variable, same default): micro-batch size.
    pub max_offsets_per_trigger: i64,
}

impl Settings {
    pub fn from_env(cfg: &JobConfig) -> Result<Self> {
        let state_topic = std::env::var("STATE_TOPIC")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| format!("{}.state", cfg.group_id));
        let max_offsets_per_trigger = match std::env::var("MAX_OFFSETS_PER_TRIGGER") {
            Ok(v) if !v.is_empty() => v
                .parse()
                .with_context(|| format!("invalid MAX_OFFSETS_PER_TRIGGER {v:?}"))?,
            _ => 1000,
        };
        if max_offsets_per_trigger < 1 {
            bail!("MAX_OFFSETS_PER_TRIGGER must be >= 1");
        }
        Ok(Self {
            state_topic,
            max_offsets_per_trigger,
        })
    }
}

pub async fn run(cfg: &JobConfig, mut shutdown: Shutdown) -> Result<RunStats> {
    let settings = Settings::from_env(cfg)?;
    let vin = VinPseudonymiser::new(&cfg.vin_hmac_key);
    let consumer = kafka::consumer(cfg)?;
    let producer = kafka::transactional_producer(cfg)?;

    // Fences any previous incarnation with the same transactional.id and aborts its open transaction,
    // so the changelog read below only sees committed state.
    blocking(|| producer.init_transactions(CLIENT_TIMEOUT)).context("init_transactions")?;
    ensure_state_topic(cfg, &settings.state_topic).await?;
    let mut state = restore_state(cfg, &settings.state_topic)?;
    consumer
        .subscribe(&[&cfg.input_topic])
        .context("subscribe")?;

    let partitions = kafka::end_offsets(&consumer, &cfg.input_topic)?;
    // Replay mode: remember where the input ends now, stop once it is all processed and committed.
    let drain_target = cfg.until_drained.then(|| to_btree(&partitions));
    let mut next_offset = start_offsets(&consumer, &cfg.input_topic, partitions.keys().copied())?;
    let mut feeder = Feeder::new(&cfg.input_topic, &next_offset);
    info!(job = %cfg.job_name, input = %cfg.input_topic, output = %cfg.output_topic,
          state_topic = %settings.state_topic, transactional_id = %cfg.transactional_id,
          until_drained = cfg.until_drained, max_offsets_per_trigger = settings.max_offsets_per_trigger,
          watermark_ms = state.watermark_ms(), open_windows = state.open_windows(), "started");

    let mut stats = RunStats::default();
    let mut consecutive_aborts = 0u32;
    let mut txn_no = 0u64;
    loop {
        if shutdown.is_requested() {
            break;
        }
        if let Some(target) = &drain_target {
            if is_drained(&state, target, &next_offset) {
                info!("input drained");
                break;
            }
        }

        let snapshot = state.clone();
        let start = next_offset.clone();
        let deadline = tokio::time::Instant::now() + cfg.batch_max_wait;
        let mut outputs: Vec<OutputRecord> = Vec::new();
        let mut inputs = 0usize;
        let mut changed = false;
        while inputs < cfg.batch_max_messages {
            if state.batch().is_none() {
                let until = match &drain_target {
                    Some(t) => t.clone(),
                    None => to_btree(&kafka::end_offsets(&consumer, &cfg.input_topic)?),
                };
                match plan(&next_offset, &until, settings.max_offsets_per_trigger) {
                    Some(ends) => state.start_batch(ends),
                    None => {
                        if state.needs_no_data_batch() {
                            state.start_batch(BTreeMap::new());
                            outputs.extend(state.finish_batch().into_iter().map(Into::into));
                            changed = true;
                        }
                        break;
                    }
                }
                changed = true;
            }
            let ends = &state.batch().expect("micro-batch running").ends;
            match feeder
                .next(&consumer, ends, &mut next_offset, deadline, &mut shutdown)
                .await
            {
                Feed::Message(m) => {
                    inputs += 1;
                    if let Some(event) = m.payload().and_then(|p| transform::parse(p, &vin)) {
                        state.add(&event);
                    }
                }
                Feed::BatchComplete => {
                    outputs.extend(state.finish_batch().into_iter().map(Into::into));
                    changed = true;
                }
                Feed::Idle => break,
            }
        }
        // Offsets can advance without a message (offset gaps, transaction markers): commit those too.
        if !changed && inputs == 0 && next_offset == start {
            // Nothing new (service mode): block until input arrives or the batch wait elapses.
            feeder.wait(&consumer, deadline, &mut shutdown).await;
            continue;
        }
        txn_no += 1;

        let changelog = state.changelog();
        let offsets: HashMap<i32, i64> = next_offset
            .iter()
            .filter(|(p, o)| start.get(p) != Some(o))
            .map(|(&p, &o)| (p, o))
            .collect();
        match commit_txn(
            &producer,
            &consumer,
            cfg,
            &settings.state_topic,
            txn_no,
            inputs,
            &outputs,
            &changelog,
            &offsets,
        )
        .await
        {
            Ok(()) => {
                consecutive_aborts = 0;
                stats.transactions_committed += 1;
                stats.input_messages += inputs as u64;
                stats.output_records += outputs.len() as u64;
            }
            Err(e) if is_fatal(&e) => {
                return Err(e).context("fatal transactional error (fenced?); restart the job");
            }
            Err(e) => {
                warn!(batch = txn_no, error = %e, "transaction failed, aborting and re-reading the batch");
                if let Err(abort_err) = blocking(|| producer.abort_transaction(CLIENT_TIMEOUT)) {
                    return Err(abort_err).context("abort_transaction failed");
                }
                stats.transactions_aborted += 1;
                consecutive_aborts += 1;
                if consecutive_aborts >= MAX_CONSECUTIVE_ABORTS {
                    bail!("{consecutive_aborts} consecutive aborted transactions, giving up: {e}");
                }
                state = snapshot;
                next_offset = start;
                feeder.rewind(&consumer, &cfg.input_topic, &next_offset)?;
                tokio::time::sleep(Duration::from_millis(200 * u64::from(consecutive_aborts)))
                    .await;
            }
        }
    }
    info!(?stats, "stopped");
    Ok(stats)
}

/// One transaction: outputs + state changelog + input offsets, committed atomically.
#[allow(clippy::too_many_arguments)]
async fn commit_txn(
    producer: &FutureProducer,
    consumer: &StreamConsumer,
    cfg: &JobConfig,
    state_topic: &str,
    txn_no: u64,
    inputs: usize,
    outputs: &[OutputRecord],
    changelog: &[(String, Option<Vec<u8>>)],
    offsets: &HashMap<i32, i64>,
) -> Result<(), KafkaError> {
    producer.begin_transaction()?;

    let mut deliveries = Vec::with_capacity(outputs.len() + changelog.len());
    for rec in outputs {
        let record = FutureRecord::to(&cfg.output_topic)
            .key(rec.key.as_str())
            .payload(rec.value.as_slice());
        deliveries.push(send(producer, record).await?);
    }
    for (key, value) in changelog {
        let mut record = FutureRecord::<str, [u8]>::to(state_topic)
            .key(key.as_str())
            .partition(0);
        if let Some(v) = value {
            record = record.payload(v.as_slice());
        }
        deliveries.push(send(producer, record).await?);
    }
    for delivery in deliveries {
        match delivery.await {
            Ok(Ok(_)) => {}
            Ok(Err((e, _))) => return Err(e),
            Err(_canceled) => return Err(KafkaError::Canceled),
        }
    }

    if !offsets.is_empty() {
        let mut tpl = TopicPartitionList::new();
        for (&partition, &offset) in offsets {
            tpl.add_partition_offset(&cfg.input_topic, partition, Offset::Offset(offset))?;
        }
        // A rebalance during the batch may have handed some of its partitions to another instance, which
        // will re-process them from the committed offset: abort instead of committing them too.
        let assigned = consumer.assignment()?;
        if offsets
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
        batch = txn_no,
        inputs,
        outputs = outputs.len(),
        state_records = changelog.len(),
        "txn_open"
    );
    if !cfg.fault_pause_before_commit.is_zero() {
        tokio::time::sleep(cfg.fault_pause_before_commit).await;
    }
    blocking(|| producer.commit_transaction(CLIENT_TIMEOUT))?;
    info!(batch = txn_no, "txn_committed");
    Ok(())
}

async fn send<'a>(
    producer: &FutureProducer,
    mut record: FutureRecord<'a, str, [u8]>,
) -> Result<DeliveryFuture, KafkaError> {
    loop {
        match producer.send_result(record) {
            Ok(delivery) => return Ok(delivery),
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), r)) => {
                record = r;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err((e, _)) => return Err(e),
        }
    }
}

enum Feed {
    Message(OwnedMessage),
    /// Every partition reached the micro-batch end offsets.
    BatchComplete,
    /// No message before the deadline, or shutdown requested.
    Idle,
}

/// Hands out input messages in micro-batch order: per partition in offset order, never past the running
/// micro-batch's end offset. Messages fetched ahead (librdkafka fetches whole chunks per partition) wait in
/// a per-partition buffer; they are not committed until processed.
struct Feeder {
    topic: String,
    buffers: HashMap<i32, VecDeque<OwnedMessage>>,
    /// Next offset expected from the consumer per partition; anything older is a stale re-delivery.
    expected: HashMap<i32, i64>,
}

impl Feeder {
    fn new(topic: &str, next_offset: &BTreeMap<i32, i64>) -> Self {
        Self {
            topic: topic.to_string(),
            buffers: HashMap::new(),
            expected: next_offset.iter().map(|(&p, &o)| (p, o)).collect(),
        }
    }

    async fn next(
        &mut self,
        consumer: &StreamConsumer,
        ends: &BTreeMap<i32, i64>,
        next_offset: &mut BTreeMap<i32, i64>,
        deadline: tokio::time::Instant,
        shutdown: &mut Shutdown,
    ) -> Feed {
        loop {
            let mut pending = Vec::new();
            for (&p, &end) in ends {
                let next = next_offset.get(&p).copied().unwrap_or(0);
                if next >= end {
                    continue;
                }
                let buf = self.buffers.entry(p).or_default();
                while buf.front().is_some_and(|m| m.offset() < next) {
                    buf.pop_front();
                }
                match buf.front() {
                    Some(m) if m.offset() < end => {
                        let m = buf.pop_front().expect("front exists");
                        next_offset.insert(p, m.offset() + 1);
                        return Feed::Message(m);
                    }
                    // Offset gap (e.g. transaction markers) across the end: the partition is done.
                    Some(_) => {
                        next_offset.insert(p, end);
                    }
                    None => pending.push((p, end)),
                }
            }
            if pending.is_empty() {
                return Feed::BatchComplete;
            }
            if self.skip_invisible_offsets(consumer, &pending, next_offset) {
                continue;
            }
            if !self.receive(consumer, deadline, shutdown).await {
                return Feed::Idle;
            }
        }
    }

    /// A partition whose remaining offsets up to the batch end hold no visible record (transaction markers,
    /// aborted records under read_committed) never delivers another message: once the consumer's position is
    /// past the batch end with nothing buffered, the partition is done. Returns true if any partition was.
    fn skip_invisible_offsets(
        &self,
        consumer: &StreamConsumer,
        pending: &[(i32, i64)],
        next_offset: &mut BTreeMap<i32, i64>,
    ) -> bool {
        let Ok(positions) = consumer.position() else {
            return false;
        };
        let mut skipped = false;
        for &(p, end) in pending {
            let at = positions
                .find_partition(&self.topic, p)
                .and_then(|e| e.offset().to_raw());
            if at.is_some_and(|o| o >= end) {
                next_offset.insert(p, end);
                skipped = true;
            }
        }
        skipped
    }

    async fn wait(
        &mut self,
        consumer: &StreamConsumer,
        deadline: tokio::time::Instant,
        shutdown: &mut Shutdown,
    ) {
        self.receive(consumer, deadline, shutdown).await;
    }

    async fn receive(
        &mut self,
        consumer: &StreamConsumer,
        deadline: tokio::time::Instant,
        shutdown: &mut Shutdown,
    ) -> bool {
        tokio::select! {
            biased;
            _ = shutdown.requested() => false,
            received = tokio::time::timeout_at(deadline, consumer.recv()) => match received {
                Err(_elapsed) => false,
                Ok(Ok(msg)) => {
                    self.push(msg.detach());
                    true
                }
                Ok(Err(e)) => {
                    warn!(error = %e, "consumer error");
                    false
                }
            },
        }
    }

    fn push(&mut self, m: OwnedMessage) {
        let expected = self.expected.entry(m.partition()).or_insert(0);
        if m.offset() < *expected {
            return;
        }
        *expected = m.offset() + 1;
        self.buffers.entry(m.partition()).or_default().push_back(m);
    }

    /// After an abort: drop everything fetched ahead and seek every partition back to `next_offset`.
    fn rewind(
        &mut self,
        consumer: &StreamConsumer,
        topic: &str,
        next_offset: &BTreeMap<i32, i64>,
    ) -> Result<()> {
        self.buffers.clear();
        for (&partition, &offset) in next_offset {
            self.expected.insert(partition, offset);
            if let Err(e) = consumer.seek(topic, partition, Offset::Offset(offset), CLIENT_TIMEOUT)
            {
                let still_owned = consumer
                    .assignment()
                    .map(|a| a.find_partition(topic, partition).is_some())
                    .unwrap_or(true);
                if still_owned {
                    // Continuing would commit past the aborted batch and lose it.
                    return Err(e).with_context(|| {
                        format!("seek {topic}/{partition} to {offset} after abort")
                    });
                }
                warn!(topic, partition, offset, error = %e, "seek after abort failed, partition revoked");
            }
        }
        Ok(())
    }
}

/// Where processing resumes per partition: the group's committed offset, or the earliest offset.
fn start_offsets(
    consumer: &StreamConsumer,
    topic: &str,
    partitions: impl Iterator<Item = i32>,
) -> Result<BTreeMap<i32, i64>> {
    let partitions: Vec<i32> = partitions.collect();
    let committed = kafka::committed_offsets(consumer, topic, partitions.iter().copied())?;
    partitions
        .into_iter()
        .map(|p| match committed.get(&p) {
            Some(&o) => Ok((p, o)),
            None => {
                let (low, _) = consumer.fetch_watermarks(topic, p, CLIENT_TIMEOUT)?;
                Ok((p, low))
            }
        })
        .collect()
}

/// Create the compacted, single-partition changelog topic if it does not exist yet.
async fn ensure_state_topic(cfg: &JobConfig, topic: &str) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap)
        .create()
        .context("creating admin client")?;
    let new = NewTopic::new(topic, 1, TopicReplication::Fixed(-1)).set("cleanup.policy", "compact");
    let results = admin
        .create_topics([&new], &AdminOptions::new())
        .await
        .context("creating state topic")?;
    for r in results {
        match r {
            Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((name, code)) => bail!("creating state topic {name}: {code}"),
        }
    }
    Ok(())
}

/// Rebuild the aggregation state from the changelog (read_committed, so aborted transactions are skipped).
fn restore_state(cfg: &JobConfig, topic: &str) -> Result<AggState> {
    let reader: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap)
        .set(
            "group.id",
            format!("{}-state-restore-{}", cfg.group_id, uuid::Uuid::new_v4()),
        )
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .create()
        .context("creating state restore consumer")?;
    let mut state = AggState::default();
    let (low, high) = reader.fetch_watermarks(topic, 0, CLIENT_TIMEOUT)?;
    let mut records = 0u64;
    if high > low {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(topic, 0, Offset::Beginning)?;
        reader.assign(&tpl)?;
        let deadline = std::time::Instant::now() + RESTORE_TIMEOUT;
        loop {
            match reader.poll(Duration::from_millis(500)) {
                Some(Ok(m)) => {
                    let key = m
                        .key()
                        .map(String::from_utf8_lossy)
                        .context("state record without key")?;
                    state
                        .apply(&key, m.payload())
                        .with_context(|| format!("state record at offset {}", m.offset()))?;
                    records += 1;
                    if m.offset() + 1 >= high {
                        break;
                    }
                }
                Some(Err(KafkaError::PartitionEOF(_))) => break,
                Some(Err(e)) => return Err(e).context("reading state topic"),
                None => {}
            }
            if std::time::Instant::now() > deadline {
                bail!("state topic {topic} not restored within {RESTORE_TIMEOUT:?}");
            }
        }
    }
    info!(state_topic = topic, records, "state restored");
    Ok(state)
}

fn is_drained(state: &AggState, target: &BTreeMap<i32, i64>, next: &BTreeMap<i32, i64>) -> bool {
    state.batch().is_none()
        && !state.needs_no_data_batch()
        && target
            .iter()
            .all(|(p, &end)| next.get(p).copied().unwrap_or(0) >= end)
}

fn to_btree(m: &HashMap<i32, i64>) -> BTreeMap<i32, i64> {
    m.iter().map(|(&p, &o)| (p, o)).collect()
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

    #[test]
    fn drained_only_when_every_partition_is_done_and_no_batch_is_pending() {
        let target = BTreeMap::from([(0, 10), (1, 0), (2, 5)]);
        let st = AggState::default();
        assert!(!is_drained(
            &st,
            &target,
            &BTreeMap::from([(0, 10), (1, 0), (2, 4)])
        ));
        assert!(is_drained(
            &st,
            &target,
            &BTreeMap::from([(0, 10), (1, 0), (2, 5)])
        ));
        let mut running = AggState::default();
        running.start_batch(BTreeMap::new());
        assert!(!is_drained(
            &running,
            &target,
            &BTreeMap::from([(0, 10), (2, 5)])
        ));
    }
}

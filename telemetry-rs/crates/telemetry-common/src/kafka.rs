//! Kafka client setup shared by every job.
//!
//! Exactly-once recipe (consume-transform-produce, KIP-98/KIP-447):
//! 1. the consumer reads with `isolation.level=read_committed`, auto-commit off, offsets stored manually;
//! 2. per batch: `begin_transaction`, produce outputs, `send_offsets_to_transaction` with the consumer's
//!    group metadata, `commit_transaction`;
//! 3. on error: `abort_transaction` and retry the same batch, or exit if the error is fatal (fenced).

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, Result};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::FutureProducer;
use rdkafka::{Offset, TopicPartitionList};

use crate::config::JobConfig;

const METADATA_TIMEOUT: Duration = Duration::from_secs(10);

pub fn consumer(cfg: &JobConfig) -> Result<StreamConsumer> {
    ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap)
        .set("group.id", &cfg.group_id)
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("session.timeout.ms", cfg.session_timeout_ms.to_string())
        .set(
            "heartbeat.interval.ms",
            (cfg.session_timeout_ms / 6).max(500).to_string(),
        )
        .set("enable.partition.eof", "false")
        .create()
        .context("creating consumer")
}

pub fn transactional_producer(cfg: &JobConfig) -> Result<FutureProducer> {
    ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap)
        .set("transactional.id", &cfg.transactional_id)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("linger.ms", "5")
        .set(
            "transaction.timeout.ms",
            cfg.transaction_timeout.as_millis().to_string(),
        )
        .create()
        .context("creating transactional producer")
}

/// High watermark of every partition of `topic` right now: the replay target in until-drained mode.
pub fn end_offsets(consumer: &StreamConsumer, topic: &str) -> Result<HashMap<i32, i64>> {
    let md = consumer
        .fetch_metadata(Some(topic), METADATA_TIMEOUT)
        .context("fetching metadata")?;
    let t = md
        .topics()
        .iter()
        .find(|t| t.name() == topic)
        .context("topic missing from metadata")?;
    if let Some(err) = t.error() {
        anyhow::bail!("topic {topic} unavailable: {err:?}");
    }
    let mut ends = HashMap::new();
    for p in t.partitions() {
        let (_, hi) = consumer.fetch_watermarks(topic, p.id(), METADATA_TIMEOUT)?;
        ends.insert(p.id(), hi);
    }
    Ok(ends)
}

/// Offsets committed by this consumer group for `partitions` of `topic` (missing = nothing committed yet).
pub fn committed_offsets(
    consumer: &StreamConsumer,
    topic: &str,
    partitions: impl Iterator<Item = i32>,
) -> Result<HashMap<i32, i64>> {
    let mut tpl = TopicPartitionList::new();
    for p in partitions {
        tpl.add_partition(topic, p);
    }
    let committed = consumer.committed_offsets(tpl, METADATA_TIMEOUT)?;
    Ok(committed
        .elements()
        .iter()
        .filter_map(|e| match e.offset() {
            Offset::Offset(o) => Some((e.partition(), o)),
            _ => None,
        })
        .collect())
}

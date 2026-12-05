//! Kafka client setup for exactly-once read-process-write.

use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, Result};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::FutureProducer;
use rdkafka::{Offset, TopicPartitionList};

use crate::config::JobConfig;

pub const TIMEOUT: Duration = Duration::from_secs(30);

/// Consumer: read_committed, no auto commit (offsets go through the producer transaction), static
/// membership so a restarted replica takes its partitions back without waiting for a session timeout.
pub fn consumer(cfg: &JobConfig) -> Result<StreamConsumer> {
    ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap_servers)
        .set("group.id", &cfg.group_id)
        .set(
            "group.instance.id",
            format!("{}-{}", cfg.group_id, cfg.instance_id),
        )
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("session.timeout.ms", "10000")
        .set("partition.assignment.strategy", "range")
        .create()
        .context("creating Kafka consumer")
}

/// Transactional producer. `murmur2_random` matches the Java client's default partitioner, so a key
/// lands on the same partition as when Spark wrote it (downstream per-key ordering is preserved).
pub fn producer(cfg: &JobConfig) -> Result<FutureProducer> {
    ClientConfig::new()
        .set("bootstrap.servers", &cfg.bootstrap_servers)
        .set("transactional.id", &cfg.transactional_id)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("partitioner", "murmur2_random")
        .set("transaction.timeout.ms", "60000")
        .set("linger.ms", "5")
        .create()
        .context("creating transactional Kafka producer")
}

/// End offsets of every input partition at startup and the group's committed offsets, used to decide
/// when a replay run has drained its input.
pub struct DrainTarget {
    end: HashMap<i32, i64>,
    reached: HashMap<i32, i64>,
}

impl DrainTarget {
    pub fn snapshot(consumer: &StreamConsumer, topic: &str) -> Result<Self> {
        let md = consumer
            .fetch_metadata(Some(topic), TIMEOUT)
            .context("fetching input metadata")?;
        let partitions: Vec<i32> = md
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .map(|t| t.partitions().iter().map(|p| p.id()).collect())
            .unwrap_or_default();
        anyhow::ensure!(
            !partitions.is_empty(),
            "input topic {topic} has no partitions"
        );
        let mut tpl = TopicPartitionList::new();
        let mut end = HashMap::new();
        for p in &partitions {
            let (_, high) = consumer.fetch_watermarks(topic, *p, TIMEOUT)?;
            end.insert(*p, high);
            tpl.add_partition(topic, *p);
        }
        let committed = consumer
            .committed_offsets(tpl, TIMEOUT)
            .context("reading committed offsets")?;
        let reached = committed
            .elements()
            .iter()
            .map(|e| {
                (
                    e.partition(),
                    if let Offset::Offset(o) = e.offset() {
                        o
                    } else {
                        0
                    },
                )
            })
            .collect();
        Ok(Self { end, reached })
    }

    pub fn record(&mut self, partition: i32, next_offset: i64) {
        let r = self.reached.entry(partition).or_insert(0);
        *r = (*r).max(next_offset);
    }

    pub fn drained(&self) -> bool {
        self.end
            .iter()
            .all(|(p, end)| self.reached.get(p).copied().unwrap_or(0) >= *end)
    }
}

//! End-to-end test against a real broker (`make up`, then `make rust-it`).
//! Ignored by default because it needs Kafka at KAFKA_BOOTSTRAP (default 127.0.0.1:19092).

use std::time::Duration;

use battery_health::pipeline;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::Message;
use telemetry_common::config::JobConfig;
use telemetry_common::shutdown::Shutdown;
use telemetry_common::vin::VinPseudonymiser;

const KEY: &str = "integration-test-key";

fn bootstrap() -> String {
    std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "127.0.0.1:19092".into())
}

async fn create_topics(names: &[&str], partitions: i32) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    let topics: Vec<NewTopic> = names
        .iter()
        .map(|n| NewTopic::new(n, partitions, TopicReplication::Fixed(1)))
        .collect();
    for r in admin
        .create_topics(&topics, &AdminOptions::new())
        .await
        .unwrap()
    {
        r.unwrap();
    }
}

async fn produce(topic: &str, events: &[String]) {
    let p: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    for e in events {
        let vin: serde_json::Value = serde_json::from_str(e).unwrap();
        let key = vin["vin"].as_str().unwrap().to_string();
        p.send(
            FutureRecord::to(topic).key(&key).payload(e),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    }
}

fn read_committed(topic: &str, expected_at_least: usize) -> Vec<(String, serde_json::Value)> {
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", format!("it-reader-{}", uuid::Uuid::new_v4()))
        .set("isolation.level", "read_committed")
        .set("auto.offset.reset", "earliest")
        .create()
        .unwrap();
    c.subscribe(&[topic]).unwrap();
    let mut out = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut quiet_since = std::time::Instant::now();
    while std::time::Instant::now() < deadline {
        match c.poll(Duration::from_millis(200)) {
            Some(Ok(m)) => {
                let key = String::from_utf8(m.key().unwrap().to_vec()).unwrap();
                out.push((key, serde_json::from_slice(m.payload().unwrap()).unwrap()));
                quiet_since = std::time::Instant::now();
            }
            Some(Err(e)) => panic!("consumer error: {e}"),
            None if out.len() >= expected_at_least
                && quiet_since.elapsed() > Duration::from_secs(3) =>
            {
                break
            }
            None => {}
        }
    }
    out
}

fn config(input: &str, output: &str, group: &str) -> JobConfig {
    std::env::set_var("VIN_HMAC_KEY", KEY);
    std::env::set_var("KAFKA_BOOTSTRAP", bootstrap());
    let mut cfg = JobConfig::from_env(battery_health::JOB_NAME, output).unwrap();
    cfg.input_topic = input.into();
    cfg.output_topic = output.into();
    cfg.group_id = group.into();
    cfg.transactional_id = format!("{group}-0");
    cfg.until_drained = true;
    cfg.batch_max_messages = 3; // several transactions, not aligned with the micro-batches
    cfg
}

const T0: i64 = 1_768_435_200_000;
const MIN: i64 = 60_000;

fn battery(vin: &str, seq: i64, ts: i64) -> String {
    format!(
        r#"{{"vin":"{vin}","seq":{seq},"event_ts":{ts},"ingest_ts":{ts},"type":"battery","soc_pct":{},"cell_temp_min_c":20.0,"cell_temp_max_c":21.5,"pack_voltage_v":380.0}}"#,
        80.0 - seq as f64
    )
}

fn ota(ts: i64) -> String {
    format!(
        r#"{{"vin":"ZZZ9Z8Y7X6W5V4U32","seq":1,"event_ts":{ts},"ingest_ts":{ts},"type":"ota","status":"success"}}"#
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a Kafka broker: make up && make rust-it"]
async fn windows_are_emitted_once_with_spark_watermark_semantics_and_state_survives_restarts() {
    let run = uuid::Uuid::new_v4();
    let input = format!("it.raw.{run}");
    let output = format!("it.battery.{run}");
    let group = format!("it-battery-{run}");
    // One partition and 2-offset micro-batches make the micro-batch boundaries deterministic.
    create_topics(&[&input], 1).await;
    create_topics(&[&output], 2).await;
    std::env::set_var("MAX_OFFSETS_PER_TRIGGER", "2");

    let (a, b) = ("ZZZ1A2B3C4D5E6F70", "ZZZ7G8H9J0K1L2M34");
    let events = vec![
        battery(a, 1, T0),
        battery(a, 2, T0 + MIN),
        battery(a, 2, T0 + MIN), // exact duplicate: counted twice, as in Spark
        battery(b, 1, T0 + MIN / 2),
        battery(a, 3, T0 + 45 * MIN),
        ota(T0 + 45 * MIN),
        ota(T0 + 45 * MIN),
        ota(T0 + 45 * MIN),
        battery(b, 2, T0 + 5 * MIN), // 40 minutes behind: its window is past the watermark, dropped
        r#"{"vin":"ZZZ00000000000000","seq":1,"event_ts":1771027200000,"ingest_ts":1,"type":"battery","soc_pct":1.0}"#.to_string(),
    ];
    produce(&input, &events).await;

    let stats = pipeline::run(&config(&input, &output, &group), Shutdown::never())
        .await
        .unwrap();
    assert_eq!(stats.input_messages, 10);
    assert_eq!(stats.output_records, 3);
    assert!(stats.transactions_committed >= 4);

    let mut out = read_committed(&output, 3);
    assert_eq!(out.len(), 3, "{out:?}");
    out.sort_by_key(|(k, v)| (k.clone(), v["window_start"].as_i64()));
    let p = VinPseudonymiser::new(KEY);
    let (ida, idb) = (p.pseudonymise(a), p.pseudonymise(b));
    let summary: Vec<(String, i64, i64)> = out
        .iter()
        .map(|(k, v)| {
            assert_eq!(v["vin_id"].as_str(), Some(k.as_str()));
            assert!(v.get("vin").is_none());
            (
                k.clone(),
                v["window_start"].as_i64().unwrap(),
                v["event_count"].as_i64().unwrap(),
            )
        })
        .collect();
    let mut expected = vec![
        (ida.clone(), T0, 3),
        (ida.clone(), T0 + 45 * MIN, 1),
        (idb.clone(), T0, 1),
    ];
    expected.sort();
    assert_eq!(summary, expected);
    let first_a = out
        .iter()
        .find(|(k, v)| k == &ida && v["window_start"] == T0)
        .unwrap();
    assert_eq!(first_a.1["avg_cell_temp_c"], 20.75);
    assert_eq!(first_a.1["soc_delta_pct"], -1.0);

    // A second run with the same group resumes from the committed offsets and state: nothing is re-emitted.
    let again = pipeline::run(&config(&input, &output, &group), Shutdown::never())
        .await
        .unwrap();
    assert_eq!(again.input_messages, 0);
    assert_eq!(again.output_records, 0);
    assert_eq!(read_committed(&output, 3).len(), 3);
}

/// Produce `events` in transactions of `per_txn` records: every transaction leaves a commit marker in the log.
async fn produce_transactional(topic: &str, events: &[String], per_txn: usize) {
    let p: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set(
            "transactional.id",
            format!("it-input-{}", uuid::Uuid::new_v4()),
        )
        .create()
        .unwrap();
    p.init_transactions(Duration::from_secs(10)).unwrap();
    for chunk in events.chunks(per_txn) {
        p.begin_transaction().unwrap();
        for e in chunk {
            let vin: serde_json::Value = serde_json::from_str(e).unwrap();
            let key = vin["vin"].as_str().unwrap().to_string();
            p.send(
                FutureRecord::to(topic).key(&key).payload(e),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        }
        p.commit_transaction(Duration::from_secs(10)).unwrap();
    }
}

async fn run_case(
    events: &[String],
    batch_max_messages: usize,
    transactional_input: bool,
) -> Vec<(String, serde_json::Value)> {
    let run = uuid::Uuid::new_v4();
    let input = format!("it.raw.{run}");
    let output = format!("it.battery.{run}");
    let group = format!("it-battery-{run}");
    create_topics(&[&input], 1).await;
    create_topics(&[&output], 1).await;
    if transactional_input {
        produce_transactional(&input, events, 2).await;
    } else {
        produce(&input, events).await;
    }
    std::env::set_var("MAX_OFFSETS_PER_TRIGGER", "2");
    let mut cfg = config(&input, &output, &group);
    cfg.batch_max_messages = batch_max_messages;
    tokio::time::timeout(
        Duration::from_secs(60),
        pipeline::run(&cfg, Shutdown::never()),
    )
    .await
    .expect("replay finishes")
    .unwrap();
    read_committed(&output, 1)
}

const SENTINEL: &str = r#"{"vin":"ZZZ00000000000000","seq":1,"event_ts":1771027200000,"ingest_ts":1,"type":"battery","soc_pct":1.0}"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a Kafka broker: make up && make rust-it"]
async fn windows_closed_by_the_last_micro_batch_are_emitted_when_a_transaction_ends_on_it() {
    // Micro-batches [a1, a2] [sentinel, ota] [ota, ota]: the last one closes the window without raising the
    // max event time, and each transaction fills exactly on the last record of a micro-batch.
    let a = "ZZZ1A2B3C4D5E6F70";
    let events = vec![
        battery(a, 1, T0),
        battery(a, 2, T0 + MIN),
        SENTINEL.to_string(),
        ota(T0 + 2 * MIN),
        ota(T0 + 2 * MIN),
        ota(T0 + 2 * MIN),
    ];
    let out = run_case(&events, 2, false).await;
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].1["event_count"], 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a Kafka broker: make up && make rust-it"]
async fn transaction_markers_in_the_input_do_not_stall_micro_batches() {
    // Input written in transactions of 2: a commit marker follows every second record, so the end offset of
    // a micro-batch (and of the replay) can be a marker the consumer never delivers.
    let a = "ZZZ1A2B3C4D5E6F70";
    let events = vec![
        battery(a, 1, T0),
        battery(a, 2, T0 + MIN),
        battery(a, 3, T0 + 2 * MIN),
        SENTINEL.to_string(),
    ];
    let out = run_case(&events, 1000, true).await;
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(out[0].1["event_count"], 3);
}

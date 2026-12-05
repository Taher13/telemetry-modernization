//! End-to-end test against a real broker (`make up`, then `make rust-it`).
//! Ignored by default because it needs Kafka at KAFKA_BOOTSTRAP (default 127.0.0.1:19092).

use std::time::Duration;

use charging_sessions::pipeline;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::Message;
use telemetry_common::config::JobConfig;
use telemetry_common::shutdown::Shutdown;
use telemetry_common::vin::VinPseudonymiser;

const KEY: &str = "integration-test-key";

fn bootstrap() -> String {
    std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "127.0.0.1:19092".into())
}

async fn create_topics(names: &[&str]) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    let topics: Vec<NewTopic> = names
        .iter()
        .map(|n| NewTopic::new(n, 2, TopicReplication::Fixed(1)))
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
    let mut cfg = JobConfig::from_env(charging_sessions::JOB_NAME, output).unwrap();
    cfg.input_topic = input.into();
    cfg.output_topic = output.into();
    cfg.group_id = group.into();
    cfg.transactional_id = format!("{group}-0");
    cfg.until_drained = true;
    cfg
}

fn settings(group: &str) -> pipeline::StateSettings {
    pipeline::StateSettings {
        max_offsets_per_trigger: 3, // several micro-batches even for a tiny input
        state_topic: format!("{group}.state"),
        state_topic_replication: 1,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a Kafka broker: make up && make rust-it"]
async fn sessions_are_emitted_exactly_once_and_state_survives_restarts() {
    let run = uuid::Uuid::new_v4();
    let input = format!("it.raw.{run}");
    let output = format!("it.charging.{run}");
    let group = format!("it-charging-{run}");
    create_topics(&[&input, &output]).await;

    let (a, b) = ("ZZZ1A2B3C4D5E6F70", "ZZZ9Y8X7W6V5U4T30");
    let t0: i64 = 1_767_225_600_000;
    let ev = |vin: &str, seq: i64, min: i64, state: &str, kwh: f64| {
        format!(
            r#"{{"vin":"{vin}","seq":{seq},"event_ts":{},"ingest_ts":1,"type":"charging","state":"{state}","kwh":{kwh},"lat":48.1371,"lon":11.5754}}"#,
            t0 + min * 60_000
        )
    };
    let first = vec![
        ev(a, 1, 0, "start", 0.0),
        ev(a, 2, 1, "progress", 3.3335),
        ev(a, 2, 1, "progress", 3.3335), // exact duplicate: dropped
        ev(a, 3, 2, "stop", 3.0),
        ev(b, 1, 0, "start", 1.0),
        ev(b, 2, 1, "progress", 2.0),
    ];
    produce(&input, &first).await;
    let stats = pipeline::run_with(
        &config(&input, &output, &group),
        &settings(&group),
        Shutdown::never(),
    )
    .await
    .unwrap();
    assert_eq!(stats.input_messages, 6);
    assert_eq!(stats.output_records, 1);
    assert!(stats.transactions_committed >= 2);

    // b's open session lives only in the changelog now; the sentinel times it out in a later run.
    produce(
        &input,
        &[r#"{"vin":"ZZZ00000000000000","seq":1,"event_ts":4000000000000,"ingest_ts":1,"type":"charging","state":"start"}"#.to_string()],
    )
    .await;
    let again = pipeline::run_with(
        &config(&input, &output, &group),
        &settings(&group),
        Shutdown::never(),
    )
    .await
    .unwrap();
    assert_eq!(
        again.input_messages, 1,
        "resumes from the committed offsets"
    );
    assert_eq!(again.output_records, 1);

    let out = read_committed(&output, 2);
    assert_eq!(out.len(), 2, "{out:?}");
    let pseudo = VinPseudonymiser::new(KEY);
    let find = |vin: &str| {
        out.iter()
            .find(|(k, _)| k == &pseudo.pseudonymise(vin))
            .map(|(_, v)| v.clone())
            .unwrap()
    };
    let sa = find(a);
    assert_eq!(sa["end_reason"], "stop");
    assert_eq!(sa["event_count"], 3);
    assert_eq!(sa["kwh_delivered"], 3.334);
    assert_eq!(sa["geohash5"], "u281z");
    assert!(sa.get("vin").is_none() && sa.get("lat").is_none());
    let sb = find(b);
    assert_eq!(sb["end_reason"], "timeout");
    assert_eq!(sb["end_seq"], 2);

    // Nothing left: a third run emits nothing.
    let idle = pipeline::run_with(
        &config(&input, &output, &group),
        &settings(&group),
        Shutdown::never(),
    )
    .await
    .unwrap();
    assert_eq!((idle.input_messages, idle.output_records), (0, 0));
    assert_eq!(read_committed(&output, 2).len(), 2);
}

//! End-to-end test against a real broker (`make up`, then `make rust-it`).
//! Ignored by default because it needs Kafka at KAFKA_BOOTSTRAP (default 127.0.0.1:19092).

use std::collections::HashSet;
use std::time::Duration;

use dtc_enrichment::pipeline;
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
    let mut cfg = JobConfig::from_env(dtc_enrichment::JOB_NAME, output).unwrap();
    cfg.input_topic = input.into();
    cfg.output_topic = output.into();
    cfg.group_id = group.into();
    cfg.transactional_id = format!("{group}-0");
    cfg.until_drained = true;
    cfg.batch_max_messages = 2; // several transactions even for a tiny input
    cfg
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a Kafka broker: make up && make rust-it"]
async fn replays_input_exactly_once_and_resumes_from_committed_offsets() {
    let run = uuid::Uuid::new_v4();
    let input = format!("it.raw.{run}");
    let output = format!("it.dtc.{run}");
    let group = format!("it-dtc-{run}");
    create_topics(&[&input, &output]).await;

    let vin = "ZZZ1A2B3C4D5E6F70";
    let dtc = |seq: i64, codes: &str| {
        format!(
            r#"{{"vin":"{vin}","seq":{seq},"event_ts":{},"ingest_ts":{},"type":"dtc","codes":{codes}}}"#,
            1000 + seq,
            2000 + seq
        )
    };
    let events = vec![
        dtc(1, r#"["P0A80","P0E00"]"#), // known + unknown code: 2 records
        format!(r#"{{"vin":"{vin}","seq":2,"event_ts":1002,"ingest_ts":2002,"type":"battery","soc_pct":50.0,"cell_temp_min_c":20.0,"cell_temp_max_c":21.0,"pack_voltage_v":380.0}}"#),
        dtc(3, r#"["U0100"]"#),
        dtc(3, r#"["U0100"]"#), // exact duplicate: passes through, as in Spark
        dtc(4, "[]"),           // explode of an empty array emits nothing
        r#"{"vin":"ZZZ00000000000000","seq":1,"event_ts":4000000000000,"ingest_ts":1,"type":"dtc","codes":["P0A80"]}"#.to_string(),
    ];
    produce(&input, &events).await;

    let stats = pipeline::run(&config(&input, &output, &group), Shutdown::never())
        .await
        .unwrap();
    assert_eq!(stats.input_messages, 6);
    assert_eq!(stats.output_records, 4);
    assert!(stats.transactions_committed >= 2);

    let out = read_committed(&output, 4);
    assert_eq!(out.len(), 4, "{out:?}");
    let vin_id = VinPseudonymiser::new(KEY).pseudonymise(vin);
    assert!(out
        .iter()
        .all(|(k, v)| k == &vin_id && v["vin_id"] == vin_id.as_str() && v.get("vin").is_none()));
    let mut rows: Vec<(i64, String, String)> = out
        .iter()
        .map(|(_, v)| {
            (
                v["seq"].as_i64().unwrap(),
                v["code"].as_str().unwrap().to_string(),
                v["system"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    rows.sort();
    assert_eq!(
        rows,
        vec![
            (1, "P0A80".into(), "hv_battery".into()),
            (1, "P0E00".into(), "unknown".into()),
            (3, "U0100".into(), "network".into()),
            (3, "U0100".into(), "network".into()),
        ]
    );
    assert_eq!(
        out.iter()
            .map(|(_, v)| v["seq"].as_i64().unwrap())
            .collect::<HashSet<_>>(),
        HashSet::from([1, 3])
    );

    // A second run with the same group resumes from the committed offsets: nothing is re-emitted.
    let again = pipeline::run(&config(&input, &output, &group), Shutdown::never())
        .await
        .unwrap();
    assert_eq!(again.input_messages, 0);
    assert_eq!(read_committed(&output, 4).len(), 4);
}

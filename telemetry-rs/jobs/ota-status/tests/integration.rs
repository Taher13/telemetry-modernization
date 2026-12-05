//! Integration test against a real broker. Ignored by default; run with a broker up:
//!   KAFKA_BOOTSTRAP=localhost:9092 cargo test -p ota-status -- --ignored
//! (`make rust-it` does this.)

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ota_status::OtaStatusProcessor;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use telemetry_common::config::JobConfig;
use telemetry_common::pipeline;
use telemetry_common::shutdown::Shutdown;

fn bootstrap() -> String {
    std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "localhost:9092".into())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a Kafka broker (make rust-it)"]
async fn end_to_end_exactly_once_replay() {
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let input = format!("it.raw.{suffix}");
    let output = format!("it.ota.{suffix}");

    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    let topics = [
        NewTopic::new(&input, 2, TopicReplication::Fixed(1)),
        NewTopic::new(&output, 2, TopicReplication::Fixed(1)),
    ];
    for r in admin
        .create_topics(&topics, &AdminOptions::new())
        .await
        .unwrap()
    {
        r.unwrap();
    }

    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .create()
        .unwrap();
    let lines = [
        r#"{"vin":"ZZZAAAAAAAAAAAAA1","seq":1,"event_ts":1,"ingest_ts":2,"type":"ota","campaign_id":"C","status":"downloading","sw_version":"1"}"#,
        r#"{"vin":"ZZZAAAAAAAAAAAAA1","seq":2,"event_ts":3,"ingest_ts":4,"type":"battery","soc_pct":50.0}"#,
        r#"{"vin":"ZZZBBBBBBBBBBBBB2","seq":1,"event_ts":5,"ingest_ts":6,"type":"ota","campaign_id":"C","status":"success"}"#,
        r#"{"vin":"ZZZ00000000000000","seq":1,"event_ts":4102444800000,"ingest_ts":7,"type":"ota","status":"success"}"#,
    ];
    for l in lines {
        let vin = &l[8..25];
        producer
            .send(BaseRecord::to(&input).key(vin).payload(l))
            .unwrap();
    }
    producer.flush(Duration::from_secs(10)).unwrap();

    let cfg = JobConfig::from_lookup("ota-status-it", &output, |k| match k {
        "KAFKA_BOOTSTRAP" => Some(bootstrap()),
        "INPUT_TOPIC" => Some(input.clone()),
        "GROUP_ID" => Some(format!("it-{suffix}")),
        "EXIT_WHEN_DRAINED" => Some("1".into()),
        "BATCH_MAX_RECORDS" => Some("2".into()),
        "VIN_HMAC_KEY" => Some("it-key".into()),
        _ => None,
    })
    .unwrap();
    let mut p = OtaStatusProcessor::new(&cfg.vin_hmac_key);
    let stats = pipeline::run(&cfg, &mut p, &Shutdown::default())
        .await
        .unwrap();
    assert_eq!(stats.input_records, 4);
    assert_eq!(stats.output_records, 2);

    // A second run of the same group must find nothing left to do (offsets were committed in the txn).
    let mut p2 = OtaStatusProcessor::new(&cfg.vin_hmac_key);
    let stats2 = pipeline::run(&cfg, &mut p2, &Shutdown::default())
        .await
        .unwrap();
    assert_eq!(stats2.input_records, 0);

    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap())
        .set("group.id", format!("it-reader-{suffix}"))
        .set("isolation.level", "read_committed")
        .set("auto.offset.reset", "earliest")
        .create()
        .unwrap();
    consumer.subscribe(&[&output]).unwrap();
    let mut seen = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while seen.len() < 2 && std::time::Instant::now() < deadline {
        if let Some(Ok(m)) = consumer.poll(Duration::from_millis(500)) {
            seen.push(String::from_utf8(m.payload().unwrap().to_vec()).unwrap());
        }
    }
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert!(
        seen.iter().all(|v| !v.contains("ZZZ")),
        "raw VIN leaked: {seen:?}"
    );
}

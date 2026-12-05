//! Port of `OtaStatusJob` (telemetry-spark/.../jobs/OtaStatusJob.scala).
//!
//! Spark: `filter(type = "ota" && vin != sentinel).select(vin_id, seq, event_ts, ingest_ts, campaign_id,
//! status, sw_version)` then `to_json(struct(*))` keyed by vin_id.
//!
//! Parity notes:
//!  - field order follows the Spark `select`;
//!  - `to_json` omits null fields, hence `skip_serializing_if` on every optional field;
//!  - stateless, no dedup, no watermark: duplicates and late events pass through exactly as in Spark.

use serde::Serialize;
use telemetry_common::models::{Event, OutputRecord};
use telemetry_common::pipeline::Processor;
use telemetry_common::sentinel::is_sentinel;
use telemetry_common::vin::VinPseudonymiser;

pub const JOB_NAME: &str = "ota-status";
pub const OUTPUT_TOPIC: &str = "ota.status.v1";

#[derive(Serialize)]
struct OtaStatus<'a> {
    vin_id: &'a str,
    seq: i64,
    event_ts: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    ingest_ts: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    campaign_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sw_version: Option<&'a str>,
}

pub struct OtaStatusProcessor {
    pseudonymiser: VinPseudonymiser,
}

impl OtaStatusProcessor {
    pub fn new(vin_hmac_key: &str) -> Self {
        Self {
            pseudonymiser: VinPseudonymiser::new(vin_hmac_key),
        }
    }
}

impl Processor for OtaStatusProcessor {
    fn process(&mut self, event: &Event) -> Vec<OutputRecord> {
        if !event.is_type("ota") || is_sentinel(&event.vin) {
            return Vec::new();
        }
        let vin_id = self.pseudonymiser.vin_id(&event.vin);
        let out = OtaStatus {
            vin_id: &vin_id,
            seq: event.seq,
            event_ts: event.event_ts,
            ingest_ts: event.raw.ingest_ts,
            campaign_id: event.raw.campaign_id.as_deref(),
            status: event.raw.status.as_deref(),
            sw_version: event.raw.sw_version.as_deref(),
        };
        let value = serde_json::to_vec(&out).expect("OtaStatus always serialises");
        vec![OutputRecord { key: vin_id, value }]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(lines: &[&str]) -> Vec<OutputRecord> {
        let mut p = OtaStatusProcessor::new("test-key");
        lines
            .iter()
            .filter_map(|l| Event::parse(l.as_bytes()))
            .flat_map(|e| p.process(&e))
            .collect()
    }

    #[test]
    fn emits_ota_events_with_spark_field_order() {
        let out = run(&[
            r#"{"vin":"ZZZH4FAT1NR6JVMDH","seq":1,"event_ts":10,"ingest_ts":11,"type":"ota","campaign_id":"C","status":"success","sw_version":"1.0"}"#,
        ]);
        assert_eq!(out.len(), 1);
        let id = VinPseudonymiser::new("test-key").vin_id("ZZZH4FAT1NR6JVMDH");
        assert_eq!(out[0].key, id);
        assert_eq!(
            String::from_utf8(out[0].value.clone()).unwrap(),
            format!(
                r#"{{"vin_id":"{id}","seq":1,"event_ts":10,"ingest_ts":11,"campaign_id":"C","status":"success","sw_version":"1.0"}}"#
            )
        );
    }

    #[test]
    fn omits_null_fields_like_spark_to_json() {
        let out = run(&[
            r#"{"vin":"V","seq":2,"event_ts":10,"ingest_ts":11,"type":"ota","campaign_id":"C","status":"failed","sw_version":null}"#,
        ]);
        let v = String::from_utf8(out[0].value.clone()).unwrap();
        assert!(!v.contains("sw_version"), "{v}");
        assert!(!v.contains("\"vin\""), "raw VIN must never be written: {v}");
    }

    #[test]
    fn drops_other_types_sentinel_and_garbage() {
        let out = run(&[
            r#"{"vin":"V","seq":1,"event_ts":1,"type":"battery","soc_pct":50.0}"#,
            r#"{"vin":"ZZZ00000000000000","seq":1,"event_ts":4102444800000,"type":"ota","status":"success"}"#,
            "not json",
        ]);
        assert!(out.is_empty());
    }

    #[test]
    fn passes_duplicates_through() {
        let line = r#"{"vin":"V","seq":7,"event_ts":1,"ingest_ts":2,"type":"ota","campaign_id":"C","status":"installing","sw_version":"1"}"#;
        assert_eq!(run(&[line, line]).len(), 2);
    }
}

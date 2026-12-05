//! Pure transform, line-for-line equivalent of `OtaStatusJob.transform` in Spark:
//!
//! ```scala
//! raw.filter(col("type") === "ota" && notSentinel)
//!    .select(vin_id, seq, event_ts, ingest_ts, campaign_id, status, sw_version)
//! ```
//!
//! Stateless, so out-of-order, duplicate and late events pass through unchanged, as in Spark.

use serde::Serialize;
use telemetry_common::model::RawEvent;
use telemetry_common::vin::VinPseudonymiser;

/// Output value on `ota.status.v1`. Field order and null handling follow Spark's `to_json`:
/// columns in `select` order, null fields omitted.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct OtaStatus {
    pub vin_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<i64>,
    pub event_ts: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ingest_ts: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub campaign_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sw_version: Option<String>,
}

/// A record ready to produce: Kafka key (`vin_id`) and JSON value.
#[derive(Debug, Clone, PartialEq)]
pub struct OutputRecord {
    pub key: String,
    pub value: Vec<u8>,
}

/// Map one raw Kafka value to its output, or `None` if Spark would not emit anything for it.
pub fn transform(payload: &[u8], vin: &VinPseudonymiser) -> Option<OutputRecord> {
    let event = RawEvent::parse(payload)?;
    if event.event_type != "ota" || event.is_sentinel() {
        return None;
    }
    let out = OtaStatus {
        vin_id: vin.pseudonymise(&event.vin),
        seq: event.seq,
        event_ts: event.event_ts,
        ingest_ts: event.ingest_ts,
        campaign_id: event.campaign_id,
        status: event.status,
        sw_version: event.sw_version,
    };
    let value = serde_json::to_vec(&out).expect("OtaStatus always serialises");
    Some(OutputRecord {
        key: out.vin_id,
        value,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "demo-only-not-a-secret";
    const VIN: &str = "ZZZ1A2B3C4D5E6F70";
    const VIN_ID: &str = "bbd24aa46f12f680a0dc40a9a255b926";

    fn p() -> VinPseudonymiser {
        VinPseudonymiser::new(KEY)
    }

    #[test]
    fn maps_ota_event_like_spark_to_json() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":7,"event_ts":1768435201000,"ingest_ts":1768435202000,"type":"ota","campaign_id":"CMP-2026-001","status":"installing","sw_version":"5.2.1"}}"#
        );
        let out = transform(raw.as_bytes(), &p()).expect("ota events are emitted");
        assert_eq!(out.key, VIN_ID);
        assert_eq!(
            String::from_utf8(out.value).unwrap(),
            format!(
                r#"{{"vin_id":"{VIN_ID}","seq":7,"event_ts":1768435201000,"ingest_ts":1768435202000,"campaign_id":"CMP-2026-001","status":"installing","sw_version":"5.2.1"}}"#
            )
        );
    }

    #[test]
    fn never_writes_the_raw_vin() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"ingest_ts":2,"type":"ota","campaign_id":"C","status":"success","sw_version":"1"}}"#
        );
        let out = transform(raw.as_bytes(), &p()).unwrap();
        assert!(!String::from_utf8(out.value).unwrap().contains(VIN));
    }

    #[test]
    fn missing_seq_is_omitted_not_dropped_like_spark() {
        let raw = format!(r#"{{"vin":"{VIN}","event_ts":1,"type":"ota","status":"failed"}}"#);
        let out = transform(raw.as_bytes(), &p()).unwrap();
        assert_eq!(
            String::from_utf8(out.value).unwrap(),
            format!(r#"{{"vin_id":"{VIN_ID}","event_ts":1,"status":"failed"}}"#)
        );
    }

    #[test]
    fn omits_null_fields_like_spark() {
        let raw =
            format!(r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"type":"ota","status":"failed"}}"#);
        let out = transform(raw.as_bytes(), &p()).unwrap();
        assert_eq!(
            String::from_utf8(out.value).unwrap(),
            format!(r#"{{"vin_id":"{VIN_ID}","seq":1,"event_ts":1,"status":"failed"}}"#)
        );
    }

    #[test]
    fn drops_other_types_sentinel_and_garbage() {
        let battery = format!(
            r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"ingest_ts":2,"type":"battery","soc_pct":50.0}}"#
        );
        let sentinel = r#"{"vin":"ZZZ00000000000000","seq":1,"event_ts":4000000000000,"ingest_ts":1,"type":"ota","status":"success"}"#;
        assert!(transform(battery.as_bytes(), &p()).is_none());
        assert!(transform(sentinel.as_bytes(), &p()).is_none());
        assert!(transform(b"{not json", &p()).is_none());
    }

    #[test]
    fn duplicates_pass_through_like_spark() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":9,"event_ts":1,"ingest_ts":2,"type":"ota","campaign_id":"C","status":"downloading","sw_version":"1"}}"#
        );
        assert_eq!(
            transform(raw.as_bytes(), &p()),
            transform(raw.as_bytes(), &p())
        );
    }
}

//! Pure transform, line-for-line equivalent of `DtcEnrichmentJob.transform` in Spark:
//!
//! ```scala
//! raw.filter(TelemetryJob.isType("dtc"))
//!    .select(vin_id, seq, event_ts, ingest_ts, explode(col("codes")).as("code"))
//!    .join(broadcast(lookup), Seq("code"), "left")
//!    .select(vin_id, seq, event_ts, ingest_ts, code,
//!            coalesce(col("system"), lit("unknown")).as("system"),
//!            coalesce(col("severity"), lit("unknown")).as("severity"))
//! ```
//!
//! Stateless, so out-of-order, duplicate and late events pass through unchanged, as in Spark.

use std::collections::HashMap;
use std::sync::OnceLock;

use serde::Serialize;
use telemetry_common::model::RawEvent;
use telemetry_common::vin::VinPseudonymiser;

const DTC_LOOKUP_CSV: &str =
    include_str!("../../../../telemetry-spark/src/main/resources/dtc_lookup.csv");
const UNKNOWN: &str = "unknown";

/// Output value on `dtc.events.v1`. Field order and null handling follow Spark's `to_json`:
/// columns in `select` order, null fields omitted.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DtcEvent {
    pub vin_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<i64>,
    pub event_ts: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ingest_ts: Option<i64>,
    pub code: String,
    pub system: String,
    pub severity: String,
}

/// A record ready to produce: Kafka key (`vin_id`) and JSON value.
#[derive(Debug, Clone, PartialEq)]
pub struct OutputRecord {
    pub key: String,
    pub value: Vec<u8>,
}

fn parse_lookup(csv: &'static str) -> HashMap<&'static str, (&'static str, &'static str)> {
    csv.lines()
        .skip(1)
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            let mut parts = line.split(',').map(str::trim);
            let code = parts.next().expect("dtc_lookup.csv: missing code column");
            let system = parts.next().expect("dtc_lookup.csv: missing system column");
            let severity = parts
                .next()
                .expect("dtc_lookup.csv: missing severity column");
            assert!(
                parts.next().is_none(),
                "dtc_lookup.csv: unexpected extra column in line: {line}"
            );
            (code, (system, severity))
        })
        .collect()
}

fn lookup_table() -> &'static HashMap<&'static str, (&'static str, &'static str)> {
    static TABLE: OnceLock<HashMap<&'static str, (&'static str, &'static str)>> = OnceLock::new();
    TABLE.get_or_init(|| parse_lookup(DTC_LOOKUP_CSV))
}

/// Map one raw Kafka value to zero or more output records (one per code in `codes`).
pub fn transform(payload: &[u8], vin: &VinPseudonymiser) -> Vec<OutputRecord> {
    let Some(event) = RawEvent::parse(payload) else {
        return Vec::new();
    };
    if event.event_type != "dtc" || event.is_sentinel() {
        return Vec::new();
    }
    let Some(codes) = event.codes else {
        return Vec::new();
    };
    if codes.is_empty() {
        return Vec::new();
    }

    let vin_id = vin.pseudonymise(&event.vin);
    let table = lookup_table();
    codes
        .into_iter()
        .map(|code| {
            let (system, severity) = table
                .get(code.as_str())
                .copied()
                .unwrap_or((UNKNOWN, UNKNOWN));
            let out = DtcEvent {
                vin_id: vin_id.clone(),
                seq: event.seq,
                event_ts: event.event_ts,
                ingest_ts: event.ingest_ts,
                code,
                system: system.to_string(),
                severity: severity.to_string(),
            };
            let value = serde_json::to_vec(&out).expect("DtcEvent always serialises");
            OutputRecord {
                key: out.vin_id,
                value,
            }
        })
        .collect()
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
    fn explodes_codes_and_enriches_known_and_unknown_like_spark() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":3,"event_ts":1768435201000,"ingest_ts":1768435202000,"type":"dtc","codes":["P0A80","P0E00","P0AA6"]}}"#
        );
        let out = transform(raw.as_bytes(), &p());
        assert_eq!(out.len(), 3);
        assert!(out.iter().all(|r| r.key == VIN_ID));
        let values: Vec<String> = out
            .into_iter()
            .map(|r| String::from_utf8(r.value).unwrap())
            .collect();
        assert_eq!(
            values,
            vec![
                format!(
                    r#"{{"vin_id":"{VIN_ID}","seq":3,"event_ts":1768435201000,"ingest_ts":1768435202000,"code":"P0A80","system":"hv_battery","severity":"high"}}"#
                ),
                format!(
                    r#"{{"vin_id":"{VIN_ID}","seq":3,"event_ts":1768435201000,"ingest_ts":1768435202000,"code":"P0E00","system":"unknown","severity":"unknown"}}"#
                ),
                format!(
                    r#"{{"vin_id":"{VIN_ID}","seq":3,"event_ts":1768435201000,"ingest_ts":1768435202000,"code":"P0AA6","system":"hv_isolation","severity":"critical"}}"#
                ),
            ]
        );
    }

    #[test]
    fn never_writes_the_raw_vin() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"ingest_ts":2,"type":"dtc","codes":["P0A80"]}}"#
        );
        let out = transform(raw.as_bytes(), &p());
        assert_eq!(out.len(), 1);
        assert!(!String::from_utf8(out[0].value.clone())
            .unwrap()
            .contains(VIN));
    }

    #[test]
    fn omits_null_fields_like_spark() {
        let raw = format!(r#"{{"vin":"{VIN}","event_ts":1,"type":"dtc","codes":["B1342"]}}"#);
        let out = transform(raw.as_bytes(), &p());
        assert_eq!(out.len(), 1);
        assert_eq!(
            String::from_utf8(out[0].value.clone()).unwrap(),
            format!(
                r#"{{"vin_id":"{VIN_ID}","event_ts":1,"code":"B1342","system":"body","severity":"low"}}"#
            )
        );
    }

    #[test]
    fn empty_or_missing_codes_emits_nothing_like_spark_explode() {
        let empty = format!(
            r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"ingest_ts":2,"type":"dtc","codes":[]}}"#
        );
        let missing =
            format!(r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"ingest_ts":2,"type":"dtc"}}"#);
        let null_codes = format!(
            r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"ingest_ts":2,"type":"dtc","codes":null}}"#
        );
        assert!(transform(empty.as_bytes(), &p()).is_empty());
        assert!(transform(missing.as_bytes(), &p()).is_empty());
        assert!(transform(null_codes.as_bytes(), &p()).is_empty());
    }

    #[test]
    fn drops_other_types_sentinel_and_garbage() {
        let ota = format!(
            r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"ingest_ts":2,"type":"ota","status":"success"}}"#
        );
        let sentinel = r#"{"vin":"ZZZ00000000000000","seq":1,"event_ts":4000000000000,"ingest_ts":1,"type":"dtc","codes":["P0A80"]}"#;
        assert!(transform(ota.as_bytes(), &p()).is_empty());
        assert!(transform(sentinel.as_bytes(), &p()).is_empty());
        assert!(transform(b"{not json", &p()).is_empty());
    }

    #[test]
    fn duplicates_and_late_events_pass_through_like_spark() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":9,"event_ts":100,"ingest_ts":999999999,"type":"dtc","codes":["P0562","P0562"]}}"#
        );
        let first = transform(raw.as_bytes(), &p());
        let second = transform(raw.as_bytes(), &p());
        assert_eq!(first.len(), 2);
        assert_eq!(first, second);
    }

    #[test]
    fn lookup_table_contains_all_bundled_csv_entries() {
        let table = lookup_table();
        assert_eq!(table.len(), 16);
        assert_eq!(table.get("P0A80"), Some(&("hv_battery", "high")));
        assert_eq!(table.get("P0562"), Some(&("low_voltage", "low")));
    }
}

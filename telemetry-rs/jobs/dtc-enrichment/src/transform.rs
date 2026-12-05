//! Pure transform, line-for-line equivalent of `DtcEnrichmentJob.transform` in Spark:
//!
//! ```scala
//! raw.filter(isType("dtc"))                                   // type = dtc and not the sentinel
//!    .select(vin_id, seq, event_ts, ingest_ts, explode(codes).as("code"))
//!    .join(broadcast(lookup), Seq("code"), "left")
//!    .select(vin_id, seq, event_ts, ingest_ts, code,
//!            coalesce(system, "unknown"), coalesce(severity, "unknown"))
//! ```
//!
//! Stateless: no watermark and no de-duplication, so out-of-order, duplicate and late events pass through,
//! as in Spark. `explode` emits nothing for a null or empty `codes` array and one row per element, in array
//! order, otherwise (a null element becomes a row with a null `code`, which matches no lookup row).

use std::collections::HashMap;

use serde::Serialize;
use telemetry_common::model::RawEvent;
use telemetry_common::vin::VinPseudonymiser;

/// The same CSV Spark loads from its resources (`/dtc_lookup.csv`), compiled into the binary.
const BUNDLED_LOOKUP_CSV: &str =
    include_str!("../../../../telemetry-spark/src/main/resources/dtc_lookup.csv");

/// Fallback for codes without a lookup row, as in Spark's `coalesce(..., lit("unknown"))`.
pub const UNKNOWN: &str = "unknown";

/// Static code -> (system, severity) table. Kept as a multimap so a code listed twice yields two rows,
/// exactly like Spark's left join would.
#[derive(Debug, Clone, Default)]
pub struct DtcLookup {
    by_code: HashMap<String, Vec<(String, String)>>,
}

impl DtcLookup {
    /// The lookup bundled with the Spark job.
    pub fn bundled() -> Self {
        Self::from_csv(BUNDLED_LOOKUP_CSV)
    }

    /// Parse like `DtcEnrichmentJob.lookupRows`: skip the header and blank lines, split on `,`, trim each
    /// field. A row without exactly three fields is a broken resource and fails at startup, as in Scala.
    pub fn from_csv(csv: &str) -> Self {
        let mut by_code: HashMap<String, Vec<(String, String)>> = HashMap::new();
        for line in csv.lines().skip(1).filter(|l| !l.trim().is_empty()) {
            let fields: Vec<&str> = line.split(',').map(str::trim).collect();
            let [code, system, severity] = fields[..] else {
                panic!("dtc lookup: expected 3 fields (code,system,severity), got {line:?}");
            };
            by_code
                .entry(code.to_string())
                .or_default()
                .push((system.to_string(), severity.to_string()));
        }
        Self { by_code }
    }

    fn matches(&self, code: Option<&str>) -> Option<&[(String, String)]> {
        code.and_then(|c| self.by_code.get(c)).map(Vec::as_slice)
    }
}

/// Output value on `dtc.events.v1`. Field order and null handling follow Spark's `to_json`:
/// columns in `select` order, null fields omitted.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DtcEvent<'a> {
    pub vin_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<i64>,
    pub event_ts: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ingest_ts: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<&'a str>,
    pub system: &'a str,
    pub severity: &'a str,
}

/// A record ready to produce: Kafka key (`vin_id`) and JSON value.
#[derive(Debug, Clone, PartialEq)]
pub struct OutputRecord {
    pub key: String,
    pub value: Vec<u8>,
}

/// Map one raw Kafka value to its outputs (one per code, in array order); empty if Spark emits nothing.
pub fn transform(payload: &[u8], vin: &VinPseudonymiser, lookup: &DtcLookup) -> Vec<OutputRecord> {
    let Some(event) = RawEvent::parse(payload) else {
        return Vec::new();
    };
    if event.event_type != "dtc" || event.is_sentinel() {
        return Vec::new();
    }
    let Some(codes) = event.codes.as_deref() else {
        return Vec::new();
    };
    let vin_id = vin.pseudonymise(&event.vin);
    let mut out = Vec::with_capacity(codes.len());
    for code in codes.iter().map(Option::as_deref) {
        let unknown = [(UNKNOWN.to_string(), UNKNOWN.to_string())];
        let rows = lookup.matches(code).unwrap_or(&unknown);
        for (system, severity) in rows {
            let rec = DtcEvent {
                vin_id: &vin_id,
                seq: event.seq,
                event_ts: event.event_ts,
                ingest_ts: event.ingest_ts,
                code,
                system,
                severity,
            };
            out.push(OutputRecord {
                key: vin_id.clone(),
                value: serde_json::to_vec(&rec).expect("DtcEvent always serialises"),
            });
        }
    }
    out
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

    fn values(raw: &str) -> Vec<String> {
        transform(raw.as_bytes(), &p(), &DtcLookup::bundled())
            .into_iter()
            .map(|r| {
                assert_eq!(r.key, VIN_ID);
                String::from_utf8(r.value).unwrap()
            })
            .collect()
    }

    #[test]
    fn explodes_codes_in_order_and_enriches_like_spark() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":3,"event_ts":1768435201000,"ingest_ts":1768435202000,"type":"dtc","codes":["P0A80","U0111"]}}"#
        );
        assert_eq!(
            values(&raw),
            vec![
                format!(
                    r#"{{"vin_id":"{VIN_ID}","seq":3,"event_ts":1768435201000,"ingest_ts":1768435202000,"code":"P0A80","system":"hv_battery","severity":"high"}}"#
                ),
                format!(
                    r#"{{"vin_id":"{VIN_ID}","seq":3,"event_ts":1768435201000,"ingest_ts":1768435202000,"code":"U0111","system":"network","severity":"low"}}"#
                ),
            ]
        );
    }

    #[test]
    fn unknown_codes_get_unknown_system_and_severity() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":3,"event_ts":1,"ingest_ts":2,"type":"dtc","codes":["P0B24","P0E00"]}}"#
        );
        assert_eq!(
            values(&raw),
            vec![
                format!(
                    r#"{{"vin_id":"{VIN_ID}","seq":3,"event_ts":1,"ingest_ts":2,"code":"P0B24","system":"unknown","severity":"unknown"}}"#
                ),
                format!(
                    r#"{{"vin_id":"{VIN_ID}","seq":3,"event_ts":1,"ingest_ts":2,"code":"P0E00","system":"unknown","severity":"unknown"}}"#
                ),
            ]
        );
    }

    #[test]
    fn null_or_empty_codes_emit_nothing_like_explode() {
        for codes in ["null", "[]"] {
            let raw =
                format!(r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"type":"dtc","codes":{codes}}}"#);
            assert!(values(&raw).is_empty(), "{codes}");
        }
        let missing = format!(r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"type":"dtc"}}"#);
        assert!(values(&missing).is_empty());
    }

    #[test]
    fn null_code_element_is_kept_without_code_like_spark() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"type":"dtc","codes":[null,"P0562"]}}"#
        );
        assert_eq!(
            values(&raw),
            vec![
                format!(
                    r#"{{"vin_id":"{VIN_ID}","seq":1,"event_ts":1,"system":"unknown","severity":"unknown"}}"#
                ),
                format!(
                    r#"{{"vin_id":"{VIN_ID}","seq":1,"event_ts":1,"code":"P0562","system":"low_voltage","severity":"low"}}"#
                ),
            ]
        );
    }

    #[test]
    fn missing_seq_and_ingest_ts_are_omitted_not_dropped_like_spark() {
        let raw = format!(r#"{{"vin":"{VIN}","event_ts":1,"type":"dtc","codes":["B1342"]}}"#);
        assert_eq!(
            values(&raw),
            vec![format!(
                r#"{{"vin_id":"{VIN_ID}","event_ts":1,"code":"B1342","system":"body","severity":"low"}}"#
            )]
        );
    }

    #[test]
    fn repeated_code_in_one_event_emits_one_row_each() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"type":"dtc","codes":["C0035","C0035"]}}"#
        );
        assert_eq!(values(&raw).len(), 2);
    }

    #[test]
    fn never_writes_the_raw_vin() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"ingest_ts":2,"type":"dtc","codes":["P0AA6"]}}"#
        );
        assert!(values(&raw).iter().all(|v| !v.contains(VIN)));
    }

    #[test]
    fn drops_other_types_sentinel_and_garbage() {
        let lookup = DtcLookup::bundled();
        let battery = format!(
            r#"{{"vin":"{VIN}","seq":1,"event_ts":1,"ingest_ts":2,"type":"battery","soc_pct":50.0}}"#
        );
        let sentinel = r#"{"vin":"ZZZ00000000000000","seq":1,"event_ts":4000000000000,"ingest_ts":1,"type":"dtc","codes":["P0A80"]}"#;
        assert!(transform(battery.as_bytes(), &p(), &lookup).is_empty());
        assert!(transform(sentinel.as_bytes(), &p(), &lookup).is_empty());
        assert!(transform(b"{not json", &p(), &lookup).is_empty());
    }

    #[test]
    fn duplicates_and_late_events_pass_through_like_spark() {
        let lookup = DtcLookup::bundled();
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":9,"event_ts":1,"ingest_ts":99999999,"type":"dtc","codes":["P0D27"]}}"#
        );
        let first = transform(raw.as_bytes(), &p(), &lookup);
        assert_eq!(first.len(), 1);
        assert_eq!(first, transform(raw.as_bytes(), &p(), &lookup));
    }

    #[test]
    fn lookup_parses_like_scala_lookup_rows() {
        let l = DtcLookup::from_csv(
            "code,system,severity\n P1 , sys , low \n\n   \nP2,a,b\r\nP2,c,d\n",
        );
        assert_eq!(
            l.matches(Some("P1")),
            Some(&[("sys".into(), "low".into())][..])
        );
        assert_eq!(l.matches(Some("P2")).map(<[_]>::len), Some(2));
        assert_eq!(l.matches(Some("code")), None);
        assert_eq!(l.matches(None), None);
    }

    #[test]
    #[should_panic(expected = "expected 3 fields")]
    fn malformed_lookup_row_fails_fast() {
        DtcLookup::from_csv("code,system,severity\nP1,sys\n");
    }

    #[test]
    fn bundled_lookup_has_every_csv_row() {
        let l = DtcLookup::bundled();
        assert_eq!(l.by_code.values().map(Vec::len).sum::<usize>(), 16);
        assert_eq!(
            l.matches(Some("P0AA6")),
            Some(&[("hv_isolation".into(), "critical".into())][..])
        );
    }
}

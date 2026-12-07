//! Model of a `vehicle.telemetry.raw` value. Mirrors `RawEvent.Schema` in the Spark code base:
//! every type-specific field is optional, unknown fields are ignored.

use serde::Deserialize;

/// Synthetic end-of-stream marker; its far-future `event_ts` closes all windows. Jobs never emit it.
pub const SENTINEL_VIN: &str = "ZZZ00000000000000";

#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct RawEvent {
    pub vin: String,
    pub seq: Option<i64>, // nullable in Spark's schema too
    pub event_ts: i64,
    pub ingest_ts: Option<i64>,
    #[serde(rename = "type")]
    pub event_type: String,
    // battery
    pub soc_pct: Option<f64>,
    pub cell_temp_min_c: Option<f64>,
    pub cell_temp_max_c: Option<f64>,
    pub pack_voltage_v: Option<f64>,
    // charging (lat/lon are precise location: personal data)
    pub state: Option<String>,
    pub kwh: Option<f64>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    // dtc: ArrayType(StringType) in Spark, whose elements are nullable
    pub codes: Option<Vec<Option<String>>>,
    // ota
    pub campaign_id: Option<String>,
    pub status: Option<String>,
    pub sw_version: Option<String>,
}

impl RawEvent {
    /// Parse a raw value. `None` for anything Spark's permissive `from_json` + null filter would drop.
    pub fn parse(payload: &[u8]) -> Option<Self> {
        serde_json::from_slice(payload).ok()
    }

    pub fn is_sentinel(&self) -> bool {
        self.vin == SENTINEL_VIN
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ota_event_and_ignores_unknown_fields() {
        let e = RawEvent::parse(br#"{"vin":"ZZZ1A2B3C4D5E6F70","seq":3,"event_ts":10,"ingest_ts":11,"type":"ota","campaign_id":"CMP-1","status":"success","sw_version":"5.1.0","extra":1}"#).unwrap();
        assert_eq!(e.event_type, "ota");
        assert_eq!(e.status.as_deref(), Some("success"));
        assert!(!e.is_sentinel());
    }

    #[test]
    fn rejects_malformed_and_incomplete_values() {
        assert!(RawEvent::parse(b"not json").is_none());
        assert!(RawEvent::parse(br#"{"vin":"ZZZ1A2B3C4D5E6F70","type":"ota"}"#).is_none());
    }
}

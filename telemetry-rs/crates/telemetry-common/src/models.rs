//! JSON model of `vehicle.telemetry.raw`, mirroring the Spark schema in `RawEvents.scala`.
//!
//! Every field is optional, like a Spark StructType read with `from_json`. Records that are not valid
//! JSON objects, or lack vin/seq/event_ts, are dropped (Spark turns them into null rows and filters them).

use serde::Deserialize;

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
pub struct RawEvent {
    pub vin: Option<String>,
    pub seq: Option<i64>,
    pub event_ts: Option<i64>,
    pub ingest_ts: Option<i64>,
    #[serde(rename = "type")]
    pub event_type: Option<String>,
    // battery
    pub soc_pct: Option<f64>,
    pub cell_temp_min_c: Option<f64>,
    pub cell_temp_max_c: Option<f64>,
    pub pack_voltage_v: Option<f64>,
    // charging
    pub state: Option<String>,
    pub kwh: Option<f64>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    // dtc
    pub codes: Option<Vec<Option<String>>>,
    // ota
    pub campaign_id: Option<String>,
    pub status: Option<String>,
    pub sw_version: Option<String>,
}

/// A raw event with the fields every job relies on guaranteed present.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub vin: String,
    pub seq: i64,
    pub event_ts: i64,
    pub raw: RawEvent,
}

impl Event {
    pub fn parse(bytes: &[u8]) -> Option<Event> {
        let raw: RawEvent = serde_json::from_slice(bytes).ok()?;
        Some(Event {
            vin: raw.vin.clone()?,
            seq: raw.seq?,
            event_ts: raw.event_ts?,
            raw,
        })
    }

    pub fn is_type(&self, t: &str) -> bool {
        self.raw.event_type.as_deref() == Some(t)
    }
}

/// One record to write: Kafka key and serialised JSON value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputRecord {
    pub key: String,
    pub value: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_rejects() {
        let e =
            Event::parse(br#"{"vin":"V","seq":3,"event_ts":10,"type":"ota","sw_version":null}"#)
                .unwrap();
        assert_eq!((e.vin.as_str(), e.seq, e.event_ts), ("V", 3, 10));
        assert!(e.is_type("ota"));
        assert_eq!(e.raw.sw_version, None);
        assert!(Event::parse(b"not json").is_none());
        assert!(Event::parse(br#"{"seq":1,"event_ts":1}"#).is_none());
    }
}

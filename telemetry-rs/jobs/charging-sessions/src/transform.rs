//! Pure per-record logic of `ChargingSessionJob`: the projection before the stateful step and the output
//! record built when a session closes.
//!
//! ```scala
//! raw.withWatermark("event_time", "10 minutes")
//!    .filter(TelemetryJob.isType("charging"))           // type = charging, not the sentinel
//!    .dropDuplicates("vin", "seq", "event_time")
//!    .select(vin_id, seq, event_ts, event_time, state, coalesce(kwh, 0.0), geohash5(lat, lon))
//! ```
//!
//! Every parsed event (any type, including the sentinel) feeds the job-wide watermark; only charging events
//! reach the stateful step. Raw lat/lon are reduced to a geohash here and never leave this module.

use serde::Serialize;
use telemetry_common::model::RawEvent;
use telemetry_common::vin::VinPseudonymiser;

const GEOHASH_BASE32: &[u8] = b"0123456789bcdefghjkmnpqrstuvwxyz";

/// One parsed raw event as the stateful step sees it.
#[derive(Debug, Clone, PartialEq)]
pub struct Parsed {
    /// Feeds the watermark whatever the event type.
    pub event_ts: i64,
    /// `Some` only for non-sentinel charging events.
    pub charging: Option<ChargingEvent>,
}

/// Mirrors the Spark `ChargingEvent` case class (after the `select`).
#[derive(Debug, Clone, PartialEq)]
pub struct ChargingEvent {
    pub vin_id: String,
    /// Nullable in the raw schema; Spark fails the query if a null `seq` reaches `.as[ChargingEvent]`.
    pub seq: Option<i64>,
    pub event_ts: i64,
    pub state: Option<String>,
    /// `coalesce(kwh, 0.0)`.
    pub kwh: f64,
    pub geohash5: Option<String>,
}

/// Output value on `charging.sessions.v1`. Field order and null handling follow Spark's `to_json`
/// of the `ChargingSession` case class: declaration order, null fields omitted.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ChargingSession {
    pub vin_id: String,
    pub session_start_ts: i64,
    pub start_seq: i64,
    pub session_end_ts: i64,
    pub end_seq: i64,
    pub kwh_delivered: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub geohash5: Option<String>,
    pub event_count: i64,
    pub end_reason: &'static str,
}

/// A record ready to produce: Kafka key (`vin_id`) and JSON value.
#[derive(Debug, Clone, PartialEq)]
pub struct OutputRecord {
    pub key: String,
    pub value: Vec<u8>,
}

impl ChargingSession {
    pub fn to_record(&self) -> OutputRecord {
        OutputRecord {
            key: self.vin_id.clone(),
            value: serde_json::to_vec(self).expect("ChargingSession always serialises"),
        }
    }
}

/// Parse one raw Kafka value; `None` for values Spark's `from_json` + null filter drops.
pub fn parse(payload: &[u8], vin: &VinPseudonymiser) -> Option<Parsed> {
    let e = RawEvent::parse(payload)?;
    let charging = (e.event_type == "charging" && !e.is_sentinel()).then(|| ChargingEvent {
        vin_id: vin.pseudonymise(&e.vin),
        seq: e.seq,
        event_ts: e.event_ts,
        state: e.state,
        kwh: e.kwh.unwrap_or(0.0),
        geohash5: match (e.lat, e.lon) {
            (Some(lat), Some(lon)) => Some(geohash(lat, lon, 5)),
            _ => None,
        },
    });
    Some(Parsed {
        event_ts: e.event_ts,
        charging,
    })
}

/// Same algorithm as `Geohash.encode` in the Spark code base.
pub fn geohash(lat: f64, lon: f64, precision: usize) -> String {
    let (mut lat_lo, mut lat_hi) = (-90.0_f64, 90.0_f64);
    let (mut lon_lo, mut lon_hi) = (-180.0_f64, 180.0_f64);
    let mut out = String::with_capacity(precision);
    let (mut bit, mut ch, mut even) = (0, 0usize, true);
    while out.len() < precision {
        if even {
            let mid = (lon_lo + lon_hi) / 2.0;
            if lon >= mid {
                ch = (ch << 1) | 1;
                lon_lo = mid;
            } else {
                ch <<= 1;
                lon_hi = mid;
            }
        } else {
            let mid = (lat_lo + lat_hi) / 2.0;
            if lat >= mid {
                ch = (ch << 1) | 1;
                lat_lo = mid;
            } else {
                ch <<= 1;
                lat_hi = mid;
            }
        }
        even = !even;
        bit += 1;
        if bit == 5 {
            out.push(GEOHASH_BASE32[ch] as char);
            bit = 0;
            ch = 0;
        }
    }
    out
}

/// `BigDecimal(x).setScale(3, HALF_UP).toDouble`: Scala's `BigDecimal(Double)` starts from the shortest
/// decimal representation of `x`, so rounding is done on that decimal string, not on the binary value.
pub fn round_half_up_3(x: f64) -> f64 {
    if !x.is_finite() {
        return x;
    }
    let s = format!("{}", x.abs());
    let (int_part, frac) = s.split_once('.').unwrap_or((&s, ""));
    if frac.len() <= 3 {
        return x;
    }
    let digits = format!("{int_part}{}", &frac[..3]);
    let Ok(mut n) = digits.parse::<u128>() else {
        return x;
    };
    if frac.as_bytes()[3] >= b'5' {
        n += 1;
    }
    let rounded: f64 = format!("{}.{:03}", n / 1000, n % 1000)
        .parse()
        .expect("valid decimal");
    if x.is_sign_negative() {
        -rounded
    } else {
        rounded
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vin() -> VinPseudonymiser {
        VinPseudonymiser::new("test-key")
    }

    #[test]
    fn charging_event_is_pseudonymised_and_coarsened() {
        let p = parse(br#"{"vin":"ZZZ1A2B3C4D5E6F70","seq":3,"event_ts":10,"type":"charging","state":"start","kwh":1.5,"lat":48.1371,"lon":11.5754}"#, &vin()).unwrap();
        let c = p.charging.unwrap();
        assert_eq!(c.vin_id, vin().pseudonymise("ZZZ1A2B3C4D5E6F70"));
        assert_eq!(c.seq, Some(3));
        assert_eq!(c.state.as_deref(), Some("start"));
        assert_eq!(c.kwh, 1.5);
        assert_eq!(c.geohash5.as_deref(), Some("u281z"));
        assert_eq!(p.event_ts, 10);
    }

    #[test]
    fn null_kwh_becomes_zero_and_missing_coordinates_give_no_geohash() {
        let p = parse(br#"{"vin":"ZZZ1A2B3C4D5E6F70","seq":3,"event_ts":10,"type":"charging","state":"progress","lat":48.1}"#, &vin()).unwrap();
        let c = p.charging.unwrap();
        assert_eq!(c.kwh, 0.0);
        assert_eq!(c.geohash5, None);
    }

    #[test]
    fn other_types_and_sentinel_only_feed_the_watermark() {
        let p = parse(
            br#"{"vin":"ZZZ1A2B3C4D5E6F70","seq":1,"event_ts":77,"type":"battery","soc_pct":50.0}"#,
            &vin(),
        )
        .unwrap();
        assert_eq!(
            p,
            Parsed {
                event_ts: 77,
                charging: None
            }
        );
        let s = parse(br#"{"vin":"ZZZ00000000000000","seq":1,"event_ts":99,"type":"charging","state":"start"}"#, &vin()).unwrap();
        assert_eq!(
            s,
            Parsed {
                event_ts: 99,
                charging: None
            }
        );
    }

    #[test]
    fn malformed_values_are_dropped() {
        assert!(parse(b"not json", &vin()).is_none());
        assert!(parse(br#"{"vin":"ZZZ1A2B3C4D5E6F70","type":"charging"}"#, &vin()).is_none());
    }

    #[test]
    fn geohash_matches_reference_cells() {
        assert_eq!(geohash(57.64911, 10.40744, 5), "u4pru");
        assert_eq!(geohash(-25.382708, -49.265506, 5), "6gkzw");
        assert_eq!(geohash(0.0, 0.0, 5), "s0000");
        assert_eq!(geohash(-90.0, -180.0, 5), "00000");
    }

    #[test]
    fn kwh_is_rounded_half_up_on_the_decimal_value() {
        assert_eq!(round_half_up_3(12.3455), 12.346);
        assert_eq!(round_half_up_3(1.0005), 1.001); // binary value is below .0005, decimal rounding wins
        assert_eq!(round_half_up_3(2.675), 2.675);
        assert_eq!(round_half_up_3(0.9999), 1.0);
        assert_eq!(round_half_up_3(-1.2345), -1.235);
        assert_eq!(round_half_up_3(7.0), 7.0);
    }

    #[test]
    fn output_omits_null_geohash_and_keeps_field_order() {
        let s = ChargingSession {
            vin_id: "v".into(),
            session_start_ts: 1,
            start_seq: 2,
            session_end_ts: 3,
            end_seq: 4,
            kwh_delivered: 5.5,
            geohash5: None,
            event_count: 2,
            end_reason: "stop",
        };
        let r = s.to_record();
        assert_eq!(r.key, "v");
        assert_eq!(
            String::from_utf8(r.value).unwrap(),
            r#"{"vin_id":"v","session_start_ts":1,"start_seq":2,"session_end_ts":3,"end_seq":4,"kwh_delivered":5.5,"event_count":2,"end_reason":"stop"}"#
        );
    }
}

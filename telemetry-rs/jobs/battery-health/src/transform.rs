//! Pure per-event logic of `BatteryHealthAggregator`:
//!
//! ```scala
//! raw.withWatermark("event_time", "10 minutes")          // every parsed event, sentinel included
//!    .filter(type = "battery" && vin != sentinel)
//!    .groupBy(vin, window(event_time, "5 minutes"))
//!    .agg(round(avg((cell_temp_min_c + cell_temp_max_c) / 2), 3), min(cell_temp_min_c),
//!         max(cell_temp_max_c), round(max_by(soc_pct, seq) - min_by(soc_pct, seq), 1), count(lit(1)))
//! ```
//!
//! [`Acc`] is Spark's aggregation buffer for these five aggregates, with Spark's update and merge rules
//! (null handling, tie-breaking of `max_by`/`min_by`, summation order), so the same micro-batches give
//! bit-identical doubles. Duplicates are not removed: an exact duplicate is counted twice, as in Spark.

use serde::{Deserialize, Serialize};
use telemetry_common::model::RawEvent;
use telemetry_common::vin::VinPseudonymiser;

pub const WINDOW_MS: i64 = 5 * 60 * 1000;
pub const WATERMARK_DELAY_MS: i64 = 10 * 60 * 1000;

/// Grouping key: (vin_id, window_start). Grouping by the HMAC is grouping by the VIN, and keeps the raw VIN
/// out of the state changelog.
pub type WindowKey = (String, i64);

/// One parsed input event as the aggregation sees it.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// Feeds the watermark (applied before the type/sentinel filter, as in Spark).
    pub event_ts: i64,
    /// `Some` only for battery events of a real vehicle.
    pub battery: Option<(WindowKey, Reading)>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Reading {
    pub seq: Option<i64>,
    pub soc_pct: Option<f64>,
    pub cell_temp_min_c: Option<f64>,
    pub cell_temp_max_c: Option<f64>,
}

/// `None` for anything Spark's `from_json` + null filter drops (it then never reaches the watermark either).
pub fn parse(payload: &[u8], vin: &VinPseudonymiser) -> Option<Event> {
    let e = RawEvent::parse(payload)?;
    let battery = (e.event_type == "battery" && !e.is_sentinel()).then(|| {
        let key = (vin.pseudonymise(&e.vin), window_start(e.event_ts));
        let reading = Reading {
            seq: e.seq,
            soc_pct: e.soc_pct,
            cell_temp_min_c: e.cell_temp_min_c,
            cell_temp_max_c: e.cell_temp_max_c,
        };
        (key, reading)
    });
    Some(Event {
        event_ts: e.event_ts,
        battery,
    })
}

/// Start of the 5-minute tumbling window containing `event_ts` (epoch-aligned, end exclusive).
pub fn window_start(event_ts: i64) -> i64 {
    event_ts - event_ts.rem_euclid(WINDOW_MS)
}

/// Spark's aggregation buffer for one (vin, window). Doubles are serialised as their IEEE-754 bits so the
/// changelog round trip is exact (a parsed decimal can be one ulp off, which can flip a rounded average).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Acc {
    /// `avg`: sum starts at 0.0 and adds `coalesce(x, 0.0)`; count counts non-null inputs.
    #[serde(with = "f64_bits")]
    pub temp_sum: f64,
    pub temp_n: i64,
    #[serde(with = "opt_f64_bits")]
    pub temp_min: Option<f64>,
    #[serde(with = "opt_f64_bits")]
    pub temp_max: Option<f64>,
    /// `max_by(soc_pct, seq)`: value and extremum ordering.
    #[serde(with = "opt_f64_bits")]
    pub last_soc: Option<f64>,
    pub last_seq: Option<i64>,
    /// `min_by(soc_pct, seq)`.
    #[serde(with = "opt_f64_bits")]
    pub first_soc: Option<f64>,
    pub first_seq: Option<i64>,
    pub count: i64,
}

impl Acc {
    pub fn update(&mut self, r: &Reading) {
        let mid = match (r.cell_temp_min_c, r.cell_temp_max_c) {
            (Some(lo), Some(hi)) => Some((lo + hi) / 2.0),
            _ => None,
        };
        self.add_avg(mid.unwrap_or(0.0), i64::from(mid.is_some()));
        self.temp_min = least(self.temp_min, r.cell_temp_min_c);
        self.temp_max = greatest(self.temp_max, r.cell_temp_max_c);
        (self.last_soc, self.last_seq) = by(
            self.last_soc,
            self.last_seq,
            r.soc_pct,
            r.seq,
            |old, new| old > new,
        );
        (self.first_soc, self.first_seq) = by(
            self.first_soc,
            self.first_seq,
            r.soc_pct,
            r.seq,
            |old, new| old < new,
        );
        self.count += 1;
    }

    /// Spark's merge of two buffers; `self` is the left side (the restored state), `other` the right
    /// (this micro-batch's partial aggregate).
    pub fn merge(&mut self, other: &Acc) {
        self.add_avg(other.temp_sum, other.temp_n);
        self.temp_min = least(self.temp_min, other.temp_min);
        self.temp_max = greatest(self.temp_max, other.temp_max);
        (self.last_soc, self.last_seq) = by(
            self.last_soc,
            self.last_seq,
            other.last_soc,
            other.last_seq,
            |l, r| l > r,
        );
        (self.first_soc, self.first_seq) = by(
            self.first_soc,
            self.first_seq,
            other.first_soc,
            other.first_seq,
            |l, r| l < r,
        );
        self.count += other.count;
    }

    fn add_avg(&mut self, sum: f64, n: i64) {
        self.temp_sum += sum;
        self.temp_n += n;
    }
}

mod f64_bits {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(x: &f64, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u64(x.to_bits())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        u64::deserialize(d).map(f64::from_bits)
    }
}

mod opt_f64_bits {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(x: &Option<f64>, s: S) -> Result<S::Ok, S::Error> {
        match x {
            Some(v) => s.serialize_some(&v.to_bits()),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<f64>, D::Error> {
        Option::<u64>::deserialize(d).map(|o| o.map(f64::from_bits))
    }
}

fn least(a: Option<f64>, b: Option<f64>) -> Option<f64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if y < x { y } else { x }),
        (x, None) => x,
        (None, y) => y,
    }
}

fn greatest(a: Option<f64>, b: Option<f64>) -> Option<f64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if y > x { y } else { x }),
        (x, None) => x,
        (None, y) => y,
    }
}

/// Spark's `MaxMinBy` update/merge: keep the old value only if `keep_old(old_ord, new_ord)`; on a tie the
/// new value wins; a null ordering never wins; both orderings null gives a null value.
fn by(
    value: Option<f64>,
    ord: Option<i64>,
    new_value: Option<f64>,
    new_ord: Option<i64>,
    keep_old: fn(i64, i64) -> bool,
) -> (Option<f64>, Option<i64>) {
    match (ord, new_ord) {
        (None, None) => (None, None),
        (None, Some(n)) => (new_value, Some(n)),
        (Some(o), None) => (value, Some(o)),
        (Some(o), Some(n)) => {
            if keep_old(o, n) {
                (value, Some(o))
            } else {
                (new_value, Some(n))
            }
        }
    }
}

/// Output value on `battery.health.v1`: columns in Spark's `select` order, null fields omitted (`to_json`).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct BatteryHealth {
    pub vin_id: String,
    pub window_start: i64,
    pub window_end: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg_cell_temp_c: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_cell_temp_c: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_cell_temp_c: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub soc_delta_pct: Option<f64>,
    pub event_count: i64,
}

impl BatteryHealth {
    pub fn from_window(key: &WindowKey, acc: &Acc) -> Self {
        Self {
            vin_id: key.0.clone(),
            window_start: key.1,
            window_end: key.1 + WINDOW_MS,
            avg_cell_temp_c: (acc.temp_n > 0)
                .then(|| spark_round(acc.temp_sum / acc.temp_n as f64, 3)),
            min_cell_temp_c: acc.temp_min,
            max_cell_temp_c: acc.temp_max,
            soc_delta_pct: match (acc.last_soc, acc.first_soc) {
                (Some(last), Some(first)) => Some(spark_round(last - first, 1)),
                _ => None,
            },
            event_count: acc.count,
        }
    }
}

/// A record ready to produce: Kafka key (`vin_id`) and JSON value.
#[derive(Debug, Clone, PartialEq)]
pub struct OutputRecord {
    pub key: String,
    pub value: Vec<u8>,
}

impl From<BatteryHealth> for OutputRecord {
    fn from(out: BatteryHealth) -> Self {
        let value = serde_json::to_vec(&out).expect("BatteryHealth always serialises");
        Self {
            key: out.vin_id,
            value,
        }
    }
}

/// Spark's `round(x, scale)` on a double: `BigDecimal(Double.toString(x)).setScale(scale, HALF_UP).toDouble`,
/// i.e. half-up on the shortest decimal representation, not on the binary value.
pub fn spark_round(x: f64, scale: usize) -> f64 {
    if !x.is_finite() {
        return x;
    }
    let repr = format!("{}", x.abs());
    let (int, frac) = repr.split_once('.').unwrap_or((&repr, ""));
    let r = if frac.len() <= scale {
        x.abs()
    } else {
        let mut digits: u128 = format!("{int}{}", &frac[..scale])
            .parse()
            .expect("decimal digits");
        if frac.as_bytes()[scale] >= b'5' {
            digits += 1;
        }
        let s = format!("{digits:0>width$}", width = scale + 1);
        let (i, f) = s.split_at(s.len() - scale);
        format!("{i}.{f}").parse().expect("decimal")
    };
    // BigDecimal has no negative zero.
    if r == 0.0 {
        0.0
    } else if x < 0.0 {
        -r
    } else {
        r
    }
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

    fn reading(seq: i64, soc: f64, lo: f64, hi: f64) -> Reading {
        Reading {
            seq: Some(seq),
            soc_pct: Some(soc),
            cell_temp_min_c: Some(lo),
            cell_temp_max_c: Some(hi),
        }
    }

    #[test]
    fn parses_battery_events_into_their_window() {
        let raw = format!(
            r#"{{"vin":"{VIN}","seq":7,"event_ts":1768435499999,"ingest_ts":1,"type":"battery","soc_pct":50.5,"cell_temp_min_c":20.1,"cell_temp_max_c":22.3,"pack_voltage_v":380.0}}"#
        );
        let e = parse(raw.as_bytes(), &p()).unwrap();
        assert_eq!(e.event_ts, 1768435499999);
        let (key, r) = e.battery.unwrap();
        assert_eq!(key, (VIN_ID.to_string(), 1768435200000));
        assert_eq!(r, reading(7, 50.5, 20.1, 22.3));
    }

    #[test]
    fn window_boundaries_are_epoch_aligned_and_end_exclusive() {
        assert_eq!(window_start(1768435200000), 1768435200000);
        assert_eq!(window_start(1768435499999), 1768435200000);
        assert_eq!(window_start(1768435500000), 1768435500000);
    }

    #[test]
    fn other_types_and_sentinel_only_feed_the_watermark() {
        let ota =
            format!(r#"{{"vin":"{VIN}","seq":1,"event_ts":5,"type":"ota","status":"success"}}"#);
        let sentinel = r#"{"vin":"ZZZ00000000000000","seq":1,"event_ts":1771027200000,"type":"battery","soc_pct":1.0}"#;
        assert_eq!(
            parse(ota.as_bytes(), &p()),
            Some(Event {
                event_ts: 5,
                battery: None
            })
        );
        assert_eq!(
            parse(sentinel.as_bytes(), &p()),
            Some(Event {
                event_ts: 1771027200000,
                battery: None
            })
        );
        assert_eq!(parse(b"{not json", &p()), None);
        assert_eq!(
            parse(
                format!(r#"{{"vin":"{VIN}","type":"battery"}}"#).as_bytes(),
                &p()
            ),
            None
        );
    }

    #[test]
    fn aggregates_like_spark_and_counts_duplicates_twice() {
        let mut acc = Acc::default();
        acc.update(&reading(2, 51.0, 20.0, 22.0));
        acc.update(&reading(1, 50.0, 19.5, 23.0)); // out of order: still the first by seq
        acc.update(&reading(3, 52.3, 20.0, 22.0));
        acc.update(&reading(3, 52.3, 20.0, 22.0)); // exact duplicate
        let out = BatteryHealth::from_window(&(VIN_ID.into(), 0), &acc);
        assert_eq!(out.event_count, 4);
        assert_eq!(out.min_cell_temp_c, Some(19.5));
        assert_eq!(out.max_cell_temp_c, Some(23.0));
        assert_eq!(out.avg_cell_temp_c, Some(21.063)); // (21 + 21.25 + 21 + 21) / 4 = 21.0625, half up
        assert_eq!(out.soc_delta_pct, Some(2.3));
        assert_eq!(
            String::from_utf8(OutputRecord::from(out).value).unwrap(),
            format!(
                r#"{{"vin_id":"{VIN_ID}","window_start":0,"window_end":300000,"avg_cell_temp_c":21.063,"min_cell_temp_c":19.5,"max_cell_temp_c":23.0,"soc_delta_pct":2.3,"event_count":4}}"#
            )
        );
    }

    #[test]
    fn null_inputs_follow_spark_and_null_outputs_are_omitted() {
        let mut acc = Acc::default();
        acc.update(&Reading {
            seq: Some(1),
            soc_pct: None,
            cell_temp_min_c: None,
            cell_temp_max_c: Some(30.0),
        });
        acc.update(&Reading {
            seq: None,
            soc_pct: Some(40.0),
            cell_temp_min_c: None,
            cell_temp_max_c: None,
        });
        // avg has no non-null input; max_by/min_by pick seq 1 whose soc is null.
        let out = BatteryHealth::from_window(&(VIN_ID.into(), 0), &acc);
        assert_eq!(out.avg_cell_temp_c, None);
        assert_eq!(out.soc_delta_pct, None);
        assert_eq!(
            String::from_utf8(OutputRecord::from(out).value).unwrap(),
            format!(
                r#"{{"vin_id":"{VIN_ID}","window_start":0,"window_end":300000,"max_cell_temp_c":30.0,"event_count":2}}"#
            )
        );
    }

    #[test]
    fn merge_equals_spark_partial_then_state_merge() {
        let rs = [
            reading(1, 50.0, 20.1, 20.2),
            reading(2, 49.9, 20.3, 20.4),
            reading(3, 49.7, 20.5, 20.6),
        ];
        let mut state = Acc::default();
        state.update(&rs[0]);
        let mut partial = Acc::default();
        partial.update(&rs[1]);
        partial.update(&rs[2]);
        state.merge(&partial);
        assert_eq!(state.count, 3);
        assert_eq!(state.temp_sum, 20.15 + (20.35 + 20.55));
        assert_eq!((state.last_seq, state.last_soc), (Some(3), Some(49.7)));
        assert_eq!((state.first_seq, state.first_soc), (Some(1), Some(50.0)));
    }

    #[test]
    fn spark_round_is_half_up_on_the_decimal_representation() {
        assert_eq!(spark_round(21.0625, 3), 21.063);
        assert_eq!(spark_round(2.675, 2), 2.68); // binary value is below 2.675; Spark still rounds up
        assert_eq!(spark_round(-0.25, 1), -0.3);
        assert_eq!(spark_round(-0.04, 1), 0.0);
        assert!(spark_round(-0.04, 1).is_sign_positive());
        assert_eq!(spark_round(0.20000000000000284, 1), 0.2);
        assert_eq!(spark_round(9.9999, 3), 10.0);
        assert_eq!(spark_round(5.0, 1), 5.0);
    }

    #[test]
    fn buffer_round_trips_bit_exactly() {
        let mut acc = Acc::default();
        for (i, (lo, hi)) in [(25.3, 33.4), (24.9, 32.8), (25.1, 33.0)]
            .iter()
            .enumerate()
        {
            acc.update(&reading(i as i64, 70.1, *lo, *hi));
        }
        acc.temp_sum = f64::from_bits(acc.temp_sum.to_bits() + 1); // a value with no short decimal form
        let back: Acc = serde_json::from_slice(&serde_json::to_vec(&acc).unwrap()).unwrap();
        assert_eq!(back.temp_sum.to_bits(), acc.temp_sum.to_bits());
        assert_eq!(back, acc);
    }

    #[test]
    fn never_writes_the_raw_vin() {
        let mut acc = Acc::default();
        acc.update(&reading(1, 50.0, 20.0, 21.0));
        let key = (p().pseudonymise(VIN), 0);
        let out = OutputRecord::from(BatteryHealth::from_window(&key, &acc));
        assert!(!String::from_utf8(out.value).unwrap().contains(VIN));
        assert_eq!(out.key, VIN_ID);
    }
}

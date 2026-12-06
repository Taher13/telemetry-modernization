//! Spark's micro-batch execution of the windowed aggregation, driven by event time only.
//!
//! * Micro-batches: offsets are split exactly like Spark's `maxOffsetsPerTrigger` rate limit ([`plan`]), so a
//!   replay sees the same batch boundaries as Spark, however many Kafka transactions a batch spans and
//!   wherever the process was killed.
//! * Watermark: ONE for the job. Batch N filters late data with the watermark of batch N-1 and evicts with
//!   `max(W(N-1), max event_ts of batches < N - 10 min)`, as Spark 3.5 does; every parsed event counts,
//!   sentinel and other types included.
//! * Append mode: a window is emitted once, when the eviction watermark reaches its end; data for a window
//!   whose end is at or below the late-event watermark is dropped.
//! * Summation order: per batch a partial buffer per key (offset order), merged into the state buffer, as
//!   Spark's partial aggregation + state store merge, so averages are bit-identical before rounding.
//! * When there is no new input but the watermark would move, a no-data batch runs (Spark's no-data
//!   micro-batch), which is what closes the last windows after the sentinel.
//!
//! The whole state, including a half-processed micro-batch, is serialisable as changelog records
//! ([`AggState::changelog`] / [`AggState::apply`]) committed in the same transaction as outputs and offsets.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::transform::{Acc, BatteryHealth, Event, WindowKey, WATERMARK_DELAY_MS, WINDOW_MS};

/// Changelog key of the watermark / micro-batch record.
pub const META_KEY: &str = "meta";

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MicroBatch {
    /// Exclusive end offset per input partition.
    pub ends: BTreeMap<i32, i64>,
    pub late_watermark_ms: i64,
    pub eviction_watermark_ms: i64,
    pub max_event_ts: Option<i64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Meta {
    watermark_ms: i64,
    max_event_ts: Option<i64>,
    batch: Option<MicroBatch>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct WindowRecord {
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<Acc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    partial: Option<Acc>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct AggState {
    /// Spark's state store: open windows.
    windows: BTreeMap<WindowKey, Acc>,
    /// Eviction watermark of the last finished micro-batch (Spark starts at 0).
    watermark_ms: i64,
    /// Max event_ts over finished micro-batches.
    max_event_ts: Option<i64>,
    batch: Option<MicroBatch>,
    /// Partial aggregates of the running micro-batch.
    partials: BTreeMap<WindowKey, Acc>,
    /// Keys changed since the last [`AggState::changelog`] (not persisted).
    touched: BTreeSet<WindowKey>,
}

impl AggState {
    pub fn batch(&self) -> Option<&MicroBatch> {
        self.batch.as_ref()
    }

    pub fn watermark_ms(&self) -> i64 {
        self.watermark_ms
    }

    pub fn open_windows(&self) -> usize {
        self.windows.len()
    }

    fn next_eviction_watermark(&self) -> i64 {
        match self.max_event_ts {
            Some(ts) => self.watermark_ms.max(ts - WATERMARK_DELAY_MS),
            None => self.watermark_ms,
        }
    }

    /// Spark runs a no-data micro-batch when there is no new input but the watermark would advance.
    pub fn needs_no_data_batch(&self) -> bool {
        self.batch.is_none() && self.next_eviction_watermark() > self.watermark_ms
    }

    pub fn start_batch(&mut self, ends: BTreeMap<i32, i64>) {
        assert!(self.batch.is_none(), "micro-batch already running");
        self.batch = Some(MicroBatch {
            ends,
            late_watermark_ms: self.watermark_ms,
            eviction_watermark_ms: self.next_eviction_watermark(),
            max_event_ts: None,
        });
    }

    /// Add one input event to the running micro-batch.
    pub fn add(&mut self, event: &Event) {
        let batch = self.batch.as_mut().expect("no micro-batch running");
        batch.max_event_ts = Some(
            batch
                .max_event_ts
                .map_or(event.event_ts, |m| m.max(event.event_ts)),
        );
        if let Some((key, reading)) = &event.battery {
            if key.1 + WINDOW_MS <= batch.late_watermark_ms {
                return; // late: its window was already emitted
            }
            self.partials
                .entry(key.clone())
                .or_default()
                .update(reading);
            self.touched.insert(key.clone());
        }
    }

    /// Merge the micro-batch into the state, advance the watermark and emit every window it passed.
    pub fn finish_batch(&mut self) -> Vec<BatteryHealth> {
        let batch = self.batch.take().expect("no micro-batch running");
        for (key, partial) in std::mem::take(&mut self.partials) {
            self.windows.entry(key.clone()).or_default().merge(&partial);
            self.touched.insert(key);
        }
        let evict = batch.eviction_watermark_ms;
        let closed: Vec<WindowKey> = self
            .windows
            .keys()
            .filter(|k| k.1 + WINDOW_MS <= evict)
            .cloned()
            .collect();
        let out = closed
            .into_iter()
            .map(|k| {
                let acc = self.windows.remove(&k).expect("key listed above");
                let rec = BatteryHealth::from_window(&k, &acc);
                self.touched.insert(k);
                rec
            })
            .collect();
        self.watermark_ms = evict;
        self.max_event_ts = match (self.max_event_ts, batch.max_event_ts) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        out
    }

    /// Changelog records for everything changed since the last call: `(key, Some(json))`, or `(key, None)`
    /// as a tombstone. Always includes the meta record.
    pub fn changelog(&mut self) -> Vec<(String, Option<Vec<u8>>)> {
        let mut out = Vec::with_capacity(self.touched.len() + 1);
        for key in std::mem::take(&mut self.touched) {
            let rec = WindowRecord {
                state: self.windows.get(&key).cloned(),
                partial: self.partials.get(&key).cloned(),
            };
            let value = (rec != WindowRecord::default())
                .then(|| serde_json::to_vec(&rec).expect("window record serialises"));
            out.push((window_changelog_key(&key), value));
        }
        let meta = Meta {
            watermark_ms: self.watermark_ms,
            max_event_ts: self.max_event_ts,
            batch: self.batch.clone(),
        };
        out.push((
            META_KEY.to_string(),
            Some(serde_json::to_vec(&meta).expect("meta serialises")),
        ));
        out
    }

    /// Replay one changelog record (restore on start-up).
    pub fn apply(&mut self, key: &str, value: Option<&[u8]>) -> anyhow::Result<()> {
        if key == META_KEY {
            let meta: Meta = match value {
                Some(v) => serde_json::from_slice(v)?,
                None => Meta::default(),
            };
            self.watermark_ms = meta.watermark_ms;
            self.max_event_ts = meta.max_event_ts;
            self.batch = meta.batch;
            return Ok(());
        }
        let wk = parse_window_changelog_key(key)
            .ok_or_else(|| anyhow::anyhow!("bad changelog key {key:?}"))?;
        let rec: WindowRecord = match value {
            Some(v) => serde_json::from_slice(v)?,
            None => WindowRecord::default(),
        };
        match rec.state {
            Some(a) => self.windows.insert(wk.clone(), a),
            None => self.windows.remove(&wk),
        };
        match rec.partial {
            Some(a) => self.partials.insert(wk, a),
            None => self.partials.remove(&wk),
        };
        Ok(())
    }
}

fn window_changelog_key(key: &WindowKey) -> String {
    format!("w/{}/{}", key.0, key.1)
}

fn parse_window_changelog_key(key: &str) -> Option<WindowKey> {
    let rest = key.strip_prefix("w/")?;
    let (vin_id, start) = rest.rsplit_once('/')?;
    Some((vin_id.to_string(), start.parse().ok()?))
}

/// End offsets of the next micro-batch, exactly as Spark's Kafka source rate-limits `maxOffsetsPerTrigger`:
/// `limit` offsets shared out in proportion to each partition's remaining size (floored, at least 1).
/// `None` when no partition has new data.
pub fn plan(
    from: &BTreeMap<i32, i64>,
    until: &BTreeMap<i32, i64>,
    limit: i64,
) -> Option<BTreeMap<i32, i64>> {
    let sizes: BTreeMap<i32, i64> = until
        .iter()
        .filter_map(|(&p, &end)| {
            let size = end - from.get(&p).copied().unwrap_or(0);
            (size > 0).then_some((p, size))
        })
        .collect();
    if sizes.is_empty() {
        return None;
    }
    let total = sizes.values().sum::<i64>() as f64;
    Some(
        until
            .iter()
            .map(|(&p, &end)| {
                let begin = from.get(&p).copied().unwrap_or(0);
                let off = match sizes.get(&p) {
                    Some(&size) => {
                        let prorate = limit as f64 * (size as f64 / total);
                        let n = if prorate < 1.0 {
                            prorate.ceil()
                        } else {
                            prorate.floor()
                        } as i64;
                        end.min(begin.saturating_add(n))
                    }
                    None => begin,
                };
                (p, off)
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transform::Reading;

    const T0: i64 = 1_768_435_200_000;
    const MIN: i64 = 60_000;

    fn ev(vin: &str, seq: i64, ts: i64) -> Event {
        Event {
            event_ts: ts,
            battery: Some((
                (vin.to_string(), ts - ts.rem_euclid(WINDOW_MS)),
                Reading {
                    seq: Some(seq),
                    soc_pct: Some(50.0 - seq as f64 / 10.0),
                    cell_temp_min_c: Some(20.0),
                    cell_temp_max_c: Some(21.0),
                },
            )),
        }
    }

    fn other(ts: i64) -> Event {
        Event {
            event_ts: ts,
            battery: None,
        }
    }

    /// Run each inner slice as one micro-batch; returns emitted records per batch.
    fn run(st: &mut AggState, batches: &[Vec<Event>]) -> Vec<Vec<BatteryHealth>> {
        batches
            .iter()
            .map(|b| {
                st.start_batch(BTreeMap::new());
                b.iter().for_each(|e| st.add(e));
                st.finish_batch()
            })
            .collect()
    }

    #[test]
    fn window_is_emitted_once_when_the_watermark_passes_its_end() {
        let mut st = AggState::default();
        let out = run(
            &mut st,
            &[
                vec![ev("a", 1, T0), ev("a", 2, T0 + MIN)],
                vec![ev("a", 3, T0 + 14 * MIN)], // wm(next) = T0 + 4 min: window [T0, T0+5) still open
                vec![ev("a", 4, T0 + 16 * MIN)], // evicts with T0 + 4 min
                vec![],                          // evicts with T0 + 6 min
            ],
        );
        assert!(out[0].is_empty() && out[1].is_empty() && out[2].is_empty());
        assert_eq!(out[3].len(), 1);
        assert_eq!(out[3][0].window_start, T0);
        assert_eq!(out[3][0].event_count, 2);
        assert_eq!(st.watermark_ms(), T0 + 6 * MIN);
    }

    #[test]
    fn watermark_is_global_and_fed_by_every_event_type() {
        let mut st = AggState::default();
        run(
            &mut st,
            &[vec![ev("a", 1, T0)], vec![other(T0 + 60 * MIN)], vec![]],
        );
        // vehicle b's data for 30 minutes ago is late because of vehicle a / another event type
        let out = run(&mut st, &[vec![ev("b", 1, T0 + 30 * MIN)], vec![]]);
        assert!(out.iter().all(|o| o.is_empty()));
        assert_eq!(st.open_windows(), 0);
    }

    #[test]
    fn late_events_are_dropped_and_out_of_order_ones_kept() {
        let mut st = AggState::default();
        let out = run(
            &mut st,
            &[
                vec![ev("a", 1, T0 + 40 * MIN)],
                vec![ev("a", 2, T0 + 39 * MIN)],
                vec![
                    ev("a", 3, T0 + 38 * MIN), // 2 min behind: kept
                    ev("a", 4, T0 + 5 * MIN), // 35 min behind: window end <= late watermark (T0 + 30 min)
                ],
                vec![other(T0 + 60 * MIN)],
                vec![],
            ],
        );
        let all: Vec<_> = out.concat();
        assert_eq!(all.len(), 2);
        assert_eq!(all.iter().map(|r| r.event_count).sum::<i64>(), 3);
        assert!(all.iter().all(|r| r.window_start >= T0 + 35 * MIN));
    }

    #[test]
    fn late_filter_uses_previous_batch_watermark_and_eviction_the_current_one() {
        let mut st = AggState::default();
        // batch 0 sets max ts = T0 + 20 min; batch 1: late wm = 0, eviction wm = T0 + 10 min
        run(&mut st, &[vec![ev("a", 1, T0 + 20 * MIN)]]);
        let out = run(&mut st, &[vec![ev("b", 1, T0 + 6 * MIN)]]);
        assert_eq!(
            out[0].len(),
            1,
            "accepted (not late yet) and emitted in the same batch"
        );
        assert_eq!(out[0][0].window_start, T0 + 5 * MIN);
    }

    #[test]
    fn no_data_batch_closes_remaining_windows_after_the_sentinel() {
        let mut st = AggState::default();
        run(
            &mut st,
            &[vec![ev("a", 1, T0)], vec![other(T0 + 365 * 24 * 60 * MIN)]],
        );
        assert!(st.needs_no_data_batch());
        let out = run(&mut st, &[vec![]]);
        assert_eq!(out[0].len(), 1);
        assert!(!st.needs_no_data_batch());
    }

    #[test]
    fn plan_matches_spark_rate_limit() {
        let from = BTreeMap::from([(0, 0), (1, 100), (2, 50), (3, 7)]);
        let until = BTreeMap::from([(0, 12_000), (1, 12_600), (2, 12_550), (3, 7)]);
        // sizes 12000, 12500, 12500, 0 -> 1000 * size / 37000 floored
        assert_eq!(
            plan(&from, &until, 1000),
            Some(BTreeMap::from([(0, 324), (1, 437), (2, 387), (3, 7)]))
        );
        // tiny remainder is not starved: ceil when the share is below one
        let from = BTreeMap::from([(0, 0), (1, 9)]);
        let until = BTreeMap::from([(0, 100_000), (1, 10)]);
        assert_eq!(
            plan(&from, &until, 1000),
            Some(BTreeMap::from([(0, 999), (1, 10)]))
        );
        assert_eq!(plan(&until, &until, 1000), None);
    }

    #[test]
    fn changelog_restores_the_exact_state_mid_batch() {
        let mut st = AggState::default();
        run(&mut st, &[vec![ev("a", 1, T0), ev("b", 1, T0 + MIN)]]);
        st.start_batch(BTreeMap::from([(0, 10)]));
        st.add(&ev("a", 2, T0 + 2 * MIN));
        st.add(&other(T0 + 30 * MIN));

        let mut restored = AggState::default();
        let mut log = st.changelog();
        // a later transaction emits and tombstones the windows
        let mut cont = st.clone();
        cont.add(&ev("b", 2, T0 + 3 * MIN));
        let emitted = cont.finish_batch();
        let mut next = AggState::default();
        for (k, v) in log.iter().chain(cont.changelog().iter()) {
            next.apply(k, v.as_deref()).unwrap();
        }
        for (k, v) in log.drain(..) {
            restored.apply(&k, v.as_deref()).unwrap();
        }
        st.touched.clear();
        assert_eq!(restored, st);
        cont.touched.clear();
        assert_eq!(next, cont);
        assert!(emitted.is_empty());
    }

    #[test]
    fn splitting_a_micro_batch_over_transactions_does_not_change_the_output() {
        let events: Vec<Event> = (0..40).map(|i| ev("a", i, T0 + i * 20_000)).collect();
        let mut whole = AggState::default();
        let a = run(
            &mut whole,
            &[events.clone(), vec![other(T0 + 120 * MIN)], vec![]],
        );

        // same micro-batch, restored from the changelog after every 3 events (as after a crash)
        let mut st = AggState::default();
        st.start_batch(BTreeMap::new());
        let mut topic = Vec::new();
        for chunk in events.chunks(3) {
            chunk.iter().for_each(|e| st.add(e));
            topic.extend(st.changelog());
            let mut fresh = AggState::default();
            for (k, v) in &topic {
                fresh.apply(k, v.as_deref()).unwrap();
            }
            st = fresh;
        }
        let mut b = vec![st.finish_batch()];
        b.extend(run(&mut st, &[vec![other(T0 + 120 * MIN)], vec![]]));
        assert_eq!(a, b);
        assert!(a.concat().len() >= 3);
    }
}

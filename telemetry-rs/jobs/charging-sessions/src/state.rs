//! Event-time state of `ChargingSessionJob`, one Spark micro-batch at a time.
//!
//! Spark 3.5 semantics reproduced here (all event time, never wall-clock):
//!
//! * ONE watermark for the whole job: `max(event_ts seen in earlier batches, all types and VINs, including
//!   the sentinel) - 10 min`, never decreasing. It moves only between micro-batches: batch N runs with the
//!   watermark computed from batches `< N`.
//! * `dropDuplicates("vin", "seq", "event_time")`: rows with `event_ts <= ` the previous batch's watermark
//!   are dropped as late; otherwise the first occurrence of a key wins. Keys are evicted once
//!   `event_ts <= watermark` (they could only match late rows afterwards).
//! * `flatMapGroupsWithState(EventTimeTimeout)`: keys with data are processed first (events sorted by seq);
//!   a session that stays open gets the deadline `max(last_ts + 30 min, watermark + 1)`. Then every session
//!   that got no data in this batch and whose deadline is `< watermark` closes with `end_reason = timeout`.
//!
//! Every state change is also returned as a changelog record so the pipeline can persist it in the same
//! Kafka transaction as the outputs; [`Engine::apply_changelog`] rebuilds the state on restart.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::transform::{round_half_up_3, ChargingEvent, ChargingSession, Parsed};

pub const WATERMARK_DELAY_MS: i64 = 10 * 60 * 1000;
pub const SESSION_TIMEOUT_MS: i64 = 30 * 60 * 1000;

const META_KEY: &str = "meta";
const SESSION_PREFIX: &str = "session/";
const DEDUP_PREFIX: &str = "dedup/";

/// Spark's `OpenSession` plus the event-time deadline Spark keeps next to it in the state store.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpenSession {
    pub start_seq: i64,
    pub start_ts: i64,
    pub last_seq: i64,
    pub last_ts: i64,
    pub kwh: f64,
    pub geohash5: Option<String>,
    pub event_count: i64,
    pub timeout_ts: i64,
}

/// Spark's offset-log watermark metadata.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watermark {
    /// Watermark of the last executed batch (Spark starts at 0).
    pub batch_ms: i64,
    /// Max event time seen so far, over every parsed event.
    pub max_event_ts: Option<i64>,
}

impl Watermark {
    /// Watermark the next batch runs with.
    pub fn next_batch_ms(&self) -> i64 {
        match self.max_event_ts {
            Some(max) => self.batch_ms.max(max.saturating_sub(WATERMARK_DELAY_MS)),
            None => self.batch_ms,
        }
    }
}

/// `(vin_id, seq, event_ts)`: the de-duplication key (vin_id instead of the raw VIN, same equality).
type DedupKey = (String, Option<i64>, i64);

/// One record for the compacted state changelog topic; `value: None` is a tombstone.
#[derive(Debug, Clone, PartialEq)]
pub struct ChangelogRecord {
    pub key: String,
    pub value: Option<Vec<u8>>,
}

#[derive(Debug, Default)]
pub struct BatchResult {
    pub sessions: Vec<ChargingSession>,
    pub changelog: Vec<ChangelogRecord>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Engine {
    watermark: Watermark,
    sessions: HashMap<String, OpenSession>,
    seen: HashSet<DedupKey>,
}

impl Engine {
    pub fn watermark(&self) -> Watermark {
        self.watermark
    }

    pub fn open_sessions(&self) -> usize {
        self.sessions.len()
    }

    /// Spark runs a batch without new data when the watermark would advance (timeouts and evictions).
    pub fn needs_no_data_batch(&self) -> bool {
        self.watermark.next_batch_ms() > self.watermark.batch_ms
    }

    /// Process one micro-batch: `events` in Kafka order (by partition, then offset).
    ///
    /// Errors (like Spark's failed query) if a charging event without `seq` survives de-duplication:
    /// Spark cannot decode it into `ChargingEvent`.
    pub fn run_batch(&mut self, events: Vec<Parsed>) -> Result<BatchResult> {
        let watermark = self.watermark.next_batch_ms();
        let late_watermark = self.watermark.batch_ms;
        let mut max_event_ts = self.watermark.max_event_ts;
        let mut changelog = Vec::new();
        let mut groups: BTreeMap<String, Vec<ChargingEvent>> = BTreeMap::new();

        for p in events {
            max_event_ts = Some(max_event_ts.map_or(p.event_ts, |m| m.max(p.event_ts)));
            let Some(e) = p.charging else { continue };
            if e.event_ts <= late_watermark {
                continue;
            }
            let key = (e.vin_id.clone(), e.seq, e.event_ts);
            if self.seen.contains(&key) {
                continue;
            }
            changelog.push(ChangelogRecord {
                key: dedup_key(&key),
                value: Some(b"{}".to_vec()),
            });
            self.seen.insert(key);
            groups.entry(e.vin_id.clone()).or_default().push(e);
        }

        let mut out = Vec::new();
        let mut touched = BTreeSet::new();
        for (vin_id, mut evs) in groups {
            if evs.iter().any(|e| e.seq.is_none()) {
                bail!(
                    "charging event with null seq for vin_id {vin_id}: Spark fails the query \
                     (null in non-nullable ChargingEvent.seq)"
                );
            }
            evs.sort_by_key(|e| e.seq);
            let mut current = self.sessions.remove(&vin_id);
            for e in &evs {
                let seq = e.seq.expect("checked above");
                match e.state.as_deref() {
                    Some("start") => {
                        if let Some(s) = &current {
                            out.push(close(&vin_id, s, "superseded"));
                        }
                        current = Some(OpenSession {
                            start_seq: seq,
                            start_ts: e.event_ts,
                            last_seq: seq,
                            last_ts: e.event_ts,
                            kwh: e.kwh,
                            geohash5: e.geohash5.clone(),
                            event_count: 1,
                            timeout_ts: 0,
                        });
                    }
                    // progress without a start is ignored
                    Some("progress") => current = current.map(|s| advance(s, seq, e)),
                    Some("stop") => {
                        if let Some(s) = current.take() {
                            out.push(close(&vin_id, &advance(s, seq, e), "stop"));
                        }
                    }
                    _ => {}
                }
            }
            if let Some(mut s) = current {
                s.timeout_ts = (s.last_ts + SESSION_TIMEOUT_MS).max(watermark + 1);
                self.sessions.insert(vin_id.clone(), s);
            }
            touched.insert(vin_id);
        }

        let mut timed_out: Vec<String> = self
            .sessions
            .iter()
            .filter(|(k, s)| !touched.contains(*k) && s.timeout_ts < watermark)
            .map(|(k, _)| k.clone())
            .collect();
        timed_out.sort();
        for vin_id in timed_out {
            let s = self.sessions.remove(&vin_id).expect("present");
            out.push(close(&vin_id, &s, "timeout"));
            touched.insert(vin_id);
        }

        for vin_id in touched {
            changelog.push(ChangelogRecord {
                value: self
                    .sessions
                    .get(&vin_id)
                    .map(|s| serde_json::to_vec(s).expect("OpenSession always serialises")),
                key: format!("{SESSION_PREFIX}{vin_id}"),
            });
        }

        let mut evicted: Vec<DedupKey> = self
            .seen
            .iter()
            .filter(|k| k.2 <= watermark)
            .cloned()
            .collect();
        evicted.sort();
        for key in evicted {
            self.seen.remove(&key);
            changelog.push(ChangelogRecord {
                key: dedup_key(&key),
                value: None,
            });
        }

        self.watermark = Watermark {
            batch_ms: watermark,
            max_event_ts,
        };
        changelog.push(ChangelogRecord {
            key: META_KEY.to_string(),
            value: Some(serde_json::to_vec(&self.watermark).expect("Watermark always serialises")),
        });
        Ok(BatchResult {
            sessions: out,
            changelog,
        })
    }

    /// Replay one committed changelog record (in topic order) to rebuild the state after a restart.
    pub fn apply_changelog(&mut self, key: &str, value: Option<&[u8]>) -> Result<()> {
        if key == META_KEY {
            self.watermark = match value {
                Some(v) => serde_json::from_slice(v).context("decoding watermark")?,
                None => Watermark::default(),
            };
        } else if let Some(vin_id) = key.strip_prefix(SESSION_PREFIX) {
            match value {
                Some(v) => {
                    let s = serde_json::from_slice(v)
                        .with_context(|| format!("decoding session {vin_id}"))?;
                    self.sessions.insert(vin_id.to_string(), s);
                }
                None => {
                    self.sessions.remove(vin_id);
                }
            }
        } else if let Some(rest) = key.strip_prefix(DEDUP_PREFIX) {
            let k = parse_dedup_key(rest).with_context(|| format!("bad changelog key {key:?}"))?;
            if value.is_some() {
                self.seen.insert(k);
            } else {
                self.seen.remove(&k);
            }
        } else {
            bail!("unknown changelog key {key:?}");
        }
        Ok(())
    }
}

fn advance(s: OpenSession, seq: i64, e: &ChargingEvent) -> OpenSession {
    OpenSession {
        last_seq: s.last_seq.max(seq),
        last_ts: s.last_ts.max(e.event_ts),
        kwh: s.kwh.max(e.kwh),
        event_count: s.event_count + 1,
        ..s
    }
}

fn close(vin_id: &str, s: &OpenSession, reason: &'static str) -> ChargingSession {
    ChargingSession {
        vin_id: vin_id.to_string(),
        session_start_ts: s.start_ts,
        start_seq: s.start_seq,
        session_end_ts: s.last_ts,
        end_seq: s.last_seq,
        kwh_delivered: round_half_up_3(s.kwh),
        geohash5: s.geohash5.clone(),
        event_count: s.event_count,
        end_reason: reason,
    }
}

fn dedup_key((vin_id, seq, ts): &DedupKey) -> String {
    let seq = seq.map_or_else(|| "null".to_string(), |s| s.to_string());
    format!("{DEDUP_PREFIX}{vin_id}/{seq}/{ts}")
}

fn parse_dedup_key(rest: &str) -> Option<DedupKey> {
    let mut parts = rest.splitn(3, '/');
    let vin_id = parts.next()?.to_string();
    let seq = match parts.next()? {
        "null" => None,
        s => Some(s.parse().ok()?),
    };
    let ts = parts.next()?.parse().ok()?;
    Some((vin_id, seq, ts))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: i64 = 60_000;
    const T0: i64 = 1_700_000_000_000;

    fn ev(vin: &str, seq: i64, ts: i64, state: &str, kwh: f64) -> Parsed {
        Parsed {
            event_ts: ts,
            charging: Some(ChargingEvent {
                vin_id: vin.into(),
                seq: Some(seq),
                event_ts: ts,
                state: Some(state.into()),
                kwh,
                geohash5: Some("u281z".into()),
            }),
        }
    }

    fn other(ts: i64) -> Parsed {
        Parsed {
            event_ts: ts,
            charging: None,
        }
    }

    fn reasons(r: &BatchResult) -> Vec<(&str, i64, &str)> {
        r.sessions
            .iter()
            .map(|s| (s.vin_id.as_str(), s.start_seq, s.end_reason))
            .collect()
    }

    #[test]
    fn start_progress_stop_emits_one_session() {
        let mut e = Engine::default();
        let r = e
            .run_batch(vec![
                ev("a", 1, T0, "start", 1.0),
                ev("a", 2, T0 + MIN, "progress", 5.25),
                ev("a", 3, T0 + 2 * MIN, "stop", 4.0),
            ])
            .unwrap();
        assert_eq!(r.sessions.len(), 1);
        let s = &r.sessions[0];
        assert_eq!((s.session_start_ts, s.start_seq), (T0, 1));
        assert_eq!((s.session_end_ts, s.end_seq), (T0 + 2 * MIN, 3));
        assert_eq!(
            (s.kwh_delivered, s.event_count, s.end_reason),
            (5.25, 3, "stop")
        );
        assert_eq!(s.geohash5.as_deref(), Some("u281z"));
        assert_eq!(e.open_sessions(), 0);
    }

    #[test]
    fn out_of_order_events_in_a_batch_are_sorted_by_seq() {
        let mut e = Engine::default();
        let r = e
            .run_batch(vec![
                ev("a", 3, T0 + 2 * MIN, "stop", 3.0),
                ev("a", 1, T0, "start", 1.0),
                ev("a", 2, T0 + MIN, "progress", 2.0),
            ])
            .unwrap();
        assert_eq!(reasons(&r), vec![("a", 1, "stop")]);
        assert_eq!(r.sessions[0].event_count, 3);
    }

    #[test]
    fn out_of_order_across_batches_keeps_max_seq_and_ts() {
        let mut e = Engine::default();
        e.run_batch(vec![
            ev("a", 1, T0, "start", 1.0),
            ev("a", 3, T0 + 2 * MIN, "progress", 3.0),
        ])
        .unwrap();
        let r = e
            .run_batch(vec![ev("a", 2, T0 + MIN, "stop", 2.0)])
            .unwrap();
        let s = &r.sessions[0];
        assert_eq!(
            (s.end_seq, s.session_end_ts, s.kwh_delivered),
            (3, T0 + 2 * MIN, 3.0)
        );
    }

    #[test]
    fn duplicates_are_dropped_within_and_across_batches() {
        let mut e = Engine::default();
        e.run_batch(vec![
            ev("a", 1, T0, "start", 1.0),
            ev("a", 1, T0, "start", 1.0),
        ])
        .unwrap();
        let r = e
            .run_batch(vec![
                ev("a", 1, T0, "start", 1.0),
                ev("a", 2, T0 + MIN, "stop", 2.0),
            ])
            .unwrap();
        assert_eq!(reasons(&r), vec![("a", 1, "stop")]);
        assert_eq!(r.sessions[0].event_count, 2);
    }

    #[test]
    fn progress_without_start_and_unknown_states_are_ignored() {
        let mut e = Engine::default();
        let r = e
            .run_batch(vec![
                ev("a", 1, T0, "progress", 1.0),
                ev("a", 2, T0, "stop", 1.0),
                ev("a", 3, T0, "paused", 1.0),
            ])
            .unwrap();
        assert!(r.sessions.is_empty());
        assert_eq!(e.open_sessions(), 0);
    }

    #[test]
    fn second_start_supersedes_the_open_session() {
        let mut e = Engine::default();
        let r = e
            .run_batch(vec![
                ev("a", 1, T0, "start", 1.0),
                ev("a", 2, T0 + MIN, "progress", 2.0),
                ev("a", 3, T0 + 2 * MIN, "start", 0.5),
            ])
            .unwrap();
        assert_eq!(reasons(&r), vec![("a", 1, "superseded")]);
        assert_eq!((r.sessions[0].end_seq, r.sessions[0].event_count), (2, 2));
        assert_eq!(e.open_sessions(), 1);
    }

    #[test]
    fn global_watermark_times_out_idle_sessions_in_a_later_batch() {
        let mut e = Engine::default();
        e.run_batch(vec![ev("a", 1, T0, "start", 1.0)]).unwrap();
        // Another VIN's event moves max event time 41 minutes on: watermark becomes T0 + 31 min next batch.
        let r = e.run_batch(vec![other(T0 + 41 * MIN)]).unwrap();
        assert!(
            r.sessions.is_empty(),
            "watermark only moves between batches"
        );
        assert!(e.needs_no_data_batch());
        let r = e.run_batch(vec![]).unwrap();
        assert_eq!(reasons(&r), vec![("a", 1, "timeout")]);
        assert_eq!(r.sessions[0].session_end_ts, T0);
        assert!(!e.needs_no_data_batch());
    }

    #[test]
    fn deadline_is_strictly_before_the_watermark() {
        let mut e = Engine::default();
        e.run_batch(vec![ev("a", 1, T0, "start", 1.0)]).unwrap();
        e.run_batch(vec![other(T0 + 40 * MIN)]).unwrap(); // next watermark = T0 + 30 min = deadline
        assert!(e.run_batch(vec![]).unwrap().sessions.is_empty());
        e.run_batch(vec![other(T0 + 40 * MIN + 1)]).unwrap();
        assert_eq!(
            reasons(&e.run_batch(vec![]).unwrap()),
            vec![("a", 1, "timeout")]
        );
    }

    #[test]
    fn data_for_an_expired_key_is_processed_instead_of_timing_out() {
        let mut e = Engine::default();
        e.run_batch(vec![ev("a", 1, T0, "start", 1.0)]).unwrap();
        e.run_batch(vec![other(T0 + 50 * MIN)]).unwrap();
        // The deadline has passed, but the key has data in this batch: Spark calls the function with the
        // events, not with hasTimedOut.
        let r = e
            .run_batch(vec![ev("a", 2, T0 + 50 * MIN, "start", 0.0)])
            .unwrap();
        assert_eq!(reasons(&r), vec![("a", 1, "superseded")]);
    }

    #[test]
    fn deadline_is_at_least_watermark_plus_one() {
        let mut e = Engine::default();
        e.run_batch(vec![other(T0 + 100 * MIN)]).unwrap();
        // last_ts + 30 min is already behind the watermark (T0 + 90 min); this event is not late yet.
        e.run_batch(vec![ev("a", 1, T0 + 50 * MIN, "start", 1.0)])
            .unwrap();
        assert_eq!(e.sessions["a"].timeout_ts, T0 + 90 * MIN + 1);
        assert!(e.run_batch(vec![]).unwrap().sessions.is_empty());
        e.run_batch(vec![other(T0 + 100 * MIN + 2)]).unwrap();
        assert_eq!(
            reasons(&e.run_batch(vec![]).unwrap()),
            vec![("a", 1, "timeout")]
        );
    }

    #[test]
    fn late_events_use_the_previous_batch_watermark() {
        let mut e = Engine::default();
        e.run_batch(vec![other(T0 + 60 * MIN)]).unwrap(); // batch watermark 0
                                                          // Batch 2 runs with watermark T0 + 50 min, late filter still uses batch 1's watermark (0).
        let r = e.run_batch(vec![ev("a", 1, T0, "start", 1.0)]).unwrap();
        assert!(r.sessions.is_empty());
        assert_eq!(e.open_sessions(), 1);
        // Batch 3: late filter uses T0 + 50 min, so this stop is dropped and the session stays open.
        let r = e
            .run_batch(vec![ev("a", 2, T0 + 10 * MIN, "stop", 1.0)])
            .unwrap();
        assert!(r.sessions.is_empty());
        assert_eq!(e.open_sessions(), 1);
    }

    #[test]
    fn late_events_are_dropped() {
        let mut e = Engine::default();
        e.run_batch(vec![ev("a", 1, T0 + 60 * MIN, "start", 1.0)])
            .unwrap();
        e.run_batch(vec![other(T0 + 61 * MIN)]).unwrap();
        let r = e
            .run_batch(vec![
                ev("b", 1, T0, "start", 1.0),
                ev("b", 2, T0 + MIN, "stop", 2.0),
            ])
            .unwrap();
        assert!(r.sessions.is_empty());
        assert_eq!(e.open_sessions(), 1);
    }

    #[test]
    fn sentinel_closes_everything_without_being_emitted() {
        let mut e = Engine::default();
        e.run_batch(vec![
            ev("a", 1, T0, "start", 1.0),
            ev("b", 1, T0, "start", 2.0),
        ])
        .unwrap();
        // The sentinel reaches the engine as a non-charging event: watermark only.
        let r = e.run_batch(vec![other(i64::MAX / 2)]).unwrap();
        assert!(r.sessions.is_empty());
        let r = e.run_batch(vec![]).unwrap();
        assert_eq!(reasons(&r), vec![("a", 1, "timeout"), ("b", 1, "timeout")]);
        assert_eq!(e.open_sessions(), 0);
        assert!(e.seen.is_empty(), "de-duplication state is evicted too");
    }

    #[test]
    fn null_seq_fails_the_batch_like_spark() {
        let mut e = Engine::default();
        let mut p = ev("a", 1, T0, "start", 1.0);
        p.charging.as_mut().unwrap().seq = None;
        assert!(e.run_batch(vec![p]).is_err());
    }

    #[test]
    fn changelog_replay_restores_the_exact_state() {
        let mut e = Engine::default();
        let mut log = Vec::new();
        let batches = vec![
            vec![ev("a", 1, T0, "start", 1.0), ev("b", 1, T0, "start", 1.0)],
            vec![ev("a", 2, T0 + MIN, "stop", 2.0), other(T0 + 15 * MIN)],
            vec![ev("b", 2, T0 + 14 * MIN, "progress", 3.0)],
            vec![other(T0 + 60 * MIN)],
            vec![],
        ];
        for b in batches {
            log.extend(e.run_batch(b).unwrap().changelog);
            let mut restored = Engine::default();
            for r in &log {
                restored
                    .apply_changelog(&r.key, r.value.as_deref())
                    .unwrap();
            }
            assert_eq!(restored, e);
        }
    }

    #[test]
    fn dedup_keys_round_trip() {
        for k in [
            ("abc".to_string(), Some(5), 7),
            ("abc".to_string(), None, -1),
        ] {
            let s = dedup_key(&k);
            assert_eq!(
                parse_dedup_key(s.strip_prefix(DEDUP_PREFIX).unwrap()),
                Some(k)
            );
        }
    }
}

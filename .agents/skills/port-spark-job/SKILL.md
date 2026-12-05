---
name: port-spark-job
description: Port one Spark Structured Streaming job from telemetry-spark/ to a Rust job in telemetry-rs/jobs/, following the ota-status template, and prove it matches Spark with `make demo-check JOB=<job>`. Use when asked to port battery-health, charging-sessions or dtc-enrichment (or any later job).
---

# Porting a Spark job to Rust

The Rust port must produce **exactly** the output Spark produces on replay of the recorded topic:
same records, same keys, same partitions, same JSON fields and values. "Better" is not the goal;
identical is. Anything you would like to change is a behaviour change and goes to a human (see below).

One job per pull request. Never touch another job's Spark or Rust code in the same pull request.

## Procedure

1. **Read the Spark job end to end.** `telemetry-spark/src/main/scala/com/example/telemetry/jobs/<Job>.scala`
   plus what it uses in `common/` (`RawEvents`, `Sentinel`, `VinPseudonymiser`, `Geohash`, `StreamingJob`).
   Write down: filters, the output columns in `select` order, key column, watermark, window, dedup,
   state and timeouts, how the sentinel is suppressed, which fields can be null.
2. **Capture the Spark baseline** while you work: `make spark-baseline JOB=<job>` writes
   `reports/<job>/outputs/spark.jsonl`. Read a few records to see the exact JSON shape.
3. **Copy the template.** `cp -r telemetry-rs/jobs/ota-status telemetry-rs/jobs/<job>`, rename the
   crate in `Cargo.toml`, add it to `members` in `telemetry-rs/Cargo.toml`, set `JOB_NAME` and
   `OUTPUT_TOPIC`. Keep `main.rs` as is: config from env, `Shutdown::install()`, `pipeline::run`.
   Do not change `telemetry-common/src/pipeline.rs` transaction handling; if you think you must, stop
   and ask.
4. **Implement `Processor`** in `src/lib.rs`. `process` gets one parsed `Event` at a time in partition
   order and returns the output records. Output struct fields in the same order as the Spark `select`,
   `#[serde(skip_serializing_if = "Option::is_none")]` on anything nullable (`to_json` omits nulls),
   key = `vin_id` from `VinPseudonymiser`. Never write `vin`, `lat` or `lon`.
5. **State (stateful jobs only).** All state must be keyed by VIN and must follow the transaction:
   `on_commit` makes state durable, `on_abort` restores the state of the last commit (the batch is
   re-read). The pipeline only commits input offsets, so a restarted process must be able to rebuild or
   reload its state; write state changes to a compacted changelog topic inside the same transaction and
   reload it at startup. The crash test will catch you if restart loses or double-counts state.
6. **Unit tests** in `lib.rs` for every rule you mapped (filter, field order, nulls, sentinel, windows,
   late/duplicate handling, timeouts), and an `#[ignore]` integration test in `tests/integration.rs`
   modelled on ota-status's (real broker, read_committed check, re-run commits nothing twice).
7. **Privacy manifest.** Copy `telemetry-spark/privacy/<job>/privacy.yaml` to
   `telemetry-rs/jobs/<job>/privacy.yaml` and set `implementation: rust`. It must match the Spark one.
8. **Prove it.** `make lint rust-test rust-it`, then `make demo-check JOB=<job>`. Iterate on parity
   differences until there are zero. Read all three reports, not only the exit code.
9. **Check consumers.** Look up the job's topic in `docs/consumers.md`. Any consumer that does not read
   `read_committed` goes in the pull request under "Open questions for reviewers".
10. **Open the pull request** with the template below. Update the porting status table in README.md.

## Mapping Spark concepts to Rust

| Spark | What it really does | Rust port |
|---|---|---|
| `withWatermark("event_time", "10 minutes")` | One **global** watermark per query: max event time seen across *all* VINs and partitions in previous micro-batches minus 10 minutes. It only advances between micro-batches. | Track a single `max_event_ts` across every input partition (not per VIN, not per partition). Watermark = `max_event_ts - 10 min`. Advance it at the end of each transaction batch, not per event. The recorded data has nothing 8-12 minutes late, so batch boundaries do not change the result. |
| Late event (older than watermark) | Dropped silently by windowed aggregations, dedup and event-time timeouts. | Drop it. An event is late for a window if `window_end <= watermark` when the event arrives. Do not count it, do not log it per event. |
| `window(event_time, "5 minutes")`, append mode | A window is emitted once, when the watermark passes its end, and never updated. Window start = `event_ts - event_ts % 300000` (epoch aligned). | Keep open windows per (vin, window_start); emit and delete every window with `window_end <= watermark` after advancing the watermark. Emit nothing early, never re-emit. |
| Aggregates (`avg`, `min`, `max`, `count`, `max_by`) | `avg` is a double sum / count; `count(lit(1))` counts every row, duplicates included. | Same arithmetic in `f64`. Parity rounds floats to 6 decimals, so summation order is fine; formulas must be the same. Ties in `max_by`/`min_by` are broken by identical duplicates only. |
| `dropDuplicates("vin", "seq", "event_time")` after `withWatermark` | Keeps the first copy of each key; state for a key is evicted once the watermark passes its event time, after which a re-delivery would pass again (none in the recorded data). Late events are dropped before dedup. | `HashSet<(vin, seq)>` per job with eviction below the watermark; drop late events first. |
| `flatMapGroupsWithState` + `EventTimeTimeout` | Per-VIN state; each micro-batch calls the function once per VIN with that batch's events (sorted inside the function by `(event_ts, seq)`). A timeout fires when the global watermark passes `setTimeoutTimestamp`, in the batch after it is set. | Per-VIN state map. Buffer events per VIN per batch, sort by `(event_ts, seq)`, apply the same transitions. After the batch, advance the watermark and fire every timeout `< watermark`. Mirror `max(lastTs + 30 min, watermark + 1)`. |
| `to_json(struct(...))` | Omits null fields, keeps `select` order, doubles printed shortest round-trip. | `serde_json` struct with fields in the same order and `skip_serializing_if`. |
| Kafka key column | Key = first column (`vin_id`), default partitioner (murmur2). | `OutputRecord { key: vin_id, .. }`; the producer uses the same murmur2 partitioner (`partitioner=murmur2_random`, set in `telemetry-common`). |
| Sentinel `ZZZ00000000000000` | Moves the watermark far into the future so every window and session closes; its own output is filtered. | Let it advance the watermark; never emit output for it. Spark gotcha: a filter on the sentinel VIN placed *after* a `groupBy` is pushed by the optimizer below the aggregate and below `withWatermark`, so the watermark never sees the sentinel (see `Sentinel.isSentinelWindow`). If a Spark baseline leaves state rows behind in its last batch log line, check for this. |
| Kafka sink (at-least-once) | A failed micro-batch is replayed and can write duplicates. | Transactional producer: outputs + `send_offsets_to_transaction` + commit, abort and retry on error. This is a behaviour change only for consumers that read `read_uncommitted` (see docs/consumers.md). |

## Behaviour changes: never decide alone

If the port would differ from Spark in any observable way (exactly-once instead of at-least-once,
keeping late events Spark drops, de-duplicating where Spark does not, different null handling, a
different key or topic), do not silently pick one. Keep Spark's behaviour so parity passes, write the
proposed change under **Behaviour changes** in the pull request, and ask a human under
**Open questions for reviewers**. Exactly-once delivery is the one change every port makes; list it
anyway, with the affected consumers.

## Evidence required in the pull request

- `make demo-check JOB=<job>` passing, with its duration.
- `reports/<job>/PARITY_REPORT.md`, `reports/<job>/CRASH_TEST.md`, `reports/<job>/PRIVACY_DIFF.md`
  (CI uploads `reports/<job>/` as an artifact; link it).
- Zero parity differences. If you cannot get to zero, do not open the pull request as ready: open it
  as a draft and explain each remaining difference.

## Pull request template

```markdown
## Summary
Port of `<SparkObject>` to `telemetry-rs/jobs/<job>`. One paragraph on what the job does.

## How it maps from Spark
| Spark | Rust |
|---|---|
| ... | ... |

## Evidence
- `make demo-check JOB=<job>`: PASS in <N>s (CI run: <link>)
- Parity: <spark count> = <rust count> records, 0 differences
- Crash test: 5 kills, 0 duplicates, 0 missing
- Privacy diff: PASS, manifests identical

## Behaviour changes
- Exactly-once output to read_committed consumers (Spark: at-least-once).
- <anything else, or "None beyond the above">

## Open questions for reviewers
- <consumers not on read_committed, any proposed change from Spark's behaviour>
```

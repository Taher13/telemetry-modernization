---
name: port-spark-job
description: Port one Spark Structured Streaming job from telemetry-spark/ to a Rust job in telemetry-rs/jobs/, and prove it with make demo-check. Use for any "port <job> to Rust" task in this repo.
---

# Port a Spark job to Rust

The template is the finished port of `OtaStatusJob`: `telemetry-rs/jobs/ota-status/`. Copy its structure;
do not invent a new one.

## Rules

1. **One job per PR.** Never port two jobs, or refactor another job, in the same PR.
2. **Match Spark's output exactly**, including its quirks: which late events it drops, how it treats duplicates,
   null fields omitted from JSON (`to_json` drops nulls), field names and types, keys. Parity is
   record-for-record on the recorded replay. Do not "fix" Spark behaviour in the port.
3. **Any behaviour change must be called out** in the PR description under "Behaviour changes" and raised with
   a human before merge, even if it looks like a bug fix. The only accepted difference is the one this
   migration exists for: exactly-once output via Kafka transactions.
4. **No new personal data.** The Rust `privacy.yaml` must match the Scala one
   (`telemetry-spark/privacy/<job>/privacy.yaml`); VINs are only ever written as `vin_id` (HMAC from
   `telemetry_common::vin`), coordinates only as `geohash5`.
5. Do not edit the recorded data, the generator seed, the parity normalisation or the privacy rules to make a
   check pass. If a check looks wrong, stop and ask.

## Procedure

1. Read the Spark job and its header comment; list every input field, output field, filter, window, watermark,
   state and timeout. Read `docs/consumers.md` for the job's output topic.
2. `cp -r telemetry-rs/jobs/ota-status telemetry-rs/jobs/<job>`; rename the package, `JOB_NAME` and
   `DEFAULT_OUTPUT_TOPIC` (must equal the `Job.output_topic` in `tools/common.py`). The workspace picks up
   `jobs/*` automatically.
3. Rewrite `src/transform.rs` (pure logic, unit tested) to mirror the Spark job. Stateful jobs get a state
   module driven by event time, not wall-clock time.
4. Keep `src/pipeline.rs` transactional: read_committed consumer, no auto-commit, outputs +
   `send_offsets_to_transaction` + commit in one transaction, abort and rewind on error. For stateful jobs,
   state changes must be written in the same transaction (e.g. a compacted changelog topic) so a crash cannot
   double-emit a window.
5. Write `privacy.yaml` next to `Cargo.toml` (copy the Scala manifest, set `implementation: rust`).
6. Unit tests for every edge case below, plus an ignored integration test like `tests/integration.rs`.
7. Run `make rust-lint rust-test` then `make demo-check JOB=<job>`. Iterate on the Rust code until all three
   checks pass. Do not commit `reports/`; CI regenerates them.
8. **Proof recording.** After `make demo-check JOB=<job>` passes, record the five-step proof described in
   [`docs/recording.md`](../../../docs/recording.md), using this job's name and output topic, and attach the video to
   the PR. Record again after any later code change. If the recording fails, say so on the PR and say why.
   Never block the port on it, and never edit outputs or re-stage a step for the video.

## Spark to Rust mapping

| Spark | Rust in this repo |
|---|---|
| `readStream.format("kafka")`, `kafka.isolation.level=read_committed`, `startingOffsets=earliest` | `telemetry_common::kafka::consumer` (read_committed, auto-commit off, earliest) |
| Checkpoint offsets | consumer-group offsets committed by `send_offsets_to_transaction` |
| `from_json(value, schema)`; malformed rows become null and are filtered out | `RawEvent::parse`; parse error = drop the record |
| `filter(type = ...)`, sentinel filter | early `return None` in `transform` |
| `vinIdUdf` (HMAC-SHA256, 32 hex chars) | `VinPseudonymiser::pseudonymise` (byte-identical, shared test vector) |
| `to_json(struct(...))` omits null fields | `#[serde(skip_serializing_if = "Option::is_none")]` |
| `withWatermark("event_time", "10 minutes")` | ONE watermark for the whole job = max event_ts seen over all VINs and partitions minus 10 min. Spark advances it only between micro-batches; never per VIN. |
| `window(event_time, "5 minutes")` + append mode | per-(vin, window) accumulator, emitted once when watermark >= window end; events for already-closed windows dropped |
| `dropDuplicates(vin, seq, event_time)` with watermark | seen-set keyed on (vin, seq, event_ts), entries evicted when event_ts < watermark |
| `flatMapGroupsWithState` + `EventTimeTimeout` | per-key state map + event-time deadline checked whenever the watermark advances |
| broadcast join on a CSV in resources | `include_str!` the same CSV into a `HashMap`; missing key -> same fallback (`unknown`) |
| `explode(codes)` | `flat_map` over the array, one output per element, same order |
| `Trigger.AvailableNow` (parity runs) | `RUN_MODE=until-drained` |
| Kafka sink (at-least-once) | transactional producer, stable `transactional.id` (exactly-once) |

## Edge cases the recording contains (see `data/recorded/manifest.json`)

- out-of-order events (<= 2 minutes behind), exact duplicates (same vin + seq), late events (>= 30 minutes
  behind the max event time seen), a final far-future sentinel event (`ZZZ00000000000000`) that pushes the
  watermark past every window and must never appear in output, unknown DTC codes.
- No event is 2-30 minutes behind, because Spark's watermark moves only between micro-batches, so whether such
  an event is dropped depends on batch boundaries. Do not add such events.

## Required evidence

`make demo-check JOB=<job>` must pass; CI runs it for every PR touching `telemetry-rs/jobs/<job>` and posts
`reports/<job>/EVIDENCE.md` on the PR:

- `PARITY_REPORT.md`: 0 differences against Spark;
- `CRASH_TEST.md`: 5 kills with open transactions, 0 duplicates, 0 missing;
- `PRIVACY_DIFF.md`: no new personal field, no transformation change, no raw VIN or precise coordinate.
- Proof recording (step 8) attached to the PR, or a note on the PR explaining why it could not be made.

## PR description template

```markdown
## Port <SparkClass> to Rust (`telemetry-rs/jobs/<job>`)

Spark job: `telemetry-spark/src/main/scala/demo/telemetry/jobs/<SparkClass>.scala`
Output topic: `<topic>` (Rust writes `<topic>.shadow` until cutover)

### Evidence (make demo-check JOB=<job>)
| Check | Result |
|---|---|
| Parity | PASS, <n> records, 0 differences |
| Crash test | PASS, 5 kills, 0 duplicates, 0 missing |
| Privacy | PASS |

### How Spark semantics were reproduced
- watermark / windows / state / timeouts: ...

### Behaviour changes
None. (Otherwise: list each one, why, and the human who approved it.)

### Consumers affected (docs/consumers.md)
- ...
```

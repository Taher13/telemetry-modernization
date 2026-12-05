# telemetry-modernization

> **Fictional and synthetic.** This repository is a demo. The "car maker", its vehicles, teams, consumers,
> campaigns and diagnostic-code mappings are invented. Every VIN uses the made-up manufacturer code `ZZZ`,
> every coordinate is a random point, and the HMAC key in `.env.example` is a published demo value, not a
> secret. No real company, product or person is represented.

A vehicle telemetry pipeline half-way through a migration from **Scala / Spark Structured Streaming** to
**Rust**. One job (`ota-status`) has been ported; three are still Scala-only. The repo exists to make
"port one job, and prove the port correct" a repeatable, checkable process:

```bash
make demo-check JOB=ota-status     # parity + crash test + privacy diff -> reports/ota-status/EVIDENCE.md
```

## The migration story

Four Spark jobs read the raw topic `vehicle.telemetry.raw` (JSON values, Kafka key = VIN). They work, but:
Spark's Kafka sink is **at-least-once** (a failed micro-batch is re-sent, so consumers see duplicates), the
jobs need a JVM cluster for a few MB/s of telemetry, and every job re-implements VIN pseudonymisation. The
platform team is moving them, one at a time, to small Rust services that

- reproduce the Spark output record for record (proven by a replay against recorded traffic),
- add **exactly-once** output with Kafka transactions (proven by killing the process mid-transaction),
- read and write no more personal data than the Spark job did (proven by a privacy manifest diff),
- roll out in shadow mode beside Spark before cutting over (Helm chart in `deploy/helm/telemetry-job`).

## Porting status

| Job | Spark class | Output topic | What it does | Rust |
|---|---|---|---|---|
| `ota-status` | `OtaStatusJob` | `ota.status.v1` | stateless: OTA events -> status records | **ported** (`telemetry-rs/jobs/ota-status`) |
| `battery-health` | `BatteryHealthAggregator` | `battery.health.v1` | 5-min tumbling event-time windows per VIN, 10-min watermark, append mode | not ported |
| `charging-sessions` | `ChargingSessionJob` | `charging.sessions.v1` | `dropDuplicates` + `flatMapGroupsWithState` sessions, 30-min timeout, lat/lon -> geohash5 | not ported |
| `dtc-enrichment` | `DtcEnrichmentJob` | `dtc.events.v1` | explode DTC codes, broadcast-join a static lookup CSV | not ported |

`make parity JOB=battery-health` (or any unported job) fails with `Rust job not ported yet`.
Porting procedure: [`.agents/skills/port-spark-job/SKILL.md`](.agents/skills/port-spark-job/SKILL.md).

## Layout

| Path | Contents |
|---|---|
| `telemetry-spark/` | sbt project, Scala 2.12, Spark 3.5 (local mode); `privacy/<job>/privacy.yaml` |
| `telemetry-rs/` | Cargo workspace: `crates/telemetry-common` (config, Kafka, HMAC, model, shutdown), `jobs/<job>` (+ `privacy.yaml`) |
| `data/recorded/` | the recorded input topic (`vehicle.telemetry.raw.jsonl`) and `manifest.json` with edge-case counts |
| `tools/` | Python 3.11 harness: generator, loader, parity, crash test, privacy diff, demo-check |
| `deploy/helm/telemetry-job` | rollout chart: shadow topic, comparator sidecar, cutover and rollback flags |
| `docs/consumers.md` | downstream consumers and their `isolation.level` |
| `.devin/wiki.json` | DeepWiki steering |
| `.github/workflows/ci.yml` | build, test, evidence, privacy |

## Input events

Topic `vehicle.telemetry.raw`, key = VIN, value = JSON with `vin`, `seq` (per-VIN counter), `event_ts` (ms,
when it happened in the car), `ingest_ts` (ms, when it reached the backend), `type` and per-type fields:

| `type` | fields |
|---|---|
| `battery` | `soc_pct`, `cell_temp_min_c`, `cell_temp_max_c`, `pack_voltage_v` |
| `charging` | `state` (`start`/`progress`/`stop`), `kwh`, `lat`, `lon` |
| `dtc` | `codes` (array of DTC strings) |
| `ota` | `campaign_id`, `status`, `sw_version` |

The recording (`make data`, seed 20260115) has 200 VINs, 50,190 events over 6 simulated hours, with injected
out-of-order events, exact duplicates, late events and a final sentinel; counts are in
`data/recorded/manifest.json`.

## Running it

Prerequisites: Docker with Compose, Java 17, sbt, Rust via rustup (the toolchain is pinned in
`telemetry-rs/rust-toolchain.toml`), Python 3.11, cmake and a C compiler (for `rdkafka`'s bundled librdkafka),
Helm 3 (only for `make helm-lint`). `make` creates `.env` from `.env.example` and the Python venv on first use.

```bash
make help                          # all targets
make build test                    # sbt + cargo builds, Scala/Rust/Python unit tests
make demo-check JOB=ota-status     # the full proof for one job (starts its own broker)
```

| Target | What it does |
|---|---|
| `make up` / `make down` | start / stop (and wipe) a single-node Redpanda broker on `localhost:19092` |
| `make data` / `make data-check` | regenerate the recording / fail if it differs from the committed one |
| `make load` | produce the recording into `vehicle.telemetry.raw` |
| `make build`, `make test`, `make lint` | builds; unit tests; rustfmt + clippy + helm lint |
| `make rust-it` | Rust integration test against the broker |
| `make parity JOB=<job>` | fresh broker, load recording, Spark (`Trigger.AvailableNow`) then Rust (`until-drained`) on the same input, read both outputs with `read_committed`, normalise, diff -> `reports/<job>/PARITY_REPORT.md` |
| `make crash-test JOB=<job>` | Rust only: `kill -9` at 5 seeded points with a transaction open, restart, compare with a clean run -> `reports/<job>/CRASH_TEST.md` |
| `make privacy JOB=<job>` | diff Scala vs Rust `privacy.yaml`, scan parity outputs for raw VINs and coordinates with > 2 decimals -> `reports/<job>/PRIVACY_DIFF.md` |
| `make demo-check JOB=<job>` | all three -> `reports/<job>/EVIDENCE.md`; non-zero exit if any fails |
| `make helm-lint` | `helm lint` with default and shadow values |

Every check exits non-zero on failure. `make demo-check JOB=ota-status` takes about 3 minutes from a clean
clone with warm dependency caches (most of it compiling); the checks themselves take about 1.5 minutes.

## Semantics worth knowing

- **Event time.** Windows, watermarks and session timeouts use `event_ts`, never arrival time.
- **Spark's watermark is global**: max `event_ts` seen across all VINs and partitions minus 10 minutes, and it
  only advances between micro-batches.
- **Delivery.** Spark's Kafka sink is at-least-once. The Rust jobs consume with `read_committed`, produce in a
  Kafka transaction and commit the input offsets in the same transaction (`send_offsets_to_transaction`), so
  output and progress commit atomically; a restarted instance with the same `transactional.id` fences the old
  one. Consumers that use `read_uncommitted` still see aborted records: see `docs/consumers.md`.
- **Privacy.** VINs leave a job only as `vin_id = hex(HMAC-SHA256(VIN_HMAC_KEY, vin))[0:32]`, identical in
  Scala and Rust (shared test vector). Raw coordinates are never written; the charging job keeps a 5-character
  geohash.

## Known limitation: ambiguous late events

Spark advances its watermark once per micro-batch, from the max event time of the previous batch. An event
that arrives, say, 9 minutes behind the newest event is kept or dropped depending on where the micro-batch
boundary fell, which depends on `maxOffsetsPerTrigger`, partition assignment and timing. Parity against such
events cannot be made deterministic. The generator therefore injects only events that are unambiguous: at
most 2 minutes behind (always kept) or at least 30 minutes behind (always dropped by the windowed and
de-duplicating jobs), and asserts that nothing lands between 2 and 30 minutes, in particular nothing in the
8-12 minute zone around the 10-minute watermark. "At least 30 minutes behind" only means "always dropped" while a
micro-batch spans less than ~20 minutes of event time, so the Spark jobs default to `MAX_OFFSETS_PER_TRIGGER=1000`
(~7 simulated minutes per batch over 4 partitions): with 1000 all 136 late battery events are dropped, with 2000
two of them are counted, with 4000 forty-four are. Real traffic does have such events; a production cutover
relies on the shadow-mode comparator for them, not on the replay.

## CI

`.github/workflows/ci.yml` runs on every PR and on `main`:

1. `build`: sbt compile, cargo build, rustfmt, clippy, helm lint (sbt and Cargo caches).
2. `test`: Scala, Rust and Python unit tests, `make data-check`, Rust integration test against Redpanda.
3. `evidence (<job>)`: for each ported job whose `telemetry-rs/jobs/<job>/` (or Scala privacy manifest)
   the PR touches, `make demo-check JOB=<job>`, upload `reports/<job>/` as an artifact and post `EVIDENCE.md`
   as a PR comment.
4. `privacy`: re-runs the privacy diff on the evidence artifacts. Always reports a status, so it can be
   required.

To make the privacy check block merges, add a branch protection rule (or ruleset) on `main` with
**Require status checks to pass before merging** and select the check **`privacy`** (from workflow `CI`).
Requiring `evidence (ota-status)` as well is recommended once ports are in flight.

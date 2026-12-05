# telemetry-modernization

> **Fictional, synthetic demo.** Every company, team, vehicle and coordinate in this repository is made up.
> VINs use the reserved-looking WMI `ZZZ`, locations are random points, and the HMAC key in `.env.example`
> is a published demo value. Nothing here describes a real system.

A vehicle telemetry pipeline being migrated, one job at a time, from **Scala / Spark Structured Streaming**
to **Rust**. The repo exists to make "port a job and prove the port is correct" a repeatable, checkable
process: every port must pass `make demo-check JOB=<job>` before review.

## Migration status

| Job | What it does | Spark (`telemetry-spark/`) | Rust (`telemetry-rs/jobs/`) |
|---|---|---|---|
| `ota-status` | OTA update events, VIN pseudonymised -> `ota.status.v1` | yes | **ported** (template for the rest) |
| `battery-health` | 5-min event-time windows per VIN, watermark 10 min -> `battery.health.v1` | yes | not ported yet |
| `charging-sessions` | Dedup + per-VIN session state, 30-min timeout, geohash5 -> `charging.sessions.v1` | yes | not ported yet |
| `dtc-enrichment` | Explode DTC codes, join static CSV -> `dtc.events.v1` | yes | not ported yet |

`make parity JOB=battery-health` (or any unported job) fails with `Rust job not ported yet`.
How to port one: [`.agents/skills/port-spark-job/SKILL.md`](.agents/skills/port-spark-job/SKILL.md).

## Layout

```
telemetry-spark/        Scala 2.12 / Spark 3.5 jobs, one staged launcher (sbt stage), unit tests
  privacy/<job>/        privacy manifest per Spark job
telemetry-rs/           Rust workspace
  crates/telemetry-common/  config, Kafka consumer + transactional producer, VIN HMAC, models, shutdown,
                            transactional pipeline (consume -> produce -> send offsets -> commit)
  jobs/ota-status/      the ported job: processor, unit tests, broker integration test, privacy.yaml
data/recorded/          the recorded input topic (JSONL) + manifest, produced by tools/gen_data.py
tools/                  generator, loader, parity harness, crash test, privacy diff, demo-check
deploy/helm/telemetry-job/  rollout chart: shadow mode (values-shadow.yaml), cutover disabled
docs/consumers.md       downstream consumers and how they read (read_committed or not)
.devin/wiki.json        repo notes for Devin
```

## Prerequisites

Docker (Compose v2), Java 17, sbt, Rust (toolchain pinned in `telemetry-rs/rust-toolchain.toml`, needs
`cmake` for `rdkafka`), Python 3.11, Helm 3 (for `helm-lint` only). Copy `.env.example` to `.env` to override
`KAFKA_BOOTSTRAP` or `VIN_HMAC_KEY`; without `.env` the Makefile uses `.env.example`.

## Commands

`make help` lists everything. The ones that matter:

| Command | What it does |
|---|---|
| `make build` / `make test` | Build / unit-test Spark and Rust |
| `make rust-it` | Rust integration test against the local broker |
| `make lint`, `make helm-lint` | `cargo fmt` + `clippy -D warnings`; Helm lint (default + shadow values) |
| `make data` / `make data-check` | Regenerate the recorded topic / verify it matches the generator byte for byte |
| `make broker-up` / `make broker-down` | Single-node Redpanda on `localhost:9092` (transactions enabled) |
| `make parity JOB=<job>` | Fresh broker, load recorded topic, run Spark until drained, run Rust on the same input, read both outputs `read_committed`, canonicalise, diff -> `reports/<job>/PARITY_REPORT.md`. Non-zero exit on any difference. |
| `make spark-baseline JOB=<job>` | Spark side only (useful while porting) -> `reports/<job>/outputs/spark.jsonl` |
| `make crash-test JOB=<job>` | Rust only: `kill -9` at 5 seeded points mid-transaction, restart, check no duplicates / nothing missing vs a clean run -> `CRASH_TEST.md` |
| `make privacy JOB=<job>` | Diff Spark vs Rust `privacy.yaml`, scan both outputs for raw VINs and precise coordinates -> `PRIVACY_DIFF.md` |
| `make demo-check JOB=<job>` | parity + crash-test + privacy -> `reports/<job>/EVIDENCE.md` |

From a clean clone, `make demo-check JOB=ota-status` builds everything it needs.

## The recorded input

`tools/gen_data.py` (seed `20260105`) writes ~48k events for 200 VINs over 6 simulated hours, including
out-of-order events (< 2 min), exact duplicates (same `vin`, `seq`), clearly late events (>= 30 min behind
the max event time) and one sentinel event (`ZZZ00000000000000`, year 2100) that pushes the watermark past
every open window and session so replay output is complete. Counts are in `data/recorded/manifest.json`;
the parity report shows how each job treated each category.

**Known limitation:** the data deliberately has no events 8-12 minutes late. Spark's watermark only moves
between micro-batches, so whether such an event is dropped depends on where batch boundaries fall, which a
Rust port cannot reproduce exactly. Keeping that zone empty makes replay parity exact and deterministic.

## Delivery semantics

- **Spark's Kafka sink is at-least-once.** After a crash, a micro-batch can be rewritten and consumers see
  duplicates.
- **The Rust jobs are exactly-once on Kafka**: output records and input offsets are committed in one Kafka
  transaction; on any error the transaction is aborted and the consumer rewinds. Consumers only get this if
  they read with `isolation.level=read_committed` (see [`docs/consumers.md`](docs/consumers.md) for which
  ones don't). `make crash-test` proves it. This is an extra guarantee, not a parity requirement: parity is
  checked on a clean run.

## Privacy

Raw VINs never leave the jobs: `vin_id = hex(HMAC-SHA256(VIN_HMAC_KEY, vin))[0:32]`. Raw latitude/longitude
are never written (charging sessions publish a 5-character geohash). Each job declares what it reads, writes
and how it transforms VIN and location in `privacy.yaml`; `make privacy` fails a port that adds a personal
field, changes a transformation, or leaks a raw VIN or a coordinate with more than 2 decimals.

## Rollout (story, not deployed)

`deploy/helm/telemetry-job` runs a ported job in **shadow mode** (`values-shadow.yaml`): it consumes the same
input under its own consumer group, writes `<topic>.shadow`, and a comparator sidecar diffs it against the
Spark topic. `cutover.enabled` is `false` by default; cutover means pointing the Rust job at the real topic
and stopping the Spark job, after consumers in `docs/consumers.md` have signed off.

## CI

GitHub Actions (`.github/workflows/ci.yml`): **build** (sbt stage, cargo release build) -> **test**
(Spark and Rust unit tests, clippy/fmt, Rust broker integration test, data-check, Helm lint) ->
**evidence** (`make demo-check` for each ported job the PR touches, or all of them when shared code
changes; reports uploaded as artifacts). A privacy failure fails the evidence job; `ci-gate` is the single
check to mark as required on `main`.

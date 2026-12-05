# Downstream consumers (fictional)

Every team and system below is invented for the demo. Before a Rust port is cut over, each consumer of the
job's output topic must be checked against the "Notes for cutover" column.

| Consumer | Team | Topic(s) | Client | `isolation.level` | Notes for cutover |
|---|---|---|---|---|---|
| Fleet OTA dashboard | Software Delivery | `ota.status.v1` | Node.js (kafkajs), group `ota-dashboard` | **read_uncommitted** (client default) | **At risk.** Sees records from transactions that were later aborted (the crash test produced dozens of these). Must switch to `read_committed` before cutover, otherwise a Rust restart shows phantom status changes. |
| Warranty claims loader | After-Sales Analytics | `dtc.events.v1` | Java consumer, group `warranty-loader` | read_committed | Already de-duplicates on (vin_id, seq, code); safe. |
| Battery degradation model | Energy Systems | `battery.health.v1` | Spark batch job reading the topic hourly | read_committed | Assumes one record per (vin_id, window_start); relies on Spark's append mode. |
| Charging invoicing bridge | Charging Services | `charging.sessions.v1` | Python (confluent-kafka), group `charging-invoices` | **read_uncommitted** | Idempotent on (vin_id, session_start_ts) today because Spark's sink is at-least-once; still should move to read_committed. |
| Data lake sink | Platform | all `*.v1` topics | Kafka Connect S3 sink | read_committed | Must exclude `*.shadow` topics during shadow mode. |

## Why `isolation.level` matters

The Spark jobs write with a plain (non-transactional) producer, so every record on the topic is "committed" and
`read_uncommitted` consumers see the same data as `read_committed` ones. The Rust ports write in Kafka
transactions. Records from an aborted transaction stay in the log and are skipped only by `read_committed`
consumers; a `read_uncommitted` consumer sees them, i.e. duplicates and records that "never happened".
Cutover of a job is therefore blocked until all consumers of its output topic use `read_committed`.

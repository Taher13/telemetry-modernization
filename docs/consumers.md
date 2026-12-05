# Downstream consumers

All teams below are fictional. "read_committed" means the consumer sets `isolation.level=read_committed`.
With the Rust ports, output is written in Kafka transactions; a consumer that reads `read_uncommitted`
(the Kafka client default) also sees records from aborted transactions, i.e. duplicates after a crash.

| Topic | Consumer (team) | Purpose | Client | read_committed | Notes |
|---|---|---|---|---|---|
| `ota.status.v1` | OTA campaign dashboard (Fleet Software) | Live campaign progress per software version | Kafka Streams 3.7 | **yes** | Already safe for the Rust port. |
| `ota.status.v1` | Release audit export (Quality Engineering) | Nightly export of failed installs to the data lake | Kafka Connect S3 sink | **no** | Connector uses the default `read_uncommitted`. Must be switched before the OTA cutover, or it can export records from aborted transactions. |
| `battery.health.v1` | Warranty analytics (Warranty & Reliability) | Cell temperature trends per vehicle | Spark batch, hourly | yes | Reads with `kafka.isolation.level=read_committed`. |
| `battery.health.v1` | Battery service alerts (Service Operations) | Pages a service advisor when max cell temp exceeds a threshold | Go service (`franz-go`) | **no** | Default isolation level. Also de-duplicates nothing, so it double-alerts on Spark's at-least-once replays today. |
| `charging.sessions.v1` | Charging map (Energy Services) | Heat map of charging locations by geohash5 | Flink 1.18 | yes | Flink Kafka source with `isolation.level=read_committed`. |
| `dtc.events.v1` | Service & recall analysis (Aftersales) | Fault code trends, recall candidate detection | Python (`confluent-kafka`) | yes | |
| `dtc.events.v1` | Warranty analytics (Warranty & Reliability) | Joins fault codes to warranty claims | Spark batch, daily | yes | |

## What a port must check

- Output topic, key (pseudonymised `vin_id`), partitioning and value schema must not change.
- If any consumer of the job's topic reads `read_uncommitted`, say so in the pull request under
  "Behaviour changes" / "Open questions for reviewers": aborted Rust transactions are visible to it,
  which is a change from what that consumer sees today (Spark writes non-transactionally).

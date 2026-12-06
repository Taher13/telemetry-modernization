//! `charging-sessions`: Rust port of the Spark `ChargingSessionJob`.
//!
//! * [`transform`] maps one raw event to a charging event (VIN pseudonymised, location coarsened to a
//!   geohash) and defines the output record.
//! * [`state`] is the pure, event-time driven equivalent of Spark's micro-batch:
//!   watermark, `dropDuplicates`, `flatMapGroupsWithState` with `EventTimeTimeout`.
//! * [`pipeline`] is the exactly-once consume -> process -> produce loop; session and de-duplication state
//!   changes are written to a compacted changelog topic in the same Kafka transaction as the outputs.

pub mod pipeline;
pub mod state;
pub mod transform;

pub const JOB_NAME: &str = "charging-sessions";
pub const DEFAULT_OUTPUT_TOPIC: &str = "charging.sessions.v1";

//! `battery-health`: Rust port of the Spark `BatteryHealthAggregator`.
//!
//! * [`transform`] is the pure per-event logic: parse, filter, window assignment, Spark's aggregation buffers
//!   and the output record.
//! * [`state`] reproduces Spark's micro-batch execution: one global event-time watermark, append-mode
//!   windows, and the same micro-batch boundaries as Spark's `maxOffsetsPerTrigger` rate limit.
//! * [`pipeline`] is the exactly-once consume -> aggregate -> produce loop; state changes go to a changelog
//!   topic in the same transaction as the output and the input offsets.

pub mod pipeline;
pub mod state;
pub mod transform;

pub const JOB_NAME: &str = "battery-health";
pub const DEFAULT_OUTPUT_TOPIC: &str = "battery.health.v1";

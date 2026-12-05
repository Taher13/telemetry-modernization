//! `ota-status`: Rust port of the Spark `OtaStatusJob`.
//!
//! This crate is the template for every later port:
//! * [`transform`] is the pure, unit-tested mapping from one raw event to its output record(s).
//!   It must reproduce the Spark job's output exactly on replay (checked by `make parity`).
//! * [`pipeline`] is the exactly-once consume -> transform -> produce loop. Later ports copy it and
//!   only swap the transform (stateful jobs also add state handling, see the porting skill).

pub mod pipeline;
pub mod transform;

pub const JOB_NAME: &str = "ota-status";
pub const DEFAULT_OUTPUT_TOPIC: &str = "ota.status.v1";

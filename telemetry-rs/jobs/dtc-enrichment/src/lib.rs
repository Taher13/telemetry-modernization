//! `dtc-enrichment`: Rust port of the Spark `DtcEnrichmentJob`.
//!
//! * [`transform`] is the pure, unit-tested mapping from one raw event to its output records (one per DTC
//!   code). It must reproduce the Spark job's output exactly on replay (checked by `make parity`).
//! * [`pipeline`] is the exactly-once consume -> transform -> produce loop, copied from `ota-status`.

pub mod pipeline;
pub mod transform;

pub const JOB_NAME: &str = "dtc-enrichment";
pub const DEFAULT_OUTPUT_TOPIC: &str = "dtc.events.v1";

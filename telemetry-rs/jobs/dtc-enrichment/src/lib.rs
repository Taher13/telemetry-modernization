//! `dtc-enrichment`: Rust port of the Spark `DtcEnrichmentJob`.
//!
//! * [`transform`] is the pure, unit-tested mapping from one raw event to zero or more enriched
//!   DTC output records (one per code in `codes`), matching Spark's `explode` + broadcast left join
//!   against `dtc_lookup.csv`.
//! * [`pipeline`] is the exactly-once consume -> transform -> produce loop using Kafka transactions.

pub mod pipeline;
pub mod transform;

pub const JOB_NAME: &str = "dtc-enrichment";
pub const DEFAULT_OUTPUT_TOPIC: &str = "dtc.events.v1";

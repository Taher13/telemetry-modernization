//! Shared building blocks for the Rust telemetry jobs.
//!
//! Every job is a consume -> transform -> produce loop with exactly-once delivery through Kafka
//! transactions. This crate holds the parts that must behave identically in every job:
//!
//! * [`config`]: environment-driven configuration (same variable names as the Spark jobs),
//! * [`kafka`]: a `read_committed` consumer with manual offsets and a transactional producer,
//! * [`vin`]: VIN pseudonymisation, byte-identical to the Scala `VinPseudonymiser`,
//! * [`model`]: the raw event model for `vehicle.telemetry.raw`,
//! * [`shutdown`]: graceful shutdown on SIGINT/SIGTERM.

pub mod config;
pub mod kafka;
pub mod model;
pub mod shutdown;
pub mod vin;

/// Initialise `tracing` logging to stderr. `RUST_LOG` overrides the default `info` level.
pub fn init_logging() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,rdkafka=warn"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_writer(std::io::stderr)
        .try_init();
}

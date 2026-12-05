//! Shared crate for the Rust telemetry jobs.
//!
//! A job is a [`pipeline::Processor`] (pure, unit-testable transform) plus a few lines of `main`
//! that hand it to [`pipeline::run`], which owns the exactly-once Kafka loop.

pub mod config;
pub mod kafka;
pub mod models;
pub mod pipeline;
pub mod sentinel;
pub mod shutdown;
pub mod vin;

pub fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,rdkafka=warn"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .with_writer(std::io::stderr)
        .init();
}

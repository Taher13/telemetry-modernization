//! Environment-driven job configuration. Variable names match the Spark jobs and the Helm chart.

use std::time::Duration;

use anyhow::{Context, Result};

#[derive(Clone, Debug)]
pub struct JobConfig {
    /// Job slug, e.g. `ota-status`. Used as the default consumer group and transactional id prefix.
    pub job_name: String,
    pub bootstrap: String,
    pub input_topic: String,
    pub output_topic: String,
    pub group_id: String,
    /// Must be stable across restarts of the same instance: on restart, `init_transactions`
    /// fences the previous incarnation and aborts its open transaction.
    pub transactional_id: String,
    pub vin_hmac_key: String,
    /// Upper bound of input messages per transaction.
    pub batch_max_messages: usize,
    /// How long to wait for more input before committing a partial batch.
    pub batch_max_wait: Duration,
    pub session_timeout_ms: u32,
    pub transaction_timeout: Duration,
    /// Replay mode (the Rust counterpart of Spark's `Trigger.AvailableNow`): note the input end offsets at
    /// start-up, exit cleanly once everything up to them is committed.
    pub until_drained: bool,
    /// Fault-injection hook for the crash test only: sleep with the transaction open (outputs produced,
    /// offsets added) before committing. Always 0 in production.
    pub fault_pause_before_commit: Duration,
}

fn env_or(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_parse<T: std::str::FromStr>(name: &str, default: T) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match std::env::var(name) {
        Ok(v) if !v.is_empty() => v
            .parse::<T>()
            .with_context(|| format!("invalid value for {name}: {v:?}")),
        _ => Ok(default),
    }
}

impl JobConfig {
    pub fn from_env(job_name: &str, default_output_topic: &str) -> Result<Self> {
        let vin_hmac_key = std::env::var("VIN_HMAC_KEY")
            .ok()
            .filter(|v| !v.is_empty())
            .context("VIN_HMAC_KEY must be set (see .env.example)")?;
        let group_id = env_or("GROUP_ID", job_name);
        Ok(Self {
            job_name: job_name.to_string(),
            bootstrap: env_or("KAFKA_BOOTSTRAP", "127.0.0.1:19092"),
            input_topic: env_or("INPUT_TOPIC", "vehicle.telemetry.raw"),
            output_topic: env_or("OUTPUT_TOPIC", default_output_topic),
            transactional_id: env_or("TRANSACTIONAL_ID", &format!("{group_id}-0")),
            group_id,
            vin_hmac_key,
            batch_max_messages: env_parse("BATCH_MAX_MESSAGES", 1000)?,
            batch_max_wait: Duration::from_millis(env_parse("BATCH_MAX_WAIT_MS", 500)?),
            session_timeout_ms: env_parse("SESSION_TIMEOUT_MS", 6000)?,
            transaction_timeout: Duration::from_millis(env_parse(
                "TRANSACTION_TIMEOUT_MS",
                60_000,
            )?),
            until_drained: env_or("RUN_MODE", "service") == "until-drained",
            fault_pause_before_commit: Duration::from_millis(env_parse(
                "FAULT_PAUSE_BEFORE_COMMIT_MS",
                0,
            )?),
        })
    }
}

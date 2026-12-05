//! Runtime configuration from the environment (same variable names as the Spark jobs where they overlap).

use std::time::Duration;

use anyhow::{bail, Context, Result};

pub const RAW_TOPIC: &str = "vehicle.telemetry.raw";

#[derive(Clone, Debug)]
pub struct JobConfig {
    pub job_name: String,
    pub bootstrap_servers: String,
    pub input_topic: String,
    pub output_topic: String,
    /// Consumer group; offsets are committed through the producer transaction, never by the consumer.
    pub group_id: String,
    /// Stable per replica. Used for static group membership and for the transactional.id, so a
    /// restarted replica fences its previous incarnation and aborts its open transaction.
    pub instance_id: String,
    pub transactional_id: String,
    /// Max input records per transaction.
    pub batch_max_records: usize,
    /// Max time spent filling one batch.
    pub batch_max_wait: Duration,
    /// Replay mode: stop once every input partition reaches the end offset seen at startup
    /// (the equivalent of Spark's Trigger.AvailableNow).
    pub exit_when_drained: bool,
    /// Test-only: sleep with the transaction open after producing (crash test widens the kill window).
    pub txn_hold: Duration,
    pub vin_hmac_key: String,
}

impl JobConfig {
    pub fn from_env(job_name: &str, default_output_topic: &str) -> Result<Self> {
        Self::from_lookup(job_name, default_output_topic, |k| std::env::var(k).ok())
    }

    pub fn from_lookup(
        job_name: &str,
        default_output_topic: &str,
        get: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        let var = |k: &str, default: &str| {
            get(k)
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| default.to_string())
        };
        let num = |k: &str, default: u64| -> Result<u64> {
            var(k, &default.to_string())
                .parse::<u64>()
                .with_context(|| format!("{k} must be an integer"))
        };
        let Some(vin_hmac_key) = get("VIN_HMAC_KEY").filter(|v| !v.is_empty()) else {
            bail!("VIN_HMAC_KEY must be set (see .env.example)");
        };
        let instance_id = var("INSTANCE_ID", "0");
        let group_id = var("GROUP_ID", &format!("{job_name}-rs"));
        Ok(Self {
            job_name: job_name.to_string(),
            bootstrap_servers: var("KAFKA_BOOTSTRAP", "localhost:9092"),
            input_topic: var("INPUT_TOPIC", RAW_TOPIC),
            output_topic: var("OUTPUT_TOPIC", default_output_topic),
            transactional_id: var("TRANSACTIONAL_ID", &format!("{group_id}-{instance_id}")),
            group_id,
            instance_id,
            batch_max_records: num("BATCH_MAX_RECORDS", 500)? as usize,
            batch_max_wait: Duration::from_millis(num("BATCH_MAX_WAIT_MS", 250)?),
            exit_when_drained: matches!(
                var("EXIT_WHEN_DRAINED", "0").as_str(),
                "1" | "true" | "yes"
            ),
            txn_hold: Duration::from_millis(num("TXN_HOLD_MS", 0)?),
            vin_hmac_key,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_required_key() {
        assert!(JobConfig::from_lookup("ota-status", "ota.status.v1", |_| None).is_err());
        let cfg = JobConfig::from_lookup("ota-status", "ota.status.v1", |k| {
            (k == "VIN_HMAC_KEY").then(|| "k".to_string())
        })
        .unwrap();
        assert_eq!(cfg.input_topic, RAW_TOPIC);
        assert_eq!(cfg.output_topic, "ota.status.v1");
        assert_eq!(cfg.group_id, "ota-status-rs");
        assert_eq!(cfg.transactional_id, "ota-status-rs-0");
        assert!(!cfg.exit_when_drained);
    }
}

//! `charging-sessions` binary. Configuration comes from the environment (see `JobConfig`);
//! `--until-drained` (or RUN_MODE=until-drained) processes the input topic up to its current end and exits.

use anyhow::Result;
use charging_sessions::{pipeline, DEFAULT_OUTPUT_TOPIC, JOB_NAME};
use telemetry_common::config::JobConfig;
use telemetry_common::shutdown::Shutdown;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    telemetry_common::init_logging();
    let mut cfg = JobConfig::from_env(JOB_NAME, DEFAULT_OUTPUT_TOPIC)?;
    if std::env::args().any(|a| a == "--until-drained") {
        cfg.until_drained = true;
    }
    pipeline::run(&cfg, Shutdown::install()).await?;
    Ok(())
}

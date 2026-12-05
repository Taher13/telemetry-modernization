use anyhow::Result;
use ota_status::{OtaStatusProcessor, JOB_NAME, OUTPUT_TOPIC};
use telemetry_common::config::JobConfig;
use telemetry_common::pipeline;
use telemetry_common::shutdown::Shutdown;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    telemetry_common::init_tracing();
    let cfg = JobConfig::from_env(JOB_NAME, OUTPUT_TOPIC)?;
    let mut processor = OtaStatusProcessor::new(&cfg.vin_hmac_key);
    let shutdown = Shutdown::install();
    pipeline::run(&cfg, &mut processor, &shutdown).await?;
    Ok(())
}

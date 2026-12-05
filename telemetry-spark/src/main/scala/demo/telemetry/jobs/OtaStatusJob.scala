package demo.telemetry.jobs

import demo.telemetry.common.{JobConfig, TelemetryJob, VinPseudonymiser}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
 * OTA campaign status feed for the OTA campaign dashboard.
 *
 * Stateless: keep `type = ota`, replace the VIN with its pseudonym, write one record per input event to
 * `ota.status.v1`, keyed by `vin_id`. There is no watermark and no de-duplication, so out-of-order,
 * duplicate and late events all pass through unchanged, in arrival order per partition.
 *
 * Ported to Rust: telemetry-rs/jobs/ota-status (the reference template for later ports).
 */
object OtaStatusJob extends TelemetryJob {
  override val jobName = "ota-status"
  override val defaultOutputTopic = "ota.status.v1"

  override def transform(raw: DataFrame, cfg: JobConfig): DataFrame =
    raw
      .filter(col("type") === "ota" && TelemetryJob.notSentinel)
      .select(
        VinPseudonymiser.column(cfg.vinHmacKey, col("vin")).as("vin_id"),
        col("seq"),
        col("event_ts"),
        col("ingest_ts"),
        col("campaign_id"),
        col("status"),
        col("sw_version")
      )
}

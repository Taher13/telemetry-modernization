package com.example.telemetry.jobs

import com.example.telemetry.common.{JobConfig, Sentinel, StreamingJob, VinPseudonymiser}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col

/**
 * OTA update status feed for the campaign dashboard. Stateless: one output record per OTA event.
 *
 * Duplicated input events are passed through unchanged (no dedup), and late events are not dropped
 * because there is no watermark. Key = vin_id.
 */
object OtaStatusJob extends StreamingJob {
  val Name = "ota-status"
  val DefaultOutputTopic = "ota.status.v1"

  def transform(raw: DataFrame, cfg: JobConfig): DataFrame = {
    val vinId = VinPseudonymiser.udfFor(cfg.vinHmacKey)
    raw
      .filter(col("type") === "ota" && !Sentinel.isSentinel(col("vin")))
      .select(
        vinId(col("vin")).as("vin_id"),
        col("seq"),
        col("event_ts"),
        col("ingest_ts"),
        col("campaign_id"),
        col("status"),
        col("sw_version") // null until the head unit reports it; to_json then omits the field
      )
  }
}

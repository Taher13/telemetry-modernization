package com.example.telemetry.jobs

import com.example.telemetry.common.{JobConfig, RawEvents, Sentinel, StreamingJob, VinPseudonymiser}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
 * Battery health per VIN in 5-minute tumbling event-time windows, for battery service alerts.
 *
 * Watermark semantics worth knowing before changing (or porting) this job:
 *  - `withWatermark` is GLOBAL to the query, not per VIN: it is (max event time seen across all
 *    VINs in previous micro-batches) - 10 minutes. A quiet VIN's windows close because other VINs move on.
 *  - The watermark only advances between micro-batches, so whether an event 8-12 minutes behind is
 *    dropped depends on batch boundaries. The replay dataset avoids that zone on purpose.
 *  - Output mode append: a window is emitted once, when the watermark passes its end, and never updated.
 *  - Events older than the watermark are dropped silently (Spark's default behaviour).
 *  - Duplicates are NOT removed: a redelivered event is counted twice.
 */
object BatteryHealthAggregator extends StreamingJob {
  val Name = "battery-health"
  val DefaultOutputTopic = "battery.health.v1"

  def transform(raw: DataFrame, cfg: JobConfig): DataFrame = {
    val vinId = VinPseudonymiser.udfFor(cfg.vinHmacKey)
    raw
      .filter(Sentinel.typeOrSentinel("battery"))
      .withColumn("event_time", RawEvents.eventTime)
      .withWatermark("event_time", "10 minutes")
      .groupBy(col("vin"), window(col("event_time"), "5 minutes"))
      .agg(
        avg((col("cell_temp_min_c") + col("cell_temp_max_c")) / 2).as("avg_cell_temp_c"),
        min("cell_temp_min_c").as("min_cell_temp_c"),
        max("cell_temp_max_c").as("max_cell_temp_c"),
        // SoC at the latest event minus SoC at the earliest event in the window (by event time).
        (max_by(col("soc_pct"), col("event_ts")) - min_by(col("soc_pct"), col("event_ts"))).as("soc_delta_pct"),
        count(lit(1)).as("event_count")
      )
      .filter(!Sentinel.isSentinelWindow(col("window")))
      .select(
        vinId(col("vin")).as("vin_id"),
        unix_millis(col("window.start")).as("window_start_ms"),
        unix_millis(col("window.end")).as("window_end_ms"),
        col("avg_cell_temp_c"),
        col("min_cell_temp_c"),
        col("max_cell_temp_c"),
        col("soc_delta_pct"),
        col("event_count")
      )
  }
}

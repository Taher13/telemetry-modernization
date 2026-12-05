package demo.telemetry.jobs

import demo.telemetry.common.{JobConfig, TelemetryJob, VinPseudonymiser}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
 * Battery health per vehicle in 5-minute tumbling event-time windows, for battery service alerts.
 *
 * Semantics worth knowing before porting:
 *  - withWatermark("event_time", "10 minutes") is applied BEFORE the type/sentinel filter, so every raw
 *    event (including the far-future sentinel) advances it.
 *  - Spark's watermark is GLOBAL across the query (max event time seen across all VINs and partitions,
 *    minus 10 minutes, advanced once per micro-batch). It is not per key: one vehicle sending fresh data
 *    makes another vehicle's slightly delayed data "late".
 *  - Output mode append: a window is emitted exactly once, when the watermark passes its end.
 *  - Events older than the watermark are silently dropped (Spark's default behaviour).
 *  - There is no de-duplication: an exact duplicate is counted twice.
 *  - avg is rounded to 3 dp and soc_delta to 1 dp so float summation order cannot change the output.
 */
object BatteryHealthAggregator extends TelemetryJob {
  override val jobName = "battery-health"
  override val defaultOutputTopic = "battery.health.v1"

  override def transform(raw: DataFrame, cfg: JobConfig): DataFrame =
    raw
      .withWatermark("event_time", "10 minutes")
      .filter(col("type") === "battery" && TelemetryJob.notSentinel)
      .groupBy(col("vin"), window(col("event_time"), "5 minutes"))
      .agg(
        round(avg((col("cell_temp_min_c") + col("cell_temp_max_c")) / 2), 3).as("avg_cell_temp_c"),
        min(col("cell_temp_min_c")).as("min_cell_temp_c"),
        max(col("cell_temp_max_c")).as("max_cell_temp_c"),
        // Last minus first SoC in the window, ordered by the vehicle's own sequence number.
        round(max_by(col("soc_pct"), col("seq")) - min_by(col("soc_pct"), col("seq")), 1).as("soc_delta_pct"),
        count(lit(1)).as("event_count")
      )
      .select(
        VinPseudonymiser.column(cfg.vinHmacKey, col("vin")).as("vin_id"),
        unix_millis(col("window.start")).as("window_start"),
        unix_millis(col("window.end")).as("window_end"),
        col("avg_cell_temp_c"),
        col("min_cell_temp_c"),
        col("max_cell_temp_c"),
        col("soc_delta_pct"),
        col("event_count")
      )
}

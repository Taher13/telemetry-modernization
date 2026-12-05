package com.example.telemetry.common

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.{col, lit, timestamp_millis}

/**
 * The replay dataset ends with one sentinel event far in the future. Stateful jobs let it through their
 * type filter so it advances the watermark past every open window / session; every job drops its own
 * output for the sentinel VIN.
 */
object Sentinel {
  val Vin = "ZZZ00000000000000"

  def isSentinel(vin: Column): Column = vin === lit(Vin)

  /** Event time of the sentinel event (2100-01-01T00:00:00Z). */
  val EventTs: Long = 4102444800000L

  /**
   * True for an aggregation window that only the sentinel can fall into. Use this, not `isSentinel(vin)`,
   * to drop the sentinel's own row after a groupBy: a filter on a grouping key like `vin` is pushed by the
   * optimizer below the aggregate and below `withWatermark`, so the sentinel would never reach the watermark.
   * A filter on the window is derived from the event-time column and stays above the watermark.
   */
  def isSentinelWindow(window: Column): Column = window.getField("end") > timestamp_millis(lit(EventTs))

  /** Keep events of `eventType`, plus the sentinel (whatever its type) so it moves the watermark. */
  def typeOrSentinel(eventType: String): Column = col("type") === lit(eventType) || isSentinel(col("vin"))
}

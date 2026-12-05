package demo.telemetry.jobs

import scala.io.Source

import demo.telemetry.common.{JobConfig, TelemetryJob, VinPseudonymiser}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
 * Diagnostic trouble codes for warranty analytics.
 *
 * Stateless: one output record per (event, code). Each code is enriched from the static lookup
 * `dtc_lookup.csv` (code -> system, severity); unknown codes get "unknown". No watermark and no
 * de-duplication, so duplicates and late events pass through.
 */
object DtcEnrichmentJob extends TelemetryJob {
  override val jobName = "dtc-enrichment"
  override val defaultOutputTopic = "dtc.events.v1"

  /** (code, system, severity) rows from the bundled CSV. */
  def lookupRows(): Seq[(String, String, String)] = {
    val src = Source.fromInputStream(getClass.getResourceAsStream("/dtc_lookup.csv"), "UTF-8")
    try src.getLines().drop(1).filter(_.trim.nonEmpty).map { line =>
      val Array(code, system, severity) = line.split(",", -1).map(_.trim)
      (code, system, severity)
    }.toList
    finally src.close()
  }

  override def transform(raw: DataFrame, cfg: JobConfig): DataFrame = {
    val spark = raw.sparkSession
    import spark.implicits._
    val lookup = lookupRows().toDF("code", "system", "severity")

    raw
      .filter(col("type") === "dtc" && TelemetryJob.notSentinel)
      .select(
        VinPseudonymiser.column(cfg.vinHmacKey, col("vin")).as("vin_id"),
        col("seq"),
        col("event_ts"),
        col("ingest_ts"),
        explode(col("codes")).as("code")
      )
      .join(broadcast(lookup), Seq("code"), "left")
      .select(
        col("vin_id"),
        col("seq"),
        col("event_ts"),
        col("ingest_ts"),
        col("code"),
        coalesce(col("system"), lit("unknown")).as("system"),
        coalesce(col("severity"), lit("unknown")).as("severity")
      )
  }
}

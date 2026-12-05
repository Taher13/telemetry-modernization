package com.example.telemetry.jobs

import scala.io.Source

import com.example.telemetry.common.{JobConfig, Sentinel, StreamingJob, VinPseudonymiser}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Diagnostic trouble codes for warranty analytics: one record per (event, code), enriched with the
 * owning system and severity from a static lookup (`dtc_codes.csv` on the classpath, or DTC_LOOKUP_PATH).
 *
 * Unknown codes are kept (left join); their `system`/`severity` are null and therefore omitted by to_json.
 * Stateless, so duplicates and late events pass straight through.
 */
object DtcEnrichmentJob extends StreamingJob {
  val Name = "dtc-enrichment"
  val DefaultOutputTopic = "dtc.events.v1"

  def lookup(spark: SparkSession): DataFrame = {
    import spark.implicits._
    val src = sys.env.get("DTC_LOOKUP_PATH") match {
      case Some(path) => Source.fromFile(path)
      case None       => Source.fromInputStream(DtcEnrichmentJob.getClass.getResourceAsStream("/dtc_codes.csv"))
    }
    val rows =
      try src.getLines().drop(1).filter(_.trim.nonEmpty).map(_.split(",", -1)).map(a => (a(0), a(1), a(2))).toList
      finally src.close()
    rows.toDF("code", "system", "severity")
  }

  def transform(raw: DataFrame, cfg: JobConfig): DataFrame = {
    val vinId = VinPseudonymiser.udfFor(cfg.vinHmacKey)
    raw
      .filter(col("type") === "dtc" && !Sentinel.isSentinel(col("vin")))
      .select(col("vin"), col("seq"), col("event_ts"), posexplode(col("codes")).as(Seq("code_index", "code")))
      .join(broadcast(lookup(raw.sparkSession)), Seq("code"), "left")
      .select(
        vinId(col("vin")).as("vin_id"),
        col("seq"),
        col("event_ts"),
        col("code_index"),
        col("code"),
        col("system"),
        col("severity")
      )
  }
}

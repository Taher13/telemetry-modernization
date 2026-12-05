package demo.telemetry

import demo.telemetry.common.{JobConfig, TelemetryJob}
import demo.telemetry.jobs.{DtcEnrichmentJob, OtaStatusJob}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/** Runs the stateless transforms on a static DataFrame of raw Kafka values. */
class JobTransformSpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val spark = SparkSession.builder().master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
  override def afterAll(): Unit = spark.stop()

  private val cfg = JobConfig("test", "", "", "", "", Trigger.AvailableNow(), 1, "demo-only-not-a-secret")
  private val vin = "ZZZ1A2B3C4D5E6F70"
  private val vinId = "bbd24aa46f12f680a0dc40a9a255b926"

  private def raw(values: String*) = {
    import spark.implicits._
    TelemetryJob.parse(values.toDF("value").select(col("value").cast("binary").as("value")))
  }

  test("OtaStatusJob keeps ota events, pseudonymises the VIN and drops the sentinel") {
    val in = raw(
      s"""{"vin":"$vin","seq":7,"event_ts":1,"ingest_ts":2,"type":"ota","campaign_id":"CMP-2026-001","status":"installing","sw_version":"5.2.1"}""",
      s"""{"vin":"$vin","seq":8,"event_ts":3,"ingest_ts":4,"type":"battery","soc_pct":50.0}""",
      """{"vin":"ZZZ00000000000000","seq":1,"event_ts":9,"ingest_ts":9,"type":"ota","status":"success"}""",
      "not json"
    )
    val out = OtaStatusJob.transform(in, cfg).select(to_json(struct(col("*")))).collect().map(_.getString(0))
    assert(out.toSeq == Seq(
      s"""{"vin_id":"$vinId","seq":7,"event_ts":1,"ingest_ts":2,"campaign_id":"CMP-2026-001","status":"installing","sw_version":"5.2.1"}"""))
  }

  test("DtcEnrichmentJob explodes codes and marks unknown codes") {
    val in = raw(s"""{"vin":"$vin","seq":3,"event_ts":1,"ingest_ts":2,"type":"dtc","codes":["P0A80","P0E00"]}""")
    val out = DtcEnrichmentJob.transform(in, cfg).orderBy("code").select("code", "system", "severity").collect()
      .map(r => (r.getString(0), r.getString(1), r.getString(2)))
    assert(out.toSeq == Seq(("P0A80", "hv_battery", "high"), ("P0E00", "unknown", "unknown")))
  }
}

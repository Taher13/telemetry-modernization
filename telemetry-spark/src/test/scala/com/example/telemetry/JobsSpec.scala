package com.example.telemetry

import com.example.telemetry.common.VinPseudonymiser
import com.example.telemetry.jobs._

class JobsSpec extends SparkSpec {
  private val vin = "ZZZH4FAT1NR6JVMDH"
  private def id = VinPseudonymiser.vinId("test-key", vin)

  test("ota-status keeps OTA events, pseudonymises the VIN and drops the sentinel") {
    val out = OtaStatusJob.transform(raw(
      s"""{"vin":"$vin","seq":1,"event_ts":10,"ingest_ts":11,"type":"ota","campaign_id":"C","status":"success","sw_version":null}""",
      s"""{"vin":"$vin","seq":2,"event_ts":20,"ingest_ts":21,"type":"battery","soc_pct":50.0}""",
      """{"vin":"ZZZ00000000000000","seq":1,"event_ts":30,"ingest_ts":31,"type":"ota","status":"success"}""",
      "not json"
    ), cfg).collect()
    assert(out.length == 1)
    assert(out.head.getAs[String]("vin_id") == id)
    assert(out.head.getAs[String]("sw_version") == null)
    assert(!out.head.schema.fieldNames.contains("vin"))
  }

  test("battery-health aggregates a 5 minute window") {
    val out = BatteryHealthAggregator.transform(raw(
      s"""{"vin":"$vin","seq":1,"event_ts":0,"ingest_ts":1,"type":"battery","soc_pct":50.0,"cell_temp_min_c":20.0,"cell_temp_max_c":30.0}""",
      s"""{"vin":"$vin","seq":2,"event_ts":100000,"ingest_ts":100001,"type":"battery","soc_pct":48.5,"cell_temp_min_c":18.0,"cell_temp_max_c":28.0}"""
    ), cfg).collect()
    assert(out.length == 1)
    val r = out.head
    assert(r.getAs[Long]("window_start_ms") == 0L && r.getAs[Long]("window_end_ms") == 300000L)
    assert(r.getAs[Double]("min_cell_temp_c") == 18.0 && r.getAs[Double]("max_cell_temp_c") == 30.0)
    assert(math.abs(r.getAs[Double]("soc_delta_pct") + 1.5) < 1e-9)
    assert(r.getAs[Long]("event_count") == 2L)
  }

  test("charging-sessions builds a session, coarsens location and never writes lat/lon") {
    val ev = (seq: Int, ts: Long, state: String, kwh: Double) =>
      s"""{"vin":"$vin","seq":$seq,"event_ts":$ts,"ingest_ts":$ts,"type":"charging","state":"$state","kwh":$kwh,"lat":37.7749,"lon":-122.4194}"""
    val out = ChargingSessionJob.transform(raw(ev(1, 0, "start", 0.0), ev(2, 60000, "progress", 2.0),
      ev(2, 60000, "progress", 2.0), ev(3, 120000, "stop", 3.5)), cfg)
    assert(!out.columns.exists(c => c == "lat" || c == "lon"))
    val r = out.collect().head
    assert(r.getAs[String]("geohash5") == "9q8yy")
    assert(r.getAs[String]("end_reason") == "stop")
    assert(r.getAs[Int]("event_count") == 3) // duplicate seq 2 removed
    assert(r.getAs[Double]("energy_kwh") == 3.5)
  }

  test("dtc-enrichment explodes codes and keeps unknown codes") {
    val out = DtcEnrichmentJob.transform(raw(
      s"""{"vin":"$vin","seq":5,"event_ts":0,"ingest_ts":1,"type":"dtc","codes":["P0A80","P1Z99"]}"""
    ), cfg).orderBy("code_index").collect()
    assert(out.map(_.getAs[String]("code")).toSeq == Seq("P0A80", "P1Z99"))
    assert(out(0).getAs[String]("severity") == "high")
    assert(out(1).getAs[String]("system") == null)
  }
}

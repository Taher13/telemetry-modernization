package demo.telemetry.common

import org.apache.spark.sql.types._

/** Schema of vehicle.telemetry.raw values. Type-specific fields are null for other event types. */
object RawEvent {
  /** Synthetic end-of-stream marker: far-future event_ts closes every window and session; jobs never emit it. */
  val SentinelVin = "ZZZ00000000000000"

  val Schema: StructType = StructType(Seq(
    StructField("vin", StringType),
    StructField("seq", LongType),
    StructField("event_ts", LongType),
    StructField("ingest_ts", LongType),
    StructField("type", StringType),
    // battery
    StructField("soc_pct", DoubleType),
    StructField("cell_temp_min_c", DoubleType),
    StructField("cell_temp_max_c", DoubleType),
    StructField("pack_voltage_v", DoubleType),
    // charging (lat/lon are precise location: personal data, never written by any job)
    StructField("state", StringType),
    StructField("kwh", DoubleType),
    StructField("lat", DoubleType),
    StructField("lon", DoubleType),
    // dtc
    StructField("codes", ArrayType(StringType)),
    // ota
    StructField("campaign_id", StringType),
    StructField("status", StringType),
    StructField("sw_version", StringType)
  ))
}

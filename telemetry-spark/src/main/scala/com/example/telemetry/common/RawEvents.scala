package com.example.telemetry.common

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

/** Schema and source for `vehicle.telemetry.raw` (JSON values, key = VIN). */
object RawEvents {

  val Schema: StructType = StructType(
    Seq(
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
      // charging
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
    )
  )

  /** Streaming read of the raw topic, parsed. One micro-batch reads at most `maxOffsetsPerTrigger` records. */
  def readStream(spark: SparkSession, cfg: JobConfig): DataFrame = {
    val kafka = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", cfg.bootstrapServers)
      .option("subscribe", cfg.inputTopic)
      .option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", cfg.maxOffsetsPerTrigger.toString)
      .option("failOnDataLoss", "true")
      .load()
    parse(kafka.select(col("value").cast(StringType).as("value")))
  }

  /** Parses a `value: string` column. Malformed JSON becomes a null row in Spark and is dropped here. */
  def parse(values: DataFrame): DataFrame =
    values
      .select(from_json(col("value"), Schema).as("e"))
      .select("e.*")
      .filter(col("vin").isNotNull && col("seq").isNotNull && col("event_ts").isNotNull)

  /** Event time as a timestamp column; `event_ts` stays as epoch millis for output. */
  def eventTime: Column = timestamp_millis(col("event_ts"))
}

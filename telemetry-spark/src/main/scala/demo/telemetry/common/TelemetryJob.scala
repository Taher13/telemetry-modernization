package demo.telemetry.common

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * Skeleton shared by every streaming job: read the raw topic, let the job transform it, write JSON to Kafka.
 *
 * A job only implements [[transform]] and returns a DataFrame with a `vin_id` column plus the payload
 * columns; everything in that DataFrame is serialised into the output value, keyed by `vin_id`.
 *
 * Delivery semantics: Spark's Kafka sink is at-least-once. A batch that fails after some records were
 * sent is replayed from the checkpoint, so downstream consumers can see duplicates.
 */
trait TelemetryJob {
  def jobName: String
  def defaultOutputTopic: String

  def transform(raw: DataFrame, cfg: JobConfig): DataFrame

  def main(args: Array[String]): Unit = {
    val cfg = JobConfig.fromEnv(jobName, defaultOutputTopic)
    val spark = TelemetryJob.session(jobName)
    val query = TelemetryJob
      .toKafka(transform(TelemetryJob.readRaw(spark, cfg), cfg), cfg)
      .start()
    query.awaitTermination()
    query.exception.foreach(e => throw e)
    spark.stop()
  }
}

object TelemetryJob {
  def session(appName: String): SparkSession =
    SparkSession.builder()
      .appName(appName)
      .master(sys.env.getOrElse("SPARK_MASTER", "local[2]"))
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", sys.env.getOrElse("SHUFFLE_PARTITIONS", "4"))
      .getOrCreate()

  /** Parsed raw events plus `event_time` (a timestamp built from event_ts, which withWatermark needs). */
  def readRaw(spark: SparkSession, cfg: JobConfig): DataFrame =
    parse(
      spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", cfg.bootstrap)
        .option("subscribe", cfg.inputTopic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", cfg.maxOffsetsPerTrigger)
        .option("kafka.isolation.level", "read_committed")
        .option("failOnDataLoss", "false")
        .load()
    )

  /** Kafka rows (binary value) -> typed raw events. Unparseable values become null rows and are dropped. */
  def parse(kafkaRows: DataFrame): DataFrame =
    kafkaRows
      .select(from_json(col("value").cast("string"), RawEvent.Schema).as("e"))
      .select("e.*")
      .filter(col("vin").isNotNull && col("event_ts").isNotNull && col("type").isNotNull)
      .withColumn("event_time", timestamp_millis(col("event_ts")))

  /** `type = eventType` and not the sentinel. Nondeterministic on purpose: the optimiser must not push this
    * filter below `withWatermark`, or the watermark would never see other event types or the far-future
    * sentinel, and the last windows / sessions of a replay would never close. */
  def isType(eventType: String): Column = {
    val keep = udf((t: String, vin: String) => t == eventType && vin != RawEvent.SentinelVin).asNondeterministic()
    keep(col("type"), col("vin"))
  }

  def toKafka(out: DataFrame, cfg: JobConfig) = {
    val payload = out.columns.map(col)
    out
      .select(col("vin_id").as("key"), to_json(struct(payload: _*)).as("value"))
      .writeStream
      .format("kafka")
      .option("kafka.bootstrap.servers", cfg.bootstrap)
      .option("kafka.acks", "all")
      .option("topic", cfg.outputTopic)
      .option("checkpointLocation", cfg.checkpointDir)
      .queryName(cfg.jobName)
      .outputMode("append")
      .trigger(cfg.trigger)
  }
}

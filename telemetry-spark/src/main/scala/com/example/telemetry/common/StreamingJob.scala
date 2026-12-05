package com.example.telemetry.common

import org.apache.spark.sql.functions.{col, struct, to_json}
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery, Trigger}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.slf4j.LoggerFactory

/**
 * Shared wiring: read raw topic -> job transform -> Kafka sink.
 *
 * The transform returns a DataFrame whose first column is the Kafka key; the whole row (key column
 * included) is serialised with `to_json`, which omits null fields.
 *
 * Delivery: Spark's Kafka sink is at-least-once. After a failure the last micro-batch is replayed and
 * its records can be written twice. Consumers must tolerate duplicates.
 */
abstract class StreamingJob {
  def Name: String
  def DefaultOutputTopic: String
  def outputMode: OutputMode = OutputMode.Append()

  def transform(raw: DataFrame, cfg: JobConfig): DataFrame

  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {
    val cfg = JobConfig.fromEnv(Name, DefaultOutputTopic)
    val spark = TelemetrySpark.session(s"telemetry-$Name")
    val query = start(spark, cfg)
    if (cfg.availableNow) {
      awaitDrained(query)
      query.stop()
    } else query.awaitTermination()
    query.recentProgress.takeRight(3).foreach { p =>
      log.info(s"batch ${p.batchId}: ${p.numInputRows} input rows, event time ${p.eventTime}, " +
        s"state rows ${p.stateOperators.map(_.numRowsTotal).sum}")
    }
    log.info(s"$Name finished: last batch ${Option(query.lastProgress).map(_.batchId).getOrElse(-1L)}")
    spark.stop()
  }

  /**
   * Replay mode, the equivalent of Trigger.AvailableNow. AvailableNow stops after the last batch that
   * has data, so the no-data batch that applies the final watermark (the sentinel's) never runs and the
   * last windows / session timeouts are never emitted. Instead we run a fast processing-time trigger and
   * stop once the input is drained and, for stateful queries, a batch with no input has run after it.
   */
  def awaitDrained(query: StreamingQuery): Unit = {
    def drained: Boolean = {
      val p = query.lastProgress
      val st = query.status
      p != null && !st.isDataAvailable && !st.isTriggerActive && (p.stateOperators.isEmpty || p.numInputRows == 0)
    }
    var stableChecks = 0
    while (stableChecks < 2) {
      if (query.awaitTermination(500)) return
      stableChecks = if (drained) stableChecks + 1 else 0
    }
  }

  def start(spark: SparkSession, cfg: JobConfig): StreamingQuery = {
    val out = transform(RawEvents.readStream(spark, cfg), cfg)
    val keyCol = out.columns.head
    val writer = out
      .select(col(keyCol).cast("string").as("key"), to_json(struct(out.columns.map(col): _*)).as("value"))
      .writeStream
      .queryName(Name)
      .format("kafka")
      .option("kafka.bootstrap.servers", cfg.bootstrapServers)
      .option("topic", cfg.outputTopic)
      .option("checkpointLocation", cfg.checkpointDir)
      .outputMode(outputMode)
    val trigger = Trigger.ProcessingTime(if (cfg.availableNow) "200 milliseconds" else "10 seconds")
    log.info(s"starting $Name: ${cfg.inputTopic} -> ${cfg.outputTopic} (replay=${cfg.availableNow})")
    writer.trigger(trigger).start()
  }
}

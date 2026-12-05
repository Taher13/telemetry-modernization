package com.example.telemetry.common

import org.apache.spark.sql.SparkSession

object TelemetrySpark {

  /** Local-mode session. The cluster submits with its own master; locally we pin cores and shuffle width. */
  def session(appName: String): SparkSession = {
    val spark = SparkSession
      .builder()
      .appName(appName)
      .master(sys.env.getOrElse("SPARK_MASTER", "local[2]"))
      .config("spark.sql.shuffle.partitions", sys.env.getOrElse("SPARK_SHUFFLE_PARTITIONS", "4"))
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.streaming.noDataMicroBatches.enabled", "true")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark
  }
}

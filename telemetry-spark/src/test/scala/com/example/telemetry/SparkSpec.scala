package com.example.telemetry

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import com.example.telemetry.common.{JobConfig, RawEvents}

trait SparkSpec extends AnyFunSuite with BeforeAndAfterAll {
  lazy val spark: SparkSession = SparkSession.builder().master("local[1]").appName("test")
    .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
    .config("spark.sql.session.timeZone", "UTC").getOrCreate()

  val cfg: JobConfig = JobConfig.fromEnv("test", "out", Map("VIN_HMAC_KEY" -> "test-key"))

  def raw(lines: String*): DataFrame = {
    import spark.implicits._
    RawEvents.parse(lines.toDF("value"))
  }
}

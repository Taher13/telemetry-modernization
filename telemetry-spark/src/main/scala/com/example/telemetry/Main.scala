package com.example.telemetry

import com.example.telemetry.jobs._

/** Single entry point so every job ships in one staged distribution: `telemetry-spark <job-name>`. */
object Main {
  private val jobs: Map[String, Array[String] => Unit] = Map(
    OtaStatusJob.Name -> OtaStatusJob.main,
    BatteryHealthAggregator.Name -> BatteryHealthAggregator.main,
    ChargingSessionJob.Name -> ChargingSessionJob.main,
    DtcEnrichmentJob.Name -> DtcEnrichmentJob.main
  )

  def main(args: Array[String]): Unit = args.headOption.flatMap(jobs.get) match {
    case Some(run) => run(args.drop(1))
    case None =>
      System.err.println(s"usage: telemetry-spark <${jobs.keys.toSeq.sorted.mkString("|")}>")
      sys.exit(2)
  }
}

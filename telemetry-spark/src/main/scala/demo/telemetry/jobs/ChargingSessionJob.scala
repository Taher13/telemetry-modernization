package demo.telemetry.jobs

import demo.telemetry.common.{Geohash, JobConfig, TelemetryJob, VinPseudonymiser}
import org.apache.spark.sql.{DataFrame, Encoders}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout, OutputMode}

/** One charging event after de-duplication; location is already coarsened, raw lat/lon never reach state. */
final case class ChargingEvent(vin_id: String, seq: Long, event_ts: Long, event_time: java.sql.Timestamp, state: String,
                               kwh: Double, geohash5: String)

/** Per-vehicle open session kept in the state store. */
final case class OpenSession(startSeq: Long, startTs: Long, lastSeq: Long, lastTs: Long, kwh: Double,
                             geohash5: String, eventCount: Long)

/** Output record on charging.sessions.v1 (feeds the public charging map). */
final case class ChargingSession(vin_id: String, session_start_ts: Long, start_seq: Long, session_end_ts: Long,
                                 end_seq: Long, kwh_delivered: Double, geohash5: String, event_count: Long,
                                 end_reason: String)

/**
 * Charging sessions per vehicle: start -> progress* -> stop.
 *
 *  - dropDuplicates on (vin, seq) with a 10-minute watermark: the event-time column is part of the
 *    de-duplication key so Spark can evict state older than the watermark. Duplicates arriving after
 *    that would not be caught (none in the recorded data).
 *  - flatMapGroupsWithState with an event-time timeout: a session with no event for 30 minutes of
 *    event time is closed with end_reason = "timeout" once the GLOBAL watermark passes the deadline.
 *  - Within a micro-batch Spark gives a group's rows in no particular order, so they are sorted by seq.
 *  - Location is coarsened to a 5-character geohash before the stateful step; raw lat/lon are never
 *    stored or written.
 */
object ChargingSessionJob extends TelemetryJob {
  override val jobName = "charging-sessions"
  override val defaultOutputTopic = "charging.sessions.v1"

  val SessionTimeoutMs: Long = 30L * 60 * 1000

  override def transform(raw: DataFrame, cfg: JobConfig): DataFrame = {
    val spark = raw.sparkSession
    import spark.implicits._
    val geohash5 = udf((lat: java.lang.Double, lon: java.lang.Double) =>
      if (lat == null || lon == null) null else Geohash.encode(lat, lon, 5))

    raw
      .withWatermark("event_time", "10 minutes")
      .filter(TelemetryJob.isType("charging"))
      .dropDuplicates("vin", "seq", "event_time")
      .select(
        VinPseudonymiser.column(cfg.vinHmacKey, col("vin")).as("vin_id"),
        col("seq"),
        col("event_ts"),
        col("event_time"), // keeps the watermark attached for EventTimeTimeout
        col("state"),
        coalesce(col("kwh"), lit(0.0)).as("kwh"),
        geohash5(col("lat"), col("lon")).as("geohash5")
      )
      .as[ChargingEvent]
      .groupByKey(_.vin_id)
      .flatMapGroupsWithState(OutputMode.Append, GroupStateTimeout.EventTimeTimeout)(updateSessions)(
        Encoders.product[OpenSession], Encoders.product[ChargingSession])
      .toDF()
  }

  def updateSessions(vinId: String, events: Iterator[ChargingEvent],
                     state: GroupState[OpenSession]): Iterator[ChargingSession] = {
    if (state.hasTimedOut) {
      val s = state.get
      state.remove()
      return Iterator(close(vinId, s, "timeout"))
    }
    val out = Seq.newBuilder[ChargingSession]
    var current = state.getOption
    events.toSeq.sortBy(_.seq).foreach { e =>
      e.state match {
        case "start" =>
          current.foreach(s => out += close(vinId, s, "superseded"))
          current = Some(OpenSession(e.seq, e.event_ts, e.seq, e.event_ts, e.kwh, e.geohash5, 1))
        case "progress" =>
          current = current.map(advance(_, e)) // progress without a start is ignored
        case "stop" =>
          current.foreach(s => out += close(vinId, advance(s, e), "stop"))
          current = None
        case _ =>
      }
    }
    current match {
      case Some(s) =>
        state.update(s)
        // Spark rejects a timeout earlier than the current watermark.
        state.setTimeoutTimestamp(math.max(s.lastTs + SessionTimeoutMs, state.getCurrentWatermarkMs() + 1))
      case None =>
        state.remove()
    }
    out.result().iterator
  }

  private def advance(s: OpenSession, e: ChargingEvent): OpenSession =
    s.copy(lastSeq = math.max(s.lastSeq, e.seq), lastTs = math.max(s.lastTs, e.event_ts),
           kwh = math.max(s.kwh, e.kwh), eventCount = s.eventCount + 1)

  private def close(vinId: String, s: OpenSession, reason: String): ChargingSession =
    ChargingSession(vinId, s.startTs, s.startSeq, s.lastTs, s.lastSeq, BigDecimal(s.kwh).setScale(3,
      BigDecimal.RoundingMode.HALF_UP).toDouble, s.geohash5, s.eventCount, reason)
}

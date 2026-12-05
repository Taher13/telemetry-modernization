package com.example.telemetry.jobs

import com.example.telemetry.common._
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout, OutputMode}
import org.apache.spark.sql.{DataFrame, Dataset}

/**
 * Charging sessions per VIN for the charging map.
 *
 *  1. De-duplicate on (vin, seq) with the 10-minute watermark. Exact duplicates share event_time, so it is
 *     included in the key: that lets Spark evict dedup state once the watermark passes it.
 *  2. Per VIN, `flatMapGroupsWithState` turns start -> progress* -> stop into one session record.
 *     A session with no event for 30 minutes of event time times out (EventTimeTimeout, driven by the
 *     same global watermark) and is emitted with end_reason = "timeout".
 *  3. Location is coarsened to a 5-character geohash of the session start. Raw lat/lon is never written.
 */
object ChargingSessionJob extends StreamingJob {
  val Name = "charging-sessions"
  val DefaultOutputTopic = "charging.sessions.v1"
  val SessionTimeoutMs: Long = 30 * 60 * 1000L

  final case class ChargingEvent(vin: String, seq: Long, event_ts: Long, state: String, kwh: Option[Double],
                                 lat: Option[Double], lon: Option[Double])

  final case class OpenSession(startTs: Long, startSeq: Long, startKwh: Double, geohash5: String,
                               lastTs: Long, lastSeq: Long, lastKwh: Double, eventCount: Int)

  final case class ChargingSession(vin: String, session_start_ms: Long, session_end_ms: Long, start_seq: Long,
                                   end_seq: Long, energy_kwh: Double, geohash5: String, end_reason: String,
                                   event_count: Int)

  def transform(raw: DataFrame, cfg: JobConfig): DataFrame = {
    import raw.sparkSession.implicits._
    val vinId = VinPseudonymiser.udfFor(cfg.vinHmacKey)

    val events: Dataset[ChargingEvent] = raw
      .filter(Sentinel.typeOrSentinel("charging"))
      .withColumn("event_time", RawEvents.eventTime)
      .withWatermark("event_time", "10 minutes")
      .dropDuplicates("vin", "seq", "event_time")
      // event_time must stay in the plan: it carries the watermark that drives the session timeout.
      .select("vin", "seq", "event_ts", "event_time", "state", "kwh", "lat", "lon")
      .as[ChargingEvent]

    events
      .groupByKey(_.vin)
      .flatMapGroupsWithState(OutputMode.Append(), GroupStateTimeout.EventTimeTimeout())(updateSessions)
      .toDF()
      .select(
        vinId(col("vin")).as("vin_id"),
        col("session_start_ms"),
        col("session_end_ms"),
        col("start_seq"),
        col("end_seq"),
        col("energy_kwh"),
        col("geohash5"),
        col("end_reason"),
        col("event_count")
      )
  }

  def updateSessions(vin: String, events: Iterator[ChargingEvent],
                     state: GroupState[OpenSession]): Iterator[ChargingSession] = {
    // The sentinel only exists to advance the watermark; it never opens a session.
    if (vin == Sentinel.Vin) return Iterator.empty

    if (state.hasTimedOut) {
      val s = state.get
      state.remove()
      return Iterator(close(vin, s, "timeout"))
    }

    val out = Seq.newBuilder[ChargingSession]
    var current = state.getOption
    // Spark gives no ordering guarantee inside a group; order by event time, then seq.
    events.toSeq.sortBy(e => (e.event_ts, e.seq)).foreach { e =>
      (e.state, current) match {
        case ("start", open) =>
          open.foreach(s => out += close(vin, s, "restarted"))
          current = Some(start(e))
        case ("progress", Some(s)) =>
          current = Some(advance(s, e))
        case ("stop", Some(s)) =>
          out += close(vin, advance(s, e), "stop")
          current = None
        case _ => // progress/stop without an open session: ignored
      }
    }

    current match {
      case Some(s) =>
        state.update(s)
        // The timeout must be later than the current watermark, even when the events were late.
        val wm = state.getCurrentWatermarkMs()
        state.setTimeoutTimestamp(math.max(s.lastTs + SessionTimeoutMs, wm + 1))
      case None =>
        if (state.exists) state.remove()
    }
    out.result().iterator
  }

  private def start(e: ChargingEvent): OpenSession = {
    val kwh = e.kwh.getOrElse(0.0)
    val geohash = (for (la <- e.lat; lo <- e.lon) yield Geohash.encode(la, lo, 5)).orNull
    OpenSession(e.event_ts, e.seq, kwh, geohash, e.event_ts, e.seq, kwh, 1)
  }

  private def advance(s: OpenSession, e: ChargingEvent): OpenSession =
    s.copy(lastTs = math.max(s.lastTs, e.event_ts), lastSeq = math.max(s.lastSeq, e.seq),
      lastKwh = e.kwh.getOrElse(s.lastKwh), eventCount = s.eventCount + 1)

  private def close(vin: String, s: OpenSession, reason: String): ChargingSession =
    ChargingSession(vin, s.startTs, s.lastTs, s.startSeq, s.lastSeq, s.lastKwh - s.startKwh, s.geohash5, reason,
      s.eventCount)
}

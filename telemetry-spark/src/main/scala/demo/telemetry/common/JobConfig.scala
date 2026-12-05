package demo.telemetry.common

import org.apache.spark.sql.streaming.Trigger

/** Runtime configuration, read from environment variables so the same binary runs locally, in CI and in Helm. */
final case class JobConfig(
    jobName: String,
    bootstrap: String,
    inputTopic: String,
    outputTopic: String,
    checkpointDir: String,
    trigger: Trigger,
    maxOffsetsPerTrigger: Long,
    vinHmacKey: String
)

object JobConfig {
  private def env(name: String, default: => String): String =
    sys.env.get(name).filter(_.nonEmpty).getOrElse(default)

  def fromEnv(jobName: String, defaultOutputTopic: String): JobConfig = {
    val trigger = env("TRIGGER", "processing-time") match {
      // Replay mode: process everything currently in the topic (in rate-limited micro-batches), then stop.
      case "available-now" => Trigger.AvailableNow()
      case _               => Trigger.ProcessingTime(env("TRIGGER_INTERVAL", "10 seconds"))
    }
    JobConfig(
      jobName = jobName,
      bootstrap = env("KAFKA_BOOTSTRAP", "localhost:19092"),
      inputTopic = env("INPUT_TOPIC", "vehicle.telemetry.raw"),
      outputTopic = env("OUTPUT_TOPIC", defaultOutputTopic),
      checkpointDir = env("CHECKPOINT_DIR", s"/tmp/telemetry-checkpoints/$jobName"),
      trigger = trigger,
      // Small micro-batches keep the global watermark advancing during a replay. Without a limit,
      // AvailableNow would read the whole topic in one batch and no event would ever count as late.
      maxOffsetsPerTrigger = env("MAX_OFFSETS_PER_TRIGGER", "2000").toLong,
      vinHmacKey = sys.env.getOrElse("VIN_HMAC_KEY", sys.error("VIN_HMAC_KEY must be set (see .env.example)"))
    )
  }
}

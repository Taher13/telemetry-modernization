package com.example.telemetry.common

/** Runtime configuration, read from the environment so the same build runs locally, in CI and in the cluster. */
final case class JobConfig(
    jobName: String,
    bootstrapServers: String,
    inputTopic: String,
    outputTopic: String,
    checkpointDir: String,
    maxOffsetsPerTrigger: Long,
    availableNow: Boolean,
    vinHmacKey: String
)

object JobConfig {
  val RawTopic = "vehicle.telemetry.raw"

  def fromEnv(jobName: String, defaultOutputTopic: String, env: Map[String, String] = sys.env): JobConfig = {
    def get(k: String, default: => String): String = env.get(k).filter(_.nonEmpty).getOrElse(default)
    JobConfig(
      jobName = jobName,
      bootstrapServers = get("KAFKA_BOOTSTRAP", "localhost:9092"),
      inputTopic = get("INPUT_TOPIC", RawTopic),
      outputTopic = get("OUTPUT_TOPIC", defaultOutputTopic),
      checkpointDir = get("CHECKPOINT_DIR", s"/tmp/telemetry-checkpoints/$jobName"),
      // Small micro-batches keep each batch well under 20 minutes of event time, which is what
      // makes watermark-based dropping of the recorded late events deterministic (see README).
      maxOffsetsPerTrigger = get("MAX_OFFSETS_PER_TRIGGER", "1000").toLong,
      // Replay: process everything currently in the topic, then stop (parity runs; see StreamingJob.awaitDrained).
      // TRIGGER=continuous runs a 10 s processing-time trigger forever (how the cluster runs it).
      availableNow = get("TRIGGER", "available-now") != "continuous",
      vinHmacKey = env.getOrElse("VIN_HMAC_KEY", sys.error("VIN_HMAC_KEY must be set (see .env.example)"))
    )
  }
}

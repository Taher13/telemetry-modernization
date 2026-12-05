package demo.telemetry.common

import java.nio.charset.StandardCharsets
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import org.apache.spark.sql.Column
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions.udf

/**
 * VIN pseudonymisation shared by every job:
 *
 *   vin_id = lowercase_hex(HMAC-SHA256(key, utf8(vin)))[0:32]
 *
 * The Rust crate `telemetry-common` implements the same function and must stay byte-identical;
 * both test suites assert the same test vector.
 */
object VinPseudonymiser {
  val IdLength = 32

  def pseudonymise(key: String, vin: String): String = {
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(key.getBytes(StandardCharsets.UTF_8), "HmacSHA256"))
    val digest = mac.doFinal(vin.getBytes(StandardCharsets.UTF_8))
    digest.map(b => f"${b & 0xff}%02x").mkString.take(IdLength)
  }

  /** Spark column version. The key is captured in the closure; a Mac is created per call (cheap, and not serialisable). */
  def udfFor(key: String): UserDefinedFunction =
    udf((vin: String) => if (vin == null) null else pseudonymise(key, vin))

  def column(key: String, vin: Column): Column = udfFor(key)(vin)
}

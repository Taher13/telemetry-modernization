package com.example.telemetry.common

import java.nio.charset.StandardCharsets.UTF_8
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions.udf

/** vin_id = lowercase hex(HMAC-SHA256(key, vin))[0:32]. Raw VINs never leave a job. */
object VinPseudonymiser {

  def vinId(key: String, vin: String): String = {
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(key.getBytes(UTF_8), "HmacSHA256"))
    mac.doFinal(vin.getBytes(UTF_8)).iterator.map(b => f"${b & 0xff}%02x").mkString.take(32)
  }

  def udfFor(key: String): UserDefinedFunction =
    udf((vin: String) => if (vin == null) null else vinId(key, vin))
}

package com.example.telemetry

import com.example.telemetry.common.{Geohash, VinPseudonymiser}
import org.scalatest.funsuite.AnyFunSuite

class CommonSpec extends AnyFunSuite {
  test("vin_id is the first 32 hex chars of HMAC-SHA256(key, vin)") {
    // Shared test vector with telemetry-rs/crates/telemetry-common (vin.rs).
    assert(VinPseudonymiser.vinId("demo-only-not-a-secret-0123456789abcdef", "ZZZH4FAT1NR6JVMDH") ==
      "aaa56c91b4020d1ce75f60644591ab8f")
    assert(VinPseudonymiser.vinId("k", "ZZZ00000000000000") == "e453b5a87de7bbb8a930d54db7bfb0cb")
  }

  test("geohash matches the reference encoding") {
    assert(Geohash.encode(57.64911, 10.40744, 11) == "u4pruydqqvj")
    assert(Geohash.encode(37.7749, -122.4194) == "9q8yy")
  }
}

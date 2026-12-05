package demo.telemetry

import demo.telemetry.common.Geohash
import org.scalatest.funsuite.AnyFunSuite

class GeohashSpec extends AnyFunSuite {
  test("encodes well-known reference points") {
    assert(Geohash.encode(57.64911, 10.40744, 11) == "u4pruydqqvj")
    assert(Geohash.encode(0.0, 0.0, 5) == "s0000")
  }
}

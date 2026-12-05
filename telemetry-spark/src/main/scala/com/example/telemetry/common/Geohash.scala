package com.example.telemetry.common

/** Standard base32 geohash. Charging locations are coarsened to 5 characters (~4.9 km x 4.9 km). */
object Geohash {
  private val Base32 = "0123456789bcdefghjkmnpqrstuvwxyz"

  def encode(lat: Double, lon: Double, precision: Int = 5): String = {
    var (latLo, latHi, lonLo, lonHi) = (-90.0, 90.0, -180.0, 180.0)
    val sb = new StringBuilder
    var bit = 0
    var ch = 0
    var evenBit = true
    while (sb.length < precision) {
      if (evenBit) {
        val mid = (lonLo + lonHi) / 2
        if (lon >= mid) { ch = (ch << 1) | 1; lonLo = mid } else { ch = ch << 1; lonHi = mid }
      } else {
        val mid = (latLo + latHi) / 2
        if (lat >= mid) { ch = (ch << 1) | 1; latLo = mid } else { ch = ch << 1; latHi = mid }
      }
      evenBit = !evenBit
      bit += 1
      if (bit == 5) { sb.append(Base32(ch)); bit = 0; ch = 0 }
    }
    sb.toString
  }
}

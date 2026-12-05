package demo.telemetry

import demo.telemetry.common.VinPseudonymiser
import org.scalatest.funsuite.AnyFunSuite

class VinPseudonymiserSpec extends AnyFunSuite {
  test("matches the cross-language test vector shared with telemetry-common (Rust)") {
    assert(VinPseudonymiser.pseudonymise("demo-only-not-a-secret", "ZZZ1A2B3C4D5E6F70") ==
      "bbd24aa46f12f680a0dc40a9a255b926")
  }

  test("is 32 lowercase hex characters") {
    val id = VinPseudonymiser.pseudonymise("k", "ZZZ00000000000001")
    assert(id.length == 32 && id.forall(c => "0123456789abcdef".contains(c)))
  }
}

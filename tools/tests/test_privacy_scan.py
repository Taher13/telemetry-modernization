import os
import unittest

from tools.common import vin_id
from tools.privacy.__main__ import decimals, scan


def rows(*values):
    return [{"key": "k", "value": v} for v in values]


class PrivacyScanTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("VIN_HMAC_KEY", "demo-only-not-a-secret")

    def test_harness_hmac_matches_cross_language_vector(self):
        os.environ["VIN_HMAC_KEY"] = "demo-only-not-a-secret"
        self.assertEqual(vin_id("ZZZ1A2B3C4D5E6F70"), "bbd24aa46f12f680a0dc40a9a255b926")

    def test_finds_raw_vin_in_any_string(self):
        s = scan(rows({"note": "car ZZZ1A2B3C4D5E6F70 ok"}))
        self.assertEqual(len(s["raw_vins"]), 1)

    def test_pseudonymised_id_is_not_a_vin(self):
        self.assertEqual(scan(rows({"vin_id": vin_id("ZZZ1A2B3C4D5E6F70")}))["raw_vins"], [])

    def test_precise_coordinates(self):
        self.assertEqual(len(scan(rows({"lat": 48.1371, "lon": 11.57}))["precise_coordinates"]), 1)
        self.assertEqual(len(scan(rows({"pos": "48.137,11.575"}))["precise_coordinates"]), 1)
        self.assertEqual(scan(rows({"lat": 48.14, "geohash5": "u281z"}))["precise_coordinates"], [])

    def test_decimals(self):
        self.assertEqual((decimals(1.5), decimals(48.137), decimals(3)), (1, 3, 0))


if __name__ == "__main__":
    unittest.main()

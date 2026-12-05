//! VIN pseudonymisation: `vin_id = lowercase_hex(HMAC-SHA256(key, utf8(vin)))[0..32]`.
//!
//! Must stay byte-identical to `demo.telemetry.common.VinPseudonymiser` in the Spark code base;
//! both test suites assert the same test vector.

use hmac::{Hmac, Mac};
use sha2::Sha256;

pub const VIN_ID_LEN: usize = 32;

#[derive(Clone)]
pub struct VinPseudonymiser {
    mac: Hmac<Sha256>,
}

impl VinPseudonymiser {
    pub fn new(key: &str) -> Self {
        Self {
            mac: Hmac::<Sha256>::new_from_slice(key.as_bytes())
                .expect("HMAC accepts keys of any length"),
        }
    }

    pub fn pseudonymise(&self, vin: &str) -> String {
        let mut mac = self.mac.clone();
        mac.update(vin.as_bytes());
        let mut hex = hex::encode(mac.finalize().into_bytes());
        hex.truncate(VIN_ID_LEN);
        hex
    }
}

impl std::fmt::Debug for VinPseudonymiser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VinPseudonymiser(<key redacted>)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Shared test vector, also asserted in telemetry-spark VinPseudonymiserSpec.
    #[test]
    fn matches_cross_language_test_vector() {
        let p = VinPseudonymiser::new("demo-only-not-a-secret");
        assert_eq!(
            p.pseudonymise("ZZZ1A2B3C4D5E6F70"),
            "bbd24aa46f12f680a0dc40a9a255b926"
        );
    }

    #[test]
    fn output_is_32_lowercase_hex_chars() {
        let id = VinPseudonymiser::new("k").pseudonymise("ZZZ00000000000001");
        assert_eq!(id.len(), VIN_ID_LEN);
        assert!(id
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
    }

    #[test]
    fn different_keys_give_different_ids() {
        let vin = "ZZZ1A2B3C4D5E6F70";
        assert_ne!(
            VinPseudonymiser::new("a").pseudonymise(vin),
            VinPseudonymiser::new("b").pseudonymise(vin)
        );
    }
}

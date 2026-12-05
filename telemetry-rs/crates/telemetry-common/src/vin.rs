//! VIN pseudonymisation, byte-identical to the Spark `VinPseudonymiser`:
//! `vin_id = lowercase hex(HMAC-SHA256(key, vin))[0:32]`.

use hmac::{Hmac, Mac};
use sha2::Sha256;

#[derive(Clone)]
pub struct VinPseudonymiser {
    mac: Hmac<Sha256>,
}

impl VinPseudonymiser {
    pub fn new(key: &str) -> Self {
        Self {
            mac: Hmac::<Sha256>::new_from_slice(key.as_bytes())
                .expect("HMAC accepts any key length"),
        }
    }

    pub fn vin_id(&self, vin: &str) -> String {
        let mut mac = self.mac.clone();
        mac.update(vin.as_bytes());
        let mut hex = hex::encode(mac.finalize().into_bytes());
        hex.truncate(32);
        hex
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_spark_test_vectors() {
        // Same vectors as telemetry-spark CommonSpec.
        let p = VinPseudonymiser::new("demo-only-not-a-secret-0123456789abcdef");
        assert_eq!(
            p.vin_id("ZZZH4FAT1NR6JVMDH"),
            "aaa56c91b4020d1ce75f60644591ab8f"
        );
        assert_eq!(
            VinPseudonymiser::new("k").vin_id("ZZZ00000000000000"),
            "e453b5a87de7bbb8a930d54db7bfb0cb"
        );
    }
}

//! End-of-replay sentinel: VIN `ZZZ00000000000000` with an event time in 2100. Stateful jobs must let it
//! advance their watermark; every job must drop the sentinel's own output.

pub const SENTINEL_VIN: &str = "ZZZ00000000000000";

pub fn is_sentinel(vin: &str) -> bool {
    vin == SENTINEL_VIN
}

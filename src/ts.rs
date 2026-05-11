//! Single source of truth for "now in unix milliseconds". Keeping it here
//! prevents `SystemTime::now()` calls from sprawling across the daemon and
//! makes mock-time injection trivial in a future cut.

use std::time::{SystemTime, UNIX_EPOCH};

pub fn ts_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

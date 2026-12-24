//! Receive clocks, and the few calendar conversions segment names need.

use std::time::{SystemTime, UNIX_EPOCH};

use rustix::time::{ClockId, clock_gettime};
use serde_json::{Value, json};

pub const NANOSECONDS: u64 = 1_000_000_000;

/// `(CLOCK_REALTIME, CLOCK_MONOTONIC)` in nanoseconds.
pub fn sample() -> (u64, u64) {
    let monotonic = clock_gettime(ClockId::Monotonic);
    (
        wall_ns(),
        monotonic.tv_sec as u64 * NANOSECONDS + monotonic.tv_nsec as u64,
    )
}

pub fn wall_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock is after 1970")
        .as_nanos() as u64
}

/// What the monotonic readings may be compared with; mirrors `splices/common/clock.py`.
pub fn scope(lane: &str) -> Result<Value, String> {
    if cfg!(target_os = "linux") {
        let path = "/proc/sys/kernel/random/boot_id";
        let id = std::fs::read_to_string(path).map_err(|e| format!("reading {path}: {e}"))?;
        return Ok(
            json!({"lane": lane, "clock": "CLOCK_MONOTONIC", "scope": "linux_boot", "scope_id": id.trim(),
                         "comparable_across_processes": true, "platform": "Linux"}),
        );
    }
    Ok(
        json!({"lane": lane, "clock": "monotonic", "scope": "process", "scope_id": random_hex(16),
              "comparable_across_processes": false, "platform": std::env::consts::OS}),
    )
}

pub fn random_hex(bytes: usize) -> String {
    let mut buffer = vec![0u8; bytes];
    getrandom::fill(&mut buffer).expect("the system provides randomness");
    buffer.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn window_start(now_ns: u64, seconds: u64) -> u64 {
    now_ns - now_ns % (seconds * NANOSECONDS)
}

/// `(YYYY-MM-DD, YYYYMMDDTHHMMSS000000)` of a whole-second UTC time.
pub fn stamp(ns: u64) -> (String, String) {
    let seconds = ns / NANOSECONDS;
    let (days, rest) = ((seconds / 86_400) as i64, seconds % 86_400);
    // Days since 1970 to a civil date, with years starting in March.
    let shifted = days + 719_468;
    let era = shifted / 146_097;
    let day_of_era = shifted % 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (
        format!("{year:04}-{month:02}-{day:02}"),
        format!(
            "{year:04}{month:02}{day:02}T{:02}{:02}{:02}000000",
            rest / 3600,
            rest / 60 % 60,
            rest % 60
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stamps_match_the_calendar() {
        for (seconds, day, name) in [
            (0, "1970-01-01", "19700101T000000000000"),
            (951_782_400, "2000-02-29", "20000229T000000000000"),
            (1_798_106_100, "2026-12-24", "20261224T095500000000"),
            (1_798_761_599, "2026-12-31", "20261231T235959000000"),
            (1_835_395_200, "2028-02-29", "20280229T000000000000"),
        ] {
            assert_eq!(
                stamp(seconds * NANOSECONDS),
                (day.to_owned(), name.to_owned())
            );
        }
    }
}

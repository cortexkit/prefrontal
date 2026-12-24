//! Rate limit for warnings that a periodic loop would repeat on every pass.
//!
//! A background pass (the inbox scheduler, the recovery cadence, a bus retry loop)
//! that fails for the same reason fails again on the next pass, every few seconds,
//! for as long as the cause lasts. Each such call site asks [`admit`] before it
//! writes: the first event for a cause is always written, repeats of that cause
//! within [`REPEAT_WINDOW`] are counted instead, and the first event after the window
//! is written again carrying how many repeats were held back in between.
//!
//! A "cause" is chosen by the call site: usually the thing that failed (a target, a
//! task) plus the error text, so a different failure, or the same failure for a
//! different target, is never held back behind an earlier one.

use std::{
    collections::HashMap,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

/// How long repeats of one cause stay quiet after it was written.
pub const REPEAT_WINDOW: Duration = Duration::from_secs(10 * 60);

/// Distinct causes remembered before quiet-but-expired ones are forgotten. A cause
/// forgotten this way is treated as new: its next event is written.
const MAX_REMEMBERED: usize = 4096;

/// Write a `tracing` event through [`admit`]:
/// `throttled!(warn, "site", cause; fields…, "message")`. The written event carries a
/// `held_back` field with the number of repeats not written since the last one.
#[macro_export]
macro_rules! throttled {
    ($level:ident, $site:expr, $cause:expr; $($arg:tt)+) => {
        if let Some(held_back) = $crate::log_throttle::admit($site, &$cause) {
            tracing::$level!(held_back, $($arg)+);
        }
    };
}
pub use crate::throttled;

/// Ask whether an event for `cause` at call site `site` should be written now.
///
/// Returns `Some(held_back)` to write it, where `held_back` counts the repeats of the
/// same cause not written since its last written event (0 for a first occurrence),
/// and `None` for a repeat inside [`REPEAT_WINDOW`]. Repeats held back after the
/// cause's last written event are reported only if the cause recurs once the window
/// has passed.
pub fn admit(site: &'static str, cause: &str) -> Option<u64> {
    static PROCESS: OnceLock<Throttle> = OnceLock::new();
    PROCESS
        .get_or_init(|| {
            prefrontal_core::held_memory::register(|report| {
                if let Some(throttle) = PROCESS.get() {
                    report.collection("log.throttle", &throttle.entries);
                }
            });
            Throttle::new(REPEAT_WINDOW)
        })
        .admit_at(site, cause, Instant::now())
}

struct Entry {
    written_at: Instant,
    held_back: u64,
}
prefrontal_core::held_bytes!(none: Entry);

pub struct Throttle {
    window: Duration,
    entries: Mutex<HashMap<(&'static str, String), Entry>>,
}

impl Throttle {
    pub fn new(window: Duration) -> Self {
        Self {
            window,
            entries: Mutex::default(),
        }
    }

    pub fn admit_at(&self, site: &'static str, cause: &str, now: Instant) -> Option<u64> {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let key = (site, cause.to_string());
        if let Some(entry) = entries.get_mut(&key) {
            if now.saturating_duration_since(entry.written_at) < self.window {
                entry.held_back += 1;
                return None;
            }
            let held_back = entry.held_back;
            *entry = Entry {
                written_at: now,
                held_back: 0,
            };
            return Some(held_back);
        }
        if entries.len() >= MAX_REMEMBERED {
            let window = self.window;
            entries.retain(|_, entry| now.saturating_duration_since(entry.written_at) < window);
            // Every remembered cause is still inside its window: write this event
            // but don't remember it, so the table never grows past its bound.
            if entries.len() >= MAX_REMEMBERED {
                return Some(0);
            }
        }
        entries.insert(
            key,
            Entry {
                written_at: now,
                held_back: 0,
            },
        );
        Some(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_occurrence_is_written_and_repeats_wait_out_the_window() {
        let throttle = Throttle::new(Duration::from_secs(600));
        let start = Instant::now();
        assert_eq!(
            throttle.admit_at("pass", "target-a: locked", start),
            Some(0)
        );
        for offset in [1, 30, 599] {
            assert_eq!(
                throttle.admit_at(
                    "pass",
                    "target-a: locked",
                    start + Duration::from_secs(offset)
                ),
                None
            );
        }
        // The first repeat after the window is written with the held-back count.
        assert_eq!(
            throttle.admit_at("pass", "target-a: locked", start + Duration::from_secs(600)),
            Some(3)
        );
        assert_eq!(
            throttle.admit_at("pass", "target-a: locked", start + Duration::from_secs(601)),
            None
        );
    }

    #[test]
    fn a_different_cause_or_site_is_never_held_back_by_another() {
        let throttle = Throttle::new(Duration::from_secs(600));
        let now = Instant::now();
        assert_eq!(throttle.admit_at("pass", "target-a: locked", now), Some(0));
        assert_eq!(throttle.admit_at("pass", "target-b: locked", now), Some(0));
        assert_eq!(throttle.admit_at("pass", "target-a: corrupt", now), Some(0));
        assert_eq!(throttle.admit_at("other", "target-a: locked", now), Some(0));
        assert_eq!(throttle.admit_at("pass", "target-a: locked", now), None);
    }

    #[test]
    fn a_full_table_forgets_only_expired_causes() {
        let throttle = Throttle::new(Duration::from_secs(600));
        let start = Instant::now();
        assert_eq!(throttle.admit_at("pass", "old", start), Some(0));
        let later = start + Duration::from_secs(601);
        for n in 1..MAX_REMEMBERED {
            assert_eq!(throttle.admit_at("pass", &n.to_string(), later), Some(0));
        }
        // The table is full; the expired "old" entry is dropped to make room and a
        // live entry is still remembered.
        assert_eq!(throttle.admit_at("pass", "new", later), Some(0));
        let entries = throttle.entries.lock().unwrap();
        assert_eq!(entries.len(), MAX_REMEMBERED);
        assert!(!entries.contains_key(&("pass", "old".to_string())));
        drop(entries);
        assert_eq!(throttle.admit_at("pass", "1", later), None);
    }

    #[test]
    fn a_table_full_of_live_causes_writes_new_causes_without_growing() {
        let throttle = Throttle::new(Duration::from_secs(600));
        let now = Instant::now();
        for n in 0..MAX_REMEMBERED {
            assert_eq!(throttle.admit_at("pass", &n.to_string(), now), Some(0));
        }
        // No entry has expired, so a new cause is written but not remembered.
        assert_eq!(throttle.admit_at("pass", "new", now), Some(0));
        assert_eq!(throttle.admit_at("pass", "new", now), Some(0));
        assert_eq!(throttle.entries.lock().unwrap().len(), MAX_REMEMBERED);
    }
}

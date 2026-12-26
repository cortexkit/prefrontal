//! How long the computer was awake between two moments.
//!
//! The moments that core keeps are wall-clock times, and the wall clock goes on while the computer
//! sleeps. A limit that counts from such a moment leaves the sleep out, because nobody could meet
//! it then. `Instant` can't tell how long that was: it stands still during sleep on macOS and
//! Linux, but goes on on Windows. A timer that runs all the time can, by the gaps between its
//! passes.

use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use std::sync::{Mutex, MutexGuard};

/// Passes further apart than this mean that the computer slept in between. The timer is due at
/// least once a minute and waits for nothing else.
const LONGEST_PAUSE_MS: i64 = 3 * 60_000;
/// How many sleeps are kept, the newest ones.
const KEPT_SLEEPS: usize = 16;
const CONFIG_KEY: &str = "computer_sleeps";

pub struct AwakeTime {
    state: Mutex<State>,
}

struct State {
    last_pass: Option<i64>,
    /// Start and end of each sleep, oldest first. No two overlap.
    sleeps: Vec<(i64, i64)>,
}

impl State {
    /// The sleep that ended by `now` and that no pass has noted yet.
    fn unnoted(&self, now: i64) -> Option<(i64, i64)> {
        self.last_pass
            .filter(|last| now.saturating_sub(*last) > LONGEST_PAUSE_MS)
            .map(|last| (last, now))
    }
}

impl AwakeTime {
    /// Start with the sleeps that an earlier run of core stored, because stored moments outlive
    /// a restart.
    pub fn load(store: &AlfonsoCoreStore) -> Self {
        let sleeps = store
            .load_module_config(CONFIG_KEY)
            .ok()
            .flatten()
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default();
        Self {
            state: Mutex::new(State {
                last_pass: None,
                sleeps,
            }),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("awake time poisoned")
    }

    /// Note that the timer runs. Only a sleep since its last pass is written to the store.
    pub fn note_pass(&self, store: &AlfonsoCoreStore, now: i64) {
        let sleeps = {
            let mut state = self.state();
            let slept = state.unnoted(now);
            state.last_pass = Some(now);
            let Some((from, to)) = slept else {
                return;
            };
            match state.sleeps.last_mut() {
                // The computer woke for less than a pass, as laptops do at night.
                Some(last) if last.1 == from => last.1 = to,
                _ => state.sleeps.push((from, to)),
            }
            let surplus = state.sleeps.len().saturating_sub(KEPT_SLEEPS);
            state.sleeps.drain(..surplus);
            serde_json::json!(state.sleeps).to_string()
        };
        if let Err(error) = store.save_module_config(CONFIG_KEY, &sleeps, now) {
            tracing::warn!(%error, "a sleep of the computer could not be stored");
        }
    }

    /// The known sleeps up to `now`, including one that no pass has noted yet: a caller may run
    /// before the timer does after the computer wakes.
    pub fn sleeps(&self, now: i64) -> Vec<(i64, i64)> {
        let state = self.state();
        let mut sleeps = state.sleeps.clone();
        sleeps.extend(state.unnoted(now));
        sleeps
    }

    /// The time from `since` to `now` without the computer's sleep.
    pub fn awake_between(&self, since: i64, now: i64) -> i64 {
        let slept: i64 = self
            .sleeps(now)
            .into_iter()
            .map(|(from, to)| (to.min(now) - from.max(since)).max(0))
            .sum();
        now.saturating_sub(since) - slept
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    const MINUTE: i64 = 60_000;
    const HOUR: i64 = 60 * MINUTE;
    const T: i64 = 1_800_000_000_000;

    fn store(scratch: &ScratchDir) -> AlfonsoCoreStore {
        open_migrated_for_tests(&dev_descriptor(
            "awake-time",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
    }

    #[test]
    fn only_long_pauses_between_passes_count_as_sleep_and_survive_a_restart() {
        let scratch = ScratchDir::new("awake-time");
        let store = store(&scratch);
        let awake = AwakeTime::load(&store);
        awake.note_pass(&store, T);
        awake.note_pass(&store, T + 3 * MINUTE);
        assert!(store.load_module_config(CONFIG_KEY).unwrap().is_none());
        let asleep = T + 3 * MINUTE;
        let woke = asleep + 8 * HOUR;

        // Before and after the first pass that follows the sleep.
        assert_eq!(awake.awake_between(T, woke), 3 * MINUTE);
        awake.note_pass(&store, woke);
        for awake in [&awake, &AwakeTime::load(&store)] {
            let now = woke + 2 * MINUTE;
            assert_eq!(awake.awake_between(T, now), 5 * MINUTE);
            assert_eq!(awake.awake_between(asleep + HOUR, now), 2 * MINUTE);
            assert_eq!(awake.awake_between(woke + MINUTE, now), MINUTE);
            assert_eq!(awake.awake_between(now, woke), -2 * MINUTE);
        }
    }

    #[test]
    fn the_newest_sleeps_are_kept_and_a_short_waking_joins_two() {
        let scratch = ScratchDir::new("awake-time-kept");
        let store = store(&scratch);
        let awake = AwakeTime::load(&store);
        // One pass in each of these wakings, so the sleeps touch.
        for hour in 0..3 {
            awake.note_pass(&store, T + hour * HOUR);
        }
        assert_eq!(awake.sleeps(T + 2 * HOUR), [(T, T + 2 * HOUR)]);
        let days = KEPT_SLEEPS as i64 + 2;
        for day in 1..=days {
            awake.note_pass(&store, T + 24 * day * HOUR);
            awake.note_pass(&store, T + 24 * day * HOUR + MINUTE);
        }
        let now = T + 24 * days * HOUR + MINUTE;
        let kept = awake.sleeps(now);
        assert_eq!(kept.len(), KEPT_SLEEPS);
        assert_eq!(kept[KEPT_SLEEPS - 1].1, now - MINUTE);
        assert_eq!(AwakeTime::load(&store).sleeps(now), kept);
    }
}

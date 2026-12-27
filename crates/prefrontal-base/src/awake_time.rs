//! How long the computer was awake between two moments.
//!
//! The moments that core keeps are wall-clock times, and the wall clock goes on while the computer
//! sleeps. A limit that counts from such a moment leaves the sleep out, because nobody could meet
//! it then. `Instant` can't tell how long that was: it stands still during sleep on macOS and
//! Linux, but goes on on Windows. A timer that runs all the time can, by the gaps between its
//! passes.

use crate::routing_wait::{RoutingWait, ROUTING_OUTAGE, ROUTING_OUTAGE_LIMIT_MS};
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_store::{
    change_feed::COMPUTER_SLEEPS_KEY, AlfonsoCoreStore, LONGEST_AWAKE_PASS_GAP_MS,
};
use serde::{Deserialize, Serialize};
use std::sync::{Mutex, MutexGuard};

/// Passes further apart than this mean that the computer slept in between. The timer is due
/// every 30 seconds and does nothing but note its passes.
const LONGEST_PAUSE_MS: i64 = LONGEST_AWAKE_PASS_GAP_MS;
/// How many sleeps are kept, the newest ones.
const KEPT_SLEEPS: usize = 16;
/// How often the moment of the last pass is stored. After a start, up to this much waking time
/// counts as sleep, which only makes a limit a little longer.
const STORE_PASS_EVERY_MS: i64 = 10 * 60_000;

pub struct AwakeTime {
    state: Mutex<State>,
}

/// What outlives a restart.
#[derive(Serialize, Deserialize)]
struct Stored {
    last_pass: i64,
    sleeps: Vec<(i64, i64)>,
}

struct State {
    started: Option<i64>,
    last_pass: Option<i64>,
    /// The last pass that was written to the store.
    stored_pass: Option<i64>,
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

    /// Whether the pass at `now` is due to be stored. It is after a clock that was set back, too.
    fn store_due(&self, now: i64) -> bool {
        self.stored_pass
            .is_none_or(|at| !(at..at.saturating_add(STORE_PASS_EVERY_MS)).contains(&now))
    }
}

impl AwakeTime {
    /// Start with what an earlier run of core stored, because stored moments outlive a restart.
    /// The time since its last pass then counts as sleep: the computer or core was switched off.
    pub fn load(store: &AlfonsoCoreStore) -> Self {
        let raw = store.load_module_config(COMPUTER_SLEEPS_KEY).ok().flatten();
        let raw = raw.as_deref().unwrap_or("[]");
        // Earlier versions stored the bare list of sleeps.
        let (last_pass, sleeps) = match serde_json::from_str::<Vec<(i64, i64)>>(raw) {
            Ok(sleeps) => (None, sleeps),
            Err(_) => serde_json::from_str::<Stored>(raw)
                .map(|stored| (Some(stored.last_pass), stored.sleeps))
                .unwrap_or_default(),
        };
        // A version that kept no last pass still noted when it last heard from Fonsos and
        // Projects, which it asked every half minute.
        let last_pass = last_pass.or_else(|| {
            let heard = store.last_heard_from_projects().ok().flatten()?;
            Some(sleeps.last().map_or(heard, |&(_, woke)| heard.max(woke)))
        });
        // The pass is stored only every ten minutes. The store's own time is newer after a crash,
        // and so less of the time before it counts as sleep.
        let last_pass = last_pass.map(|pass| {
            let time = store.store_time().ok().flatten();
            time.map_or(pass, |time| time.at.max(pass))
        });
        Self {
            state: Mutex::new(State {
                started: None,
                last_pass,
                stored_pass: last_pass,
                sleeps,
            }),
        }
    }

    /// Call once when core starts. Without a last pass nobody knows since when core was stopped.
    /// All time since the last known sleep then counts as sleep, because a limit may be longer
    /// but must not end early.
    pub fn note_start(&self, store: &AlfonsoCoreStore, now: i64) {
        {
            let mut state = self.state();
            state.started = Some(now);
            if state.last_pass.is_none() {
                state.last_pass = Some(state.sleeps.last().map_or(0, |(_, woke)| *woke));
            }
        }
        self.note_pass_inner(store, now, true);
    }

    /// Call when core stops, so that a restart counts only the time in which core didn't run.
    pub fn note_stop(&self, store: &AlfonsoCoreStore, now: i64) {
        self.state().stored_pass = None;
        self.note_pass(store, now);
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("awake time poisoned")
    }

    /// Note that the timer runs. A sleep since its last pass is written to the store at once, the
    /// pass itself only now and then.
    pub fn note_pass(&self, store: &AlfonsoCoreStore, now: i64) {
        store.automatic_work_wait_until(now);
        self.note_pass_inner(store, now, false);
    }

    fn note_pass_inner(&self, store: &AlfonsoCoreStore, now: i64, starting: bool) {
        let stored = {
            let mut state = self.state();
            let slept = if starting {
                state
                    .last_pass
                    .filter(|last| *last < now)
                    .map(|last| (last, now))
            } else {
                state.unnoted(now)
            };
            state.last_pass = Some(now);
            if slept.is_none() && !state.store_due(now) {
                store.record_head_awake_clock(state.started, now, &state.sleeps);
                return;
            }
            state.stored_pass = Some(now);
            if let Some((from, to)) = slept {
                match state.sleeps.last_mut() {
                    // Closed laptops wake for a minute or two again and again. Each such waking as
                    // an entry of its own would push the real sleeps out of the list, and a few
                    // minutes too many are harmless in every limit.
                    Some(last) if (0..=LONGEST_PAUSE_MS).contains(&(from - last.1)) => last.1 = to,
                    _ => state.sleeps.push((from, to)),
                }
                let surplus = state.sleeps.len().saturating_sub(KEPT_SLEEPS);
                state.sleeps.drain(..surplus);
            }
            store.record_head_awake_clock(state.started, now, &state.sleeps);
            serde_json::json!(Stored {
                last_pass: now,
                sleeps: state.sleeps.clone(),
            })
            .to_string()
        };
        if let Err(error) = store.save_module_config(COMPUTER_SLEEPS_KEY, &stored, now) {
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

    /// `now`, but without the time that the computer slept since `since`.
    pub fn clock_since(&self, since: i64, now: i64) -> i64 {
        since.saturating_add(self.awake_between(since, now))
    }

    /// [`Self::clock_since`] the start of the outage of Routing that `wait` waits for. The wait's
    /// deadline is on this clock: nobody could ask Routing during the sleep, so nothing may fail
    /// right after it.
    pub fn outage_clock(&self, wait: &RoutingWait, now: i64) -> i64 {
        if wait.reason != ROUTING_OUTAGE {
            return now;
        }
        self.clock_since(wait.deadline.saturating_sub(ROUTING_OUTAGE_LIMIT_MS), now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::{
        background_pass::PassOwner, dev_descriptor, open_migrated_for_tests, ScratchDir,
    };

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
    fn the_time_switched_off_counts_as_sleep() {
        let scratch = ScratchDir::new("awake-time-off");
        let store = store(&scratch);
        let awake = AwakeTime::load(&store);
        for pass in 0..=50 {
            awake.note_pass(&store, T + pass * MINUTE / 2);
        }
        // The last pass ran after 25 minutes, and the one after 20 minutes was stored.
        let started = T + 25 * MINUTE + 8 * HOUR;
        let awake = AwakeTime::load(&store);
        assert_eq!(awake.awake_between(T, started), 20 * MINUTE);
        awake.note_pass(&store, started);
        assert_eq!(awake.awake_between(T, started + MINUTE), 21 * MINUTE);
        // After an orderly stop the time is known exactly, and a quick restart is no sleep.
        awake.note_pass(&store, started + 5 * MINUTE);
        awake.note_stop(&store, started + 5 * MINUTE + 1_000);
        let restarted = started + 6 * MINUTE;
        assert_eq!(
            AwakeTime::load(&store).sleeps(restarted),
            awake.sleeps(started)
        );
    }

    #[test]
    fn after_a_crash_the_stores_own_time_says_how_long_core_ran() {
        let scratch = ScratchDir::new("awake-time-crash");
        let store = store(&scratch);
        AwakeTime::load(&store).note_pass(&store, T);
        store.note_store_time(None, T + 9 * MINUTE, None).unwrap();
        let started = T + 12 * MINUTE;
        let awake = AwakeTime::load(&store);
        awake.note_start(&store, started);
        assert_eq!(awake.sleeps(started), [(T + 9 * MINUTE, started)]);
    }

    #[test]
    fn the_bare_list_of_an_earlier_version_is_still_read() {
        let scratch = ScratchDir::new("awake-time-list");
        let store = store(&scratch);
        let list = serde_json::json!([[T, T + HOUR]]).to_string();
        store
            .save_module_config(COMPUTER_SLEEPS_KEY, &list, T)
            .unwrap();
        assert_eq!(
            AwakeTime::load(&store).sleeps(T + 9 * HOUR),
            [(T, T + HOUR)]
        );
    }

    /// A version without the last pass left a limit that started one minute before it stopped.
    #[test]
    fn the_first_start_without_a_last_pass_counts_the_gap_as_sleep() {
        let started = T + 20 * MINUTE;
        for (name, sleeps) in [("none", None), ("list", Some([[T - 9 * HOUR, T - HOUR]]))] {
            let scratch = ScratchDir::new(&format!("awake-time-first-{name}"));
            let store = store(&scratch);
            if let Some(sleeps) = sleeps {
                let list = serde_json::json!(sleeps).to_string();
                store
                    .save_module_config(COMPUTER_SLEEPS_KEY, &list, T)
                    .unwrap();
            }
            let awake = AwakeTime::load(&store);
            awake.note_start(&store, started);
            for awake in [&awake, &AwakeTime::load(&store)] {
                assert_eq!(awake.awake_between(T, started + MINUTE), MINUTE, "{name}");
            }
            // A restart is a known gap, even if it is shorter than a missed-pass gap.
            let next = AwakeTime::load(&store);
            next.note_start(&store, started + 2 * MINUTE);
            assert_eq!(next.awake_between(started, started + 2 * MINUTE), 0);
        }
    }

    #[test]
    fn the_last_answer_from_projects_says_when_an_earlier_version_stopped() {
        let scratch = ScratchDir::new("awake-time-heard");
        let store = store(&scratch);
        store.set_last_heard_from_projects_for_test(T);
        let started = T + 20 * MINUTE;
        let awake = AwakeTime::load(&store);
        awake.note_start(&store, started);
        assert_eq!(awake.sleeps(started), [(T, started)]);
        assert_eq!(awake.awake_between(T - HOUR, started), HOUR);
    }

    /// The passes over the inbox and the reviews run again after a change of the settings, which
    /// are in the same table.
    #[test]
    fn storing_a_pass_wakes_no_reader_of_the_settings() {
        let scratch = ScratchDir::new("awake-time-quiet");
        let store = store(&scratch);
        let revisions = || {
            [PassOwner::Inbox, PassOwner::Consult]
                .map(|owner| store.background_pass_checkpoint(owner).unwrap().revision)
        };
        let before = revisions();
        let awake = AwakeTime::load(&store);
        awake.note_pass(&store, T);
        awake.note_pass(&store, T + HOUR);
        assert!(store
            .load_module_config(COMPUTER_SLEEPS_KEY)
            .unwrap()
            .is_some());
        assert_eq!(revisions(), before);
        store.save_module_config("artifacts", "{}", T).unwrap();
        assert_eq!(revisions(), before.map(|revision| revision + 1));
    }

    #[test]
    fn a_night_of_short_wakings_stays_one_sleep() {
        let scratch = ScratchDir::new("awake-time-wakings");
        let store = store(&scratch);
        let awake = AwakeTime::load(&store);
        let mut now = T;
        awake.note_pass(&store, now);
        for _ in 0..40 {
            now += HOUR;
            for _ in 0..3 {
                awake.note_pass(&store, now);
                now += MINUTE / 2;
            }
        }
        // Less than the forty wakings together, and no sleep fell out of the list.
        let counted = awake.awake_between(T, now);
        assert!(counted <= 40 * MINUTE, "{counted}");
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
            // Awake for longer than a short waking.
            awake.note_pass(&store, T + 24 * day * HOUR + 2 * MINUTE);
            awake.note_pass(&store, T + 24 * day * HOUR + 4 * MINUTE);
        }
        let now = T + 24 * days * HOUR + 4 * MINUTE;
        let kept = awake.sleeps(now);
        assert_eq!(kept.len(), KEPT_SLEEPS);
        assert_eq!(kept[KEPT_SLEEPS - 1].1, now - 4 * MINUTE);
        // The last sleep was stored when it ended.
        let woke = now - 4 * MINUTE;
        assert_eq!(AwakeTime::load(&store).sleeps(woke), kept);
    }
}

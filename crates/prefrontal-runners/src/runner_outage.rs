//! Runner outages the daemon reports, and the pauses at a spend limit that a task records.

use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::spending_wait::SpendingWait;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunnerRecovery {
    ExpectedBack,
    Gone,
}

#[derive(Clone, Copy, Debug)]
pub struct RunnerOutage {
    pub since: i64,
    last_failure: i64,
    pub recovery: RunnerRecovery,
}

impl RunnerOutage {
    pub fn is_gone(self) -> bool {
        self.recovery == RunnerRecovery::Gone
    }
}

type Streaks = BTreeMap<String, RunnerOutage>;

static OUTAGES: LazyLock<Mutex<BTreeMap<PathBuf, Streaks>>> = LazyLock::new(Mutex::default);

/// Connections opened separately against the same daemon share an outage streak.
/// A scripted transport without a daemon has its own isolated streaks.
#[derive(Default)]
pub struct OutageTracker {
    connection: Option<PathBuf>,
    isolated: Mutex<Streaks>,
}

impl OutageTracker {
    pub fn for_connection(connection: &Path) -> Self {
        Self {
            connection: Some(connection.to_owned()),
            ..Self::default()
        }
    }

    pub fn since(connection: &Path, runner: &str) -> Option<RunnerOutage> {
        OUTAGES
            .lock()
            .unwrap()
            .get(connection)?
            .get(runner)
            .copied()
    }

    pub fn current(&self, runner: &str) -> Option<RunnerOutage> {
        match &self.connection {
            Some(connection) => Self::since(connection, runner),
            None => self.isolated.lock().unwrap().get(runner).copied(),
        }
    }

    pub fn observe(&self, runner: &str, recovery: Option<RunnerRecovery>) {
        self.record(runner, recovery, crate::clock::now_ms(), i64::MAX);
    }

    /// Record a failure at `now`. If the last one is longer ago than `over_after_ms`, that
    /// outage is over and this failure starts a new one: nothing else may have reported the end.
    pub fn mark_expected_back(&self, runner: &str, now: i64, over_after_ms: i64) -> RunnerOutage {
        self.record(
            runner,
            Some(RunnerRecovery::ExpectedBack),
            now,
            over_after_ms,
        )
        .expect("recording a recovery verdict returns the outage")
    }

    fn record(
        &self,
        runner: &str,
        recovery: Option<RunnerRecovery>,
        now: i64,
        over_after_ms: i64,
    ) -> Option<RunnerOutage> {
        fn update(
            streaks: &mut Streaks,
            runner: &str,
            recovery: Option<RunnerRecovery>,
            now: i64,
            over_after_ms: i64,
        ) -> Option<RunnerOutage> {
            if let Some(recovery) = recovery {
                let outage = streaks
                    .entry(runner.to_owned())
                    .or_insert_with(|| RunnerOutage {
                        since: now,
                        last_failure: now,
                        recovery,
                    });
                if now.saturating_sub(outage.last_failure) > over_after_ms {
                    outage.since = now;
                }
                outage.last_failure = now;
                outage.recovery = recovery;
                Some(*outage)
            } else {
                streaks.remove(runner);
                None
            }
        }
        if let Some(connection) = &self.connection {
            let mut outages = OUTAGES.lock().unwrap();
            if recovery.is_some() {
                update(
                    outages.entry(connection.clone()).or_default(),
                    runner,
                    recovery,
                    now,
                    over_after_ms,
                )
            } else {
                if let Some(streaks) = outages.get_mut(connection) {
                    update(streaks, runner, None, now, over_after_ms);
                    if streaks.is_empty() {
                        outages.remove(connection);
                    }
                }
                None
            }
        } else {
            update(
                &mut self.isolated.lock().unwrap(),
                runner,
                recovery,
                now,
                over_after_ms,
            )
        }
    }
}

pub const SPEND_LIMIT_PAUSE: &str = "spend_limit_pause";

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SpendingWaitPause {
    pub session_id: String,
    pub run_id: String,
    pub since_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
}

pub fn spending_wait_for_task(
    task: &ManagerTaskRecord,
) -> Option<(SpendingWait, SpendingWaitPause)> {
    if task.finalized_at.is_some()
        || task
            .task_state
            .as_deref()
            .is_some_and(crate::state_token::is_terminal_stored_state)
    {
        return None;
    }
    let progress: serde_json::Value = serde_json::from_str(task.progress_json.as_deref()?).ok()?;
    SpendingWait::all().find_map(|wait| {
        let pause: SpendingWaitPause =
            serde_json::from_value(progress.get(wait.progress_key())?.clone()).ok()?;
        (task.session_id.as_deref() == Some(pause.session_id.as_str())).then_some((wait, pause))
    })
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SpendLimitPause {
    pub session_id: String,
    pub run_id: Option<String>,
    pub since_ms: i64,
    pub detail: Option<cortexkit_role_budget::SpendLimitReached>,
}

pub fn spend_limit_for_task(task: &ManagerTaskRecord) -> Option<SpendLimitPause> {
    let progress = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok());
    spend_limit_for_task_from(task, progress.as_ref())
}

pub fn spend_limit_for_task_from(
    task: &ManagerTaskRecord,
    progress: Option<&serde_json::Value>,
) -> Option<SpendLimitPause> {
    if task.finalized_at.is_some() {
        return None;
    }
    spend_limit_from_progress(
        task.task_state.as_deref(),
        task.session_id.as_deref(),
        progress,
    )
}

pub fn spend_limit_from_progress(
    state: Option<&str>,
    session: Option<&str>,
    progress: Option<&serde_json::Value>,
) -> Option<SpendLimitPause> {
    if state.is_some_and(crate::state_token::is_terminal_stored_state) {
        return None;
    }
    let pause: SpendLimitPause =
        serde_json::from_value(progress?.get(SPEND_LIMIT_PAUSE)?.clone()).ok()?;
    (session == Some(pause.session_id.as_str())).then_some(pause)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_long_after_the_last_one_starts_a_new_outage() {
        let tracker = OutageTracker::default();
        let since = |now| tracker.mark_expected_back("routing", now, 900).since;
        assert_eq!(since(1_000), 1_000);
        // Failures that follow each other keep the start, however long that lasts.
        assert_eq!(since(1_900), 1_000);
        assert_eq!(since(2_800), 1_000);
        assert_eq!(since(3_701), 3_701);
    }
}

//! Each background owner runs at most one pass at a time. Notifications reduce latency;
//! the post-commit revision and boot/ten-minute repair sweeps establish correctness.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::{
    background_pass::{PassOwner, SAFETY_SWEEP_MS},
    AlfonsoCoreStore,
};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::sync::Notify;

// Match the retired thirty-second timer's worst-case scan cadence. Coalesce
// table-level feed changes so ordinary fleet traffic cannot make scans more
// frequent; deadlines, boot and safety sweeps still bypass this input window.
const CONSULT_CHANGE_COALESCE_MS: i64 = 30_000;

// The inbox scheduler already treats a completed pass as current for two
// seconds (`inbox::scheduler::COALESCE_MS`). Input-driven passes use the same
// window: a busy fleet commits many inbox inputs a second (runner
// observations, receipts, room posts), and each pass re-reads every pending
// item. Deadlines and the next-step deliveries of the runner wake listener do
// not wait for this window.
const INBOX_CHANGE_COALESCE_MS: i64 = 2_000;
pub const PASS_ERROR_RETRY_MS: i64 = 30_000;

fn change_coalesce_ms(owner: PassOwner) -> Option<i64> {
    match owner {
        PassOwner::Consult => Some(CONSULT_CHANGE_COALESCE_MS),
        PassOwner::Inbox => Some(INBOX_CHANGE_COALESCE_MS),
        _ => None,
    }
}

pub struct OwnerLoop {
    owner: PassOwner,
    safety_at: i64,
    retry_at: i64,
    attempted_revision: Option<i64>,
    passes: u64,
    elapsed_ms: u64,
    input_not_before: i64,
    last_wall_ms: i64,
}

impl OwnerLoop {
    pub fn new(owner: PassOwner) -> Self {
        Self {
            owner,
            safety_at: i64::MIN,
            retry_at: i64::MIN,
            attempted_revision: None,
            passes: 0,
            elapsed_ms: 0,
            input_not_before: i64::MIN,
            last_wall_ms: i64::MIN,
        }
    }

    fn observe_wall_clock(&mut self, now: i64) {
        if now < self.last_wall_ms {
            // These gates measure delays, unlike the stored deadline. A clock
            // correction must not make any of those delays longer.
            for gate in [
                &mut self.input_not_before,
                &mut self.safety_at,
                &mut self.retry_at,
            ] {
                *gate = now.saturating_add(gate.saturating_sub(self.last_wall_ms));
            }
        }
        self.last_wall_ms = now;
    }

    /// The caller supplies one clock value for both admission and its pass.
    /// Completion acknowledges only the captured input revision.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn run_if_due<F, Fut>(
        &mut self,
        store: &AlfonsoCoreStore,
        now: i64,
        pass: F,
    ) -> Result<bool, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<i64>, String>>,
    {
        self.run_if_due_with_clock(store, now, pass, || now).await
    }

    async fn run_if_due_with_clock<F, Fut, Clock>(
        &mut self,
        store: &AlfonsoCoreStore,
        now: i64,
        pass: F,
        clock: Clock,
    ) -> Result<bool, String>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<i64>, String>>,
        Clock: Fn() -> i64,
    {
        self.observe_wall_clock(now);
        let checkpoint = store
            .background_pass_checkpoint(self.owner)
            .map_err(|e| e.to_string())?;
        let changed = self
            .attempted_revision
            .is_some_and(|revision| revision != checkpoint.revision);
        let clock_due = now >= self.retry_at && checkpoint.next_due_ms.is_some_and(|at| at <= now);
        if now < self.input_not_before && now < self.safety_at && !clock_due {
            return Ok(false);
        }
        if (now < self.retry_at && !changed) || (now < self.safety_at && !checkpoint.due(now)) {
            return Ok(false);
        }
        self.attempted_revision = Some(checkpoint.revision);
        let started = std::time::Instant::now();
        self.passes = self.passes.saturating_add(1);
        let result = pass().await;
        let completed = clock();
        self.observe_wall_clock(completed);
        let now = now.min(completed);
        if let Some(window) = change_coalesce_ms(self.owner) {
            self.input_not_before = completed.saturating_add(window);
        }
        self.elapsed_ms = self
            .elapsed_ms
            .saturating_add(started.elapsed().as_millis().min(u64::MAX as u128) as u64);
        match result {
            Ok(deadline) => {
                if let Err(error) =
                    store.background_pass_finished(self.owner, checkpoint, deadline, completed)
                {
                    self.retry_at = now.saturating_add(PASS_ERROR_RETRY_MS);
                    return Err(error.to_string());
                }
                self.safety_at = now.saturating_add(SAFETY_SWEEP_MS);
                self.retry_at = i64::MIN;
                Ok(true)
            }
            Err(error) => {
                self.retry_at = now.saturating_add(PASS_ERROR_RETRY_MS);
                if self.owner == PassOwner::Consult {
                    self.safety_at = now.saturating_add(SAFETY_SWEEP_MS);
                }
                Err(error)
            }
        }
    }

    fn sleep_ms(&mut self, store: &AlfonsoCoreStore, now: i64) -> Result<u64, String> {
        self.observe_wall_clock(now);
        let checkpoint = store
            .background_pass_checkpoint(self.owner)
            .map_err(|e| e.to_string())?;
        let changed = self
            .attempted_revision
            .is_some_and(|revision| revision != checkpoint.revision);
        let retry_at = if changed { i64::MIN } else { self.retry_at };
        let input_at = if checkpoint.revision != checkpoint.processed_revision {
            now.max(self.input_not_before)
        } else {
            i64::MAX
        };
        let at = input_at
            .min(
                checkpoint
                    .next_due_ms
                    .unwrap_or(i64::MAX)
                    .max(self.retry_at),
            )
            .min(self.safety_at)
            .max(retry_at);
        Ok(at.saturating_sub(now).max(0) as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn store() -> AlfonsoCoreStore {
        let dir = prefrontal_core_store::ScratchDir::new("background-owner");
        let desc = prefrontal_core_store::dev_descriptor(
            "background-owner-tests",
            dir.join("store.db").to_string_lossy(),
        );
        prefrontal_core_store::open_migrated_for_tests(&desc)
            .unwrap()
            .with_test_scratch(dir)
    }

    #[tokio::test(start_paused = true)]
    async fn consult_change_window_starts_at_pass_end_and_never_delays_a_clock() {
        let store = store();
        let mut owner = OwnerLoop::new(PassOwner::Consult);
        let start = tokio::time::Instant::now();
        let clock = || start.elapsed().as_millis() as i64;
        owner
            .run_if_due_with_clock(
                &store,
                0,
                || async {
                    tokio::time::advance(Duration::from_millis(7_000)).await;
                    store.background_pass_changed(PassOwner::Consult).unwrap();
                    Ok(Some(8_000))
                },
                clock,
            )
            .await
            .unwrap();
        assert_eq!(
            owner.input_not_before, 37_000,
            "coalescing starts at completion, not admission"
        );
        assert_eq!(
            owner.sleep_ms(&store, 7_000).unwrap(),
            1_000,
            "a raced input cannot hide the known clock"
        );
        tokio::time::advance(Duration::from_millis(1_000)).await;
        assert!(owner
            .run_if_due_with_clock(&store, clock(), || async { Ok(None) }, clock)
            .await
            .unwrap());
        store.background_pass_changed(PassOwner::Consult).unwrap();
        assert_eq!(owner.sleep_ms(&store, clock()).unwrap(), 30_000);
        tokio::time::advance(Duration::from_millis(29_999)).await;
        assert!(!owner
            .run_if_due_with_clock(&store, clock(), || async { Ok(None) }, clock)
            .await
            .unwrap());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(owner
            .run_if_due_with_clock(&store, clock(), || async { Ok(None) }, clock)
            .await
            .unwrap());
        tokio::time::advance(Duration::from_millis(60_000)).await;
        assert!(!owner
            .run_if_due_with_clock(&store, clock(), || async { Ok(None) }, clock)
            .await
            .unwrap());
        store.background_pass_changed(PassOwner::Consult).unwrap();
        assert!(
            owner
                .run_if_due_with_clock(&store, clock(), || async { Ok(None) }, clock)
                .await
                .unwrap(),
            "the first input after a quiet window is immediately eligible"
        );
        tokio::time::advance(Duration::from_millis(SAFETY_SWEEP_MS as u64)).await;
        assert!(owner
            .run_if_due_with_clock(&store, clock(), || async { Ok(None) }, clock)
            .await
            .unwrap());
        let mut reboot = OwnerLoop::new(PassOwner::Consult);
        assert!(reboot
            .run_if_due_with_clock(&store, clock(), || async { Ok(None) }, clock)
            .await
            .unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn consult_change_burst_of_600_commits_runs_two_passes_per_minute() {
        let store = store();
        let mut owner = OwnerLoop::new(PassOwner::Consult);
        owner
            .run_if_due(&store, 0, || async { Ok(None) })
            .await
            .unwrap();
        let mut feed_passes = 0;
        for commit in 1..=600 {
            let now = commit * 100;
            store.background_pass_changed(PassOwner::Consult).unwrap();
            feed_passes += usize::from(
                owner
                    .run_if_due(&store, now, || async { Ok(None) })
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(feed_passes, 2);
    }

    /// Commits to a table the campaign maintenance pass does not read
    /// (`agent_placement`, which the inbox and consult owners watch) must not run
    /// it. While inbox, room and agent tables were its inputs, 200 such commits
    /// ran 200 passes.
    #[tokio::test(start_paused = true)]
    async fn campaign_maintenance_runs_no_pass_for_commits_it_does_not_read() {
        let store = Arc::new(store());
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let task = tokio::spawn(serve(
            Arc::clone(&store),
            PassOwner::CampaignMaintenance,
            move || {
                count.fetch_add(1, Ordering::SeqCst);
                async { Ok(None) }
            },
        ));
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "the boot pass runs");
        for index in 0..200 {
            store
                .with_board_write_for_test(|conn| {
                    conn.execute(
                        "INSERT INTO agent_placement(project_id,workspace_id,roots_json) VALUES(?1,'ws','[]')",
                        [format!("project-{index}")],
                    )
                })
                .unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "commits the pass does not read run no pass"
        );
        store
            .background_pass_changed(PassOwner::CampaignMaintenance)
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "an input change still runs one pass"
        );
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn consult_input_after_failure_obeys_the_change_window_without_busy_sleeping() {
        let store = store();
        let mut owner = OwnerLoop::new(PassOwner::Consult);
        owner
            .run_if_due(&store, 0, || async { Err("offline".into()) })
            .await
            .unwrap_err();
        store.background_pass_changed(PassOwner::Consult).unwrap();
        assert!(!owner
            .run_if_due(&store, 1_000, || async { Ok(None) })
            .await
            .unwrap());
        assert_eq!(owner.sleep_ms(&store, 1_000).unwrap(), 29_000);
        assert!(owner
            .run_if_due(&store, 30_000, || async { Ok(None) })
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn inbox_pass_counter_is_unchanged_until_revision_deadline_or_safety() {
        let store = store();
        let mut owner = OwnerLoop::new(PassOwner::Inbox);
        let calls = AtomicUsize::new(0);
        for now in [0, 1, 30_000, 60_000, 599_999, 600_000] {
            owner
                .run_if_due(&store, now, || async {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(None)
                })
                .await
                .unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        store.background_pass_changed(PassOwner::Inbox).unwrap();
        // An input waits out the input window that began when the previous
        // pass ended at 600_000.
        assert!(!owner
            .run_if_due(&store, 601_999, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            })
            .await
            .unwrap());
        owner
            .run_if_due(&store, 602_000, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(Some(602_100))
            })
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        for now in [602_001, 602_099, 602_100] {
            owner
                .run_if_due(&store, now, || async {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(None)
                })
                .await
                .unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        let mut reboot = OwnerLoop::new(PassOwner::Inbox);
        reboot
            .run_if_due(&store, 602_101, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            })
            .await
            .unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            5,
            "boot must repair even an acknowledged owner"
        );
    }

    #[tokio::test]
    async fn inbox_input_window_recovers_from_a_backward_clock_step() {
        for sleep_first in [false, true] {
            let store = store();
            let mut owner = OwnerLoop::new(PassOwner::Inbox);
            assert!(owner
                .run_if_due(&store, 100_000, || async { Ok(None) })
                .await
                .unwrap());
            store.background_pass_changed(PassOwner::Inbox).unwrap();
            if sleep_first {
                assert_eq!(owner.sleep_ms(&store, 10_000).unwrap(), 2_000);
            }
            assert!(!owner
                .run_if_due(&store, 10_000, || async { Ok(None) })
                .await
                .unwrap());
            assert!(owner
                .run_if_due(&store, 12_000, || async { Ok(None) })
                .await
                .unwrap());
        }
    }

    #[tokio::test]
    async fn new_input_retries_before_an_owners_error_backoff() {
        let store = store();
        let mut owner = OwnerLoop::new(PassOwner::Inbox);
        let calls = AtomicUsize::new(0);
        owner
            .run_if_due(&store, 1_000, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err("not initialized".into())
            })
            .await
            .unwrap_err();
        store.background_pass_changed(PassOwner::Flow).unwrap();
        assert!(!owner
            .run_if_due(&store, 1_001, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            })
            .await
            .unwrap());
        store.background_pass_changed(PassOwner::Inbox).unwrap();
        assert!(owner
            .run_if_due(&store, 1_002, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            })
            .await
            .unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn change_during_pass_repeats_and_failure_does_not_acknowledge() {
        let store = store();
        let mut owner = OwnerLoop::new(PassOwner::Inbox);
        owner
            .run_if_due(&store, 1_000, || async {
                store.background_pass_changed(PassOwner::Inbox).unwrap();
                Ok(None)
            })
            .await
            .unwrap();
        let calls = AtomicUsize::new(0);
        // The raced input waits out the inbox input window, then repeats.
        assert!(!owner
            .run_if_due(&store, 2_999, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            })
            .await
            .unwrap());
        owner
            .run_if_due(&store, 3_000, || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err("retry".into())
            })
            .await
            .unwrap_err();
        assert!(store
            .background_pass_checkpoint(PassOwner::Inbox)
            .unwrap()
            .due(3_000));
        for now in [3_001, 32_999, 33_000] {
            owner
                .run_if_due(&store, now, || async {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(None)
                })
                .await
                .unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(!store
            .background_pass_checkpoint(PassOwner::Inbox)
            .unwrap()
            .due(33_000));
    }

    #[tokio::test]
    async fn inbox_change_burst_runs_one_pass_per_input_window() {
        let store = store();
        let mut owner = OwnerLoop::new(PassOwner::Inbox);
        owner
            .run_if_due(&store, 0, || async { Ok(None) })
            .await
            .unwrap();
        let mut passes = 0;
        // Ten seconds of inputs every 100 ms, like frequent runner commits.
        for commit in 1..=100 {
            let now = commit * 100;
            store.background_pass_changed(PassOwner::Inbox).unwrap();
            passes += usize::from(
                owner
                    .run_if_due(&store, now, || async { Ok(None) })
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(passes, 5);
    }
}

pub async fn serve<F, Fut>(store: Arc<AlfonsoCoreStore>, owner: PassOwner, mut pass: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<i64>, String>>,
{
    serve_with_clock(store, owner, &mut pass, crate::relay_custody::now_ms).await;
}

pub async fn serve_with_clock<F, Fut, Clock>(
    store: Arc<AlfonsoCoreStore>,
    owner: PassOwner,
    pass: F,
    clock: Clock,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<i64>, String>>,
    Clock: Fn() -> i64,
{
    serve_with_summary_and_clock(store, owner, pass, String::new, clock).await;
}

pub async fn serve_with_summary<F, Fut>(
    store: Arc<AlfonsoCoreStore>,
    owner: PassOwner,
    pass: F,
    summary: impl FnMut() -> String,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<i64>, String>>,
{
    serve_with_summary_and_clock(store, owner, pass, summary, crate::relay_custody::now_ms).await;
}

async fn serve_with_summary_and_clock<F, Fut, Clock>(
    store: Arc<AlfonsoCoreStore>,
    owner: PassOwner,
    mut pass: F,
    mut summary: impl FnMut() -> String,
    clock: Clock,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<i64>, String>>,
    Clock: Fn() -> i64,
{
    // Store-open subscriptions already count commits. Register the task's wake
    // before reading its checkpoint so an input cannot disappear into sleep.
    let wake = Arc::new(Notify::new());
    let notify = Arc::clone(&wake);
    store.background_pass_set_waker(owner, Arc::new(move || notify.notify_one()));
    let _active = store.background_pass_started(owner, clock());
    let mut state = OwnerLoop::new(owner);
    let mut window_at = clock();
    let mut summary_at = window_at.saturating_add(3_600_000);
    loop {
        let now = clock();
        if let Err(error) = state
            .run_if_due_with_clock(&store, now, &mut pass, &clock)
            .await
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] background owner={} failed: {error}",
                owner.name()
            );
        }
        let now = clock();
        if now >= summary_at {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] recovery-loop summary owner={} passes={} elapsed_ms={} window_ms={}{}",
                owner.name(),
                state.passes,
                state.elapsed_ms,
                now.saturating_sub(window_at),
                summary(),
            );
            state.passes = 0;
            state.elapsed_ms = 0;
            window_at = now;
            summary_at = now.saturating_add(3_600_000);
        }
        let delay = state
            .sleep_ms(&store, now)
            .unwrap_or(1_000)
            .min(summary_at.saturating_sub(now).max(0) as u64);
        tokio::select! {
            _ = wake.notified() => {},
            _ = tokio::time::sleep(Duration::from_millis(delay)) => {},
        }
    }
}

//! Internal contracts for independently scheduled domain recovery passes.
//!
//! This module is deliberately wire-free. It gives the composition root a bounded,
//! asynchronous recovery seam without changing the manager's existing lifecycle passes.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::HashMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// The only time capability exposed to a recovery driver.
pub trait RecoveryClock: Send + Sync {
    fn now_ms(&self) -> i64;
}

/// Production clock for composition-root scheduling.
#[derive(Debug, Default)]
pub struct SystemRecoveryClock;

impl RecoveryClock for SystemRecoveryClock {
    fn now_ms(&self) -> i64 {
        use std::time::{SystemTime, UNIX_EPOCH};

        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as i64
    }
}

/// A finite work-item cap for one recovery pass.
///
/// A non-zero, count-based cap prevents a pass from treating elapsed time as permission
/// to keep scanning rows indefinitely.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryBudget {
    work_item_limit: NonZeroUsize,
}

impl RecoveryBudget {
    pub const fn new(work_item_limit: NonZeroUsize) -> Self {
        Self { work_item_limit }
    }

    pub const fn work_item_limit(self) -> NonZeroUsize {
        self.work_item_limit
    }
}

/// Why the composition root should schedule the next recovery invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryWake {
    WakeAt(i64),
}

/// Whether a pass exhausted its owned work for this invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryCompletion {
    Complete,
    MoreWork { remaining_work_items: NonZeroUsize },
}

/// The wire-free outcome of a bounded recovery pass.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryPassResult {
    completion: RecoveryCompletion,
    next_wake: Option<RecoveryWake>,
}

impl RecoveryPassResult {
    pub const fn complete() -> Self {
        Self {
            completion: RecoveryCompletion::Complete,
            next_wake: None,
        }
    }

    pub const fn more_work(remaining_work_items: NonZeroUsize, next_wake: RecoveryWake) -> Self {
        Self {
            completion: RecoveryCompletion::MoreWork {
                remaining_work_items,
            },
            next_wake: Some(next_wake),
        }
    }

    pub const fn completion(self) -> RecoveryCompletion {
        self.completion
    }

    pub const fn next_wake(self) -> Option<RecoveryWake> {
        self.next_wake
    }
}

/// An asynchronously runnable, single-owner recovery pass.
///
/// The explicit `Send` future is equivalent to a native async trait method and lets
/// the composition root spawn an ownership unit without waiting for another unit's I/O.
pub trait DomainDriver: Send + 'static {
    fn domain_name(&self) -> &'static str;

    fn run_recovery_pass(
        &mut self,
        budget: RecoveryBudget,
    ) -> impl Future<Output = RecoveryPassResult> + Send;

    /// Number of rows processed by the most recent pass. Drivers without row
    /// telemetry keep the default so scheduling remains independent of metrics.
    fn take_processed(&mut self) -> usize {
        0
    }
}

/// A driver due at a particular controlled-clock instant.
pub struct ScheduledDomainDriver<D> {
    driver: D,
    due_at_ms: i64,
    budget: RecoveryBudget,
}

impl<D> ScheduledDomainDriver<D> {
    pub fn new(driver: D, due_at_ms: i64, budget: RecoveryBudget) -> Self {
        Self {
            driver,
            due_at_ms,
            budget,
        }
    }
}

/// One completed asynchronous driver invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryPassInvocation {
    pub domain_name: &'static str,
    pub result: RecoveryPassResult,
    pub processed: usize,
}

/// Default per-provider concurrency for dead-host recovery owners.
///
/// Status polling uses a higher cap because those hosts are expected to be live.
/// Finalized-session sweeping and delivery backfill mostly hit missing owners, so
/// a tighter cap keeps one down provider from occupying the whole page.
pub const DEFAULT_DEAD_HOST_PROBES_PER_PROVIDER: usize = 2;

/// Clears a single-flight claim when dropped, so the owner is released on every
/// exit from its task: normal return, panic unwind, or cancellation. Storing
/// `false` after the pass's `.await` instead misses the unwind, and one panicking
/// pass then leaves the owner claimed, never to run again until a restart.
pub struct SingleFlightRelease(Arc<AtomicBool>);

impl SingleFlightRelease {
    pub fn new(in_flight: Arc<AtomicBool>) -> Self {
        Self(in_flight)
    }
}

impl Drop for SingleFlightRelease {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Releases only this domain's claim when its task returns, unwinds, or is cancelled.
struct DomainFlightRelease {
    in_flight: Arc<std::sync::Mutex<std::collections::HashSet<&'static str>>>,
    domain_name: &'static str,
}

impl Drop for DomainFlightRelease {
    fn drop(&mut self) {
        self.in_flight
            .lock()
            .expect("recovery driver flight poisoned")
            .remove(self.domain_name);
    }
}

/// Run one background pass and log a panic inside it by the owner's name rather
/// than letting it end the task silently. Returns `None` when the pass panicked.
///
/// Asserting unwind safety is sound here because the panicked pass's own state
/// is dropped and every pass starts again from durable state; shared locks it
/// held are poisoned exactly as they would be without the catch.
pub async fn run_logging_panic<Fut: Future>(owner: &str, pass: Fut) -> Option<Fut::Output> {
    use futures_util::FutureExt;
    match std::panic::AssertUnwindSafe(pass).catch_unwind().await {
        Ok(output) => Some(output),
        Err(payload) => {
            let message = panic_payload_message(payload.as_ref());
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] ERROR: background pass {owner} panicked: {message}; the owner is released for its next tick"
            );
            None
        }
    }
}

/// The text of a caught panic: the `panic!` message when it is a string, a fixed
/// marker otherwise.
pub fn panic_payload_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".to_string())
}

/// Each recorded panic message is cut to this many characters, so one huge
/// payload cannot bloat every health report that repeats it.
const CADENCE_PANIC_MESSAGE_MAX_CHARS: usize = 500;

/// Panic history of one named cadence pass.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CadencePassPanics {
    /// Panics since the process started.
    pub total: u64,
    /// Panics since the pass last finished normally. A pass that panics on every
    /// run keeps climbing here; one finished run resets it to zero.
    pub consecutive: u64,
    pub last_message: String,
    pub last_panic_at_ms: i64,
}

/// Counts panics in the module's named background passes.
///
/// The periodic loops that run most of these passes catch a panic and keep
/// running, so without this record a pass that panics on every tick would fail
/// forever while every other signal stays green. Each panic is logged with the
/// pass name and running counts, and health reports degraded while any pass is
/// in a panic streak.
///
/// A streak ends only when the same pass finishes a later run; a clean run of a
/// different pass never clears it. For the one-shot pass `boot_recovery` that
/// makes a panic a latch: nothing runs it again in this process, so its streak
/// never ends and health stays degraded for the life of the process. Only a
/// core restart, which runs it again, clears the latch (health then reflects
/// the new run). The latch is deliberate: the work it owns is not being done
/// until then.
#[derive(Debug, Default)]
pub struct CadencePanicLedger {
    passes: std::sync::Mutex<std::collections::BTreeMap<&'static str, CadencePassPanics>>,
}

impl CadencePanicLedger {
    /// The guard is only ever held for a map update that cannot panic, so a
    /// poisoned lock still holds consistent counters and is used as is: a panic
    /// record must never be lost to, or itself cause, a second panic.
    fn passes(
        &self,
    ) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<&'static str, CadencePassPanics>>
    {
        self.passes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Record and log one panic in `pass`; returns the pass's updated history.
    pub fn record_panic(
        &self,
        pass: &'static str,
        message: &str,
        now_ms: i64,
    ) -> CadencePassPanics {
        let message: String = message
            .chars()
            .take(CADENCE_PANIC_MESSAGE_MAX_CHARS)
            .collect();
        let recorded = {
            let mut passes = self.passes();
            let entry = passes.entry(pass).or_default();
            entry.total = entry.total.saturating_add(1);
            entry.consecutive = entry.consecutive.saturating_add(1);
            entry.last_message = message;
            entry.last_panic_at_ms = now_ms;
            entry.clone()
        };
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] ERROR: cadence pass {pass} panicked ({} consecutive, {} total): {}; the loop keeps running and retries on its next tick",
            recorded.consecutive, recorded.total, recorded.last_message
        );
        recorded
    }

    /// `pass` finished normally: end its panic streak, keeping the total.
    pub fn record_completed(&self, pass: &'static str) {
        if let Some(entry) = self.passes().get_mut(pass) {
            entry.consecutive = 0;
        }
    }

    pub fn snapshot(&self) -> std::collections::BTreeMap<&'static str, CadencePassPanics> {
        self.passes().clone()
    }

    /// Run one pass, catching a panic inside it. A panic is recorded under
    /// `pass` and returns `None`; a normal finish ends the pass's panic streak.
    ///
    /// Unwinding drops the failed future but does not roll back shared state it
    /// changed. Callers use this only for passes that start again from durable
    /// state on their next run, as `run_logging_panic` does.
    pub async fn run_pass<Fut: Future>(
        &self,
        pass: &'static str,
        run: Fut,
        now_ms: impl FnOnce() -> i64,
    ) -> Option<Fut::Output> {
        use futures_util::FutureExt;
        match std::panic::AssertUnwindSafe(run).catch_unwind().await {
            Ok(output) => {
                self.record_completed(pass);
                Some(output)
            }
            Err(payload) => {
                self.record_panic(pass, &panic_payload_message(payload.as_ref()), now_ms());
                None
            }
        }
    }

    /// Report every pass that has ever panicked under `cadencePassPanics`, and
    /// degrade the report while any pass is in a panic streak, naming the pass
    /// with the longest streak.
    pub fn augment_health(
        &self,
        report: &mut subc_client_rs::HealthReport,
    ) -> Option<prefrontal_core::causes::Cause> {
        let passes = self.snapshot();
        if passes.is_empty() {
            return None;
        }
        let rows = passes
            .iter()
            .map(|(pass, panics)| {
                (
                    (*pass).to_string(),
                    serde_json::json!({
                        "total": panics.total,
                        "consecutive": panics.consecutive,
                        "lastMessage": panics.last_message,
                        "lastPanicAtMs": panics.last_panic_at_ms,
                    }),
                )
            })
            .collect::<serde_json::Map<_, _>>();
        let metrics = report.metrics.get_or_insert_with(|| serde_json::json!({}));
        metrics["cadencePassPanics"] = serde_json::Value::Object(rows);
        let streaking = passes.iter().filter(|(_, panics)| panics.consecutive > 0);
        let streak_count = streaking.clone().count();
        let (pass, panics) = streaking.max_by_key(|(_, panics)| panics.consecutive)?;
        let line = format!(
            "cadence pass {pass} panicked on its last {} run(s) ({streak_count} pass(es) panicking): {}",
            panics.consecutive, panics.last_message
        );
        if report.status == subc_client_rs::HealthStatus::Ok {
            report.status = subc_client_rs::HealthStatus::Degraded;
            // Say that a recurring background job is failing.
            report.summary = Some("Some recurring background work is failing.".into());
        }
        report.detail = Some(match report.detail.take() {
            Some(detail) => format!("{detail}; {line}"),
            None => line,
        });
        Some(prefrontal_core::causes::health::background_work_failing())
    }
}

/// Start `run` only when this owner is not already executing. The flag clears
/// whenever the spawned task ends, panics included, so a later due tick can
/// start the owner again; a panic is logged under `owner`.
pub fn claim_and_spawn_single_flight<F, Fut>(
    owner: &'static str,
    in_flight: &Arc<AtomicBool>,
    run: F,
) where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    if in_flight
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let release = SingleFlightRelease::new(Arc::clone(in_flight));
    tokio::spawn(prefrontal_core::write_ledger::store_labelled(
        owner,
        async move {
            // Bound first: a panic while `run` builds its future is outside the
            // catch below, and the guard still releases the owner.
            let _release = release;
            run_logging_panic(owner, run()).await;
        },
    ));
}

/// Spawn each due driver that is not already running. A still-running owner is
/// skipped even when the clock says it is due again.
///
/// This returns immediately after invoking the due drivers. Callers retain the handles to
/// observe completion, but one driver's pending I/O cannot defer invoking another due driver.
pub fn spawn_due_single_flight_recovery_drivers<D>(
    clock: &dyn RecoveryClock,
    in_flight: &Arc<std::sync::Mutex<std::collections::HashSet<&'static str>>>,
    drivers: impl IntoIterator<Item = ScheduledDomainDriver<D>>,
) -> Vec<tokio::task::JoinHandle<RecoveryPassInvocation>>
where
    D: DomainDriver,
{
    let now_ms = clock.now_ms();
    let mut handles = Vec::new();
    for scheduled in drivers {
        if scheduled.due_at_ms > now_ms {
            continue;
        }
        let domain_name = scheduled.driver.domain_name();
        {
            let mut running = in_flight.lock().expect("recovery driver flight poisoned");
            if !running.insert(domain_name) {
                continue;
            }
        }
        // Capture the guard before spawning so cancellation before the first poll
        // releases the claim too.
        let release = DomainFlightRelease {
            in_flight: Arc::clone(in_flight),
            domain_name,
        };
        handles.push(tokio::spawn(async move {
            // Keep the claim alive through the pass and its telemetry.
            let _release = release;
            let mut driver = scheduled.driver;
            let result = driver.run_recovery_pass(scheduled.budget).await;
            let processed = driver.take_processed();
            RecoveryPassInvocation {
                domain_name,
                result,
                processed,
            }
        }));
    }
    handles
}

/// Run one unit of work per item with a per-provider semaphore.
///
/// Distinct providers proceed in parallel. Each provider is limited to `per_provider_cap`
/// in-flight calls, so elapsed time scales with `ceil(rows_per_provider / cap)` timeout
/// rounds rather than with the total row count.
pub async fn run_bounded_per_provider_work<T, F, Fut, R>(
    items: Vec<(String, T)>,
    per_provider_cap: usize,
    work: F,
) -> Vec<R>
where
    T: Send + 'static,
    F: Fn(T) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = R> + Send + 'static,
    R: Send + 'static,
{
    let cap = per_provider_cap.max(1);
    let mut provider_semaphores: HashMap<String, Arc<tokio::sync::Semaphore>> = HashMap::new();
    let mut handles = Vec::with_capacity(items.len());
    for (provider_id, item) in items {
        let semaphore = Arc::clone(
            provider_semaphores
                .entry(provider_id)
                .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(cap))),
        );
        let work = work.clone();
        let label = prefrontal_core::write_ledger::current_store_label()
            .unwrap_or_else(|| "background.provider_probe".to_owned());
        handles.push(tokio::spawn(prefrontal_core::write_ledger::store_labelled(
            label,
            async move {
                let _permit = semaphore
                    .acquire_owned()
                    .await
                    .expect("dead-host probe semaphore remains open");
                work(item).await
            },
        )));
    }
    let mut results = Vec::with_capacity(handles.len());
    for handle in handles {
        results.push(handle.await.expect("dead-host probe task must not panic"));
    }
    results
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryRearmSite {
    WakeScheduleSet,
    WakeRegistrationSet,
    WakePolicyChange,
    WakeSnoozeChange,
    ConsultCreate,
    ConsultAnswer,
    ConsultRoutingWait,
    ConsultAttemptReply,
    ConsultKickDrive,
    SpecCreate,
    SpecAnswer,
    SpecAttemptReply,
    SpecOwnerAnswer,
    AttachmentsBegin,
    AttachmentsCommit,
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use tokio::sync::{oneshot, Notify};

    use super::*;

    struct ControlledClock {
        now_ms: i64,
    }

    impl RecoveryClock for ControlledClock {
        fn now_ms(&self) -> i64 {
            self.now_ms
        }
    }

    enum TestDriver {
        Blocked {
            name: &'static str,
            invoked: Arc<Notify>,
            release: Option<oneshot::Receiver<()>>,
            observed_budget: Arc<AtomicUsize>,
            starts: Arc<AtomicUsize>,
        },
        Ready {
            name: &'static str,
            invoked: Arc<Notify>,
            observed_budget: Arc<AtomicUsize>,
        },
        Hold {
            name: &'static str,
            started: Arc<Notify>,
            release: Arc<Notify>,
            starts: Arc<AtomicUsize>,
        },
    }

    impl DomainDriver for TestDriver {
        fn domain_name(&self) -> &'static str {
            match self {
                Self::Blocked { name, .. } | Self::Ready { name, .. } | Self::Hold { name, .. } => {
                    name
                }
            }
        }

        async fn run_recovery_pass(&mut self, budget: RecoveryBudget) -> RecoveryPassResult {
            match self {
                Self::Blocked {
                    invoked,
                    release,
                    observed_budget,
                    starts,
                    ..
                } => {
                    starts.fetch_add(1, Ordering::SeqCst);
                    observed_budget.store(budget.work_item_limit().get(), Ordering::SeqCst);
                    invoked.notify_one();
                    release
                        .take()
                        .expect("each test driver is invoked once")
                        .await
                        .expect("test controls the blocked driver's release");
                }
                Self::Ready {
                    invoked,
                    observed_budget,
                    ..
                } => {
                    observed_budget.store(budget.work_item_limit().get(), Ordering::SeqCst);
                    invoked.notify_one();
                }
                Self::Hold {
                    started,
                    release,
                    starts,
                    ..
                } => {
                    starts.fetch_add(1, Ordering::SeqCst);
                    started.notify_one();
                    release.notified().await;
                }
            }
            RecoveryPassResult::complete()
        }
    }

    /// The serial control is intentionally test-only: it preserves the failure mode that the
    /// production scheduler must avoid without exposing a serial scheduler to runtime callers.
    async fn run_due_recovery_drivers_serially_for_control<D>(
        clock: &dyn RecoveryClock,
        drivers: impl IntoIterator<Item = ScheduledDomainDriver<D>>,
    ) -> Vec<RecoveryPassInvocation>
    where
        D: DomainDriver,
    {
        let now_ms = clock.now_ms();
        let mut invocations = Vec::new();
        for scheduled in drivers {
            if scheduled.due_at_ms > now_ms {
                continue;
            }
            let mut driver = scheduled.driver;
            let domain_name = driver.domain_name();
            let result = driver.run_recovery_pass(scheduled.budget).await;
            let processed = driver.take_processed();
            invocations.push(RecoveryPassInvocation {
                domain_name,
                result,
                processed,
            });
        }
        invocations
    }

    fn test_budget() -> RecoveryBudget {
        RecoveryBudget::new(NonZeroUsize::new(3).unwrap())
    }

    fn due_test_drivers(
        blocked_invoked: Arc<Notify>,
        ready_invoked: Arc<Notify>,
        release: oneshot::Receiver<()>,
        blocked_budget: Arc<AtomicUsize>,
        ready_budget: Arc<AtomicUsize>,
    ) -> [ScheduledDomainDriver<TestDriver>; 2] {
        [
            ScheduledDomainDriver::new(
                TestDriver::Blocked {
                    name: "blocked",
                    invoked: blocked_invoked,
                    release: Some(release),
                    observed_budget: blocked_budget,
                    starts: Arc::new(AtomicUsize::new(0)),
                },
                10_000,
                test_budget(),
            ),
            ScheduledDomainDriver::new(
                TestDriver::Ready {
                    name: "ready",
                    invoked: ready_invoked,
                    observed_budget: ready_budget,
                },
                10_000,
                test_budget(),
            ),
        ]
    }

    #[test]
    fn recovery_result_carries_completion_remaining_work_and_wake_intent() {
        let result =
            RecoveryPassResult::more_work(NonZeroUsize::new(2).unwrap(), RecoveryWake::WakeAt(42));
        assert_eq!(
            result.completion(),
            RecoveryCompletion::MoreWork {
                remaining_work_items: NonZeroUsize::new(2).unwrap(),
            }
        );
        assert_eq!(result.next_wake(), Some(RecoveryWake::WakeAt(42)));
        assert_eq!(RecoveryPassResult::complete().next_wake(), None);
    }

    #[tokio::test]
    async fn controlled_clock_flaw_3_invokes_another_due_driver_before_releasing_the_blocked_driver(
    ) {
        let clock = ControlledClock { now_ms: 10_000 };
        let blocked_invoked = Arc::new(Notify::new());
        let ready_invoked = Arc::new(Notify::new());
        let blocked_budget = Arc::new(AtomicUsize::new(0));
        let ready_budget = Arc::new(AtomicUsize::new(0));
        let (release_sender, release_receiver) = oneshot::channel();

        let in_flight = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
        let handles = spawn_due_single_flight_recovery_drivers(
            &clock,
            &in_flight,
            due_test_drivers(
                Arc::clone(&blocked_invoked),
                Arc::clone(&ready_invoked),
                release_receiver,
                Arc::clone(&blocked_budget),
                Arc::clone(&ready_budget),
            ),
        );

        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            blocked_invoked.notified(),
        )
        .await
        .expect("the first due driver must be invoked");
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            ready_invoked.notified(),
        )
        .await
        .expect("serial-await scheduling would block this second due invocation until release");
        assert_eq!(blocked_budget.load(Ordering::SeqCst), 3);
        assert_eq!(ready_budget.load(Ordering::SeqCst), 3);

        release_sender
            .send(())
            .expect("blocked driver must still be awaiting its controlled release");
        let mut invocations = Vec::new();
        for handle in handles {
            invocations.push(handle.await.expect("recovery driver task must not panic"));
        }
        assert_eq!(invocations.len(), 2);
    }

    #[tokio::test]
    async fn controlled_clock_serial_await_control_blocks_the_second_due_driver() {
        let clock = ControlledClock { now_ms: 10_000 };
        let blocked_invoked = Arc::new(Notify::new());
        let ready_invoked = Arc::new(Notify::new());
        let blocked_budget = Arc::new(AtomicUsize::new(0));
        let ready_budget = Arc::new(AtomicUsize::new(0));
        let (release_sender, release_receiver) = oneshot::channel();

        let serial = run_due_recovery_drivers_serially_for_control(
            &clock,
            due_test_drivers(
                Arc::clone(&blocked_invoked),
                Arc::clone(&ready_invoked),
                release_receiver,
                blocked_budget,
                ready_budget,
            ),
        );
        tokio::pin!(serial);

        tokio::select! {
            _ = &mut serial => panic!("the blocked serial control cannot complete before release"),
            result = tokio::time::timeout(std::time::Duration::from_millis(100), blocked_invoked.notified()) => {
                result.expect("the serial control must invoke its first due driver");
            }
        }
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(25),
                ready_invoked.notified()
            )
            .await
            .is_err(),
            "serial-await must not invoke the second due driver before the first releases"
        );

        release_sender.send(()).unwrap();
        assert_eq!(serial.await.len(), 2);
    }

    fn named_ready(name: &'static str, invoked: Arc<Notify>) -> ScheduledDomainDriver<TestDriver> {
        ScheduledDomainDriver::new(
            TestDriver::Ready {
                name,
                invoked,
                observed_budget: Arc::new(AtomicUsize::new(0)),
            },
            10_000,
            test_budget(),
        )
    }

    fn named_blocked(
        name: &'static str,
        invoked: Arc<Notify>,
        release: oneshot::Receiver<()>,
    ) -> ScheduledDomainDriver<TestDriver> {
        ScheduledDomainDriver::new(
            TestDriver::Blocked {
                name,
                invoked,
                release: Some(release),
                observed_budget: Arc::new(AtomicUsize::new(0)),
                starts: Arc::new(AtomicUsize::new(0)),
            },
            10_000,
            test_budget(),
        )
    }

    /// Residual reconciliation and a product driver must start while both slow owners are
    /// still blocked. Awaiting a slow owner inline first would keep reconciliation from
    /// finishing inside the clock budget.
    #[tokio::test]
    async fn residual_reconciliation_and_product_driver_run_before_slow_owners_release() {
        let clock = ControlledClock { now_ms: 10_000 };
        let sweep_started = Arc::new(Notify::new());
        let backfill_started = Arc::new(Notify::new());
        let reconcile_started = Arc::new(Notify::new());
        let product_started = Arc::new(Notify::new());
        let (sweep_release, sweep_rx) = oneshot::channel();
        let (backfill_release, backfill_rx) = oneshot::channel();

        let in_flight = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
        let slow_handles = spawn_due_single_flight_recovery_drivers(
            &clock,
            &in_flight,
            [
                named_blocked(
                    "finalized-session-sweep",
                    Arc::clone(&sweep_started),
                    sweep_rx,
                ),
                named_blocked(
                    "delivery-backfill",
                    Arc::clone(&backfill_started),
                    backfill_rx,
                ),
            ],
        );
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            sweep_started.notified(),
        )
        .await
        .expect("finalized-session sweep must start");
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            backfill_started.notified(),
        )
        .await
        .expect("delivery backfill must start");

        let fast_handles = spawn_due_single_flight_recovery_drivers(
            &clock,
            &in_flight,
            [
                named_ready("effect-reconciliation", Arc::clone(&reconcile_started)),
                named_ready("campaign", Arc::clone(&product_started)),
            ],
        );
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            reconcile_started.notified(),
        )
        .await
        .expect("re-awaiting a slow owner inline would block reconciliation past this budget");
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            product_started.notified(),
        )
        .await
        .expect("re-awaiting a slow owner inline would block the product driver past this budget");

        for handle in &slow_handles {
            assert!(
                !handle.is_finished(),
                "slow owners must still be blocked while residual work runs"
            );
        }
        for handle in fast_handles {
            handle
                .await
                .expect("residual and product drivers must finish");
        }
        sweep_release.send(()).unwrap();
        backfill_release.send(()).unwrap();
        for handle in slow_handles {
            handle.await.expect("slow owners must finish after release");
        }
    }

    /// Control for the inline-await mutation: waiting for a blocked slow owner before
    /// invoking residual reconciliation never reaches reconciliation inside the budget.
    #[tokio::test]
    async fn reawaiting_slow_owner_inline_blocks_reconciliation_control() {
        let clock = ControlledClock { now_ms: 10_000 };
        let sweep_started = Arc::new(Notify::new());
        let reconcile_started = Arc::new(Notify::new());
        let (sweep_release, sweep_rx) = oneshot::channel();

        let serial = async {
            run_due_recovery_drivers_serially_for_control(
                &clock,
                [
                    named_blocked(
                        "finalized-session-sweep",
                        Arc::clone(&sweep_started),
                        sweep_rx,
                    ),
                    named_ready("effect-reconciliation", Arc::clone(&reconcile_started)),
                ],
            )
            .await
        };
        tokio::pin!(serial);
        tokio::select! {
            _ = &mut serial => panic!("serial await of a blocked slow owner cannot finish before release"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
        }
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(25),
                reconcile_started.notified()
            )
            .await
            .is_err(),
            "inline await of the slow owner must not invoke reconciliation before release"
        );
        sweep_release.send(()).unwrap();
        assert_eq!(serial.await.len(), 2);
    }

    #[tokio::test]
    async fn slow_owner_still_running_is_not_started_twice() {
        let clock = ControlledClock { now_ms: 10_000 };
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let starts = Arc::new(AtomicUsize::new(0));
        let in_flight = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
        let driver = || {
            ScheduledDomainDriver::new(
                TestDriver::Hold {
                    name: "finalized-session-sweep",
                    started: Arc::clone(&started),
                    release: Arc::clone(&release),
                    starts: Arc::clone(&starts),
                },
                10_000,
                test_budget(),
            )
        };

        let first =
            spawn_due_single_flight_recovery_drivers(&clock, &in_flight, std::iter::once(driver()));
        tokio::time::timeout(std::time::Duration::from_millis(100), started.notified())
            .await
            .expect("the first due tick must start the slow owner");
        let second =
            spawn_due_single_flight_recovery_drivers(&clock, &in_flight, std::iter::once(driver()));
        assert!(
            second.is_empty(),
            "dropping the in-flight check must start the slow owner a second time"
        );
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        release.notify_waiters();
        assert_eq!(first.len(), 1);
        first
            .into_iter()
            .next()
            .expect("one in-flight owner handle")
            .await
            .expect("the single in-flight owner must finish");
        assert_eq!(starts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn domain_driver_owner_is_released_when_its_pass_or_telemetry_panics() {
        struct PanickingDriver {
            panic_in_telemetry: bool,
        }

        impl DomainDriver for PanickingDriver {
            fn domain_name(&self) -> &'static str {
                "panicking-domain"
            }

            async fn run_recovery_pass(&mut self, _: RecoveryBudget) -> RecoveryPassResult {
                assert!(self.panic_in_telemetry, "recovery pass panic");
                RecoveryPassResult::complete()
            }

            fn take_processed(&mut self) -> usize {
                panic!("recovery telemetry panic");
            }
        }

        let clock = ControlledClock { now_ms: 10_000 };
        let in_flight = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
        for panic_in_telemetry in [false, true] {
            let handle = spawn_due_single_flight_recovery_drivers(
                &clock,
                &in_flight,
                [ScheduledDomainDriver::new(
                    PanickingDriver { panic_in_telemetry },
                    10_000,
                    test_budget(),
                )],
            )
            .pop()
            .expect("the domain must start before the panic");
            assert!(handle.await.unwrap_err().is_panic());

            let resumed = spawn_due_single_flight_recovery_drivers(
                &clock,
                &in_flight,
                [named_ready("panicking-domain", Arc::new(Notify::new()))],
            );
            assert_eq!(resumed.len(), 1, "a panic must not strand the domain claim");
            assert_eq!(
                resumed.into_iter().next().unwrap().await.unwrap().result,
                RecoveryPassResult::complete()
            );
        }
    }

    #[tokio::test]
    async fn domain_driver_owner_is_released_when_its_task_is_cancelled() {
        let clock = ControlledClock { now_ms: 10_000 };
        let in_flight = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
        for poll_before_abort in [false, true] {
            let started = Arc::new(Notify::new());
            let handle = spawn_due_single_flight_recovery_drivers(
                &clock,
                &in_flight,
                [ScheduledDomainDriver::new(
                    TestDriver::Hold {
                        name: "cancelled-domain",
                        started: Arc::clone(&started),
                        release: Arc::new(Notify::new()),
                        starts: Arc::new(AtomicUsize::new(0)),
                    },
                    10_000,
                    test_budget(),
                )],
            )
            .pop()
            .expect("the domain must be claimed before cancellation");
            if poll_before_abort {
                tokio::time::timeout(std::time::Duration::from_millis(100), started.notified())
                    .await
                    .expect("the pass must start before it is cancelled");
            }
            handle.abort();
            assert!(handle.await.unwrap_err().is_cancelled());

            let resumed = spawn_due_single_flight_recovery_drivers(
                &clock,
                &in_flight,
                [named_ready("cancelled-domain", Arc::new(Notify::new()))],
            );
            assert_eq!(
                resumed.len(),
                1,
                "cancellation must not strand the domain claim"
            );
            assert_eq!(
                resumed.into_iter().next().unwrap().await.unwrap().result,
                RecoveryPassResult::complete()
            );
        }
    }

    async fn run_bounded_per_provider_work_serially_for_control<T, F, Fut, R>(
        items: Vec<(String, T)>,
        work: F,
    ) -> Vec<R>
    where
        T: Send + 'static,
        F: Fn(T) -> Fut + Clone + Send + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: Send + 'static,
    {
        let mut results = Vec::with_capacity(items.len());
        for (_provider_id, item) in items {
            results.push(work(item).await);
        }
        results
    }

    /// Elapsed time must scale with rows / (providers × cap), not with rows. Thirty-two
    /// rows across four providers at cap 2 are four timeout rounds; serializing the same
    /// work would occupy thirty-two rounds.
    #[tokio::test(start_paused = true)]
    async fn bounded_per_provider_elapsed_scales_with_rows_over_providers_times_cap() {
        let timeout = std::time::Duration::from_secs(10);
        let items = (0..32)
            .map(|index| (format!("provider-{}", index % 4), ()))
            .collect::<Vec<_>>();
        let started = tokio::time::Instant::now();
        let results = run_bounded_per_provider_work(
            items,
            DEFAULT_DEAD_HOST_PROBES_PER_PROVIDER,
            move |()| async move {
                tokio::time::sleep(timeout).await;
                ()
            },
        )
        .await;
        assert_eq!(results.len(), 32);
        assert_eq!(
            started.elapsed(),
            timeout * 4,
            "serializing probes would take 32 timeout rounds instead of rows/(providers*cap)"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn serial_per_provider_probes_take_one_round_per_row_control() {
        let timeout = std::time::Duration::from_secs(10);
        let items = (0..32)
            .map(|index| (format!("provider-{}", index % 4), ()))
            .collect::<Vec<_>>();
        let started = tokio::time::Instant::now();
        let results =
            run_bounded_per_provider_work_serially_for_control(items, move |()| async move {
                tokio::time::sleep(timeout).await;
            })
            .await;
        assert_eq!(results.len(), 32);
        assert_eq!(
            started.elapsed(),
            timeout * 32,
            "the serial control must occupy one timeout round per row"
        );
    }

    /// Wait until the owner's claim clears, or give up after a bounded number
    /// of scheduler turns (a stuck claim never clears).
    async fn released(in_flight: &AtomicBool) -> bool {
        for _ in 0..1_000 {
            if !in_flight.load(Ordering::Acquire) {
                return true;
            }
            tokio::task::yield_now().await;
        }
        false
    }

    async fn next_pass_runs(in_flight: &Arc<AtomicBool>) {
        let (ran_tx, ran_rx) = oneshot::channel::<()>();
        claim_and_spawn_single_flight("test_owner", in_flight, move || async move {
            let _ = ran_tx.send(());
        });
        ran_rx
            .await
            .expect("the next pass runs after a panicking one");
    }

    #[tokio::test]
    async fn single_flight_owner_is_released_when_its_pass_panics() {
        let in_flight = Arc::new(AtomicBool::new(false));
        claim_and_spawn_single_flight("test_owner", &in_flight, move || async move {
            panic!("recovery pass panicked");
        });
        assert!(
            released(&in_flight).await,
            "a panicking pass must release the owner so the next tick can run it"
        );
        next_pass_runs(&in_flight).await;
    }

    /// A panic while the pass builds its future happens outside the panic
    /// catch; only the release guard frees the owner then.
    #[tokio::test]
    async fn single_flight_owner_is_released_when_building_its_pass_panics() {
        let in_flight = Arc::new(AtomicBool::new(false));
        claim_and_spawn_single_flight(
            "test_owner",
            &in_flight,
            move || -> std::future::Ready<()> { panic!("recovery pass setup panicked") },
        );
        assert!(
            released(&in_flight).await,
            "a pass that panics while starting must release the owner"
        );
        next_pass_runs(&in_flight).await;
    }

    #[tokio::test]
    async fn run_logging_panic_returns_none_for_a_panicking_pass() {
        assert_eq!(run_logging_panic("test_owner", async { 7 }).await, Some(7));
        let panicked: Option<()> =
            run_logging_panic("test_owner", async { panic!("pass panicked") }).await;
        assert_eq!(panicked, None);
    }

    /// A pass that panics on consecutive runs is counted, named in a degraded
    /// health report, and clears from the verdict (not the total) once it finishes.
    #[tokio::test]
    async fn cadence_panic_ledger_counts_a_streak_and_reports_it_until_the_pass_recovers() {
        let ledger = CadencePanicLedger::default();
        for _ in 0..2 {
            let panicked: Option<()> = ledger
                .run_pass("status_sweep", async { panic!("sweep exploded") }, || 42)
                .await;
            assert_eq!(panicked, None);
        }
        let streak = ledger.snapshot()["status_sweep"].clone();
        assert_eq!(
            streak,
            CadencePassPanics {
                total: 2,
                consecutive: 2,
                last_message: "sweep exploded".into(),
                last_panic_at_ms: 42,
            }
        );
        let mut report = subc_client_rs::HealthReport::ok();
        assert_eq!(
            ledger.augment_health(&mut report).unwrap().code,
            "background_work_failing"
        );
        assert_eq!(report.status, subc_client_rs::HealthStatus::Degraded);
        let detail = report
            .detail
            .clone()
            .expect("a panic streak names its pass");
        assert!(
            detail.contains("cadence pass status_sweep panicked on its last 2 run(s)"),
            "{detail}"
        );
        assert!(detail.contains("sweep exploded"), "{detail}");
        assert_eq!(
            report.metrics.as_ref().unwrap()["cadencePassPanics"]["status_sweep"]["consecutive"],
            2
        );

        assert_eq!(
            ledger.run_pass("status_sweep", async { 7 }, || 43).await,
            Some(7)
        );
        let mut recovered = subc_client_rs::HealthReport::ok();
        assert!(ledger.augment_health(&mut recovered).is_none());
        assert_eq!(recovered.status, subc_client_rs::HealthStatus::Ok);
        assert_eq!(recovered.detail, None);
        let row = &recovered.metrics.as_ref().unwrap()["cadencePassPanics"]["status_sweep"];
        assert_eq!(row["consecutive"], 0);
        assert_eq!(row["total"], 2, "the total survives a recovered run");
    }
}

#[cfg(test)]
mod store_timing_tests {
    #[tokio::test]
    async fn slow_store_access_detached_owners_and_probes_keep_labels() {
        let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (send, receive) = tokio::sync::oneshot::channel();
        super::claim_and_spawn_single_flight("finalized_session_sweep", &flag, || async move {
            send.send(prefrontal_core::write_ledger::current_store_label())
                .unwrap();
        });
        let label = tokio::time::timeout(std::time::Duration::from_secs(5), receive)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(label.as_deref(), Some("finalized_session_sweep"));
        let labels = prefrontal_core::write_ledger::store_labelled(
            "worker_liveness.probe",
            super::run_bounded_per_provider_work(
                vec![("provider".to_owned(), ())],
                1,
                |()| async {
                    tokio::task::yield_now().await;
                    prefrontal_core::write_ledger::current_store_label()
                },
            ),
        )
        .await;
        assert_eq!(labels, vec![Some("worker_liveness.probe".to_owned())]);
    }
}

/// Identifiers used to route recovery requests to their owning task. Consult
/// remains an identifier so its requests can reach its separate owner.
///
/// The declaration order is observability-only: the due scheduler starts every
/// residual owner before the recovery cadence awaits any result. Consult is
/// served separately by its change/deadline task and is not in `ALL`.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum DerivedRecoveryDriver {
    Consult,
    Spec,
    WakeExternalEvents,
    Attachments,
}

impl DerivedRecoveryDriver {
    pub const ALL: [Self; 3] = [Self::Spec, Self::WakeExternalEvents, Self::Attachments];

    pub const fn index(self) -> usize {
        match self {
            Self::Consult => 0,
            Self::Spec => 1,
            Self::WakeExternalEvents => 2,
            Self::Attachments => 3,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub const fn owner_name(self) -> &'static str {
        match self {
            Self::Consult => "consult",
            Self::Spec => "spec",
            Self::WakeExternalEvents => "wake-external-events",
            Self::Attachments => "attachments",
        }
    }

    pub const fn telemetry_name(self) -> &'static str {
        match self {
            Self::Consult => "consult_recovery",
            Self::Spec => "spec_recovery",
            Self::WakeExternalEvents => "wake_external_events_recovery",
            Self::Attachments => "attachments_recovery",
        }
    }

    pub fn budget(self) -> RecoveryBudget {
        let limit = match self {
            Self::Consult | Self::Spec => 8,
            Self::WakeExternalEvents => 200,
            Self::Attachments => crate::attachments::ATTACHMENTS_RECOVERY_WORK_ITEM_LIMIT,
        };
        RecoveryBudget::new(
            std::num::NonZeroUsize::new(limit).expect("product recovery budget is non-zero"),
        )
    }
}

impl RecoveryRearmSite {
    pub const fn owner(self) -> DerivedRecoveryDriver {
        match self {
            Self::WakeScheduleSet
            | Self::WakeRegistrationSet
            | Self::WakePolicyChange
            | Self::WakeSnoozeChange => DerivedRecoveryDriver::WakeExternalEvents,
            Self::ConsultCreate
            | Self::ConsultAnswer
            | Self::ConsultRoutingWait
            | Self::ConsultAttemptReply
            | Self::ConsultKickDrive => DerivedRecoveryDriver::Consult,
            Self::SpecCreate
            | Self::SpecAnswer
            | Self::SpecAttemptReply
            | Self::SpecOwnerAnswer => DerivedRecoveryDriver::Spec,
            Self::AttachmentsBegin | Self::AttachmentsCommit => DerivedRecoveryDriver::Attachments,
        }
    }
}

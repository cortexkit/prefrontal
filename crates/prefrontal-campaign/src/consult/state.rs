use prefrontal_core::held_memory::HeldBytes;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc, Mutex, OnceLock,
};

use prefrontal_core::consult::recovery::{ConsultInflight, ConsultInflightGuard as CoreDriveGuard};
use prefrontal_core_store::ConsultReportCursor;
use tokio::time::Instant;

use super::drive_diagnostics::{ClaimDiagnostics, ClaimSource, DRIVE_REPORT_INTERVAL};
use super::ConsultCtx;

const RETENTION_INTERVAL_MS: i64 = 10 * 60 * 1000;
pub const CONSULT_DRIVE_CAP_COOLDOWN_AFTER_PASSES: u32 = 3;
pub const CONSULT_DRIVE_CAP_COOLDOWN_MS: i64 = 30_000;

#[derive(Debug, Default)]
struct ConsultKickState {
    pending: HashSet<String>,
    workers: HashSet<String>,
    #[cfg(any(test, feature = "test-support"))]
    manual_drives: bool,
}

#[derive(Debug, Clone, Copy)]
struct ConsultDriveCapState {
    consecutive_caps: u32,
    cooldown_until: i64,
}
prefrontal_core::held_bytes!(none: ConsultDriveCapState);

#[derive(Debug, Clone, Default)]
struct ConsultDriveFailureState {
    strikes: u32,
    last_message: String,
    identical_message_streak: u32,
}
prefrontal_core::held_bytes!(ConsultDriveFailureState { last_message });

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ConsultRetentionConfig {
    raw_attempt_days: i64,
    child_days: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConsultRetentionOperation {
    Backfill,
    RawAttempts,
    SynthesisResults,
    EvidenceStaging,
    ConsultEvidence,
    MemberVerdicts,
    SpecRounds,
}

/// Consult-owned mutable process state.
///
/// Every lock in this component protects only consult coordination data. Named
/// methods copy values or perform one atomic state transition; they never let a
/// caller borrow a mutex or recover a general-purpose store handle.
#[derive(Clone)]
pub struct Consult {
    consult_kicks: Arc<Mutex<ConsultKickState>>,
    consult_inflight: ConsultInflight,
    consult_drive_caps: Arc<Mutex<HashMap<String, ConsultDriveCapState>>>,
    partition_child_skip_cycles: Arc<Mutex<HashMap<String, u32>>>,
    consult_drive_failures: Arc<Mutex<HashMap<String, ConsultDriveFailureState>>>,
    last_consult_retention_at: Arc<AtomicI64>,
    recovery: Arc<Mutex<RecoveryInputs>>,
}

impl Consult {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("consult.drive_caps", &self.consult_drive_caps);
        report.collection("consult.drive_failures", &self.consult_drive_failures);
        report.collection("consult.partition_skips", &self.partition_child_skip_cycles);
        report.measured("consult.kicks", &self.consult_kicks, |kicks, meter| {
            (
                kicks.pending.len() + kicks.workers.len(),
                kicks.pending.held_bytes(meter) + kicks.workers.held_bytes(meter),
            )
        });
        report.measured("consult.recovery", &self.recovery, |recovery, meter| {
            (
                recovery.deadlines.len()
                    + recovery.drive_retries.len()
                    + recovery.route_reports.len()
                    + recovery.parent_stops.len()
                    + recovery.report_repair.owed.len()
                    + recovery.last_claim_skip.len(),
                recovery.deadlines.held_bytes(meter)
                    + recovery.drive_retries.held_bytes(meter)
                    + recovery.route_reports.held_bytes(meter)
                    + recovery.parent_stops.held_bytes(meter)
                    + recovery.report_repair.owed.held_bytes(meter)
                    + recovery.last_claim_skip.held_bytes(meter)
                    + recovery.blocked_claims.held_bytes(meter),
            )
        });
    }
}

#[derive(Default)]
struct RecoveryInputs {
    blocked_claims: HashSet<String>,
    active_claims: HashMap<Arc<str>, Arc<ClaimDiagnostics>>,
    last_claim_skip: HashMap<Arc<str>, Instant>,
    deadlines: HashMap<String, i64>,
    drive_retries: HashMap<String, DriveRetry>,
    /// Route outcome reports that routing failed to take, by attempt id: how many
    /// times in a row, and when the next try is due. Kept in memory only; after a
    /// restart each listed report is tried once more before backing off again.
    route_reports: HashMap<String, RouteReportRetry>,
    /// Stops of an ended consult's runs that the runner didn't confirm, by attempt id.
    /// Kept in memory only: after a restart each one is tried again at once.
    parent_stops: HashMap<String, ParentStopWait>,
    /// Set while a round of such stops runs. True once the consult owner has to look
    /// again when it ends.
    parent_stop_round: Option<bool>,
    report_repair: ReportRepair,
    wake: Option<Arc<dyn Fn() + Send + Sync>>,
}

struct DriveRetry {
    phase_epoch: i64,
    until: i64,
}
prefrontal_core::held_bytes!(none: DriveRetry);

struct RouteReportRetry {
    failures: i64,
    next_at: i64,
}
prefrontal_core::held_bytes!(none: RouteReportRetry);

/// The search for reports of ended consults that aren't in place. Kept in memory
/// only: every start checks all recent ones.
#[derive(Default)]
struct ReportRepair {
    /// Whether this process has checked every recent ending once.
    checked: bool,
    running: bool,
    scan: Option<DueReports>,
    /// The consults whose reports are still missing.
    owed: HashSet<String>,
    failures: i64,
    next_at: i64,
}

/// A recent-ending scan, or a retry limited to IDs whose reports were still missing.
#[derive(Clone, Default)]
pub(super) struct DueReports {
    pub(super) cursor: ConsultReportCursor,
    owed: Option<Arc<OwedReportIds>>,
}

struct OwedReportIds {
    ids: HashSet<String>,
    json: OnceLock<String>,
}

impl DueReports {
    pub(super) fn owed_json(&self) -> Option<&str> {
        self.owed.as_ref().map(|owed| {
            owed.json
                .get_or_init(|| {
                    serde_json::to_string(&owed.ids).expect("report IDs encode as JSON")
                })
                .as_str()
        })
    }
}

pub(super) struct ReportPageRun {
    recovery: Arc<Mutex<RecoveryInputs>>,
    wake: bool,
}

impl Drop for ReportPageRun {
    fn drop(&mut self) {
        let wake = {
            let mut inputs = self
                .recovery
                .lock()
                .expect("consult recovery inputs poisoned");
            inputs.report_repair.running = false;
            self.wake.then(|| inputs.wake.clone()).flatten()
        };
        if let Some(wake) = wake {
            wake();
        }
    }
}

const PARENT_STOP_RETRY_MS: i64 = 30_000;
const PARENT_STOP_RETRY_MAX_MS: i64 = 10 * 60 * 1000;

struct ParentStopWait {
    failures: u32,
    next_at: i64,
}
prefrontal_core::held_bytes!(none: ParentStopWait);

/// Held while one round stops the runs of ended consults.
pub(super) struct ParentStopRound {
    recovery: Arc<Mutex<RecoveryInputs>>,
}

impl Drop for ParentStopRound {
    fn drop(&mut self) {
        let wake = {
            let mut inputs = self
                .recovery
                .lock()
                .expect("consult recovery inputs poisoned");
            let look_again = inputs.parent_stop_round.take().unwrap_or(false);
            look_again.then(|| inputs.wake.clone()).flatten()
        };
        if let Some(wake) = wake {
            wake();
        }
    }
}

pub struct ConsultInflightGuard {
    guard: Option<CoreDriveGuard>,
    diagnostics: Arc<ClaimDiagnostics>,
    recovery: Arc<Mutex<RecoveryInputs>>,
}

impl ConsultInflightGuard {
    pub(super) async fn run_drive(&self, drive: impl Future<Output = ()>) {
        self.diagnostics.run(drive).await;
    }
}

impl Drop for ConsultInflightGuard {
    fn drop(&mut self) {
        // Serialize failed-claim registration with release. Otherwise a release
        // between a failed claim and registration could leave recovery asleep.
        let wake = {
            let mut inputs = self
                .recovery
                .lock()
                .expect("consult recovery inputs poisoned");
            let consult_id = self.diagnostics.consult_id.as_ref();
            inputs.active_claims.remove(consult_id);
            drop(self.guard.take());
            inputs
                .blocked_claims
                .remove(consult_id)
                .then(|| inputs.wake.clone())
                .flatten()
        };
        if let Some(wake) = wake {
            wake();
        }
    }
}

impl Default for Consult {
    fn default() -> Self {
        Self {
            consult_kicks: Arc::new(Mutex::new(ConsultKickState::default())),
            consult_inflight: ConsultInflight::default(),
            consult_drive_caps: Arc::new(Mutex::new(HashMap::new())),
            partition_child_skip_cycles: Arc::new(Mutex::new(HashMap::new())),
            consult_drive_failures: Arc::new(Mutex::new(HashMap::new())),
            last_consult_retention_at: Arc::new(AtomicI64::new(0)),
            recovery: Arc::new(Mutex::new(RecoveryInputs::default())),
        }
    }
}

impl Consult {
    /// Tests that call individual consult phases bypass the in-flight claim.
    /// Their command calls must not also start an owner loop against the same state.
    #[cfg(any(test, feature = "test-support"))]
    pub fn use_manual_drives_for_test(&self) {
        let mut kicks = self.consult_kicks.lock().expect("consult kicks poisoned");
        assert!(
            kicks.workers.is_empty(),
            "select manual drives before firing a consult"
        );
        kicks.manual_drives = true;
    }

    pub fn claim_drive(&self, consult_id: &str) -> Option<ConsultInflightGuard> {
        self.claim_drive_inner(consult_id, ClaimSource::Other, false, |_| {})
    }

    pub(super) fn claim_kick_drive(&self, consult_id: &str) -> Option<ConsultInflightGuard> {
        self.claim_drive_inner(consult_id, ClaimSource::Kick, false, |_| {})
    }

    pub(crate) fn claim_reprobe_drive(&self, consult_id: &str) -> Option<ConsultInflightGuard> {
        // Re-probes queue a kick on contention rather than subscribing to claim release.
        self.claim_drive_inner(consult_id, ClaimSource::Recovery, false, |_| {})
    }

    pub fn claim_recovery_drive(&self, consult_id: &str) -> Option<ConsultInflightGuard> {
        self.claim_drive_inner(consult_id, ClaimSource::Recovery, true, |line| {
            eprintln!("{line}");
        })
    }

    fn claim_drive_inner(
        &self,
        consult_id: &str,
        source: ClaimSource,
        watch_release: bool,
        report_skip: impl FnOnce(String),
    ) -> Option<ConsultInflightGuard> {
        let mut inputs = self
            .recovery
            .lock()
            .expect("consult recovery inputs poisoned");
        match self.consult_inflight.claim(consult_id) {
            Some(guard) => {
                let diagnostics = Arc::new(ClaimDiagnostics::new(consult_id, source));
                inputs.active_claims.insert(
                    Arc::clone(&diagnostics.consult_id),
                    Arc::clone(&diagnostics),
                );
                Some(ConsultInflightGuard {
                    guard: Some(guard),
                    diagnostics,
                    recovery: Arc::clone(&self.recovery),
                })
            }
            None => {
                if watch_release {
                    inputs.blocked_claims.insert(consult_id.to_owned());
                    let now = Instant::now();
                    if inputs
                        .last_claim_skip
                        .get(consult_id)
                        .is_some_and(|last| now - *last < DRIVE_REPORT_INTERVAL)
                    {
                        return None;
                    }
                    let diagnostics = inputs.active_claims.get(consult_id)?;
                    let report = diagnostics.skipped(now)?;
                    let key = Arc::clone(&diagnostics.consult_id);
                    inputs.last_claim_skip.insert(key, now);
                    drop(inputs);
                    report_skip(report);
                }
                None
            }
        }
    }

    pub fn set_recovery_waker(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        self.recovery
            .lock()
            .expect("consult recovery inputs poisoned")
            .wake = Some(wake);
    }

    /// Repeated observations may shorten a hold but must not slide its retry
    /// forward on each unrelated wake. Expired holds are consumed at pass start.
    pub fn defer_recovery(&self, key: String, at: i64) {
        let wake = {
            let mut inputs = self
                .recovery
                .lock()
                .expect("consult recovery inputs poisoned");
            if inputs.deadlines.get(&key).is_some_and(|old| *old <= at) {
                return;
            }
            inputs.deadlines.insert(key, at);
            inputs.wake.clone()
        };
        if let Some(wake) = wake {
            wake();
        }
    }

    pub fn consume_recovery_deadlines(&self, now: i64) {
        let mut inputs = self
            .recovery
            .lock()
            .expect("consult recovery inputs poisoned");
        inputs.deadlines.retain(|_, at| *at > now);
        inputs.drive_retries.retain(|_, retry| retry.until > now);
        let now = Instant::now();
        inputs
            .last_claim_skip
            .retain(|_, last| now - *last < DRIVE_REPORT_INTERVAL);
    }

    pub fn recovery_deadline(&self, now: i64) -> Option<i64> {
        let inputs = self
            .recovery
            .lock()
            .expect("consult recovery inputs poisoned");
        let holds = inputs
            .deadlines
            .values()
            .copied()
            .chain(inputs.drive_retries.values().map(|retry| retry.until))
            .chain(inputs.route_reports.values().map(|retry| retry.next_at))
            .chain(inputs.parent_stops.values().map(|wait| wait.next_at))
            .chain((!inputs.report_repair.owed.is_empty()).then_some(inputs.report_repair.next_at))
            .filter(|at| *at > now)
            .min();
        drop(inputs);
        let cooldown = self
            .consult_drive_caps
            .lock()
            .expect("consult drive caps poisoned")
            .values()
            .map(|cap| cap.cooldown_until)
            .filter(|at| *at > now)
            .min();
        holds.into_iter().chain(cooldown).min()
    }

    /// Claim one page. Only the background task holding the claim may advance the scan.
    pub(super) fn begin_report_page(&self, now: i64) -> Option<(ReportPageRun, DueReports)> {
        let mut inputs = self
            .recovery
            .lock()
            .expect("consult recovery inputs poisoned");
        let repair = &mut inputs.report_repair;
        if repair.running {
            return None;
        }
        if repair.scan.is_none() {
            let mut scan = DueReports::default();
            if repair.checked {
                if repair.owed.is_empty() || repair.next_at > now {
                    return None;
                }
                scan.owed = Some(Arc::new(OwedReportIds {
                    ids: std::mem::take(&mut repair.owed),
                    json: OnceLock::new(),
                }));
            } else {
                repair.owed.clear();
            }
            repair.scan = Some(scan);
        }
        repair.running = true;
        Some((
            ReportPageRun {
                recovery: Arc::clone(&self.recovery),
                wake: false,
            },
            repair
                .scan
                .as_ref()
                .expect("report scan initialized")
                .clone(),
        ))
    }

    /// Continue with the next page, or back off if any report still needs repair.
    pub(super) fn finish_report_page(
        &self,
        run: &mut ReportPageRun,
        next: Option<ConsultReportCursor>,
        missing: HashSet<String>,
        now: i64,
    ) {
        let mut inputs = self
            .recovery
            .lock()
            .expect("consult recovery inputs poisoned");
        let repair = &mut inputs.report_repair;
        repair.owed.extend(missing);
        if let (Some(next), Some(scan)) = (next, repair.scan.as_mut()) {
            scan.cursor = next;
            run.wake = true;
            return;
        }
        repair.scan = None;
        repair.checked = true;
        if !repair.owed.is_empty() {
            repair.failures = repair.failures.saturating_add(1);
            repair.next_at = now.saturating_add(prefrontal_core_store::push_retry_backoff_ms(
                repair.failures,
            ));
            run.wake = true;
        } else {
            repair.failures = 0;
        }
    }

    /// Have the recovery put a report in place that couldn't be published when
    /// its consult ended.
    pub(super) fn owe_report(&self, consult_id: &str, now: i64) {
        let wake = {
            let mut inputs = self
                .recovery
                .lock()
                .expect("consult recovery inputs poisoned");
            let repair = &mut inputs.report_repair;
            if repair.owed.is_empty() {
                repair.next_at =
                    now.saturating_add(prefrontal_core_store::push_retry_backoff_ms(1));
            }
            repair.owed.insert(consult_id.to_owned());
            inputs.wake.clone()
        };
        if let Some(wake) = wake {
            wake();
        }
    }

    /// Begin a round of stops. While another one runs there is none to begin, but its end
    /// wakes the consult owner, because it may have read the queue before the newest rows.
    pub(super) fn begin_parent_stops(&self) -> Option<ParentStopRound> {
        let mut inputs = self
            .recovery
            .lock()
            .expect("consult recovery inputs poisoned");
        if let Some(look_again) = inputs.parent_stop_round.as_mut() {
            *look_again = true;
            return None;
        }
        inputs.parent_stop_round = Some(false);
        Some(ParentStopRound {
            recovery: Arc::clone(&self.recovery),
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn parent_stops_running(&self) -> bool {
        self.recovery
            .lock()
            .expect("consult recovery inputs poisoned")
            .parent_stop_round
            .is_some()
    }

    /// The stops that wait for their own next time after `now`.
    pub(super) fn held_parent_stops(&self, now: i64) -> HashSet<String> {
        self.recovery
            .lock()
            .expect("consult recovery inputs poisoned")
            .parent_stops
            .iter()
            .filter(|(_, wait)| wait.next_at > now)
            .map(|(attempt_id, _)| attempt_id.clone())
            .collect()
    }

    /// Record that a stop wasn't confirmed: it is due again after 30 s, then after twice
    /// as long each time, up to 10 minutes.
    pub(super) fn defer_parent_stop(&self, attempt_id: &str, now: i64) {
        let mut inputs = self
            .recovery
            .lock()
            .expect("consult recovery inputs poisoned");
        let wait = inputs
            .parent_stops
            .entry(attempt_id.to_owned())
            .or_insert(ParentStopWait {
                failures: 0,
                next_at: now,
            });
        let delay = PARENT_STOP_RETRY_MS << wait.failures.min(5);
        wait.failures = wait.failures.saturating_add(1);
        wait.next_at = now.saturating_add(delay.min(PARENT_STOP_RETRY_MAX_MS));
        // The owner worked out its next wake without this one.
        if let Some(look_again) = inputs.parent_stop_round.as_mut() {
            *look_again = true;
        }
    }

    pub(super) fn clear_parent_stop(&self, attempt_id: &str) {
        self.recovery
            .lock()
            .expect("consult recovery inputs poisoned")
            .parent_stops
            .remove(attempt_id);
    }

    /// Keep waits only for the stops still owed.
    pub(super) fn retain_parent_stops(&self, owed: &HashSet<&str>) {
        self.recovery
            .lock()
            .expect("consult recovery inputs poisoned")
            .parent_stops
            .retain(|attempt_id, _| owed.contains(attempt_id.as_str()));
    }

    pub fn has_drive_retry(&self, consult_id: &str) -> bool {
        self.recovery
            .lock()
            .expect("consult recovery inputs poisoned")
            .drive_retries
            .contains_key(consult_id)
    }

    /// When the route outcome report of `attempt_id` may be sent again, if it
    /// failed and its backoff hasn't passed at `now`.
    pub fn route_report_held_until(&self, attempt_id: &str, now: i64) -> Option<i64> {
        self.recovery
            .lock()
            .expect("consult recovery inputs poisoned")
            .route_reports
            .get(attempt_id)
            .map(|retry| retry.next_at)
            .filter(|next_at| *next_at > now)
    }

    /// Record that routing failed to take the route outcome report of `attempt_id`
    /// for a reason a later try may get past, and return when that try is due: 30 s
    /// after the first failure, doubling up to 15 minutes. The consult owner wakes
    /// for it through [`Self::recovery_deadline`].
    pub fn defer_route_report(&self, attempt_id: &str, now: i64) -> i64 {
        let mut inputs = self
            .recovery
            .lock()
            .expect("consult recovery inputs poisoned");
        let retry = inputs
            .route_reports
            .entry(attempt_id.to_owned())
            .or_insert(RouteReportRetry {
                failures: 0,
                next_at: now,
            });
        retry.failures = retry.failures.saturating_add(1);
        retry.next_at =
            now.saturating_add(prefrontal_core_store::push_retry_backoff_ms(retry.failures));
        retry.next_at
    }

    /// Forget the retry state of a report that was taken or dropped.
    pub fn clear_route_report(&self, attempt_id: &str) {
        self.recovery
            .lock()
            .expect("consult recovery inputs poisoned")
            .route_reports
            .remove(attempt_id);
    }

    /// Keep retry state only for the reports still waiting, so a row that left the
    /// reporter's page by any other path doesn't hold a deadline.
    pub fn retain_route_reports(&self, waiting: &HashSet<&str>) {
        self.recovery
            .lock()
            .expect("consult recovery inputs poisoned")
            .route_reports
            .retain(|attempt_id, _| waiting.contains(attempt_id.as_str()));
    }

    pub fn defer_drive_retry(&self, consult_id: &str, phase_epoch: i64, until: i64) {
        let wake = {
            let mut inputs = self
                .recovery
                .lock()
                .expect("consult recovery inputs poisoned");
            if inputs
                .drive_retries
                .get(consult_id)
                .is_some_and(|retry| retry.phase_epoch == phase_epoch && retry.until <= until)
            {
                return;
            }
            inputs
                .drive_retries
                .insert(consult_id.to_owned(), DriveRetry { phase_epoch, until });
            inputs.wake.clone()
        };
        if let Some(wake) = wake {
            wake();
        }
    }

    /// A retry belongs to the phase that failed. All drive entry points check
    /// the persisted epoch so a successful transition cannot cool its successor.
    pub fn drive_retry_deferred(
        &self,
        consult_id: &str,
        phase_epoch: Option<i64>,
        now: i64,
    ) -> bool {
        let mut inputs = self
            .recovery
            .lock()
            .expect("consult recovery inputs poisoned");
        let Some(retry) = inputs.drive_retries.get(consult_id) else {
            return false;
        };
        if retry.until <= now || phase_epoch.is_some_and(|epoch| epoch != retry.phase_epoch) {
            inputs.drive_retries.remove(consult_id);
            return false;
        }
        true
    }

    pub fn clear_drive_retry(&self, consult_id: &str) {
        self.recovery
            .lock()
            .expect("consult recovery inputs poisoned")
            .drive_retries
            .remove(consult_id);
    }

    /// A wait for the next drive claim release, registered now. Create it before
    /// trying a claim, so a release between a failed claim and the `.await`
    /// still wakes the caller.
    pub fn drive_release_notified(&self) -> std::pin::Pin<Box<tokio::sync::futures::Notified<'_>>> {
        self.consult_inflight.release_notified()
    }

    pub fn queue_kick(&self, consult_id: String) -> bool {
        let mut kicks = self.consult_kicks.lock().expect("consult kicks poisoned");
        #[cfg(any(test, feature = "test-support"))]
        if kicks.manual_drives {
            return false;
        }
        kicks.pending.insert(consult_id.clone());
        kicks.workers.insert(consult_id)
    }

    pub fn take_queued_kick(&self, consult_id: &str) {
        self.consult_kicks
            .lock()
            .expect("consult kicks poisoned")
            .pending
            .remove(consult_id);
    }

    /// Returns true after releasing a worker with no newly queued drive.
    pub fn finish_kick(&self, consult_id: &str) -> bool {
        let mut kicks = self.consult_kicks.lock().expect("consult kicks poisoned");
        if kicks.pending.contains(consult_id) {
            false
        } else {
            kicks.workers.remove(consult_id);
            true
        }
    }

    pub fn release_kick_worker(&self, consult_id: &str) {
        self.consult_kicks
            .lock()
            .expect("consult kicks poisoned")
            .workers
            .remove(consult_id);
    }

    #[cfg(test)]
    pub fn has_kick_worker(&self, consult_id: &str) -> bool {
        self.consult_kicks
            .lock()
            .expect("consult kicks poisoned")
            .workers
            .contains(consult_id)
    }

    pub fn is_drive_cooled(&self, consult_id: &str, now: i64) -> bool {
        self.consult_drive_caps
            .lock()
            .expect("consult drive caps poisoned")
            .get(consult_id)
            .is_some_and(|state| state.cooldown_until > now)
    }

    pub fn clear_drive_cap(&self, consult_id: &str) {
        self.consult_drive_caps
            .lock()
            .expect("consult drive caps poisoned")
            .remove(consult_id);
        self.recovery
            .lock()
            .expect("consult recovery inputs poisoned")
            .deadlines
            .remove(&format!("drive-cap:{consult_id}"));
    }

    pub fn note_drive_cap(&self, consult_id: &str, now: i64) -> u32 {
        let mut caps = self
            .consult_drive_caps
            .lock()
            .expect("consult drive caps poisoned");
        let state = caps
            .entry(consult_id.to_owned())
            .or_insert(ConsultDriveCapState {
                consecutive_caps: 0,
                cooldown_until: 0,
            });
        state.consecutive_caps = state.consecutive_caps.saturating_add(1);
        if state.consecutive_caps >= CONSULT_DRIVE_CAP_COOLDOWN_AFTER_PASSES {
            state.cooldown_until = now.saturating_add(CONSULT_DRIVE_CAP_COOLDOWN_MS);
        }
        let count = state.consecutive_caps;
        drop(caps);
        let wake = {
            let mut inputs = self
                .recovery
                .lock()
                .expect("consult recovery inputs poisoned");
            let key = format!("drive-cap:{consult_id}");
            if count >= CONSULT_DRIVE_CAP_COOLDOWN_AFTER_PASSES {
                inputs.deadlines.remove(&key);
            } else {
                inputs.deadlines.insert(key, now.saturating_add(1));
            }
            inputs.wake.clone()
        };
        if let Some(wake) = wake {
            wake();
        }
        count
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn has_drive_cap(&self, consult_id: &str) -> bool {
        self.consult_drive_caps
            .lock()
            .expect("consult drive caps poisoned")
            .contains_key(consult_id)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_drive_cap(&self, consult_id: String, consecutive_caps: u32, cooldown_until: i64) {
        self.consult_drive_caps
            .lock()
            .expect("consult drive caps poisoned")
            .insert(
                consult_id,
                ConsultDriveCapState {
                    consecutive_caps,
                    cooldown_until,
                },
            );
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_drive_cap_cooldown(&self, consult_id: &str, cooldown_until: i64) {
        if let Some(state) = self
            .consult_drive_caps
            .lock()
            .expect("consult drive caps poisoned")
            .get_mut(consult_id)
        {
            state.cooldown_until = cooldown_until;
        }
    }

    pub fn note_partition_child_skip_cycle(
        &self,
        parent_consult_id: &str,
        child_is_cooled: bool,
    ) -> u32 {
        let mut cycles = self
            .partition_child_skip_cycles
            .lock()
            .expect("partition child skip cycles poisoned");
        if child_is_cooled {
            let cycle = cycles.entry(parent_consult_id.to_owned()).or_insert(0);
            *cycle = cycle.saturating_add(1);
            *cycle
        } else {
            cycles.remove(parent_consult_id);
            0
        }
    }

    pub fn clear_partition_child_skip_cycle(&self, parent_consult_id: &str) {
        self.partition_child_skip_cycles
            .lock()
            .expect("partition child skip cycles poisoned")
            .remove(parent_consult_id);
    }

    pub fn clear_drive_failure(&self, consult_id: &str) {
        self.consult_drive_failures
            .lock()
            .expect("drive failures poisoned")
            .remove(consult_id);
    }

    /// Drops every per-consult map entry once the consult is terminal.
    ///
    /// A terminal consult is never driven to progress again, so nothing would
    /// otherwise remove its failure strikes, partition child-skip count or
    /// drive-cap cooldown, and the maps would grow with every ended consult.
    /// The consult module's terminal writes call this directly, the drive loop
    /// calls it whenever it reads a consult that is already terminal, and the
    /// recovery pass calls it for tracked consults other modules ended.
    pub fn evict_terminal(&self, consult_id: &str) {
        self.clear_drive_failure(consult_id);
        self.clear_partition_child_skip_cycle(consult_id);
        self.clear_drive_cap(consult_id);
        self.clear_drive_retry(consult_id);
    }

    /// Ids holding an entry in any per-consult drive map, without duplicates.
    pub fn tracked_consult_ids(&self) -> Vec<String> {
        let mut ids: HashSet<String> = self
            .consult_drive_failures
            .lock()
            .expect("drive failures poisoned")
            .keys()
            .cloned()
            .collect();
        ids.extend(
            self.partition_child_skip_cycles
                .lock()
                .expect("partition child skip cycles poisoned")
                .keys()
                .cloned(),
        );
        ids.extend(
            self.consult_drive_caps
                .lock()
                .expect("consult drive caps poisoned")
                .keys()
                .cloned(),
        );
        ids.extend(
            self.recovery
                .lock()
                .expect("consult recovery inputs poisoned")
                .drive_retries
                .keys()
                .cloned(),
        );
        ids.into_iter().collect()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn partition_child_skip_cycles(&self, parent_consult_id: &str) -> Option<u32> {
        self.partition_child_skip_cycles
            .lock()
            .expect("partition child skip cycles poisoned")
            .get(parent_consult_id)
            .copied()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn drive_failure_strikes(&self, consult_id: &str) -> Option<u32> {
        self.consult_drive_failures
            .lock()
            .expect("drive failures poisoned")
            .get(consult_id)
            .map(|failure| failure.strikes)
    }

    pub fn note_drive_failure(&self, consult_id: &str, error_message: &str) -> (u32, bool) {
        let mut failures = self
            .consult_drive_failures
            .lock()
            .expect("drive failures poisoned");
        let entry = failures.entry(consult_id.to_string()).or_default();
        entry.strikes = entry.strikes.saturating_add(1);
        if entry.last_message == error_message {
            entry.identical_message_streak = entry.identical_message_streak.saturating_add(1);
        } else {
            entry.last_message = error_message.to_string();
            entry.identical_message_streak = 1;
        }
        (entry.strikes, entry.identical_message_streak >= 2)
    }

    pub fn run_retention_maintenance(&self, ctx: &dyn ConsultCtx, now: i64) {
        if !claim_consult_retention_pass(&self.last_consult_retention_at, now, || {}) {
            return;
        }
        let retention = match ctx.consult_retention_days() {
            Ok((raw_attempt_days, child_days)) => ConsultRetentionConfig {
                raw_attempt_days,
                child_days,
            },
            Err(_) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: consult retention configuration is invalid; skipping new retention operations"
                );
                return;
            }
        };
        run_consult_retention_operations(retention, |operation, config| {
            let result = match operation {
                ConsultRetentionOperation::Backfill => ctx.backfill_terminal_consult_usage(),
                ConsultRetentionOperation::RawAttempts => {
                    ctx.prune_raw_consult_attempts(now, config.raw_attempt_days)
                }
                ConsultRetentionOperation::SynthesisResults => {
                    ctx.prune_synthesis_results(now, config.child_days)
                }
                ConsultRetentionOperation::EvidenceStaging => {
                    ctx.prune_evidence_staging(now, config.child_days)
                }
                ConsultRetentionOperation::ConsultEvidence => {
                    ctx.prune_consult_evidence(now, config.child_days)
                }
                ConsultRetentionOperation::MemberVerdicts => {
                    ctx.prune_member_verdicts(now, config.child_days)
                }
                ConsultRetentionOperation::SpecRounds => {
                    ctx.prune_spec_rounds(now, config.child_days)
                }
            };
            if let Err(error) = result {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: consult retention operation failed: {error}"
                );
            }
        });
    }
}

fn claim_consult_retention_pass(
    last_consult_retention_at: &AtomicI64,
    now: i64,
    after_read: impl FnOnce(),
) -> bool {
    let last = last_consult_retention_at.load(Ordering::Relaxed);
    if now.saturating_sub(last) < RETENTION_INTERVAL_MS {
        return false;
    }
    after_read();
    last_consult_retention_at
        .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
        .is_ok()
}

fn run_consult_retention_operations(
    config: ConsultRetentionConfig,
    mut operation: impl FnMut(ConsultRetentionOperation, ConsultRetentionConfig),
) {
    for operation_kind in [
        ConsultRetentionOperation::Backfill,
        ConsultRetentionOperation::RawAttempts,
        ConsultRetentionOperation::SynthesisResults,
        ConsultRetentionOperation::EvidenceStaging,
        ConsultRetentionOperation::ConsultEvidence,
        ConsultRetentionOperation::MemberVerdicts,
        ConsultRetentionOperation::SpecRounds,
    ] {
        operation(operation_kind, config);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Barrier, Mutex,
    };
    use std::time::Duration;

    use tokio::{sync::Notify, time};

    use super::{
        claim_consult_retention_pass, run_consult_retention_operations, Consult,
        ConsultRetentionConfig, ConsultRetentionOperation, RETENTION_INTERVAL_MS,
    };
    use crate::consult::drive_diagnostics::{ClaimSource, MintProgress, MintStep};
    use crate::consult::{ConsultCtx, ConsultDriveSeam};

    #[test]
    fn consult_recovery_claim_release_signals_only_observed_contention() {
        let consult = Consult::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        consult.set_recovery_waker(Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
        }));
        drop(consult.claim_recovery_drive("inline").unwrap());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "the owner's own inline claims cannot rearm it"
        );
        let guard = consult.claim_drive("detached").unwrap();
        assert!(consult.claim_recovery_drive("detached").is_none());
        drop(guard);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        drop(consult.claim_recovery_drive("detached").unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[derive(Default)]
    struct HeldMint {
        entered: Notify,
        release: Notify,
    }

    impl ConsultDriveSeam for HeldMint {
        async fn run_consult_drive_seam(&self, _consult_id: String) {
            let progress = MintProgress::start();
            progress.step(MintStep::StoreMint);
            self.entered.notify_one();
            self.release.notified().await;
        }

        fn rearm_consult_recovery_after_drive(&self) {}
    }

    #[tokio::test(start_paused = true)]
    async fn recovery_skip_names_held_kick_claim_step_and_age() {
        let consult = Consult::default();
        let seam = Arc::new(HeldMint::default());
        let id = "ct_held";
        consult.kick(Arc::clone(&seam), id.to_owned());
        seam.entered.notified().await;

        let skip = || {
            let mut line = None;
            let claim = consult.claim_drive_inner(id, ClaimSource::Recovery, true, |report| {
                line = Some(report);
            });
            assert!(claim.is_none(), "the running drive retains its claim");
            line
        };
        time::advance(Duration::from_secs(4)).await;
        assert!(skip().is_none(), "fresh contention is silent");
        time::advance(Duration::from_secs(1)).await;
        let first = skip().expect("recovery reports a held claim");
        assert!(first.contains("consult=ct_held source=kick held_ms=5000 step=mint.store_mint"));
        assert!(skip().is_none(), "repeated contention is throttled");

        let released = consult.drive_release_notified();
        seam.release.notify_one();
        released.await;
        let _next_claim = consult.claim_kick_drive(id).unwrap();
        time::advance(Duration::from_secs(599)).await;
        assert!(
            skip().is_none(),
            "a replacement claim keeps the skip throttle"
        );
        time::advance(Duration::from_secs(1)).await;
        let next = skip().expect("a new skip can be reported after ten minutes");
        assert!(next.contains("held_ms=600000 step=none"));
    }

    #[test]
    fn consult_recovery_private_holds_do_not_slide_on_unrelated_wakes() {
        let consult = Consult::default();
        consult.defer_recovery("provider".into(), 100);
        consult.defer_recovery("provider".into(), 150);
        assert_eq!(consult.recovery_deadline(0), Some(100));
        consult.defer_recovery("provider".into(), 90);
        assert_eq!(consult.recovery_deadline(0), Some(90));
        consult.consume_recovery_deadlines(90);
        assert_eq!(consult.recovery_deadline(90), None);
        consult.defer_recovery("provider".into(), 120);
        assert_eq!(consult.recovery_deadline(90), Some(120));
    }

    #[test]
    fn concurrent_retention_pass_claims_are_atomic() {
        const THREADS: usize = 8;
        let last = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let barrier = Arc::new(Barrier::new(THREADS));
        let threads: Vec<_> = (0..THREADS)
            .map(|_| {
                let last = Arc::clone(&last);
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    claim_consult_retention_pass(&last, RETENTION_INTERVAL_MS, || {
                        barrier.wait();
                    })
                })
            })
            .collect();
        let claims = threads
            .into_iter()
            .map(|thread| thread.join().expect("retention claimant panicked"))
            .filter(|claimed| *claimed)
            .count();
        assert_eq!(claims, 1, "only one concurrent call may claim the pass");
    }

    #[test]
    fn invalid_retention_config_is_retried_on_later_pass() {
        let ctx = RetentionTestCtx::default();
        let consult = Consult::default();

        consult.run_retention_maintenance(&ctx, RETENTION_INTERVAL_MS);
        assert_eq!(ctx.config_reads.load(Ordering::Relaxed), 1);
        assert_eq!(ctx.operation_calls.load(Ordering::Relaxed), 0);

        consult.run_retention_maintenance(&ctx, RETENTION_INTERVAL_MS * 2);
        assert_eq!(ctx.config_reads.load(Ordering::Relaxed), 2);
        assert_eq!(ctx.operation_calls.load(Ordering::Relaxed), 7);
    }

    #[test]
    fn retention_pass_reads_updated_days() {
        let ctx = RetentionTestCtx::default();
        let consult = Consult::default();
        consult.run_retention_maintenance(&ctx, RETENTION_INTERVAL_MS); // invalid
        consult.run_retention_maintenance(&ctx, RETENTION_INTERVAL_MS * 2);
        consult.run_retention_maintenance(&ctx, RETENTION_INTERVAL_MS * 2 + 1);
        consult.run_retention_maintenance(&ctx, RETENTION_INTERVAL_MS * 3);
        assert_eq!(ctx.config_reads.load(Ordering::Relaxed), 3);
        assert_eq!(
            *ctx.days.lock().unwrap(),
            [7, 30, 30, 30, 30, 30, 1, 2, 2, 2, 2, 2]
        );
    }

    #[test]
    fn retention_operations_receive_config_by_value() {
        let config = ConsultRetentionConfig {
            raw_attempt_days: 7,
            child_days: 30,
        };
        let mut calls = Vec::new();
        run_consult_retention_operations(config, |operation, actual_config| {
            calls.push((operation, actual_config));
        });
        assert_eq!(
            calls,
            [
                (ConsultRetentionOperation::Backfill, config),
                (ConsultRetentionOperation::RawAttempts, config),
                (ConsultRetentionOperation::SynthesisResults, config),
                (ConsultRetentionOperation::EvidenceStaging, config),
                (ConsultRetentionOperation::ConsultEvidence, config),
                (ConsultRetentionOperation::MemberVerdicts, config),
                (ConsultRetentionOperation::SpecRounds, config),
            ]
        );
    }

    #[test]
    fn drive_cap_state_stays_private_to_consult() {
        let consult = Consult::default();
        for _ in 0..super::CONSULT_DRIVE_CAP_COOLDOWN_AFTER_PASSES {
            consult.note_drive_cap("ct-1", 10);
        }
        assert!(consult.is_drive_cooled("ct-1", 10));
        consult.clear_drive_cap("ct-1");
        assert!(!consult.is_drive_cooled("ct-1", 10));
    }

    #[derive(Default)]
    struct RetentionTestCtx {
        config_reads: AtomicUsize,
        operation_calls: AtomicUsize,
        days: Mutex<Vec<i64>>,
    }

    impl ConsultCtx for RetentionTestCtx {
        fn consult_retention_days(&self) -> Result<(i64, i64), String> {
            match self.config_reads.fetch_add(1, Ordering::Relaxed) {
                0 => Err("invalid retention config".to_owned()),
                1 => Ok((7, 30)),
                _ => Ok((1, 2)),
            }
        }

        fn backfill_terminal_consult_usage(&self) -> Result<(), String> {
            self.record_operation()
        }

        fn prune_raw_consult_attempts(&self, _: i64, days: i64) -> Result<(), String> {
            self.record_days(days)
        }

        fn prune_synthesis_results(&self, _: i64, days: i64) -> Result<(), String> {
            self.record_days(days)
        }

        fn prune_evidence_staging(&self, _: i64, days: i64) -> Result<(), String> {
            self.record_days(days)
        }

        fn prune_consult_evidence(&self, _: i64, days: i64) -> Result<(), String> {
            self.record_days(days)
        }

        fn prune_member_verdicts(&self, _: i64, days: i64) -> Result<(), String> {
            self.record_days(days)
        }

        fn prune_spec_rounds(&self, _: i64, days: i64) -> Result<(), String> {
            self.record_days(days)
        }
    }

    impl RetentionTestCtx {
        fn record_days(&self, days: i64) -> Result<(), String> {
            self.days.lock().unwrap().push(days);
            self.record_operation()
        }

        fn record_operation(&self) -> Result<(), String> {
            self.operation_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }
}

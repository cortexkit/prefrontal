//! Production driver for provisional project-id revalidation.
//!
//! The recovery cadence starts one pass at a time (single flight). A pass
//! loads every provisional identity from the store (at most once per reload
//! interval), lets [`RevalidationScheduler`] pick the due targets, asks the
//! projects registry about each target's stored origin directory, and applies
//! a confirmed identity back to the store through a compare-and-set update.
//!
//! Steady-state cost is meant to be near zero: most provisional rows belong to
//! reclaimed worktrees whose directory is gone, and those are answered locally
//! and then left alone for a day. An unavailable registry backs off the whole
//! loop instead of letting every row find the outage on its own.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Duration;

use prefrontal_core_store::{AlfonsoCoreStore, ProvisionalIdentityRole, ProvisionalIdentityRow};
use tokio::sync::Mutex as AsyncMutex;

use crate::markers::{
    DurableIdentityKind, MarkerDeduplicationKey, MarkerSink, ProjectIdentityMarker,
    ProjectIdentityMarkerKind, ProjectIdentityMarkerSubject,
};
use crate::projects_consumer::{ProjectRevalidationOutcome, ProjectsConsumer};
use crate::revalidation::{
    ProvisionalProjectIdentity, RevalidationClock, RevalidationMutation, RevalidationScheduler,
    RevalidationTarget, SystemRevalidationClock, MISMATCH_RECHECK_MS,
};

/// Most targets one pass may ask about.
pub const REVALIDATION_PASS_LIMIT: usize = 50;
/// Wall-clock budget for one pass's registry requests.
pub const REVALIDATION_PASS_BUDGET: Duration = Duration::from_secs(20);
/// How often the provisional rows are re-read from the store.
pub const REVALIDATION_RELOAD_INTERVAL_MS: u64 = 10 * 60 * 1_000;
/// First pause after the registry could not answer; doubles up to the cap.
const REGISTRY_BACKOFF_START_MS: u64 = 60 * 1_000;
const REGISTRY_BACKOFF_MAX_MS: u64 = 30 * 60 * 1_000;

fn subject_kind(role: ProvisionalIdentityRole) -> DurableIdentityKind {
    match role {
        ProvisionalIdentityRole::PeerMessageRecipient => DurableIdentityKind::PeerMessageRecipient,
        ProvisionalIdentityRole::ManagerTaskParent => DurableIdentityKind::ManagerTaskParent,
        ProvisionalIdentityRole::ConsultCaller => DurableIdentityKind::ConsultCaller,
        ProvisionalIdentityRole::PrimarySessionEvidence => {
            DurableIdentityKind::PrimarySessionEvidence
        }
        ProvisionalIdentityRole::TaskWorktree => DurableIdentityKind::TaskWorktree,
    }
}

/// The store role a marker subject names. The peer-roster kinds name rows of
/// the retired `peers` table, so there is nothing left to clear for them.
fn store_role(kind: DurableIdentityKind) -> Option<ProvisionalIdentityRole> {
    Some(match kind {
        DurableIdentityKind::PeerRoster | DurableIdentityKind::PeerOwner => return None,
        DurableIdentityKind::PeerMessageRecipient => ProvisionalIdentityRole::PeerMessageRecipient,
        DurableIdentityKind::ManagerTaskParent => ProvisionalIdentityRole::ManagerTaskParent,
        DurableIdentityKind::ConsultCaller => ProvisionalIdentityRole::ConsultCaller,
        DurableIdentityKind::PrimarySessionEvidence => {
            ProvisionalIdentityRole::PrimarySessionEvidence
        }
        DurableIdentityKind::TaskWorktree => ProvisionalIdentityRole::TaskWorktree,
    })
}

fn target_from_row(
    row: ProvisionalIdentityRow,
    wall_now_ms: i64,
) -> Option<(RevalidationTarget, u64)> {
    // Reconstruct the monotonic delay on startup. A wall clock that moved
    // backwards must not turn a day-long retry into a longer pause.
    let remaining_ms = row.recheck_at_ms.map_or(0, |deadline| {
        u64::try_from(deadline.saturating_sub(wall_now_ms))
            .unwrap_or(0)
            .min(MISMATCH_RECHECK_MS)
    });
    let subject =
        ProjectIdentityMarkerSubject::durable(subject_kind(row.role), row.record_key).ok()?;
    let identity =
        ProvisionalProjectIdentity::new(row.project_id, true, Some(row.provisional_since)).ok()?;
    let target =
        RevalidationTarget::persisted(subject, identity, row.origin.map(PathBuf::from)).ok()?;
    Some((target, remaining_ms))
}

/// Keeps marker deduplication in memory and writes the markers an operator
/// acts on to stderr. Per-row mint, stuck, gone, and no-origin markers are
/// only counted: with thousands of provisional rows a line each would bury
/// the log, so the pass reports their counts at debug level instead.
#[derive(Default)]
struct LoggingMarkerSink {
    seen: BTreeSet<MarkerDeduplicationKey>,
}

impl LoggingMarkerSink {
    fn retain_scheduled(&mut self, scheduler: &RevalidationScheduler) {
        self.seen
            .retain(|key| scheduler.contains_subject(&key.subject));
    }
}

impl MarkerSink for LoggingMarkerSink {
    type Error = std::convert::Infallible;

    fn record_once(
        &mut self,
        key: MarkerDeduplicationKey,
        marker: ProjectIdentityMarker,
    ) -> Result<bool, Self::Error> {
        // Availability keys describe one outage, not the subject's whole life.
        // Keep same-state duplicates suppressed until the opposite transition.
        let reset_kind = match marker.kind() {
            ProjectIdentityMarkerKind::ProjectIdRegistryUnavailable => {
                Some(ProjectIdentityMarkerKind::ProjectIdRegistryRestored)
            }
            ProjectIdentityMarkerKind::ProjectIdRegistryRestored => {
                Some(ProjectIdentityMarkerKind::ProjectIdRegistryUnavailable)
            }
            _ => None,
        };
        if let Some(reset_kind) = reset_kind {
            self.seen
                .retain(|seen| seen.subject != key.subject || seen.kind != reset_kind);
        }
        if !self.seen.insert(key) {
            return Ok(false);
        }
        match marker.kind() {
            ProjectIdentityMarkerKind::ProjectIdRevalidationMismatch
            | ProjectIdentityMarkerKind::ProjectIdRegistryUnavailable
            | ProjectIdentityMarkerKind::ProjectIdRegistryRestored => {
                if let Ok(line) = serde_json::to_string(&marker) {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] project-id revalidation marker {line}");
                }
            }
            ProjectIdentityMarkerKind::ProjectIdProvisionalMint
            | ProjectIdentityMarkerKind::ProjectIdProvisionalStuck
            | ProjectIdentityMarkerKind::ProjectIdOriginGone
            | ProjectIdentityMarkerKind::ProjectIdNoOrigin => {}
        }
        Ok(true)
    }
}

/// Counts from one pass, also rendered as its log line.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RevalidationPassSummary {
    pub skipped_for_backoff: bool,
    pub asked: usize,
    pub cleared: usize,
    pub clear_refused: usize,
    pub mismatched: usize,
    pub origin_gone: usize,
    pub no_origin: usize,
    pub origin_unreadable: usize,
    pub unavailable: usize,
    pub disabled: usize,
    pub tracked: usize,
    pub load_failed: bool,
}

impl RevalidationPassSummary {
    fn log_line(&self) -> String {
        format!(
            "[{PREFRONTAL_MODULE_ID}] project-id revalidation: asked={} cleared={} clear_refused={} mismatched={} origin_gone={} no_origin={} origin_unreadable={} unavailable={} disabled={} tracked={}",
            self.asked,
            self.cleared,
            self.clear_refused,
            self.mismatched,
            self.origin_gone,
            self.no_origin,
            self.origin_unreadable,
            self.unavailable,
            self.disabled,
            self.tracked,
        )
    }
}

struct LoopState {
    scheduler: RevalidationScheduler,
    markers: LoggingMarkerSink,
    last_load_at_ms: Option<u64>,
    backoff_until_ms: u64,
    next_backoff_ms: u64,
}

/// One revalidation loop per runtime. Passes are serialized by the lock; the
/// recovery cadence's single-flight guard keeps them from queueing up.
pub struct ProjectRevalidationLoop {
    state: AsyncMutex<LoopState>,
    clock: SystemRevalidationClock,
}

impl ProjectRevalidationLoop {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("projects.revalidation", &self.state, |state, _| {
            // Both hold ids and one folder per project, about this many bytes.
            const EACH: usize = 512;
            let entries = state.scheduler.target_count() + state.markers.seen.len();
            (entries, entries * EACH)
        });
    }
}

impl Default for ProjectRevalidationLoop {
    fn default() -> Self {
        Self {
            state: AsyncMutex::new(LoopState {
                scheduler: RevalidationScheduler::new(),
                markers: LoggingMarkerSink::default(),
                last_load_at_ms: None,
                backoff_until_ms: 0,
                next_backoff_ms: REGISTRY_BACKOFF_START_MS,
            }),
            clock: SystemRevalidationClock::default(),
        }
    }
}

impl ProjectRevalidationLoop {
    /// Run one bounded pass. Nothing here returns an error: a store or marker
    /// failure is logged and the next pass tries again.
    pub async fn run_pass(
        &self,
        store: &AlfonsoCoreStore,
        consumer: &dyn ProjectsConsumer,
    ) -> RevalidationPassSummary {
        self.run_pass_with_clock(store, consumer, &self.clock).await
    }

    async fn run_pass_with_clock(
        &self,
        store: &AlfonsoCoreStore,
        consumer: &dyn ProjectsConsumer,
        clock: &(impl RevalidationClock + Sync),
    ) -> RevalidationPassSummary {
        let mut state = self.state.lock().await;
        let state = &mut *state;
        let mut summary = RevalidationPassSummary::default();
        let now = clock.monotonic_now_ms();
        if now < state.backoff_until_ms {
            summary.skipped_for_backoff = true;
            return summary;
        }

        let reload_due = state
            .last_load_at_ms
            .is_none_or(|last| now.saturating_sub(last) >= REVALIDATION_RELOAD_INTERVAL_MS);
        if reload_due {
            match store.load_provisional_identities() {
                Ok(rows) => {
                    let wall_now_ms = clock.wall_now_ms();
                    let targets = rows
                        .into_iter()
                        .filter_map(|row| target_from_row(row, wall_now_ms));
                    let Ok(()) = state.scheduler.sync_persisted(
                        targets,
                        clock.monotonic_now_ms(),
                        &mut state.markers,
                    ) else {
                        summary.load_failed = true;
                        return summary;
                    };
                    state.markers.retain_scheduled(&state.scheduler);
                    state.last_load_at_ms = Some(now);
                }
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: project-id revalidation could not load provisional rows: {error}"
                    );
                    summary.load_failed = true;
                    return summary;
                }
            }
        }

        let checked_at_ms = clock.wall_now_ms();
        let Ok(tick) = state
            .scheduler
            .tick_bounded(
                consumer,
                clock,
                &mut state.markers,
                REVALIDATION_PASS_LIMIT,
                Some(REVALIDATION_PASS_BUDGET),
            )
            .await
        else {
            return summary;
        };
        summary.asked = tick.attempts_started;
        for completion in &tick.completions {
            match &completion.outcome {
                ProjectRevalidationOutcome::Confirmed { .. } => {}
                ProjectRevalidationOutcome::OriginGone => summary.origin_gone += 1,
                ProjectRevalidationOutcome::NoOrigin => summary.no_origin += 1,
                ProjectRevalidationOutcome::OriginUnreadable => summary.origin_unreadable += 1,
                ProjectRevalidationOutcome::Unavailable { .. } => summary.unavailable += 1,
                ProjectRevalidationOutcome::Disabled => summary.disabled += 1,
            }
            match &completion.mutation {
                Some(RevalidationMutation::ClearProvisional {
                    subject,
                    expected_project_id,
                    expected_provisional_since,
                }) => {
                    let ProjectIdentityMarkerSubject::DurableRole { role, record_id } = subject
                    else {
                        continue;
                    };
                    let Some(store_role) = store_role(*role) else {
                        continue;
                    };
                    match store.clear_provisional_project_id(
                        store_role,
                        record_id,
                        expected_project_id,
                        *expected_provisional_since,
                    ) {
                        Ok(true) => summary.cleared += 1,
                        // The row changed after it was loaded (re-stamped,
                        // re-keyed, or deleted). The next reload sees its
                        // current state, so it is dropped from the schedule.
                        Ok(false) => summary.clear_refused += 1,
                        Err(error) => {
                            eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] WARN: project-id revalidation could not clear a provisional flag: {error}"
                            );
                            continue;
                        }
                    }
                    state.scheduler.forget_persisted(subject);
                }
                Some(RevalidationMutation::RecordMismatch(_)) => {
                    summary.mismatched += 1;
                    let attempt = &completion.attempt;
                    let ProjectIdentityMarkerSubject::DurableRole { role, record_id } =
                        &attempt.subject
                    else {
                        continue;
                    };
                    let Some(role) = store_role(*role) else {
                        continue;
                    };
                    if let Err(error) = store.record_provisional_identity_mismatch(
                        role,
                        record_id,
                        (
                            &attempt.expected_project_id,
                            attempt.expected_provisional_since,
                            attempt.origin.as_deref().and_then(std::path::Path::to_str),
                        ),
                        checked_at_ms,
                        checked_at_ms.saturating_add(MISMATCH_RECHECK_MS as i64),
                    ) {
                        tracing::warn!(
                            ?error,
                            "couldn't save the day-long recheck time for a mismatched project id; it is asked again next pass"
                        );
                    }
                }
                None => {}
            }
        }

        // Cleared, replaced, or deleted rows must not leave process-lifetime
        // deduplication keys behind after their schedule has been removed.
        state.markers.retain_scheduled(&state.scheduler);
        if tick.halted_on_unavailable {
            state.backoff_until_ms = now.saturating_add(state.next_backoff_ms);
            state.next_backoff_ms = state
                .next_backoff_ms
                .saturating_mul(2)
                .min(REGISTRY_BACKOFF_MAX_MS);
        } else if tick.attempts_started > 0 {
            state.next_backoff_ms = REGISTRY_BACKOFF_START_MS;
        }
        summary.tracked = state.scheduler.target_count();
        if summary.asked > 0 {
            tracing::debug!("{}", summary.log_line());
        }
        summary
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::path::Path;
    use std::pin::Pin;

    use crate::projects_consumer::{
        ProjectDeadlineContext, ProjectResolveVia, ProjectsResolveResult, UnavailableCause,
    };

    use super::*;

    fn record(sink: &mut LoggingMarkerSink, marker: ProjectIdentityMarker) -> bool {
        sink.record_once(marker.deduplication_key(), marker)
            .unwrap()
    }

    #[test]
    fn logging_markers_emit_each_outage_and_recovery_without_repeating_within_an_episode() {
        let mut sink = LoggingMarkerSink::default();
        let subject =
            ProjectIdentityMarkerSubject::durable(DurableIdentityKind::ManagerTaskParent, "task")
                .unwrap();
        let other =
            ProjectIdentityMarkerSubject::durable(DurableIdentityKind::ManagerTaskParent, "other")
                .unwrap();
        let unavailable = ProjectIdentityMarker::registry_unavailable(
            subject.clone(),
            UnavailableCause::Transport,
        )
        .unwrap();
        let restored = ProjectIdentityMarker::registry_restored(subject.clone()).unwrap();
        let other_unavailable =
            ProjectIdentityMarker::registry_unavailable(other, UnavailableCause::Transport)
                .unwrap();
        let mismatch =
            ProjectIdentityMarker::revalidation_mismatch(subject, "stored", "authority").unwrap();

        assert!(record(&mut sink, other_unavailable.clone()));
        assert!(record(&mut sink, mismatch.clone()));
        for _ in 0..3 {
            assert!(
                record(&mut sink, unavailable.clone()),
                "a new outage is visible"
            );
            assert!(
                !record(&mut sink, unavailable.clone()),
                "the outage is deduplicated"
            );
            assert!(
                record(&mut sink, restored.clone()),
                "the registry can return to ok"
            );
            assert!(
                !record(&mut sink, restored.clone()),
                "recovery is deduplicated"
            );
            assert!(
                !record(&mut sink, other_unavailable.clone()),
                "other subjects keep their episode"
            );
            assert!(
                !record(&mut sink, mismatch.clone()),
                "availability does not reset mismatch evidence"
            );
        }
    }

    struct ConfirmingConsumer(Option<&'static str>);

    impl ProjectsConsumer for ConfirmingConsumer {
        fn resolve<'a>(
            &'a self,
            _canonical_root: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
            Box::pin(async { None })
        }

        fn is_connected(&self) -> bool {
            true
        }

        fn revalidate_project_id<'a>(
            &'a self,
            stored_project_id: &'a str,
            _origin: Option<&'a Path>,
            _deadline_context: &'a ProjectDeadlineContext,
        ) -> Pin<Box<dyn Future<Output = ProjectRevalidationOutcome> + Send + 'a>> {
            let project_id = self.0.unwrap_or(stored_project_id);
            Box::pin(async move {
                ProjectRevalidationOutcome::Confirmed {
                    project_id: project_id.to_string(),
                    via: ProjectResolveVia::Implicit,
                }
            })
        }
    }

    #[tokio::test]
    async fn logging_deduplication_forgets_cleared_and_unloaded_subjects() {
        let scratch = prefrontal_test_support::ScratchDir::new("revalidation-marker-lifetime");
        let path = scratch.path().join("core.sqlite");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "revalidation-marker-lifetime",
                path.to_string_lossy(),
            ))
            .unwrap();
        let connection = rusqlite::Connection::open(&path).unwrap();
        let revalidation = ProjectRevalidationLoop::default();

        for episode in 0..3 {
            connection
                .execute(
                    "INSERT INTO manager_task(background_task_id, status_snapshot, time_created,
                   time_updated, parent_origin_dir, parent_project_id,
                   parent_project_id_provisional, parent_project_id_provisional_since)
                 VALUES (?1, 'completed', 1, 1, '/stamped/parent', 'stored', 1, 5)",
                    [format!("task-{episode}")],
                )
                .unwrap();
            revalidation.state.lock().await.last_load_at_ms = None;
            let pass = revalidation
                .run_pass(&store, &crate::projects_consumer::DisabledProjectsConsumer)
                .await;
            assert_eq!(pass.tracked, 1);
            assert!(!revalidation.state.lock().await.markers.seen.is_empty());

            // A store reload must discard keys for rows removed outside the loop.
            connection.execute("DELETE FROM manager_task", []).unwrap();
            revalidation.state.lock().await.last_load_at_ms = None;
            let pass = revalidation
                .run_pass(&store, &ConfirmingConsumer(None))
                .await;
            assert_eq!(pass.tracked, 0);
            assert!(
                revalidation.state.lock().await.markers.seen.is_empty(),
                "unloaded subjects leave no keys"
            );
        }

        connection
            .execute(
                "INSERT INTO manager_task(background_task_id, status_snapshot, time_created,
               time_updated, parent_origin_dir, parent_project_id,
               parent_project_id_provisional, parent_project_id_provisional_since)
             VALUES ('confirmed', 'completed', 1, 1, '/stamped/parent', 'stored', 1, 5)",
                [],
            )
            .unwrap();
        revalidation.state.lock().await.last_load_at_ms = None;
        let pass = revalidation
            .run_pass(&store, &ConfirmingConsumer(None))
            .await;
        assert_eq!(pass.cleared, 1);
        assert_eq!(pass.tracked, 0);
        assert!(store.load_provisional_identities().unwrap().is_empty());
        assert!(
            revalidation.state.lock().await.markers.seen.is_empty(),
            "confirmed subjects leave no keys"
        );
    }

    struct ManualClock {
        monotonic_ms: u64,
        wall_ms: i64,
    }

    impl RevalidationClock for ManualClock {
        fn monotonic_now_ms(&self) -> u64 {
            self.monotonic_ms
        }

        fn wall_now_ms(&self) -> i64 {
            self.wall_ms
        }
    }

    #[tokio::test]
    async fn mismatch_backoff_survives_restart_but_does_not_follow_a_changed_origin() {
        let scratch = prefrontal_test_support::ScratchDir::new("revalidation-mismatch-restart");
        let path = scratch.path().join("core.sqlite");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "revalidation-mismatch-restart",
                path.to_string_lossy(),
            ))
            .unwrap();
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute(
                "INSERT INTO manager_task(background_task_id, status_snapshot, time_created,
               time_updated, parent_origin_dir, parent_project_id,
               parent_project_id_provisional, parent_project_id_provisional_since)
             VALUES ('mismatch', 'completed', 1, 1, '/stamped/parent', 'stored', 1, 5)",
                [],
            )
            .unwrap();

        let consumer = ConfirmingConsumer(Some("authority"));
        let started_at = 100_000;
        let first = ProjectRevalidationLoop::default()
            .run_pass_with_clock(
                &store,
                &consumer,
                &ManualClock {
                    monotonic_ms: 2_000,
                    wall_ms: started_at,
                },
            )
            .await;
        assert_eq!((first.asked, first.mismatched, first.cleared), (1, 1, 0));
        let rows = store.load_provisional_identities().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].project_id, "stored");
        assert_eq!(rows[0].provisional_since, 5);

        let restarted = ProjectRevalidationLoop::default();
        let mut clock = ManualClock {
            monotonic_ms: 0,
            wall_ms: started_at + 60_000,
        };
        let early = restarted
            .run_pass_with_clock(&store, &consumer, &clock)
            .await;
        assert_eq!((early.tracked, early.asked), (1, 0));
        let remaining_ms = 24 * 60 * 60 * 1_000 - 60_000;
        clock.monotonic_ms += remaining_ms - 1;
        clock.wall_ms += remaining_ms as i64 - 1;
        assert_eq!(
            restarted
                .run_pass_with_clock(&store, &consumer, &clock)
                .await
                .asked,
            0
        );
        clock.monotonic_ms += 1;
        clock.wall_ms += 1;
        let recheck = restarted
            .run_pass_with_clock(&store, &consumer, &clock)
            .await;
        assert_eq!((recheck.asked, recheck.mismatched), (1, 1));

        connection
            .execute("UPDATE manager_task SET parent_origin_dir = '/changed'", [])
            .unwrap();
        clock.monotonic_ms += REVALIDATION_RELOAD_INTERVAL_MS;
        clock.wall_ms += REVALIDATION_RELOAD_INTERVAL_MS as i64;
        let changed = restarted
            .run_pass_with_clock(&store, &consumer, &clock)
            .await;
        assert_eq!((changed.asked, changed.mismatched), (1, 1));
    }
}

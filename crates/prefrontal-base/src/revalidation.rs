//! Scheduling for provisional project-id revalidation.
//!
//! A provisional id was stamped from a directory while the registry could not
//! answer. Revalidation asks the registry about that same directory again and
//! compares the answer with the stored id, so every target carries the origin
//! directory its row was stamped from. This layer never derives or replaces a
//! project id. Durable callers feed it snapshots after commit and apply its
//! returned mutation through a compare-and-set transaction. Unit tests also
//! model connection-local bindings; those entry points are not a runtime API.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::markers::{
    MarkerDomainError, MarkerSink, ProjectIdentityMarker, ProjectIdentityMarkerSubject,
    ProjectIdentitySubjectKind,
};
use crate::projects_consumer::{
    ProjectDeadlineContext, ProjectRevalidationOutcome, ProjectsConsumer,
};

/// A revalidation attempt starts at least this often while a target remains
/// eligible. This is intentionally fixed rather than configuration-controlled.
pub const REVALIDATION_CADENCE_MS: u64 = 60_000;
/// A persisted provisional identity becomes reportable after one day of wall time.
pub const PROVISIONAL_STUCK_AGE_MS: i64 = 24 * 60 * 60 * 1_000;
/// Stuck summaries are repeated at most once per hour and never emitted empty.
pub const STUCK_REPORT_INTERVAL_MS: u64 = 60 * 60 * 1_000;
/// A target whose origin directory is gone, or that has no origin at all, is
/// asked again only after this long. Nearly every provisional row belongs to a
/// reclaimed worktree, so re-asking those every minute would be pure load.
pub const DEAD_ORIGIN_RECHECK_MS: u64 = 24 * 60 * 60 * 1_000;
/// A registry mismatch keeps the id provisional and is rechecked once a day.
pub(crate) const MISMATCH_RECHECK_MS: u64 = 24 * 60 * 60 * 1_000;

/// The identity fields that are eligible for explicit revalidation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvisionalProjectIdentity {
    pub project_id: String,
    pub provisional: bool,
    pub provisional_since: Option<i64>,
}

impl ProvisionalProjectIdentity {
    pub fn new(
        project_id: impl Into<String>,
        provisional: bool,
        provisional_since: Option<i64>,
    ) -> Result<Self, RevalidationInputError> {
        let identity = Self {
            project_id: project_id.into(),
            provisional,
            provisional_since,
        };
        identity.validate()?;
        Ok(identity)
    }

    pub fn validate(&self) -> Result<(), RevalidationInputError> {
        if self.project_id.is_empty() {
            return Err(RevalidationInputError::InvalidIdentity);
        }
        match (self.provisional, self.provisional_since) {
            (false, None) => Ok(()),
            (true, Some(timestamp)) if timestamp >= 0 => Ok(()),
            _ => Err(RevalidationInputError::InvalidIdentity),
        }
    }
}

/// A single durable or connection-local target owned by the scheduling layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevalidationTarget {
    pub subject: ProjectIdentityMarkerSubject,
    pub identity: ProvisionalProjectIdentity,
    /// The directory the provisional id was stamped from, as stored on the
    /// row. `None` when the row kept no origin; such a target can never be
    /// re-checked and ends in a named no-origin outcome.
    pub origin: Option<PathBuf>,
    connected: bool,
}

impl RevalidationTarget {
    /// Create a target backed by a durable role. Its scheduling state may be
    /// reconstructed after restart from the persisted provisional snapshot.
    pub fn persisted(
        subject: ProjectIdentityMarkerSubject,
        identity: ProvisionalProjectIdentity,
        origin: Option<PathBuf>,
    ) -> Result<Self, RevalidationInputError> {
        if subject.kind() != ProjectIdentitySubjectKind::DurableRole {
            return Err(RevalidationInputError::WrongSubjectKind);
        }
        let target = Self {
            subject,
            identity,
            origin,
            connected: true,
        };
        target.validate()?;
        Ok(target)
    }

    /// Create a target backed by a live route binding. Its state is local to the
    /// connection and must be dropped when that connection or binding closes.
    #[cfg(test)]
    pub fn binding(
        subject: ProjectIdentityMarkerSubject,
        identity: ProvisionalProjectIdentity,
        connected: bool,
        origin: Option<PathBuf>,
    ) -> Result<Self, RevalidationInputError> {
        if subject.kind() != ProjectIdentitySubjectKind::RouteBinding {
            return Err(RevalidationInputError::WrongSubjectKind);
        }
        let target = Self {
            subject,
            identity,
            origin,
            connected,
        };
        target.validate()?;
        Ok(target)
    }

    pub fn is_persisted(&self) -> bool {
        self.subject.kind() == ProjectIdentitySubjectKind::DurableRole
    }

    pub fn is_binding(&self) -> bool {
        self.subject.kind() == ProjectIdentitySubjectKind::RouteBinding
    }

    pub fn validate(&self) -> Result<(), RevalidationInputError> {
        self.subject
            .validate()
            .map_err(|_| RevalidationInputError::InvalidSubject)?;
        self.identity.validate()?;
        if self.is_persisted() && !self.connected {
            return Err(RevalidationInputError::InvalidSubject);
        }
        Ok(())
    }
}

/// A persistence operation the caller performs only when the expected snapshot
/// is still current. Neither variant contains a replacement project id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevalidationMutation {
    ClearProvisional {
        subject: ProjectIdentityMarkerSubject,
        expected_project_id: String,
        expected_provisional_since: i64,
    },
    RecordMismatch(RevalidationMismatchEvidence),
}

/// Evidence of an authority reply that differs from the stored opaque id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevalidationMismatchEvidence {
    pub subject: ProjectIdentityMarkerSubject,
    pub stored_project_id: String,
    pub returned_project_id: String,
}

/// One started attempt. The expected fields make a late completion harmless when
/// the underlying durable row or binding has since changed or closed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevalidationAttempt {
    pub subject: ProjectIdentityMarkerSubject,
    pub expected_project_id: String,
    pub expected_provisional_since: i64,
    /// The target's stored origin directory, resolved by the registry.
    pub origin: Option<PathBuf>,
    pub started_at_monotonic_ms: u64,
}

/// One completed revalidation attempt and its required caller-side mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevalidationCompletion {
    pub attempt: RevalidationAttempt,
    pub outcome: ProjectRevalidationOutcome,
    pub mutation: Option<RevalidationMutation>,
}

/// A non-empty periodic report for persisted provisional identities only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvisionalStuckReport {
    pub count: usize,
    pub oldest_age_ms: i64,
}

/// Results emitted by one scheduler tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevalidationTick {
    pub attempts_started: usize,
    pub completions: Vec<RevalidationCompletion>,
    pub stuck_report: Option<ProvisionalStuckReport>,
    /// True when the pass stopped early because the registry was unavailable.
    /// The attempts it did not reach stay due, and the caller backs the whole
    /// loop off rather than letting every row discover the outage separately.
    pub halted_on_unavailable: bool,
}

#[derive(Debug, Clone)]
struct ScheduledTarget {
    target: RevalidationTarget,
    enabled: bool,
    next_attempt_at_monotonic_ms: u64,
    availability: AuthorityAvailability,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuthorityAvailability {
    Unknown,
    Available,
    Unavailable,
}

/// Wall time represents provisional age and deadlines that survive a restart.
/// Monotonic time controls scheduling within a running process.
pub trait RevalidationClock {
    fn monotonic_now_ms(&self) -> u64;
    fn wall_now_ms(&self) -> i64;
}

/// Production clock implementation with independent monotonic and wall sources.
#[derive(Debug)]
pub struct SystemRevalidationClock {
    monotonic_origin: Instant,
}

impl Default for SystemRevalidationClock {
    fn default() -> Self {
        Self {
            monotonic_origin: Instant::now(),
        }
    }
}

impl RevalidationClock for SystemRevalidationClock {
    fn monotonic_now_ms(&self) -> u64 {
        self.monotonic_origin
            .elapsed()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    fn wall_now_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|duration| duration.as_millis().try_into().ok())
            .unwrap_or(0)
    }
}

/// A scheduler for persisted provisional identities.
///
/// `observe_persisted` is called after a durable commit or after startup has
/// loaded durable provisional rows. Binding entry points exist only in unit
/// tests that exercise connection-local scheduling rules.
#[derive(Debug, Default)]
pub struct RevalidationScheduler {
    targets: BTreeMap<ProjectIdentityMarkerSubject, ScheduledTarget>,
    last_stuck_report_at_monotonic_ms: Option<u64>,
}

impl RevalidationScheduler {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register or refresh a persisted provisional identity after its transaction
    /// commits. A transaction-backed marker sink gives mint evidence durable full-key
    /// deduplication across scheduler restart.
    pub fn observe_persisted<M: MarkerSink>(
        &mut self,
        target: RevalidationTarget,
        now_monotonic_ms: u64,
        markers: &mut M,
    ) -> Result<(), RevalidationSchedulerError<M::Error>> {
        if !target.is_persisted() {
            return Err(RevalidationSchedulerError::Input(
                RevalidationInputError::WrongSubjectKind,
            ));
        }
        self.observe(target, now_monotonic_ms, markers)
    }

    /// Register or refresh a live binding after publication. Binding marker keys
    /// contain the connection id, making their deduplication connection-local.
    #[cfg(test)]
    pub fn observe_binding<M: MarkerSink>(
        &mut self,
        target: RevalidationTarget,
        now_monotonic_ms: u64,
        markers: &mut M,
    ) -> Result<(), RevalidationSchedulerError<M::Error>> {
        if !target.is_binding() {
            return Err(RevalidationSchedulerError::Input(
                RevalidationInputError::WrongSubjectKind,
            ));
        }
        self.observe(target, now_monotonic_ms, markers)
    }

    fn observe<M: MarkerSink>(
        &mut self,
        target: RevalidationTarget,
        now_monotonic_ms: u64,
        markers: &mut M,
    ) -> Result<(), RevalidationSchedulerError<M::Error>> {
        target
            .validate()
            .map_err(RevalidationSchedulerError::Input)?;
        if !target.identity.provisional {
            self.targets.remove(&target.subject);
            return Ok(());
        }

        let emit_mint = match self.targets.get_mut(&target.subject) {
            None => true,
            Some(existing) => {
                let changed_snapshot = existing.target.identity != target.identity;
                let reconnect = existing.target.is_binding()
                    && (!existing.target.connected && target.connected);
                let changed_origin = existing.target.origin != target.origin;
                existing.target = target.clone();
                if changed_snapshot || changed_origin || !existing.enabled || reconnect {
                    existing.enabled = true;
                    existing.availability = AuthorityAvailability::Unknown;
                    existing.next_attempt_at_monotonic_ms = now_monotonic_ms;
                }
                changed_snapshot
            }
        };

        if emit_mint {
            self.targets.insert(
                target.subject.clone(),
                ScheduledTarget {
                    target: target.clone(),
                    enabled: true,
                    next_attempt_at_monotonic_ms: now_monotonic_ms,
                    availability: AuthorityAvailability::Unknown,
                },
            );
            let marker = ProjectIdentityMarker::provisional_mint(
                target.subject,
                target.identity.project_id,
                target
                    .identity
                    .provisional_since
                    .expect("validated provisional target has a timestamp"),
            )
            .map_err(RevalidationSchedulerError::MarkerDomain)?;
            self.record_marker(marker, markers)?;
        }
        Ok(())
    }

    /// Exclude disconnected bindings immediately. Reconnecting resets its first
    /// attempt deadline instead of inheriting a stale cadence timestamp.
    #[cfg(test)]
    pub fn set_binding_connected(
        &mut self,
        subject: &ProjectIdentityMarkerSubject,
        connected: bool,
        now_monotonic_ms: u64,
    ) {
        let Some(scheduled) = self.targets.get_mut(subject) else {
            return;
        };
        if !scheduled.target.is_binding() {
            return;
        }
        let reconnected = !scheduled.target.connected && connected;
        scheduled.target.connected = connected;
        if reconnected {
            scheduled.enabled = true;
            scheduled.availability = AuthorityAvailability::Unknown;
            scheduled.next_attempt_at_monotonic_ms = now_monotonic_ms;
        }
    }

    /// Begin all due attempts and record their *start* cadence before any
    /// authority future is awaited. Completion time therefore cannot stretch the
    /// next start deadline.
    #[cfg(test)]
    pub fn begin_due_attempts(&mut self, now_monotonic_ms: u64) -> Vec<RevalidationAttempt> {
        self.begin_due_attempts_limited(now_monotonic_ms, usize::MAX)
    }

    /// Begin at most `limit` due attempts. Targets past the limit keep their
    /// deadline and are due on the next pass.
    pub fn begin_due_attempts_limited(
        &mut self,
        now_monotonic_ms: u64,
        limit: usize,
    ) -> Vec<RevalidationAttempt> {
        self.targets
            .iter_mut()
            .filter_map(|(subject, scheduled)| {
                if !scheduled.enabled
                    || !scheduled.target.identity.provisional
                    || (scheduled.target.is_binding() && !scheduled.target.connected)
                    || now_monotonic_ms < scheduled.next_attempt_at_monotonic_ms
                {
                    return None;
                }
                let provisional_since = scheduled
                    .target
                    .identity
                    .provisional_since
                    .expect("validated provisional target has a timestamp");
                scheduled.next_attempt_at_monotonic_ms =
                    now_monotonic_ms.saturating_add(REVALIDATION_CADENCE_MS);
                Some(RevalidationAttempt {
                    subject: subject.clone(),
                    expected_project_id: scheduled.target.identity.project_id.clone(),
                    expected_provisional_since: provisional_since,
                    origin: scheduled.target.origin.clone(),
                    started_at_monotonic_ms: now_monotonic_ms,
                })
            })
            .take(limit)
            .collect()
    }

    /// Return a begun attempt that was never sent, so its target is due again
    /// immediately instead of waiting out the cadence it was charged.
    pub fn release_attempt(&mut self, attempt: &RevalidationAttempt) {
        if let Some(scheduled) = self.targets.get_mut(&attempt.subject) {
            scheduled.next_attempt_at_monotonic_ms = scheduled
                .next_attempt_at_monotonic_ms
                .min(attempt.started_at_monotonic_ms);
        }
    }

    /// Replace the persisted targets with a fresh load of every provisional
    /// durable row. Rows that are no longer provisional, or no longer exist,
    /// drop out; unchanged rows keep their monotonic schedule. Each new or
    /// changed row starts no sooner than its persisted retry delay. Bindings
    /// are untouched.
    pub fn sync_persisted<M: MarkerSink>(
        &mut self,
        targets: impl IntoIterator<Item = (RevalidationTarget, u64)>,
        now_monotonic_ms: u64,
        markers: &mut M,
    ) -> Result<(), RevalidationSchedulerError<M::Error>> {
        let mut loaded = BTreeSet::new();
        for (target, retry_delay_ms) in targets {
            loaded.insert(target.subject.clone());
            self.observe_persisted(
                target,
                now_monotonic_ms.saturating_add(retry_delay_ms),
                markers,
            )?;
        }
        self.targets.retain(|subject, scheduled| {
            !scheduled.target.is_persisted() || loaded.contains(subject)
        });
        Ok(())
    }

    /// Stop scheduling one persisted target, typically after its provisional
    /// flag was cleared in the store. A later sync brings it back only if the
    /// store still reports it provisional.
    pub fn forget_persisted(&mut self, subject: &ProjectIdentityMarkerSubject) {
        if subject.is_durable() {
            self.targets.remove(subject);
        }
    }

    /// Number of targets currently scheduled, persisted and binding alike.
    pub fn target_count(&self) -> usize {
        self.targets.len()
    }

    pub fn contains_subject(&self, subject: &ProjectIdentityMarkerSubject) -> bool {
        self.targets.contains_key(subject)
    }

    /// Finish one attempt. A completion for a closed, disconnected, changed, or
    /// no-longer-provisional target is discarded without a marker or mutation.
    pub fn complete_attempt<M: MarkerSink>(
        &mut self,
        attempt: RevalidationAttempt,
        outcome: ProjectRevalidationOutcome,
        markers: &mut M,
    ) -> Result<Option<RevalidationCompletion>, RevalidationSchedulerError<M::Error>> {
        let Some(scheduled) = self.targets.get_mut(&attempt.subject) else {
            return Ok(None);
        };
        let current = &scheduled.target;
        if !scheduled.enabled
            || !current.identity.provisional
            || (current.is_binding() && !current.connected)
            || current.identity.project_id != attempt.expected_project_id
            || current.identity.provisional_since != Some(attempt.expected_provisional_since)
            || current.origin != attempt.origin
        {
            return Ok(None);
        }

        let marker_builders = match &outcome {
            ProjectRevalidationOutcome::Confirmed { project_id, .. } => {
                let was_unavailable = scheduled.availability == AuthorityAvailability::Unavailable;
                scheduled.availability = AuthorityAvailability::Available;
                let mut markers_to_emit = Vec::new();
                if project_id != &attempt.expected_project_id {
                    scheduled.next_attempt_at_monotonic_ms = attempt
                        .started_at_monotonic_ms
                        .saturating_add(MISMATCH_RECHECK_MS);
                    markers_to_emit.push(ProjectIdentityMarker::revalidation_mismatch(
                        attempt.subject.clone(),
                        attempt.expected_project_id.clone(),
                        project_id.clone(),
                    ));
                }
                // A differing authority id is still a successful confirmation.
                // It restores registry availability while the caller separately
                // persists mismatch evidence and keeps the stored id unchanged.
                if was_unavailable {
                    markers_to_emit.push(ProjectIdentityMarker::registry_restored(
                        attempt.subject.clone(),
                    ));
                }
                markers_to_emit
            }
            ProjectRevalidationOutcome::Unavailable { cause } => {
                let was_unavailable = scheduled.availability == AuthorityAvailability::Unavailable;
                scheduled.availability = AuthorityAvailability::Unavailable;
                if was_unavailable {
                    Vec::new()
                } else {
                    vec![ProjectIdentityMarker::registry_unavailable(
                        attempt.subject.clone(),
                        *cause,
                    )]
                }
            }
            ProjectRevalidationOutcome::Disabled => {
                scheduled.enabled = false;
                scheduled.availability = AuthorityAvailability::Unknown;
                Vec::new()
            }
            // Neither outcome says anything about the registry, so registry
            // availability is left as it was. The row stays provisional and
            // is asked again only after the long dead-origin backoff.
            ProjectRevalidationOutcome::OriginGone => {
                scheduled.next_attempt_at_monotonic_ms = attempt
                    .started_at_monotonic_ms
                    .saturating_add(DEAD_ORIGIN_RECHECK_MS);
                vec![ProjectIdentityMarker::origin_gone(
                    attempt.subject.clone(),
                    attempt.expected_project_id.clone(),
                    attempt.expected_provisional_since,
                )]
            }
            ProjectRevalidationOutcome::NoOrigin => {
                scheduled.next_attempt_at_monotonic_ms = attempt
                    .started_at_monotonic_ms
                    .saturating_add(DEAD_ORIGIN_RECHECK_MS);
                vec![ProjectIdentityMarker::no_origin(
                    attempt.subject.clone(),
                    attempt.expected_project_id.clone(),
                    attempt.expected_provisional_since,
                )]
            }
            // A local read fault: retried at the normal cadence, no evidence.
            ProjectRevalidationOutcome::OriginUnreadable => Vec::new(),
        };

        for marker in marker_builders {
            let marker = marker.map_err(RevalidationSchedulerError::MarkerDomain)?;
            self.record_marker(marker, markers)?;
        }

        let mutation = match &outcome {
            ProjectRevalidationOutcome::Confirmed { project_id, .. }
                if project_id == &attempt.expected_project_id =>
            {
                Some(RevalidationMutation::ClearProvisional {
                    subject: attempt.subject.clone(),
                    expected_project_id: attempt.expected_project_id.clone(),
                    expected_provisional_since: attempt.expected_provisional_since,
                })
            }
            ProjectRevalidationOutcome::Confirmed { project_id, .. } => Some(
                RevalidationMutation::RecordMismatch(RevalidationMismatchEvidence {
                    subject: attempt.subject.clone(),
                    stored_project_id: attempt.expected_project_id.clone(),
                    returned_project_id: project_id.clone(),
                }),
            ),
            ProjectRevalidationOutcome::Unavailable { .. }
            | ProjectRevalidationOutcome::Disabled
            | ProjectRevalidationOutcome::OriginGone
            | ProjectRevalidationOutcome::NoOrigin
            | ProjectRevalidationOutcome::OriginUnreadable => None,
        };

        Ok(Some(RevalidationCompletion {
            attempt,
            outcome,
            mutation,
        }))
    }

    /// Run all work due at this instant. Every authority invocation receives a
    /// fresh three-second deadline context, independent of the throttling used
    /// by initial project-id stamping.
    #[cfg(test)]
    pub async fn tick<C: RevalidationClock, M: MarkerSink>(
        &mut self,
        consumer: &dyn ProjectsConsumer,
        clock: &C,
        markers: &mut M,
    ) -> Result<RevalidationTick, RevalidationSchedulerError<M::Error>> {
        self.tick_bounded(consumer, clock, markers, usize::MAX, None)
            .await
    }

    /// Run at most `limit` due attempts within an optional batch budget. Each
    /// request gets the standard three-second deadline, cut short to what is
    /// left of the batch. The pass stops at the first unavailable registry
    /// answer or when the batch budget runs out; attempts it did not send are
    /// released so they are due again on the next pass.
    pub async fn tick_bounded<C: RevalidationClock, M: MarkerSink>(
        &mut self,
        consumer: &dyn ProjectsConsumer,
        clock: &C,
        markers: &mut M,
        limit: usize,
        batch_budget: Option<Duration>,
    ) -> Result<RevalidationTick, RevalidationSchedulerError<M::Error>> {
        let batch_started = Instant::now();
        let attempts = self.begin_due_attempts_limited(clock.monotonic_now_ms(), limit);
        let mut attempts_started = 0;
        let mut completions = Vec::with_capacity(attempts.len());
        let mut halted_on_unavailable = false;
        let mut pending = attempts.into_iter();
        for attempt in pending.by_ref() {
            let request_budget = match batch_budget {
                None => crate::projects_consumer::PROJECTS_CONSUMER_TIMEOUT,
                Some(budget) => {
                    let left = budget.saturating_sub(batch_started.elapsed());
                    if left.is_zero() {
                        self.release_attempt(&attempt);
                        break;
                    }
                    left.min(crate::projects_consumer::PROJECTS_CONSUMER_TIMEOUT)
                }
            };
            attempts_started += 1;
            let deadline = ProjectDeadlineContext::with_timeout(request_budget);
            let outcome = consumer
                .revalidate_project_id(
                    &attempt.expected_project_id,
                    attempt.origin.as_deref(),
                    &deadline,
                )
                .await;
            let unavailable = matches!(outcome, ProjectRevalidationOutcome::Unavailable { .. });
            if let Some(completion) = self.complete_attempt(attempt, outcome, markers)? {
                completions.push(completion);
            }
            if unavailable {
                halted_on_unavailable = true;
                break;
            }
        }
        for attempt in pending {
            self.release_attempt(&attempt);
        }
        let stuck_report =
            self.report_stuck(clock.wall_now_ms(), clock.monotonic_now_ms(), markers)?;
        Ok(RevalidationTick {
            attempts_started,
            completions,
            stuck_report,
            halted_on_unavailable,
        })
    }

    /// Produce a non-empty report at most once per reporting interval. Bindings
    /// are intentionally excluded: their provisional lifetime is connection-local.
    pub fn report_stuck<M: MarkerSink>(
        &mut self,
        wall_now_ms: i64,
        monotonic_now_ms: u64,
        markers: &mut M,
    ) -> Result<Option<ProvisionalStuckReport>, RevalidationSchedulerError<M::Error>> {
        if self
            .last_stuck_report_at_monotonic_ms
            .is_some_and(|last| monotonic_now_ms.saturating_sub(last) < STUCK_REPORT_INTERVAL_MS)
        {
            return Ok(None);
        }

        let stuck = self
            .targets
            .values()
            .filter(|scheduled| {
                scheduled.target.is_persisted() && scheduled.target.identity.provisional
            })
            .filter_map(|scheduled| {
                let since = scheduled.target.identity.provisional_since?;
                let age = wall_now_ms.saturating_sub(since).max(0);
                (age >= PROVISIONAL_STUCK_AGE_MS).then_some((&scheduled.target, age))
            })
            .collect::<Vec<_>>();
        if stuck.is_empty() {
            return Ok(None);
        }

        let oldest_age_ms = stuck.iter().map(|(_, age)| *age).max().unwrap_or(0);
        for (target, _) in &stuck {
            let marker = ProjectIdentityMarker::provisional_stuck(
                target.subject.clone(),
                target.identity.project_id.clone(),
                target
                    .identity
                    .provisional_since
                    .expect("validated provisional target has a timestamp"),
            )
            .map_err(RevalidationSchedulerError::MarkerDomain)?;
            self.record_marker(marker, markers)?;
        }
        self.last_stuck_report_at_monotonic_ms = Some(monotonic_now_ms);
        Ok(Some(ProvisionalStuckReport {
            count: stuck.len(),
            oldest_age_ms,
        }))
    }

    fn record_marker<M: MarkerSink>(
        &self,
        marker: ProjectIdentityMarker,
        markers: &mut M,
    ) -> Result<(), RevalidationSchedulerError<M::Error>> {
        let key = marker.deduplication_key();
        markers
            .record_once(key, marker)
            .map(|_| ())
            .map_err(RevalidationSchedulerError::Marker)
    }
}

/// Invalid scheduler input is rejected before it can create a request or marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevalidationInputError {
    InvalidIdentity,
    InvalidSubject,
    WrongSubjectKind,
}

impl fmt::Display for RevalidationInputError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("identity-integrity")
    }
}

impl std::error::Error for RevalidationInputError {}

/// An invalid scheduler input, marker-domain value, or caller-supplied marker
/// persistence operation.
#[derive(Debug)]
pub enum RevalidationSchedulerError<E> {
    Input(RevalidationInputError),
    MarkerDomain(MarkerDomainError),
    Marker(E),
}

impl<E: fmt::Display> fmt::Display for RevalidationSchedulerError<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Input(error) => error.fmt(formatter),
            Self::MarkerDomain(error) => error.fmt(formatter),
            Self::Marker(error) => error.fmt(formatter),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for RevalidationSchedulerError<E> {}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;

    use super::*;
    use crate::markers::{DurableIdentityKind, MemoryMarkerSink, ProjectIdentityMarkerKind};
    use crate::projects_consumer::{ProjectResolveVia, ProjectsResolveResult, UnavailableCause};

    // Unit tests see cfg(test) APIs, so inspect the real source's attributes to
    // keep test conveniences out of the library that the runtime imports.
    #[test]
    fn test_only_marker_and_scheduler_helpers_are_not_production_api() {
        fn test_only(attrs: &[syn::Attribute]) -> bool {
            attrs.iter().any(|attr| {
                attr.path().is_ident("cfg")
                    && attr
                        .parse_args::<syn::Path>()
                        .is_ok_and(|path| path.is_ident("test"))
            })
        }

        for (source, forbidden) in [
            (
                include_str!("revalidation.rs"),
                &[
                    "binding",
                    "observe_binding",
                    "set_binding_connected",
                    "close_binding",
                    "close_connection",
                    "is_connected",
                    "tick",
                    "begin_due_attempts",
                ][..],
            ),
            (include_str!("markers.rs"), &["from_value"][..]),
        ] {
            let syntax = syn::parse_file(source).unwrap();
            let mut violations = Vec::new();
            let mut live_methods = Vec::new();
            for item in syntax.items {
                match item {
                    syn::Item::Struct(item) if item.ident == "MemoryMarkerSink" => {
                        if !test_only(&item.attrs) {
                            violations.push("MemoryMarkerSink".to_string());
                        }
                    }
                    syn::Item::Impl(item) if !test_only(&item.attrs) => {
                        if matches!(&*item.self_ty, syn::Type::Path(path) if path.path.is_ident("MemoryMarkerSink"))
                        {
                            violations.push("MemoryMarkerSink impl".to_string());
                        }
                        for item in item.items {
                            if let syn::ImplItem::Fn(method) = item {
                                if !test_only(&method.attrs) {
                                    let name = method.sig.ident.to_string();
                                    if forbidden.contains(&name.as_str()) {
                                        violations.push(name.clone());
                                    }
                                    live_methods.push(name);
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            assert!(
                !live_methods.is_empty(),
                "the production source was scanned"
            );
            assert!(
                violations.is_empty(),
                "test-only helpers in production: {violations:?}"
            );
        }
    }

    #[derive(Default)]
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

    struct RecordingConsumer {
        outcomes: Mutex<VecDeque<ProjectRevalidationOutcome>>,
        ids: Mutex<Vec<String>>,
        origins: Mutex<Vec<Option<std::path::PathBuf>>>,
    }

    impl RecordingConsumer {
        fn new(outcomes: impl IntoIterator<Item = ProjectRevalidationOutcome>) -> Self {
            Self {
                outcomes: Mutex::new(outcomes.into_iter().collect()),
                ids: Mutex::new(Vec::new()),
                origins: Mutex::new(Vec::new()),
            }
        }
    }

    impl ProjectsConsumer for RecordingConsumer {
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
            origin: Option<&'a std::path::Path>,
            _deadline_context: &'a ProjectDeadlineContext,
        ) -> Pin<Box<dyn Future<Output = ProjectRevalidationOutcome> + Send + 'a>> {
            self.ids.lock().unwrap().push(stored_project_id.to_string());
            self.origins
                .lock()
                .unwrap()
                .push(origin.map(std::path::Path::to_path_buf));
            let outcome = self.outcomes.lock().unwrap().pop_front().unwrap_or(
                ProjectRevalidationOutcome::Unavailable {
                    cause: UnavailableCause::Transport,
                },
            );
            Box::pin(async move { outcome })
        }
    }

    fn durable_target(project_id: &str, since: i64) -> RevalidationTarget {
        durable_target_for("peer-a", project_id, since, Some("/stamped/origin"))
    }

    fn durable_target_for(
        record_id: &str,
        project_id: &str,
        since: i64,
        origin: Option<&str>,
    ) -> RevalidationTarget {
        RevalidationTarget::persisted(
            ProjectIdentityMarkerSubject::durable(DurableIdentityKind::PeerRoster, record_id)
                .unwrap(),
            ProvisionalProjectIdentity::new(project_id, true, Some(since)).unwrap(),
            origin.map(std::path::PathBuf::from),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn exact_confirmation_clears_only_matching_snapshot() {
        let mut scheduler = RevalidationScheduler::new();
        let mut markers = MemoryMarkerSink::default();
        let clock = ManualClock {
            monotonic_ms: 0,
            wall_ms: 10,
        };
        scheduler
            .observe_persisted(durable_target("stored", 10), 0, &mut markers)
            .unwrap();
        let consumer = RecordingConsumer::new([ProjectRevalidationOutcome::Confirmed {
            project_id: "stored".to_string(),
            via: ProjectResolveVia::Registered,
        }]);

        let tick = scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();
        assert_eq!(consumer.ids.lock().unwrap().as_slice(), ["stored"]);
        assert_eq!(
            consumer.origins.lock().unwrap().as_slice(),
            [Some(std::path::PathBuf::from("/stamped/origin"))],
            "the stored origin reaches the consumer"
        );
        assert_eq!(tick.attempts_started, 1);
        assert_eq!(
            tick.completions[0].mutation,
            Some(RevalidationMutation::ClearProvisional {
                subject: ProjectIdentityMarkerSubject::durable(
                    DurableIdentityKind::PeerRoster,
                    "peer-a"
                )
                .unwrap(),
                expected_project_id: "stored".to_string(),
                expected_provisional_since: 10,
            })
        );
        assert_eq!(markers.len(), 1, "exact confirmation adds no extra marker");
    }

    #[tokio::test]
    async fn a_mismatch_waits_a_day_before_rechecking() {
        let mut scheduler = RevalidationScheduler::new();
        let mut markers = MemoryMarkerSink::default();
        scheduler
            .observe_persisted(durable_target("stored", 10), 0, &mut markers)
            .unwrap();
        let consumer = RecordingConsumer::new((0..60).map(|_| mismatch_outcome()));
        let mut clock = ManualClock::default();
        for minute in 0..60 {
            clock.monotonic_ms = minute * REVALIDATION_CADENCE_MS;
            scheduler
                .tick(&consumer, &clock, &mut markers)
                .await
                .unwrap();
        }
        assert_eq!(consumer.ids.lock().unwrap().len(), 1);

        clock.monotonic_ms = 24 * 60 * 60 * 1000 - 1;
        scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();
        assert_eq!(consumer.ids.lock().unwrap().len(), 1);
        clock.monotonic_ms += 1;
        scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();
        assert_eq!(consumer.ids.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn backed_off_mismatches_do_not_fill_the_pass() {
        let mut scheduler = RevalidationScheduler::new();
        let mut markers = MemoryMarkerSink::default();
        for record in ["a", "b", "c"] {
            scheduler
                .observe_persisted(
                    durable_target_for(record, "stored", 10, Some("/stamped/origin")),
                    0,
                    &mut markers,
                )
                .unwrap();
        }
        let consumer = RecordingConsumer::new((0..4).map(|_| mismatch_outcome()));
        let mut clock = ManualClock::default();
        let first = scheduler
            .tick_bounded(&consumer, &clock, &mut markers, 2, None)
            .await
            .unwrap();
        assert_eq!(first.attempts_started, 2);

        clock.monotonic_ms = REVALIDATION_CADENCE_MS;
        let next = scheduler
            .tick_bounded(&consumer, &clock, &mut markers, 2, None)
            .await
            .unwrap();
        assert_eq!(next.attempts_started, 1);
        assert_eq!(
            next.completions[0].attempt.subject,
            ProjectIdentityMarkerSubject::durable(DurableIdentityKind::PeerRoster, "c").unwrap()
        );
    }

    fn mismatch_outcome() -> ProjectRevalidationOutcome {
        ProjectRevalidationOutcome::Confirmed {
            project_id: "authority-id".to_string(),
            via: ProjectResolveVia::Registered,
        }
    }

    #[tokio::test]
    async fn mismatch_retains_both_ids_without_replacement() {
        let mut scheduler = RevalidationScheduler::new();
        let mut markers = MemoryMarkerSink::default();
        scheduler
            .observe_persisted(durable_target("stored", 10), 0, &mut markers)
            .unwrap();
        let consumer = RecordingConsumer::new([ProjectRevalidationOutcome::Confirmed {
            project_id: "authority-id".to_string(),
            via: ProjectResolveVia::Alias,
        }]);
        let clock = ManualClock::default();

        let tick = scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();
        assert_eq!(
            tick.completions[0].mutation,
            Some(RevalidationMutation::RecordMismatch(
                RevalidationMismatchEvidence {
                    subject: ProjectIdentityMarkerSubject::durable(
                        DurableIdentityKind::PeerRoster,
                        "peer-a"
                    )
                    .unwrap(),
                    stored_project_id: "stored".to_string(),
                    returned_project_id: "authority-id".to_string(),
                }
            ))
        );
        assert!(markers.markers().any(|marker| matches!(
            marker,
            ProjectIdentityMarker::ProjectIdRevalidationMismatch {
                stored_project_id,
                returned_project_id,
                ..
            } if stored_project_id == "stored" && returned_project_id == "authority-id"
        )));
    }

    #[tokio::test]
    async fn outage_and_restoration_are_transition_scoped() {
        let mut scheduler = RevalidationScheduler::new();
        let mut markers = MemoryMarkerSink::default();
        scheduler
            .observe_persisted(durable_target("stored", 0), 0, &mut markers)
            .unwrap();
        let consumer = RecordingConsumer::new([
            ProjectRevalidationOutcome::Unavailable {
                cause: UnavailableCause::Transport,
            },
            ProjectRevalidationOutcome::Unavailable {
                cause: UnavailableCause::Transport,
            },
            ProjectRevalidationOutcome::Confirmed {
                project_id: "stored".to_string(),
                via: ProjectResolveVia::Implicit,
            },
        ]);
        let mut clock = ManualClock::default();

        scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();
        clock.monotonic_ms = REVALIDATION_CADENCE_MS;
        scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();
        clock.monotonic_ms = REVALIDATION_CADENCE_MS * 2;
        scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();

        let names = markers
            .markers()
            .map(ProjectIdentityMarker::kind)
            .collect::<Vec<_>>();
        assert_eq!(
            names
                .iter()
                .filter(|kind| **kind
                    == crate::markers::ProjectIdentityMarkerKind::ProjectIdRegistryUnavailable)
                .count(),
            1
        );
        assert_eq!(
            names
                .iter()
                .filter(|kind| **kind
                    == crate::markers::ProjectIdentityMarkerKind::ProjectIdRegistryRestored)
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn disabled_and_disconnected_bindings_make_no_transition_marker_or_request() {
        let mut scheduler = RevalidationScheduler::new();
        let mut markers = MemoryMarkerSink::default();
        let binding_subject = ProjectIdentityMarkerSubject::binding("conn", "binding").unwrap();
        let binding = RevalidationTarget::binding(
            binding_subject.clone(),
            ProvisionalProjectIdentity::new("stored", true, Some(0)).unwrap(),
            true,
            Some(std::path::PathBuf::from("/bound/origin")),
        )
        .unwrap();
        scheduler.observe_binding(binding, 0, &mut markers).unwrap();
        let consumer = RecordingConsumer::new([ProjectRevalidationOutcome::Disabled]);
        let clock = ManualClock::default();
        scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();
        assert_eq!(markers.len(), 1, "disabled adds no transition marker");

        scheduler.set_binding_connected(&binding_subject, false, REVALIDATION_CADENCE_MS);
        let clock = ManualClock {
            monotonic_ms: REVALIDATION_CADENCE_MS,
            wall_ms: 0,
        };
        scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();
        assert_eq!(consumer.ids.lock().unwrap().len(), 1);
    }

    #[test]
    fn stuck_reports_are_persisted_only_hourly_and_never_zero() {
        let mut scheduler = RevalidationScheduler::new();
        let mut markers = MemoryMarkerSink::default();
        scheduler
            .observe_persisted(durable_target("durable", 0), 0, &mut markers)
            .unwrap();
        let binding = RevalidationTarget::binding(
            ProjectIdentityMarkerSubject::binding("conn", "binding").unwrap(),
            ProvisionalProjectIdentity::new("binding", true, Some(0)).unwrap(),
            true,
            None,
        )
        .unwrap();
        scheduler.observe_binding(binding, 0, &mut markers).unwrap();

        let report = scheduler
            .report_stuck(PROVISIONAL_STUCK_AGE_MS, 0, &mut markers)
            .unwrap()
            .unwrap();
        assert_eq!(report.count, 1);
        assert_eq!(report.oldest_age_ms, PROVISIONAL_STUCK_AGE_MS);
        assert!(scheduler
            .report_stuck(
                PROVISIONAL_STUCK_AGE_MS + 1,
                STUCK_REPORT_INTERVAL_MS - 1,
                &mut markers
            )
            .unwrap()
            .is_none());
        assert!(scheduler
            .report_stuck(
                PROVISIONAL_STUCK_AGE_MS + 2,
                STUCK_REPORT_INTERVAL_MS,
                &mut markers
            )
            .unwrap()
            .is_some());

        let empty = RevalidationScheduler::new()
            .report_stuck(PROVISIONAL_STUCK_AGE_MS, 0, &mut markers)
            .unwrap();
        assert!(empty.is_none());
    }

    fn marker_count(markers: &MemoryMarkerSink, kind: ProjectIdentityMarkerKind) -> usize {
        markers
            .markers()
            .filter(|marker| marker.kind() == kind)
            .count()
    }

    #[tokio::test]
    async fn gone_origin_stays_provisional_with_its_own_marker_and_is_not_reasked_for_a_day() {
        let mut scheduler = RevalidationScheduler::new();
        let mut markers = MemoryMarkerSink::default();
        scheduler
            .observe_persisted(durable_target("stored", 10), 0, &mut markers)
            .unwrap();
        let consumer = RecordingConsumer::new([ProjectRevalidationOutcome::OriginGone]);
        let mut clock = ManualClock::default();

        let tick = scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();
        assert_eq!(tick.completions.len(), 1);
        assert_eq!(
            tick.completions[0].outcome,
            ProjectRevalidationOutcome::OriginGone
        );
        assert_eq!(
            tick.completions[0].mutation, None,
            "a gone origin neither clears the flag nor records a mismatch"
        );
        assert!(!tick.halted_on_unavailable);
        assert_eq!(
            marker_count(&markers, ProjectIdentityMarkerKind::ProjectIdOriginGone),
            1
        );
        assert_eq!(
            marker_count(
                &markers,
                ProjectIdentityMarkerKind::ProjectIdRegistryUnavailable
            ),
            0,
            "a vanished directory is not a registry fault"
        );

        clock.monotonic_ms = DEAD_ORIGIN_RECHECK_MS - 1;
        let tick = scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();
        assert_eq!(tick.attempts_started, 0, "not re-asked inside the backoff");
        clock.monotonic_ms = DEAD_ORIGIN_RECHECK_MS;
        let tick = scheduler
            .tick(&consumer, &clock, &mut markers)
            .await
            .unwrap();
        assert_eq!(tick.attempts_started, 1, "re-asked once the backoff ends");
    }

    #[tokio::test]
    async fn a_target_without_an_origin_ends_in_the_no_origin_outcome() {
        let mut scheduler = RevalidationScheduler::new();
        let mut markers = MemoryMarkerSink::default();
        scheduler
            .observe_persisted(
                durable_target_for("peer-a", "stored", 10, None),
                0,
                &mut markers,
            )
            .unwrap();
        // The disabled default consumer is enough: with no origin it must not
        // fall through to its disabled answer.
        let tick = scheduler
            .tick(
                &crate::projects_consumer::DisabledProjectsConsumer,
                &ManualClock::default(),
                &mut markers,
            )
            .await
            .unwrap();
        assert_eq!(
            tick.completions[0].outcome,
            ProjectRevalidationOutcome::NoOrigin
        );
        assert_eq!(tick.completions[0].mutation, None);
        assert_eq!(
            marker_count(&markers, ProjectIdentityMarkerKind::ProjectIdNoOrigin),
            1
        );
    }

    #[tokio::test]
    async fn an_unavailable_registry_halts_the_pass_and_leaves_the_rest_due() {
        let mut scheduler = RevalidationScheduler::new();
        let mut markers = MemoryMarkerSink::default();
        for record in ["peer-a", "peer-b", "peer-c"] {
            scheduler
                .observe_persisted(
                    durable_target_for(record, "stored", 10, Some("/o")),
                    0,
                    &mut markers,
                )
                .unwrap();
        }
        let consumer = RecordingConsumer::new([ProjectRevalidationOutcome::Unavailable {
            cause: UnavailableCause::Transport,
        }]);
        let clock = ManualClock::default();
        let tick = scheduler
            .tick_bounded(&consumer, &clock, &mut markers, 2, None)
            .await
            .unwrap();
        assert!(tick.halted_on_unavailable);
        assert_eq!(tick.attempts_started, 1, "one request, then the pass stops");
        assert_eq!(consumer.ids.lock().unwrap().len(), 1);
        // The released attempt and the one past the limit are both due now.
        assert_eq!(scheduler.begin_due_attempts(0).len(), 2);
    }

    #[test]
    fn sync_drops_rows_that_are_no_longer_loaded_but_keeps_bindings() {
        let mut scheduler = RevalidationScheduler::new();
        let mut markers = MemoryMarkerSink::default();
        scheduler
            .sync_persisted(
                vec![
                    (durable_target_for("peer-a", "a", 1, Some("/a")), 0),
                    (durable_target_for("peer-b", "b", 1, Some("/b")), 0),
                ],
                0,
                &mut markers,
            )
            .unwrap();
        let binding = RevalidationTarget::binding(
            ProjectIdentityMarkerSubject::binding("conn", "binding").unwrap(),
            ProvisionalProjectIdentity::new("bound", true, Some(0)).unwrap(),
            true,
            None,
        )
        .unwrap();
        scheduler.observe_binding(binding, 0, &mut markers).unwrap();
        assert_eq!(scheduler.target_count(), 3);
        scheduler
            .sync_persisted(
                [(durable_target_for("peer-b", "b", 1, Some("/b")), 0)],
                0,
                &mut markers,
            )
            .unwrap();
        assert_eq!(scheduler.target_count(), 2);
    }
}

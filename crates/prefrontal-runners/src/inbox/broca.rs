//! The inbox's delivery adapter for Broca workers.
//!
//! An attempt for a worker task is sent through llm-runner/v1 `session.send`
//! on the consumer's existing send path, steering into the running turn. The
//! request is built once, at bytes commit, by the normal admission builder
//! with the task's settings, and stored with the attempt; every later send or
//! resend presents those exact bytes under the attempt's `send_id`, because
//! Broca refuses a reused `send_id` whose request differs.
//!
//! Replies are recorded only on the inbox attempt. An item becomes `landed`
//! only on a delivered receipt (`delivered.as` `step` or `turn`) from a send or
//! `send.status` reply; anything that proves nothing is `unconfirmed`, and a
//! settled attempt keeps a read-only `send.status` follow. Only
//! proof that the send admitted nothing returns items to `pending`. The next
//! claim then mints a new attempt with a new `send_id`. The adapter itself does
//! not read the transcript.
//!
//! With a catalog trust reader, a send the runner refused because its model
//! catalog is withdrawn is held in the `catalog` module, and an unknown send
//! ID no longer counts as proof that nothing was admitted.
//!
//! The adapter does its wire work in [`BrocaWorkerAdapter::tick`]: the
//! scheduler hands it attempts that reached `sending`, and the next tick sends
//! them, follows the ones still in Broca's custody with `send.status`, and
//! applies the receipt clock.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use prefrontal_core_store::address_value_session;
use prefrontal_core_store::inbox::{
    AttemptPhase, InboxAttempt, InboxResidence, InboxTarget, ReceiptOutcome, ReturnCause,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};

use super::recovery::RecoveryReport;
use super::scheduler::{module_boot_id, InboxAdapter, InboxError, InboxObserver, TargetActivity};
use crate::llm_runner_consumer::{
    catalog_policy::CatalogPolicy,
    refusal_rule,
    send_restart::SESSION_SEND_TIMEOUT,
    spend_limit::{SpendLimitEvidence, DECLINED_REQUEST, SPEND_LIMIT_DECLINED},
    worker_catalog::stopped_turn_blocks,
};
use crate::llm_runner_consumer::{
    LlmRunnerConsumerError, LlmRunnerEffectExecutor, LlmRunnerSendFollow, LlmRunnerSendReply,
    LlmRunnerSendResponse, SendDelivery, CALL_TIMEOUT, OP_SESSION_SEND,
};

mod catalog;
#[cfg(test)]
mod catalog_tests;
pub use catalog::{runner_not_called, worker_catalog_send};

/// The adapter name the store records on attempts for Broca residences.
pub const BROCA_ADAPTER: &str = "broca";

/// The delivery mode the claim fixes for a running Broca worker: steer into
/// the running turn, or start the next turn if it has just ended.
pub const STEER_IDLE_START: &str = "steer_idle_start";

use prefrontal_core_store::awaited_work::delivery::IDLE_RESULT_TURN_MODE;

/// An attempt still in Broca's custody is followed with `send.status` once it
/// has gone this long without a custody or progress report.
pub const FOLLOW_AFTER_SILENCE_MS: i64 = 60_000;

/// An attempt with no custody or progress report for this long is
/// `unconfirmed`. A later delivered receipt still lands it.
pub const UNCONFIRMED_AFTER_SILENCE_MS: i64 = 10 * 60_000;

/// Broca error codes that refuse a send because the session is busy; the
/// refusal admits nothing. The items wait for the worker's next idle reading.
pub const BROCA_BUSY_CODES: &[&str] = &["scope_freeze_busy"];

/// The wire under the adapter. Production uses the llm-runner consumer's
/// worker executor; tests script it with Broca's real reply shapes.
#[async_trait]
pub trait BrocaWire: Send + Sync {
    /// The complete `session.send` request for `prompt`, under `send_id`, to
    /// worker task `task_id` bound to `session`, for a steer or a new turn.
    fn request(
        &self,
        task_id: &str,
        session: &str,
        send_id: &str,
        prompt: &str,
        delivery: SendDelivery,
    ) -> Result<Value, String>;
    /// The steering groups the runner advertises, as the claim reads them.
    fn capabilities(&self) -> Value;
    fn capabilities_for(&self, _task_id: &str) -> Value {
        self.capabilities()
    }
    /// Send `request` as it is.
    async fn send(
        &self,
        task_id: &str,
        request: &Value,
    ) -> Result<LlmRunnerSendReply, LlmRunnerConsumerError>;
    /// Follow `request` by its send id: `send.status`, or on a runner without
    /// it the same request again.
    async fn follow(
        &self,
        task_id: &str,
        request: &Value,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError>;
    /// Read the original send's durable status; never replay the request.
    async fn follow_status(
        &self,
        _task_id: &str,
        _session: &str,
        _request: &Value,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        Ok(LlmRunnerSendFollow::TimedOut)
    }
    /// Read a send's durable status and never send anything, on any runner.
    /// `sending` is false once the attempt settled without proof. `None` means
    /// this runner cannot be asked.
    async fn read_status(
        &self,
        _task_id: &str,
        _session: &str,
        _request: &Value,
        _sending: bool,
    ) -> Result<Option<LlmRunnerSendFollow>, LlmRunnerConsumerError> {
        Ok(None)
    }
    /// Send a recorded request again under its own send ID. `None` means the
    /// runner was not called, so the earlier call's outcome is still open.
    async fn repeat(
        &self,
        task_id: &str,
        request: &Value,
    ) -> Result<Option<LlmRunnerSendReply>, LlmRunnerConsumerError> {
        let reply = self.send(task_id, request).await?;
        Ok((!runner_not_called(&reply)).then_some(reply))
    }
}

#[async_trait]
impl BrocaWire for LlmRunnerEffectExecutor {
    fn request(
        &self,
        task_id: &str,
        session: &str,
        send_id: &str,
        prompt: &str,
        delivery: SendDelivery,
    ) -> Result<Value, String> {
        self.inbox_worker_request_for_delivery(task_id, session, send_id, prompt, delivery)
    }

    fn capabilities(&self) -> Value {
        self.inbox_runner_capabilities()
    }

    async fn send(
        &self,
        task_id: &str,
        request: &Value,
    ) -> Result<LlmRunnerSendReply, LlmRunnerConsumerError> {
        self.inbox_send(task_id, request).await
    }

    async fn follow(
        &self,
        task_id: &str,
        request: &Value,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        self.inbox_follow(task_id, request).await
    }

    async fn follow_status(
        &self,
        task_id: &str,
        session: &str,
        request: &Value,
    ) -> Result<LlmRunnerSendFollow, LlmRunnerConsumerError> {
        self.inbox_follow_status(task_id, session, request).await
    }

    async fn read_status(
        &self,
        task_id: &str,
        session: &str,
        request: &Value,
        sending: bool,
    ) -> Result<Option<LlmRunnerSendFollow>, LlmRunnerConsumerError> {
        self.inbox_read_status(task_id, session, request, sending)
            .await
    }
}

/// Why items returned to `pending` after a not-delivered answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnsentCause {
    /// A definite not-sent: the item backs off before the next claim.
    Backoff,
    /// The session was busy: the item waits for the worker's next idle reading.
    Busy,
}

/// Broca's refusal of a send whose project root, the worker's recorded
/// checkout, does not exist. Every retry names the same checkout, so backing
/// off cannot help: the attempt's items end as `undeliverable` instead.
pub const BROCA_MISSING_ROOT_CODE: &str = "invalid_project_root";

/// Whether `error` is Broca refusing the worker's missing checkout.
fn missing_root(error: &LlmRunnerConsumerError) -> bool {
    matches!(error, LlmRunnerConsumerError::Module { code, .. } if code == BROCA_MISSING_ROOT_CODE)
}

fn send_retracted(error: &LlmRunnerConsumerError) -> bool {
    matches!(error, LlmRunnerConsumerError::Module { code, .. } if refusal_rule::send_retracted(code))
}

/// Whether the runner itself refused the send for now, for example because no
/// account is free. If it also has no record of the send, nothing was delivered.
fn refused_for_now(error: &LlmRunnerConsumerError) -> bool {
    matches!(error, LlmRunnerConsumerError::Module { method, code, .. }
        if refusal_rule::retryable_refusal_code(code)
            && !refusal_rule::daemon_route_refusal(method, code))
}

fn refusal_code(reason: &str) -> &str {
    reason.split([':', ' ']).next().unwrap_or(reason)
}

fn permanent_refusal(reason: &str) -> bool {
    matches!(
        refusal_code(reason),
        "plan_unavailable"
            | "plan_model_mismatch"
            | "session_not_found"
            | "session_scope_mismatch"
            | "scope_adoption_refused"
            | "wal_newer_writer"
    )
}

/// What one Broca answer means for the attempt's items.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BrocaVerdict {
    /// A delivered receipt.
    Landed,
    /// Still queued, paused or running with no receipt yet. Counts as a
    /// custody report, which restarts the receipt clock.
    InCustody,
    /// Broca answered but proved nothing about delivery.
    Unconfirmed,
    FinalUnknown,
    /// Broca proved the send was not delivered and will not be.
    Unsent(UnsentCause),
    /// No answer that says anything: the poll follows by `send_id`.
    NoAnswer,
}

/// The verdict for a reply to a send or a `send.status` read.
pub fn reply_verdict(reply: &LlmRunnerSendReply) -> BrocaVerdict {
    if reply.delivered.is_some() {
        return BrocaVerdict::Landed;
    }
    match reply.response {
        LlmRunnerSendResponse::DeliveredStepWithoutRun => BrocaVerdict::Landed,
        LlmRunnerSendResponse::Pending { .. }
        | LlmRunnerSendResponse::Paused { .. }
        | LlmRunnerSendResponse::Active { .. } => BrocaVerdict::InCustody,
        LlmRunnerSendResponse::Finished { .. } | LlmRunnerSendResponse::Unknown => {
            BrocaVerdict::Unconfirmed
        }
        LlmRunnerSendResponse::NotDelivered { .. } => BrocaVerdict::Unsent(UnsentCause::Backoff),
    }
}

/// A paused or busy refusal, or proof that the send was unwritten or
/// retracted, lets the items return to pending.
pub fn send_error_verdict(error: &LlmRunnerConsumerError) -> BrocaVerdict {
    match error {
        _ if error.is_final_send_unknown() => BrocaVerdict::FinalUnknown,
        LlmRunnerConsumerError::RunPaused(_) => BrocaVerdict::Unsent(UnsentCause::Backoff),
        _ if send_retracted(error) => BrocaVerdict::Unsent(UnsentCause::Backoff),
        LlmRunnerConsumerError::Module { code, .. }
            if BROCA_BUSY_CODES.contains(&code.as_str()) =>
        {
            BrocaVerdict::Unsent(UnsentCause::Busy)
        }
        LlmRunnerConsumerError::Module {
            code,
            message,
            detail,
            ..
        } if refusal_rule::prewrite_refusal(code, message, detail.as_ref()) => {
            BrocaVerdict::Unsent(UnsentCause::Backoff)
        }
        LlmRunnerConsumerError::Module { .. }
        | LlmRunnerConsumerError::Unavailable(_)
        | LlmRunnerConsumerError::Message(_)
        | LlmRunnerConsumerError::HistoryChanged
        | LlmRunnerConsumerError::Json(_) => BrocaVerdict::NoAnswer,
    }
}

fn steer_send_error_verdict(error: &LlmRunnerConsumerError) -> BrocaVerdict {
    match error {
        LlmRunnerConsumerError::Module {
            method,
            code,
            detail,
            ..
        } if method == OP_SESSION_SEND
            && refusal_rule::join_settings_refusal(code, detail.as_ref()) =>
        {
            // Reclaim with a new send id and the latest run state, even if
            // the worker is still busy. The refused request wrote nothing.
            BrocaVerdict::Unsent(UnsentCause::Backoff)
        }
        _ => send_error_verdict(error),
    }
}

/// The verdict for a follow-up read. A failed read says nothing unless it
/// proves the send was not delivered.
pub fn follow_verdict(
    follow: &Result<LlmRunnerSendFollow, LlmRunnerConsumerError>,
) -> BrocaVerdict {
    match follow {
        Ok(LlmRunnerSendFollow::Reply(reply)) => reply_verdict(reply),
        Ok(LlmRunnerSendFollow::UnknownSend) => BrocaVerdict::Unsent(UnsentCause::Backoff),
        Err(error) if error.is_final_send_unknown() => BrocaVerdict::FinalUnknown,
        Err(
            error @ LlmRunnerConsumerError::Module {
                code,
                message,
                detail,
                ..
            },
        ) if send_retracted(error)
            || refusal_rule::prewrite_refusal(code, message, detail.as_ref()) =>
        {
            send_error_verdict(error)
        }
        Ok(LlmRunnerSendFollow::TimedOut) | Err(_) => BrocaVerdict::NoAnswer,
    }
}

/// One attempt the adapter is following.
#[derive(Clone, Copy, Debug, Default)]
struct Followed {
    /// Recovered at start or refused for now: follow it without waiting for the
    /// silence threshold.
    due_now: bool,
    unconfirmed: bool,
    last_poll_ms: Option<i64>,
}
prefrontal_core::held_bytes!(none: Followed);

#[derive(Default)]
struct AdapterState {
    /// Attempts the scheduler moved to `sending` that have not been sent yet.
    outbox: Vec<String>,
    /// Outbox attempts whose send failed with a store error, and when to retry.
    outbox_retries: HashMap<String, OutboxRetry>,
    followed: BTreeMap<String, Followed>,
    /// The last activity reading per worker session: (boot id, sequence). A busy
    /// refusal records it on the items, so their block clears at a later idle.
    activity: HashMap<String, (String, i64)>,
}
prefrontal_core::held_bytes!(entries(outbox, followed, activity) AdapterState { outbox, outbox_retries, followed, activity });

/// First retry delay of an outbox send that failed locally; it doubles per
/// consecutive failure up to [`OUTBOX_RETRY_MAX_MS`].
const OUTBOX_RETRY_FIRST_MS: i64 = 30_000;
const OUTBOX_RETRY_MAX_MS: i64 = 10 * 60_000;

/// Backoff for one outbox attempt whose send keeps failing. The failure is
/// logged when it first happens and again only when its cause changes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct OutboxRetry {
    failures: u32,
    next_at_ms: i64,
    cause: String,
    logged: u32,
}
prefrontal_core::held_bytes!(OutboxRetry { cause });

impl OutboxRetry {
    fn failed(&mut self, attempt_id: &str, cause: String, now_ms: i64) {
        self.failures = self.failures.saturating_add(1);
        let delay = OUTBOX_RETRY_FIRST_MS
            .saturating_mul(1_i64 << self.failures.saturating_sub(1).min(16))
            .min(OUTBOX_RETRY_MAX_MS);
        self.next_at_ms = now_ms.saturating_add(delay);
        if cause != self.cause {
            tracing::warn!(
                attempt_id,
                cause = %cause,
                retry_in_ms = delay,
                "Broca send failed before reaching Broca; retrying with backoff"
            );
            self.logged = self.logged.saturating_add(1);
            self.cause = cause;
        }
    }
}

/// Counts from one [`BrocaWorkerAdapter::tick`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TickReport {
    pub sent: usize,
    pub polled: usize,
}

pub struct BrocaWorkerAdapter {
    store: Arc<AlfonsoCoreStore>,
    wire: Arc<dyn BrocaWire>,
    state: Mutex<AdapterState>,
    display_connection: Option<(std::path::PathBuf, crate::catalog_follower::CatalogSlot)>,
    catalog: std::sync::OnceLock<Arc<CatalogPolicy>>,
    catalog_state: Mutex<catalog::CatalogState>,
}

impl BrocaWorkerAdapter {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("inbox.worker_queue", &self.state);
    }
}

impl BrocaWorkerAdapter {
    pub fn forget_worker_activity(&self, session: &str) {
        self.state().activity.remove(session);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn worker_activity_count(&self) -> usize {
        self.state().activity.len()
    }

    pub fn new(store: Arc<AlfonsoCoreStore>, wire: Arc<dyn BrocaWire>) -> Arc<Self> {
        Arc::new(Self {
            store,
            wire,
            state: Mutex::default(),
            display_connection: None,
            catalog: Default::default(),
            catalog_state: Mutex::default(),
        })
    }

    pub fn with_display(
        store: Arc<AlfonsoCoreStore>,
        wire: Arc<dyn BrocaWire>,
        connection: std::path::PathBuf,
        catalog_consumer: crate::catalog_follower::CatalogSlot,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            wire,
            state: Mutex::default(),
            display_connection: Some((connection, catalog_consumer)),
            catalog: Default::default(),
            catalog_state: Mutex::default(),
        })
    }

    async fn write_wake(&self, attempt_id: &str) {
        let Some((connection, catalog_consumer)) = &self.display_connection else {
            return;
        };
        match self.store.inbox_wake_record(attempt_id) {
            Ok(Some(bytes)) => super::wake::write(connection, catalog_consumer, &bytes).await,
            Ok(None) => {}
            Err(error) => tracing::debug!(%error, "worker wake display bytes unavailable"),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, AdapterState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Wrap the scheduler's activity observer so a Broca worker's reading
    /// carries the steering groups its runner advertises.
    pub fn observer(self: &Arc<Self>, inner: Arc<dyn InboxObserver>) -> Arc<dyn InboxObserver> {
        Arc::new(BrocaObserver {
            inner,
            adapter: Arc::clone(self),
        })
    }

    /// Resume receipt checks under the original send id, even for a notice
    /// whose attempt settled before the restart without proof either way.
    pub fn recover(&self, report: &RecoveryReport) {
        let mut state = self.state();
        for attempt in &report.sending {
            if attempt.adapter == BROCA_ADAPTER && matches!(attempt.target, InboxTarget::Worker(_))
            {
                state.followed.insert(
                    attempt.attempt_id.clone(),
                    Followed {
                        due_now: true,
                        ..Followed::default()
                    },
                );
            }
        }
        for id in &report.unconfirmed_worker_notices {
            state.followed.insert(
                id.clone(),
                Followed {
                    due_now: true,
                    unconfirmed: true,
                    ..Followed::default()
                },
            );
        }
    }

    /// Whether the adapter still follows `attempt_id`.
    pub fn follows(&self, attempt_id: &str) -> bool {
        self.state().followed.contains_key(attempt_id)
    }

    /// (failures, next retry, failures logged) of an outbox send in backoff.
    #[cfg(any(test, feature = "test-support"))]
    pub fn outbox_retry(&self, attempt_id: &str) -> Option<(u32, i64, u32)> {
        self.state()
            .outbox_retries
            .get(attempt_id)
            .map(|retry| (retry.failures, retry.next_at_ms, retry.logged))
    }

    /// Report the same silence/rest and unknown-receipt clocks that `tick`
    /// enforces, rather than relying on an unrelated caller's next interval.
    pub fn next_action_at(&self, now: i64) -> Result<Option<i64>, InboxError> {
        let (outbox, followed) = {
            let state = self.state();
            (
                // A send waiting out its failure backoff is due at its retry.
                state
                    .outbox
                    .iter()
                    .map(|id| {
                        state
                            .outbox_retries
                            .get(id)
                            .map_or(now, |retry| retry.next_at_ms.max(now))
                    })
                    .min(),
                state
                    .followed
                    .iter()
                    .map(|(id, f)| (id.clone(), *f))
                    .collect::<Vec<_>>(),
            )
        };
        if outbox == Some(now) {
            return Ok(Some(now));
        }
        let mut next = outbox
            .into_iter()
            .chain(self.next_catalog_check(now)?)
            .min();
        for (id, followed) in followed {
            let Some(attempt) = self.store.inbox_attempt(&id)? else {
                return Ok(Some(now));
            };
            if self.catalog_dormant(&id)? {
                continue;
            }
            if followed.due_now {
                return Ok(Some(now));
            }
            let sending = attempt.phase == AttemptPhase::Sending;
            if !sending && !followed.unconfirmed {
                return Ok(Some(now));
            }
            let last = attempt
                .last_report_ms
                .or(attempt.sending_at_ms)
                .unwrap_or(attempt.created_at_ms);
            let rested = followed
                .last_poll_ms
                .map_or(now, |at| at.saturating_add(FOLLOW_AFTER_SILENCE_MS));
            let poll = if sending {
                rested.max(last.saturating_add(FOLLOW_AFTER_SILENCE_MS))
            } else {
                rested
            };
            next = next
                .into_iter()
                .chain(Some(poll.max(now)))
                .chain(
                    (sending && !self.catalog_waits(&id)?)
                        .then_some(last.saturating_add(UNCONFIRMED_AFTER_SILENCE_MS).max(now)),
                )
                .min();
        }
        Ok(next)
    }

    /// Send what the scheduler handed over, then follow every attempt still in
    /// Broca's custody and apply the receipt clock.
    pub async fn tick(&self, now_ms: i64) -> Result<TickReport, InboxError> {
        let mut report = TickReport::default();
        let mut first_error = self.reconcile_catalog_holds(now_ms).await.err();
        let outbox = std::mem::take(&mut self.state().outbox);
        for attempt_id in outbox {
            let waiting = self
                .state()
                .outbox_retries
                .get(&attempt_id)
                .is_some_and(|retry| now_ms < retry.next_at_ms);
            if waiting {
                self.state().outbox.push(attempt_id);
                continue;
            }
            match self.send_attempt(&attempt_id, now_ms).await {
                Ok(sent) => {
                    self.state().outbox_retries.remove(&attempt_id);
                    report.sent += usize::from(sent);
                }
                Err(error) => {
                    // These attempts are already `sending` and nothing else
                    // sends them: keep a failed one (a resend under its send id
                    // cannot deliver twice) and go on to the sends behind it.
                    // Per-attempt backoff and logging avoid failing the whole pass,
                    // which would retry and report the error every 30 seconds.
                    let mut state = self.state();
                    state
                        .outbox_retries
                        .entry(attempt_id.clone())
                        .or_default()
                        .failed(&attempt_id, error.to_string(), now_ms);
                    state.outbox.push(attempt_id);
                }
            }
        }
        let mut followed = self.state().followed.clone();
        let expired = self.store.inbox_expired_worker_result_attempts(now_ms)?;
        for id in &expired {
            followed.remove(id);
            let last_check = Followed {
                due_now: true,
                unconfirmed: true,
                ..Followed::default()
            };
            match self.follow_attempt(id, last_check, now_ms, true).await {
                Ok(polled) => {
                    report.polled += usize::from(polled);
                    match self.store.inbox_retire_expired_worker_results(id, now_ms) {
                        Ok(()) => {
                            self.state().followed.remove(id);
                        }
                        Err(error) => {
                            first_error.get_or_insert(error.into());
                        }
                    }
                }
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        for (attempt_id, followed) in followed {
            match self
                .follow_attempt(&attempt_id, followed, now_ms, false)
                .await
            {
                Ok(polled) => report.polled += usize::from(polled),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        self.catalog_forget_settled();
        match first_error {
            Some(error) => Err(error),
            None => Ok(report),
        }
    }

    /// The stored request, if it is a real request for this attempt. A build
    /// failure at bytes commit stores a marker with no `send_id` instead.
    fn stored_request(attempt: &InboxAttempt) -> Option<&Value> {
        attempt
            .wire_request
            .as_ref()
            .filter(|request| request["send_id"].as_str() == Some(attempt.send_id.as_str()))
    }

    fn task_id(attempt: &InboxAttempt) -> Option<&str> {
        match &attempt.target {
            InboxTarget::Worker(task_id) => Some(task_id),
            InboxTarget::Head(_) => None,
        }
    }

    fn block_spending_decline(
        &self,
        attempt: &InboxAttempt,
        now_ms: i64,
    ) -> Result<(), InboxError> {
        // A refusal of the request itself cannot be repaired by inbox backoff.
        self.clear_owned_send(attempt)?;
        self.store.inbox_block_target_refusal(
            &attempt.attempt_id,
            SPEND_LIMIT_DECLINED,
            DECLINED_REQUEST,
            now_ms,
        )?;
        Ok(())
    }

    async fn send_attempt(&self, attempt_id: &str, now_ms: i64) -> Result<bool, InboxError> {
        let Some(attempt) = self.store.inbox_attempt(attempt_id)? else {
            return Ok(false);
        };
        if attempt.phase != AttemptPhase::Sending {
            return Ok(false);
        }
        let (Some(task_id), Some(request)) =
            (Self::task_id(&attempt), Self::stored_request(&attempt))
        else {
            // A local admission refusal cannot improve by retrying the same target.
            if let Some(reason) = attempt
                .wire_request
                .as_ref()
                .and_then(|request| request["inbox_request_refused"].as_str())
            {
                if attempt.delivery_mode == IDLE_RESULT_TURN_MODE && !permanent_refusal(reason) {
                    self.store
                        .inbox_record_attempt_refusal(attempt_id, reason, now_ms)?;
                    self.apply(&attempt, BrocaVerdict::Unsent(UnsentCause::Backoff), now_ms)?;
                    return Ok(false);
                }
                self.clear_owned_send(&attempt)?;
                self.store.inbox_block_target_refusal(
                    attempt_id,
                    refusal_code(reason),
                    reason,
                    now_ms,
                )?;
                return Ok(false);
            }
            if let Some(held_back) = crate::log_throttle::admit(
                "inbox.broca_no_request",
                &format!("{:?}", attempt.target),
            ) {
                tracing::error!(
                    attempt_id,
                    held_back,
                    "inbox Broca attempt has no usable request"
                );
            }
            self.apply(&attempt, BrocaVerdict::Unsent(UnsentCause::Backoff), now_ms)?;
            return Ok(false);
        };
        if !self.catalog_may_send(&attempt, now_ms)? {
            return Ok(false);
        }
        self.write_wake(attempt_id).await;
        let reply =
            tokio::time::timeout(SESSION_SEND_TIMEOUT, self.wire.send(task_id, request)).await;
        let Ok(reply) = reply else {
            // The runner may have accepted the send before the deadline. Keep
            // following its receipt rather than putting it back in the outbox.
            self.apply(&attempt, BrocaVerdict::NoAnswer, now_ms)?;
            return Ok(true);
        };
        let check_now = reply.as_ref().err().is_some_and(refused_for_now);
        let verdict = match reply {
            Ok(reply) => {
                if matches!(
                    SpendLimitEvidence::from_receipt(&reply),
                    SpendLimitEvidence::Declined { .. }
                ) {
                    self.block_spending_decline(&attempt, now_ms)?;
                    return Ok(true);
                }
                if self.catalog_reply(&attempt, &reply, now_ms)? {
                    return Ok(true);
                }
                if let LlmRunnerSendResponse::NotDelivered { reason } = &reply.response {
                    if reply.delivered.is_none() {
                        if reason == cortexkit_role_llm_runner::send::REASON_HOST_REFUSED {
                            self.settle_unavailable(&attempt, reason, reason, now_ms)?;
                            return Ok(true);
                        }
                        if permanent_refusal(reason) {
                            self.clear_owned_send(&attempt)?;
                            self.store.inbox_block_target_refusal(
                                attempt_id,
                                refusal_code(reason),
                                reason,
                                now_ms,
                            )?;
                            return Ok(true);
                        }
                        self.store
                            .inbox_record_attempt_refusal(attempt_id, reason, now_ms)?;
                    }
                }
                reply_verdict(&reply)
            }
            Err(error) if error.is_final_send_unknown() => send_error_verdict(&error),
            Err(error) => {
                if self.catalog_send_error(&attempt, &error, false)? {
                    return Ok(true);
                }
                if missing_root(&error) {
                    self.settle_unavailable(
                        &attempt,
                        BROCA_MISSING_ROOT_CODE,
                        &error.to_string(),
                        now_ms,
                    )?;
                    return Ok(true);
                }
                if let LlmRunnerConsumerError::Module { code, detail, .. } = &error {
                    if matches!(
                        SpendLimitEvidence::from_refusal(code, detail.as_ref()),
                        SpendLimitEvidence::Declined { .. }
                    ) {
                        self.block_spending_decline(&attempt, now_ms)?;
                        return Ok(true);
                    }
                    // A frozen sender set cannot be widened by retrying the same plan.
                    let frozen_senders = code == "invalid_params"
                        && detail
                            .as_ref()
                            .is_some_and(|detail| detail["field"] == "plan.senders");
                    if permanent_refusal(code) || frozen_senders {
                        self.clear_owned_send(&attempt)?;
                        self.store.inbox_block_target_refusal(
                            attempt_id,
                            code,
                            &error.to_string(),
                            now_ms,
                        )?;
                        return Ok(true);
                    }
                }
                self.store
                    .inbox_record_attempt_refusal(attempt_id, &error.to_string(), now_ms)?;
                // A send error that proves nothing was admitted returns the items for
                // a later attempt, so an unreachable Broca repeats this line for the
                // same worker on every retry.
                if let Some(held_back) = crate::log_throttle::admit(
                    "inbox.broca_send",
                    &format!("{:?} {error}", attempt.target),
                ) {
                    tracing::warn!(attempt_id, %error, held_back, "inbox Broca send failed");
                }
                if attempt.delivery_mode == STEER_IDLE_START {
                    steer_send_error_verdict(&error)
                } else {
                    send_error_verdict(&error)
                }
            }
        };
        self.apply(&attempt, verdict, now_ms)?;
        if check_now {
            // The refusal is an answer, not silence: this pass asks for the send's
            // state, so the items can be sent again as soon as their backoff ends.
            if let Some(followed) = self.state().followed.get_mut(attempt_id) {
                followed.due_now = true;
            }
        }
        Ok(true)
    }

    async fn follow_attempt(
        &self,
        attempt_id: &str,
        followed: Followed,
        now_ms: i64,
        final_check: bool,
    ) -> Result<bool, InboxError> {
        let Some(attempt) = self.store.inbox_attempt(attempt_id)? else {
            self.state().followed.remove(attempt_id);
            return Ok(false);
        };
        if attempt.body_cleared {
            self.state().followed.remove(attempt_id);
            if final_check {
                return Ok(false);
            }
            return Err(InboxError(
                prefrontal_core_store::relay_record::RESULT_NO_LONGER_HELD.into(),
            ));
        }
        if self.store.inbox_send_is_final_unknown(attempt_id)? {
            self.state().followed.remove(attempt_id);
            return Ok(false);
        }
        let sending = attempt.phase == AttemptPhase::Sending;
        let receipt_only = followed.unconfirmed;
        if !sending
            && (attempt.phase != AttemptPhase::Settled
                || !receipt_only
                || !self.store.inbox_has_unconfirmed_worker_notice(attempt_id)?)
        {
            self.state().followed.remove(attempt_id);
            return Ok(false);
        }
        if self.catalog_dormant(attempt_id)? {
            return Ok(false);
        }
        let last_report = attempt
            .last_report_ms
            .or(attempt.sending_at_ms)
            .unwrap_or(attempt.created_at_ms);
        let poll_rested = followed
            .last_poll_ms
            .is_none_or(|at| now_ms.saturating_sub(at) >= FOLLOW_AFTER_SILENCE_MS);
        let silent = now_ms.saturating_sub(last_report) >= FOLLOW_AFTER_SILENCE_MS;
        let mut polled = false;
        if followed.due_now || (poll_rested && (silent || !sending)) {
            if let Some(entry) = self.state().followed.get_mut(attempt_id) {
                entry.due_now = false;
                entry.last_poll_ms = Some(now_ms);
            }
            let probe = async {
                if self.catalog_enabled() {
                    if let (Some(task_id), Some(request)) =
                        (Self::task_id(&attempt), Self::stored_request(&attempt))
                    {
                        let Some(session) = address_value_session(&attempt.address) else {
                            return Ok(LlmRunnerSendFollow::TimedOut);
                        };
                        return self
                            .wire
                            .read_status(task_id, session.as_str(), request, sending)
                            .await
                            .map(|follow| follow.unwrap_or(LlmRunnerSendFollow::TimedOut));
                    }
                }
                match (Self::task_id(&attempt), Self::stored_request(&attempt)) {
                    (Some(task_id), Some(request)) if receipt_only => {
                        match address_value_session(&attempt.address) {
                            Some(session) => {
                                self.wire
                                    .follow_status(task_id, session.as_str(), request)
                                    .await
                            }
                            None => Ok(LlmRunnerSendFollow::TimedOut),
                        }
                    }
                    (Some(task_id), Some(request)) => self.wire.follow(task_id, request).await,
                    _ if receipt_only => Ok(LlmRunnerSendFollow::TimedOut),
                    _ => Ok(LlmRunnerSendFollow::UnknownSend),
                }
            };
            let follow = tokio::time::timeout(CALL_TIMEOUT, probe)
                .await
                .unwrap_or(Ok(LlmRunnerSendFollow::TimedOut));
            if matches!(&follow, Ok(LlmRunnerSendFollow::Reply(reply)) if matches!(SpendLimitEvidence::from_receipt(reply), SpendLimitEvidence::Declined { .. }))
            {
                self.block_spending_decline(&attempt, now_ms)?;
                self.state().followed.remove(attempt_id);
                return Ok(true);
            }
            let verdict = follow_verdict(&follow);
            if matches!(verdict, BrocaVerdict::FinalUnknown) {
                self.apply(&attempt, verdict, now_ms)?;
                return Ok(true);
            }
            let catalog_handled = match &follow {
                Ok(LlmRunnerSendFollow::Reply(reply)) => {
                    self.catalog_reply(&attempt, reply, now_ms)?
                }
                Ok(LlmRunnerSendFollow::UnknownSend)
                    if self.catalog_enabled() && Self::stored_request(&attempt).is_some() =>
                {
                    self.catalog_no_record(&attempt, now_ms).await?;
                    true
                }
                // A status call that is itself refused says nothing about the send.
                Err(LlmRunnerConsumerError::Module { code, .. }) => {
                    self.catalog_enabled()
                        && code == cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN
                }
                _ => false,
            };
            if let Err(error) = &follow {
                if !receipt_only && missing_root(error) {
                    self.settle_unavailable(
                        &attempt,
                        BROCA_MISSING_ROOT_CODE,
                        &error.to_string(),
                        now_ms,
                    )?;
                    self.state().followed.remove(attempt_id);
                    return Ok(true);
                }
                // A silent attempt is polled again after every quiet interval.
                if let Some(held_back) = crate::log_throttle::admit(
                    "inbox.broca_send_status",
                    &format!("{attempt_id} {error}"),
                ) {
                    tracing::warn!(attempt_id, %error, held_back, "inbox Broca send.status failed");
                }
            }
            if let (false, Ok(LlmRunnerSendFollow::Reply(reply))) = (catalog_handled, &follow) {
                if let LlmRunnerSendResponse::NotDelivered { reason } = &reply.response {
                    if reply.delivered.is_none() {
                        if reason == cortexkit_role_llm_runner::send::REASON_HOST_REFUSED {
                            self.settle_unavailable(&attempt, reason, reason, now_ms)?;
                            self.state().followed.remove(attempt_id);
                            return Ok(true);
                        }
                        if permanent_refusal(reason) {
                            self.clear_owned_send(&attempt)?;
                            self.store.inbox_block_target_refusal(
                                attempt_id,
                                refusal_code(reason),
                                reason,
                                now_ms,
                            )?;
                            self.state().followed.remove(attempt_id);
                            return Ok(true);
                        }
                        self.store
                            .inbox_record_attempt_refusal(attempt_id, reason, now_ms)?;
                    }
                }
            }
            // A refusal to read status does not settle the original send.
            // Retraction is different: the runner withdrew it before it began.
            if !catalog_handled
                && (!receipt_only || follow.as_ref().err().is_none_or(send_retracted))
            {
                self.apply(&attempt, verdict, now_ms)?;
            }
            polled = true;
        }
        // The receipt clock: silence past the limit is an unknown outcome. The
        // send may still be in Broca's custody, so it stays followed.
        if let Some(attempt) = self.store.inbox_attempt(attempt_id)? {
            let last_report = attempt
                .last_report_ms
                .or(attempt.sending_at_ms)
                .unwrap_or(attempt.created_at_ms);
            if attempt.phase == AttemptPhase::Sending
                && now_ms.saturating_sub(last_report) >= UNCONFIRMED_AFTER_SILENCE_MS
                && !self.catalog_waits(attempt_id)?
                && !self.catalog_silent(&attempt, now_ms)?
            {
                self.store
                    .inbox_receipt(attempt_id, &ReceiptOutcome::Unknown, now_ms)?;
                self.set_unconfirmed_follow(attempt_id, now_ms)?;
            }
        }
        Ok(polled)
    }

    /// Apply one verdict to the attempt and decide whether it is still followed.
    fn apply(
        &self,
        attempt: &InboxAttempt,
        verdict: BrocaVerdict,
        now_ms: i64,
    ) -> Result<(), InboxError> {
        if matches!(verdict, BrocaVerdict::Landed | BrocaVerdict::Unsent(_)) {
            self.clear_owned_send(attempt)?;
        }
        let id = attempt.attempt_id.as_str();
        let outcome = match verdict {
            BrocaVerdict::Landed => Some(ReceiptOutcome::Landed),
            BrocaVerdict::FinalUnknown => {
                self.settle_final_unknown_send(attempt, now_ms)?;
                return Ok(());
            }
            BrocaVerdict::Unconfirmed => {
                if attempt.phase == AttemptPhase::Sending {
                    self.store
                        .inbox_receipt(id, &ReceiptOutcome::Unknown, now_ms)?;
                }
                return self.set_unconfirmed_follow(id, now_ms);
            }
            BrocaVerdict::Unsent(cause) => {
                Some(ReceiptOutcome::Unsent(self.return_cause(attempt, cause)))
            }
            BrocaVerdict::InCustody => {
                self.store.inbox_report_progress(id, now_ms)?;
                None
            }
            BrocaVerdict::NoAnswer => None,
        };
        match outcome {
            Some(outcome) => {
                self.store.inbox_receipt(id, &outcome, now_ms)?;
                self.state().followed.remove(id);
            }
            None => {
                self.state().followed.entry(id.to_owned()).or_default();
            }
        }
        Ok(())
    }

    fn set_unconfirmed_follow(&self, id: &str, now_ms: i64) -> Result<(), InboxError> {
        let unconfirmed = self.store.inbox_has_unconfirmed_worker_notice(id)?;
        let mut state = self.state();
        if unconfirmed {
            state.followed.insert(
                id.to_owned(),
                Followed {
                    unconfirmed,
                    last_poll_ms: Some(now_ms),
                    ..Followed::default()
                },
            );
        } else {
            state.followed.remove(id);
        }
        Ok(())
    }

    fn clear_owned_send(&self, attempt: &InboxAttempt) -> Result<(), InboxError> {
        self.catalog_refused_otherwise(&attempt.attempt_id)?;
        if let Some(session) = address_value_session(&attempt.address) {
            // A definitive receipt ends this send's admission wait even when its
            // items return to pending under a new send id. Silence is not proof.
            self.store
                .record_owned_send_receipt(session.as_str(), &attempt.send_id, false)?;
        }
        Ok(())
    }

    fn settle_unavailable(
        &self,
        attempt: &InboxAttempt,
        code: &str,
        reason: &str,
        now: i64,
    ) -> Result<(), InboxError> {
        self.clear_owned_send(attempt)?;
        // A refused idle wake does not cancel the result. Keep it visible so
        // it can still reach the worker if the session binding is repaired.
        if attempt.delivery_mode == IDLE_RESULT_TURN_MODE {
            self.store
                .inbox_block_target_refusal(&attempt.attempt_id, code, reason, now)?;
        } else {
            self.store.inbox_retire_attempt_undeliverable(
                &attempt.attempt_id,
                code,
                reason,
                now,
            )?;
        }
        Ok(())
    }

    fn return_cause(&self, attempt: &InboxAttempt, cause: UnsentCause) -> ReturnCause {
        match cause {
            UnsentCause::Backoff => ReturnCause::Backoff,
            UnsentCause::Busy => {
                let (boot_id, activity_seq) = address_value_session(&attempt.address)
                    .and_then(|session| self.state().activity.get(session.as_str()).cloned())
                    .unwrap_or_else(|| (module_boot_id().to_owned(), 0));
                ReturnCause::Busy {
                    boot_id,
                    activity_seq,
                }
            }
        }
    }
}

impl InboxAdapter for BrocaWorkerAdapter {
    fn wire_request(&self, attempt: &InboxAttempt, bytes: &[u8]) -> Value {
        let built = (|| {
            if attempt.delivery_mode == IDLE_RESULT_TURN_MODE {
                return super::follow_up::launch_request(self.wire.as_ref(), attempt, bytes);
            }
            let task_id = Self::task_id(attempt).ok_or("a Broca attempt must target a worker")?;
            // The claim fixed the mode. Only a steer is sent from here, so a
            // send can never fall back to a queued admission.
            if attempt.delivery_mode != STEER_IDLE_START {
                return Err(format!(
                    "unsupported delivery mode {}",
                    attempt.delivery_mode
                ));
            }
            let session =
                address_value_session(&attempt.address).ok_or("the attempt names no session")?;
            let prompt = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
            let request = self.wire.request(
                task_id,
                session.as_str(),
                &attempt.send_id,
                prompt,
                SendDelivery::Steer,
            )?;
            if request["send_id"].as_str() != Some(attempt.send_id.as_str()) {
                return Err("the built request carries another send_id".to_owned());
            }
            Ok::<_, String>(request)
        })();
        built.unwrap_or_else(|reason| {
            if let Some(held_back) = crate::log_throttle::admit(
                "inbox.broca_request",
                &format!("{:?} {reason}", attempt.target),
            ) {
                tracing::error!(attempt_id = %attempt.attempt_id, %reason, held_back, "inbox Broca request could not be built");
            }
            // Stored instead of a request. It has no send_id, so it is never sent.
            json!({ "inbox_request_refused": reason })
        })
    }

    fn send(&self, attempt: &InboxAttempt) {
        self.state().outbox.push(attempt.attempt_id.clone());
    }
}

/// Adds the runner's steering groups to a Broca worker's activity reading and
/// remembers the reading for busy blocks.
struct BrocaObserver {
    inner: Arc<dyn InboxObserver>,
    adapter: Arc<BrocaWorkerAdapter>,
}

impl InboxObserver for BrocaObserver {
    fn observe(&self, target: &InboxTarget, residence: &InboxResidence) -> Option<TargetActivity> {
        let broca_worker =
            matches!(target, InboxTarget::Worker(_)) && residence.harness == BROCA_ADAPTER;
        // A live Broca worker's session may report no host activity events
        // (Broca's run events do not feed the session tracker). It has a
        // residence only while its task is live, and the ordered delivery
        // (steer, then idle_start) admits the send whether or not a run is
        // active, so an unseen worker is taken as running rather than left
        // unclaimable.
        let mut activity = match self.inner.observe(target, residence) {
            Some(activity) => activity,
            None if broca_worker => TargetActivity {
                idle: false,
                boot_id: module_boot_id().to_owned(),
                sequence: 0,
                capabilities: Value::Object(Default::default()),
            },
            None => return None,
        };
        if let (InboxTarget::Worker(task_id), BROCA_ADAPTER) = (target, residence.harness.as_str())
        {
            // A stopped turn is continued before the worker takes any message. Ending that
            // wait starts another inbox pass.
            if stopped_turn_blocks(&self.adapter.store, task_id) {
                return None;
            }
            activity.capabilities = self.adapter.wire.capabilities_for(task_id);
            if let Some(session) = address_value_session(&residence.address) {
                self.adapter.state().activity.insert(
                    session.as_str().to_owned(),
                    (activity.boot_id.clone(), activity.sequence),
                );
            }
        }
        Some(activity)
    }
}

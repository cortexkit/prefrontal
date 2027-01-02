//! Inbox delivery to a head hosted by an llm-runner (see
//! [`crate::runner_head`]).
//!
//! Once core has adopted a head's session on a runner, the store reads the
//! head's residence as this adapter, so every inbox item for the head goes to
//! the runner as a `session.send` and never to the OpenCode plugin that served
//! the head before. Family timing chooses next-step steering, tool-result
//! delivery, or the default queue when the runner advertises the required modes.
//! Activity and per-send receipts bound how much core sends ahead.

use prefrontal_core::held_memory::HeldBytes;
use prefrontal_core::spending_wait::SpendingWait;
use std::sync::Arc;

use base64::Engine;
use cortexkit_role_llm_runner::{attachments::*, ops};
use sha2::{Digest, Sha256};

use async_trait::async_trait;
use prefrontal_core_store::inbox::{
    InboxAttempt, InboxItem, InboxTarget, ReceiptOutcome, ReturnCause, FOLDER_NOT_APPROVED,
    PROJECT_FOLDER_CHANGING, REFUSAL_RETRY_MS,
};
use prefrontal_core_store::runner_head::CreatingPlan;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::scheduler::InboxAdapter;
use crate::llm_runner_consumer::catalog_policy::CatalogPolicy;
use crate::llm_runner_consumer::refusal_rule::{
    account_wait_code, admission_run_refusal, daemon_route_refusal, prewrite_refusal,
    prewrite_run_refusal, retryable_refusal_code, routing_gave_no_answer, send_id_spent,
    send_retracted, unusable_model_code, wait_refusal_code,
};
use crate::llm_runner_consumer::refusal_rule::{
    spending_placement_run_error, spending_placement_send_refusal,
};
use crate::scope_owner::upgrade_readiness::{self, current_readiness_owner, is_upgrade_refusal};
use crate::upgrade_readiness::ReadinessOwner;

pub use prefrontal_core_store::inbox::{RUNNER_HEAD_ADAPTER, RUNNER_HEAD_QUEUE};
mod catalog;
pub use catalog::{catalog_snapshot, head_catalog_record, head_catalog_snapshot};

/// Sends one request into a runner head's session, on a route opened under
/// the head's scope.
#[async_trait]
pub trait RunnerHeadSender: Send + Sync {
    async fn write_wake(&self, _bytes: &[u8]) {}
    fn request_head_refresh(
        &self,
        _binding: &prefrontal_core_store::runner_head::RunnerHeadSubscriptionBinding,
    ) {
    }
    async fn send(&self, agent_id: &str, request: Value) -> Result<Value, ErrorBody>;
    /// On a definite refusal of the send that creates the head's session,
    /// return the identity of the plan sent, even if storage now has a new plan.
    async fn send_with_context(
        &self,
        agent_id: &str,
        request: Value,
        _refused_plan: &mut Option<CreatingPlan>,
    ) -> Result<Value, ErrorBody> {
        self.send(agent_id, request).await
    }
    /// Return whether a catalog error came from the send itself, rather than
    /// from preparing its route, uploads or plan.
    async fn send_catalog_inbox(
        &self,
        agent_id: &str,
        request: Value,
        refused_plan: &mut Option<CreatingPlan>,
        catalog_send_error: &mut bool,
    ) -> Result<Value, ErrorBody> {
        *catalog_send_error = true;
        self.send_with_context(agent_id, request, refused_plan)
            .await
    }
    async fn repeat_catalog_send(
        &self,
        agent_id: &str,
        request: Value,
        catalog_send_error: &mut bool,
    ) -> Result<Value, ErrorBody> {
        self.send_catalog_inbox(agent_id, request, &mut None, catalog_send_error)
            .await
    }
    /// Whether the runner's `role.describe` for this agent declares file uploads.
    async fn supports_attachments(&self, _agent_id: &str) -> Result<bool, ErrorBody> {
        Ok(false)
    }
    /// For runners without queue controls, None treats an accepted send as delivered.
    async fn queued_status(
        &self,
        _agent_id: &str,
        _send_id: &str,
    ) -> Result<Option<Value>, ErrorBody> {
        Ok(None)
    }
    async fn run_result(&self, _agent_id: &str, _run_id: &str) -> Result<Value, ErrorBody> {
        Err(ErrorBody::new(
            "run_result_unavailable",
            "run result unavailable",
        ))
    }
    async fn run_status(&self, _agent_id: &str, _run_id: &str) -> Result<Option<Value>, ErrorBody> {
        Ok(None)
    }
    async fn retract(
        &self,
        _agent_id: &str,
        _submission_id: &str,
        _send_id: &str,
    ) -> Result<Value, ErrorBody> {
        Err(ErrorBody::new(
            RETRACT_UNAVAILABLE,
            "this runner cannot retract a queued send",
        ))
    }
    async fn upload(
        &self,
        _agent_id: &str,
        _method: &str,
        _request: Value,
    ) -> Result<Value, ErrorBody> {
        Err(media_error("this sender has no upload route"))
    }
}

pub const RETRACT_UNAVAILABLE: &str = "runner_head_queue_controls_unavailable";

const QUEUED_PROBE_INTERVAL_MS: i64 = 30_000;
const PAUSED_QUEUED_PROBE_INTERVAL_MS: i64 = 5 * 60_000;
const PAUSE_REFRESH_INTERVAL_MS: i64 = 15 * 60_000;

/// Candidate rows shared by recovery and retry scheduling for a single pass.
pub struct RunnerHeadOrphans {
    revision: Option<u64>,
    attempts: Vec<InboxAttempt>,
}

/// Shared by the inbox owner and the runner's event stream. A restart can
/// probe immediately: the store, not this clock, owns the queued sends.
#[derive(Default)]
pub struct RunnerHeadQueueState {
    deadlines: std::sync::Mutex<std::collections::HashMap<String, (String, i64)>>,
    pause_refreshes:
        std::sync::Mutex<std::collections::HashMap<(String, (String, Option<String>, i64)), i64>>,
    send_waits: std::sync::Mutex<
        std::collections::HashMap<String, crate::llm_runner_consumer::RunnerSendWait>,
    >,
    unstamped_returns: std::sync::Mutex<std::collections::BTreeSet<String>>,
    unsent_deferrals: std::sync::Mutex<std::collections::BTreeSet<String>>,
    direct_outcomes: std::sync::Mutex<std::collections::HashMap<String, DirectOutcome>>,
    probe_observations: std::sync::Mutex<std::collections::HashMap<String, QueueProbeObservation>>,
    catalog_repeats: std::sync::Mutex<std::collections::HashMap<String, CatalogRepeat>>,
    /// Who works on a head's open sends. Followers share a head: the store
    /// accepts their repeated receipts. A harness switch needs the head alone:
    /// it takes sends back, and a follower that asked earlier could still act
    /// on an answer that is no longer true. No store lock is held meanwhile.
    session_users:
        std::sync::Mutex<std::collections::HashMap<String, Arc<tokio::sync::RwLock<()>>>>,
    dispatches: std::sync::Mutex<
        std::collections::HashMap<String, std::sync::Weak<tokio::sync::RwLock<()>>>,
    >,
}

impl RunnerHeadQueueState {
    fn dispatch_lock(&self, head: &str) -> Arc<tokio::sync::RwLock<()>> {
        let mut heads = self.dispatches.lock().unwrap();
        if let Some(lock) = heads.get(head).and_then(std::sync::Weak::upgrade) {
            return lock;
        }
        heads.retain(|_, lock| lock.strong_count() > 0);
        let lock = Arc::new(tokio::sync::RwLock::new(()));
        heads.insert(head.to_owned(), Arc::downgrade(&lock));
        lock
    }

    /// Old sends and their followers must finish using their routes before a
    /// binding changes; a late dispatcher could otherwise open the new chat.
    pub(crate) fn try_follow_newest_locks(
        &self,
        head: &str,
    ) -> Option<(
        tokio::sync::OwnedRwLockWriteGuard<()>,
        tokio::sync::OwnedRwLockWriteGuard<()>,
    )> {
        let dispatch = self.dispatch_lock(head).try_write_owned().ok()?;
        let users = self.session_users(head).try_write_owned().ok()?;
        Some((dispatch, users))
    }

    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("inbox.head_deadlines", &self.deadlines);
        report.collection("inbox.pause_refreshes", &self.pause_refreshes);
        report.measured("inbox.send_waits", &self.send_waits, |waits, meter| {
            let each = std::mem::size_of::<(String, crate::llm_runner_consumer::RunnerSendWait)>();
            let names: usize = waits.keys().map(|send| send.held_bytes(meter)).sum();
            (waits.len(), names + waits.capacity() * each)
        });
        report.collection("inbox.unstamped_returns", &self.unstamped_returns);
        report.collection("inbox.unsent_deferrals", &self.unsent_deferrals);
        report.measured(
            "inbox.direct_outcomes",
            &self.direct_outcomes,
            |pending, meter| {
                let bytes = pending
                    .iter()
                    .map(|(id, outcome)| id.held_bytes(meter) + outcome.held_bytes(meter))
                    .sum::<usize>();
                (
                    pending.len(),
                    bytes + pending.capacity() * std::mem::size_of::<(String, DirectOutcome)>(),
                )
            },
        );
        report.collection("inbox.probe_observations", &self.probe_observations);
        report.collection("inbox.catalog_repeats", &self.catalog_repeats);
    }
}

const FIRST_OUTCOME_RETRY_MS: i64 = 250;
/// How long a direct answer that can't be recorded holds back the head's next
/// delivery. After that, the runner is asked for the same send instead.
const DIRECT_OUTCOME_LIMIT_MS: i64 = 60_000;

struct DirectOutcome {
    head: String,
    evidence: DirectEvidence,
    returned_at: i64,
    retry_at: i64,
    delay: i64,
}

enum DirectEvidence {
    Receipt(ReceiptOutcome, Option<(&'static str, String)>),
    SpendingDeclined {
        retry_at_ms: i64,
    },
    Refusal {
        reply: Result<Value, ErrorBody>,
        plan: Option<CreatingPlan>,
        reason: String,
        provider_id: Option<String>,
    },
}

impl HeldBytes for DirectOutcome {
    fn held_bytes(&self, meter: &mut prefrontal_core::held_memory::Meter) -> usize {
        self.head.held_bytes(meter)
            + match &self.evidence {
                DirectEvidence::Receipt(_, rpc) => {
                    rpc.as_ref().map_or(0, |(_, label)| label.held_bytes(meter))
                }
                DirectEvidence::SpendingDeclined { .. } => 0,
                DirectEvidence::Refusal {
                    reply,
                    plan,
                    reason,
                    provider_id,
                } => {
                    let reply = match reply {
                        Ok(value) => value.held_bytes(meter),
                        Err(error) => {
                            error.code.held_bytes(meter)
                                + error.message.held_bytes(meter)
                                + error.detail.held_bytes(meter)
                        }
                    };
                    reply
                        + reason.held_bytes(meter)
                        + provider_id.held_bytes(meter)
                        + plan.as_ref().map_or(0, |plan| {
                            plan.identity.held_bytes(meter) + plan.project_root.held_bytes(meter)
                        })
                }
            }
    }
}

/// The last repeat of a send the runner has no record of.
struct CatalogRepeat {
    /// The revision of the hold it belonged to. Each release allows a new one.
    revision: Option<i64>,
    /// When to repeat again, if the runner refused this one only for now.
    retry_at_ms: Option<i64>,
}
prefrontal_core::held_bytes!(none: CatalogRepeat);

#[derive(Default)]
struct QueueProbeObservation {
    last_status: Value,
    warned_overdue: bool,
}
prefrontal_core::held_bytes!(QueueProbeObservation { last_status });

impl RunnerHeadQueueState {
    fn session_users(&self, head: &str) -> Arc<tokio::sync::RwLock<()>> {
        let mut heads = self.session_users.lock().unwrap();
        Arc::clone(heads.entry(head.to_owned()).or_default())
    }

    /// Runner boundaries can settle a queued send before its next poll. Leave
    /// receipt RPCs to the inbox owner rather than running them on the stream.
    pub fn mark_due(&self, head: &str) -> bool {
        let mut deadlines = self.deadlines.lock().unwrap();
        let mut changed = false;
        for (target, deadline) in deadlines.values_mut() {
            if target == head && *deadline != i64::MIN {
                *deadline = i64::MIN;
                changed = true;
            }
        }
        changed
    }

    fn reserve_probe(&self, id: &str, head: &str, now: i64, paused: bool) -> bool {
        let mut deadlines = self.deadlines.lock().unwrap();
        if deadlines.get(id).is_some_and(|(_, at)| *at > now) {
            return false;
        }
        deadlines.insert(
            id.to_owned(),
            (
                head.to_owned(),
                now.saturating_add(if paused {
                    PAUSED_QUEUED_PROBE_INTERVAL_MS
                } else {
                    QUEUED_PROBE_INTERVAL_MS
                }),
            ),
        );
        true
    }

    fn next_probe(&self, queued: &[(String, String)], now: i64) -> Option<i64> {
        let mut deadlines = self.deadlines.lock().unwrap();
        let open: std::collections::HashSet<_> = queued.iter().map(|(id, _)| id.as_str()).collect();
        deadlines.retain(|id, _| open.contains(id.as_str()));
        self.send_waits
            .lock()
            .unwrap()
            .retain(|id, _| open.contains(id.as_str()));
        self.probe_observations
            .lock()
            .unwrap()
            .retain(|id, _| open.contains(id.as_str()));
        self.catalog_repeats
            .lock()
            .unwrap()
            .retain(|id, _| open.contains(id.as_str()));
        queued
            .iter()
            .map(|(id, _)| deadlines.get(id).map_or(now, |(_, at)| (*at).max(now)))
            .min()
    }

    fn observe_send_wait(
        &self,
        id: &str,
        wait: Option<crate::llm_runner_consumer::RunnerSendWait>,
        now: i64,
    ) {
        if let Some(wait) = wait {
            let expires_at = wait.expires_at_ms();
            if expires_at > now {
                if let Some((_, next)) = self.deadlines.lock().unwrap().get_mut(id) {
                    *next = (*next).min(expires_at);
                }
            }
            self.send_waits.lock().unwrap().insert(id.to_owned(), wait);
        } else {
            self.send_waits.lock().unwrap().remove(id);
        }
    }

    fn send_wait(&self, id: &str) -> Option<crate::llm_runner_consumer::RunnerSendWait> {
        self.send_waits.lock().unwrap().get(id).cloned()
    }

    fn observe_probe_status(&self, id: &str, status: &Value) {
        // Keep only receipt metadata, preserving missing fields separately from
        // explicit nulls. A failed RPC must not replace the last reply we read.
        let fields = |object: &Value, keys: &[&str]| -> serde_json::Map<String, Value> {
            keys.iter()
                .filter_map(|&key| object.get(key).map(|value| (key.to_owned(), value.clone())))
                .collect()
        };
        let mut last_status = fields(status, &["state", "run_id"]);
        if let Some(delivered) = status.get("delivered") {
            let receipt = if delivered.is_object() {
                Value::Object(fields(delivered, &["as", "ref"]))
            } else {
                delivered.clone()
            };
            last_status.insert("delivered".into(), receipt);
        }
        self.probe_observations
            .lock()
            .unwrap()
            .entry(id.to_owned())
            .or_default()
            .last_status = Value::Object(last_status);
    }

    fn take_overdue_warning(&self, id: &str) -> Option<Value> {
        let mut observations = self.probe_observations.lock().unwrap();
        let entry = observations.entry(id.to_owned()).or_default();
        (!std::mem::replace(&mut entry.warned_overdue, true)).then(|| entry.last_status.clone())
    }
}

#[derive(Clone)]
pub struct RunnerHeadAdapter {
    pub store: Arc<AlfonsoCoreStore>,
    sender: Arc<dyn RunnerHeadSender>,
    /// See [`RunnerHeadAdapter::with_recovered_sends`].
    recovered_sends: Option<Arc<[String]>>,
    queue_state: Arc<RunnerHeadQueueState>,
    catalog: Option<Arc<CatalogPolicy>>,
    #[cfg(any(test, feature = "test-support"))]
    receipt_clock: Option<Arc<std::sync::atomic::AtomicI64>>,
}

/// What a send's reply proves about the attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// The runner holds the send: it started a turn with it or queued it.
    Landed,
    /// The runner refused it, so nothing reached the session.
    Refused(String),
    /// The send may or may not have reached the runner.
    Unknown(String),
}

/// Read admission, including queue acceptance. Inbox delivery follows pending
/// sends separately when the runner supports per-send receipts.
pub fn verdict(reply: &Result<Value, ErrorBody>) -> Verdict {
    match reply {
        Ok(reply) if unreceipted_failed_run(reply) => {
            Verdict::Unknown(format!("the runner reports a failed run for this send and no delivery receipt, so whether the message was written is unknown: {reply}"))
        }
        Ok(reply) => match reply.get("state").and_then(Value::as_str) {
            Some("finished")
                if reply["delivered"]
                    .get("as")
                    .is_some_and(|as_| !matches!(as_.as_str(), Some("step" | "turn"))) =>
            {
                Verdict::Unknown(format!("unconfirmed delivery: {reply}"))
            }
            Some("active" | "paused" | "finished" | "pending") => Verdict::Landed,
            Some("not_delivered") => Verdict::Refused(format!(
                "not delivered: {}",
                reply
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("no reason given")
            )),
            _ => Verdict::Unknown(format!(
                "session.send answered an unexpected state: {reply}"
            )),
        },
        Err(body) if body.code == crate::llm_runner_consumer::SEND_OUTCOME_UNKNOWN
            || body.code == "runner_head_outcome_unknown" && !is_prewrite(body) => {
            Verdict::Unknown(body.message.clone())
        }
        Err(body) => Verdict::Refused(format!("{}: {}", body.code, body.message)),
    }
}

fn delivery_pending(reply: &Value) -> bool {
    (reply["state"] == "pending" && reply["delivered"].is_null())
        || reply["delivered"]["as"] == "pending"
}

pub(crate) fn spending_decline_deadline(
    reply: Result<&Value, &ErrorBody>,
    now: i64,
) -> Option<i64> {
    use crate::llm_runner_consumer::{spend_limit::SpendLimitEvidence, LlmRunnerSendReply};
    let evidence = match reply {
        Ok(reply) if reply["state"] == "not_delivered" && reply["delivered"].is_null() => {
            SpendLimitEvidence::from_receipt(
                &serde_json::from_value::<LlmRunnerSendReply>(reply.clone()).ok()?,
            )
        }
        Err(body) => SpendLimitEvidence::from_refusal(&body.code, body.detail.as_ref()),
        Ok(_) => return None,
    };
    let SpendLimitEvidence::Declined { resets_at_ms } = evidence else {
        return None;
    };
    const DAY_MS: i64 = 24 * 60 * 60_000;
    Some(
        resets_at_ms
            .filter(|at| *at != 0)
            .map(|at| i64::try_from(at).unwrap_or(i64::MAX))
            .filter(|at| *at > now)
            .unwrap_or_else(|| now.saturating_add(DAY_MS)),
    )
}

/// A runner can allocate a run before the queued send reaches the model.
/// Follow that send until the runner reports delivery or a final outcome.
pub fn awaiting_delivery_receipt(reply: &Value) -> bool {
    delivery_pending(reply)
        || (reply["delivered"].is_null()
            && matches!(reply["state"].as_str(), Some("active" | "paused")))
}

fn sleep_send_wait(reply: &Value) -> Option<crate::llm_runner_consumer::RunnerSendWait> {
    crate::llm_runner_consumer::RunnerSendWait::from_pending(reply).filter(|wait| wait.is_sleep())
}

pub(crate) fn delivery_receipt(reply: &Value) -> Option<ReceiptOutcome> {
    use cortexkit_role_llm_runner::send::DeliveredAs;
    let delivered = &reply["delivered"];
    match delivered["as"].as_str().map(DeliveredAs::parse) {
        Some(DeliveredAs::Step | DeliveredAs::Turn) => Some(ReceiptOutcome::Landed),
        Some(DeliveredAs::Pending) => None,
        // A plain send that starts its own run may finish without a delivery receipt.
        None if delivered.is_null() => (reply["state"] == "finished"
            && !unreceipted_failed_run(reply))
        .then_some(ReceiptOutcome::Landed),
        // Older runners used an unclassified object to confirm delivery.
        None if delivered.is_object() && delivered.get("as").is_none() => {
            Some(ReceiptOutcome::Landed)
        }
        // A final unknown or an invalid classification is not delivery proof.
        _ => Some(ReceiptOutcome::Unknown),
    }
}

fn retract_confirmed(reply: &Value) -> bool {
    reply.as_str().or_else(|| reply["state"].as_str()) == Some("retracted")
}

fn is_prewrite(body: &ErrorBody) -> bool {
    // The local approval refusal is a hold even if a folder or agent name
    // happens to look like a runner's retryable prewrite error message.
    body.code != FOLDER_NOT_APPROVED
        && prewrite_refusal(&body.code, &body.message, body.detail.as_ref())
}

fn upgrade_transient(body: &ErrorBody) -> bool {
    let owner = current_readiness_owner();
    let readiness = owner.as_deref().and_then(ReadinessOwner::upgrade_readiness);
    readiness
        .and_then(upgrade_readiness::RunScopeReadiness::resend_generation)
        .is_some()
        && (is_upgrade_refusal(body)
            || (is_prewrite(body) && upgrade_readiness::upgrade_gap_open(readiness)))
}

/// A run can be allocated before the message is written. Its failed admission
/// has the same send state as a run that accepted the message and then failed.
pub fn unreceipted_failed_run(reply: &Value) -> bool {
    reply["delivered"].is_null()
        && (reply["state"] == "error"
            || (reply["state"] == "finished" && reply["reason"] == "error"))
}

pub fn run_status_prewrite_refusal(status: &Value) -> Option<ErrorBody> {
    if status["state"] != "error" {
        return None;
    }
    failed_run_refusal(status, false)
}

/// Why a run that names no delivery never started, when its own record proves that.
/// `proves_start` says that the missing delivery alone proves it: Model Runner's
/// `session.send_status` names the delivery of a message that waited as soon as its run
/// starts. A direct answer, or another program's, can leave it out for a run that has
/// started, so there only some codes count.
fn failed_run_refusal(status: &Value, proves_start: bool) -> Option<ErrorBody> {
    let error = &status["error"];
    if error["message_written"] == true
        || error["detail"]["message_written"] == true
        || !status["delivered"].is_null()
    {
        return None;
    }
    // A runner that says whether the turn began knows it from its own delivery record,
    // earlier attempts included. `unknown` forbids a second send as `yes` does.
    match error["detail"]["causes"][0]["started"].as_str() {
        Some("no") => return admission_run_refusal(error),
        Some(_) => return None,
        None => {}
    }
    if spending_placement_run_error(error) {
        return admission_run_refusal(error);
    }
    if let Some(refusal) = prewrite_run_refusal(error) {
        return Some(refusal);
    }
    let refusal = admission_run_refusal(error).filter(|body| {
        proves_start || wait_refusal_code(&body.code) || unusable_model_code(&body.code)
    })?;
    // At routing admission there are no steps and no selected credential.
    // A provider's own quota error can have zero finished steps after a write.
    if status["usage"]["steps"].as_u64() != Some(0)
        || status["usage"]["unreported_steps"].as_u64() != Some(0)
        || status["retries_used"].as_u64().is_some_and(|n| n > 0)
        || !status["auth_selection"].is_null()
        || !status["auth"].is_null()
        || !error["credential_id"].is_null()
        || !error["status"].is_null()
    {
        return None;
    }
    Some(refusal)
}

pub fn refusal_return_cause(reply: &Result<Value, ErrorBody>, now: i64) -> ReturnCause {
    let Err(body) = reply else {
        return ReturnCause::Backoff;
    };
    refusal_error_return_cause(body, now)
}

fn refusal_error_return_cause(body: &ErrorBody, now: i64) -> ReturnCause {
    if SpendingWait::from_code(&body.code).is_some() {
        return ReturnCause::Backoff;
    }
    if let Some(delay) = restoring_retry_ms(body) {
        let delay = delay.clamp(
            REFUSAL_RETRY_MS,
            crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS,
        );
        return ReturnCause::RetryAt {
            retry_at_ms: now.saturating_add(delay),
        };
    }
    if !temporary_refusal(&body.code) {
        return ReturnCause::Backoff;
    }
    if let Some(wait) = crate::llm_runner_consumer::refused_send::account_wait(body, now, 0)
        .filter(|wait| wait.reason == crate::routing_wait::CONCURRENCY_FULL)
    {
        return ReturnCause::RetryAt {
            retry_at_ms: wait
                .retry_at
                .min(now.saturating_add(crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS)),
        };
    }
    // Only an outer account-wait code may override the short retry interval.
    let retry_at_ms = account_wait_code(&body.code)
        .then_some(body)
        .and_then(|body| body.detail.as_ref())
        .and_then(|detail| {
            detail["resets_at_ms"].as_i64().or_else(|| {
                crate::routing_wait::runner_retry_after_ms(detail)
                    .map(|delay| now.saturating_add(delay))
            })
        })
        .filter(|at| *at > now)
        .map(|at| at.min(now.saturating_add(crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS)))
        .unwrap_or_else(|| now.saturating_add(REFUSAL_RETRY_MS));
    ReturnCause::RetryAt { retry_at_ms }
}

/// When to ask again for a chat that Third-Party Harnesses is still bringing
/// back from a backup. A brought-back chat that can't go on here yet, because
/// its folder or its owner is missing, names no time: that stays a refusal, and
/// the person hears of it.
fn restoring_retry_ms(body: &ErrorBody) -> Option<i64> {
    if body.code != "session_restoring" {
        return None;
    }
    body.detail.as_ref()?["retry_after_ms"]
        .as_i64()
        .filter(|delay| *delay >= 0)
}

fn temporary_refusal(code: &str) -> bool {
    retryable_refusal_code(code)
        || daemon_route_refusal("", code)
        || matches!(
            code,
            "runner_head_broca_describe_unavailable"
                | "runner_head_not_sent"
                | PROJECT_FOLDER_CHANGING
        )
}

pub fn final_refusal(reply: &Result<Value, ErrorBody>) -> Option<&ErrorBody> {
    reply
        .as_ref()
        .err()
        .filter(|body| !final_unknown_send(body) && !refused_for_now(body))
}

/// The runner took nothing, and the same request may be accepted later.
fn refused_for_now(body: &ErrorBody) -> bool {
    is_prewrite(body) || temporary_refusal(&body.code) || restoring_retry_ms(body).is_some()
}

/// The runner says that the same request would be refused again.
fn permanent_refusal(body: &ErrorBody) -> bool {
    body.detail
        .as_ref()
        .is_some_and(|detail| detail["class"] == "permanent")
}

fn session_refusal(body: &ErrorBody) -> bool {
    use crate::llm_runner_consumer::{refusal_rule, session_retention::SESSION_RELEASED};
    body.code == SESSION_RELEASED || refusal_rule::owner_action_send_refusal(&body.code)
}

/// The provider named by an attempted send that was refused for lack of sign-in.
fn sign_in_provider(
    code: &str,
    attempt: &InboxAttempt,
) -> Option<prefrontal_core_store::user_notice::own::Thing> {
    sign_in_provider_id(code, attempt).map(provider_subject)
}

fn sign_in_provider_id<'a>(code: &str, attempt: &'a InboxAttempt) -> Option<&'a str> {
    if !prefrontal_core_store::inbox::sign_in_refusal(code) {
        return None;
    }
    let (id, _) = routing_model_pair(attempt.wire_request.as_ref()?.get("model")?)?;
    Some(id)
}

fn provider_subject(id: &str) -> prefrontal_core_store::user_notice::own::Thing {
    let name = crate::llm_runner_consumer::provider_display_name(id);
    let name = name.strip_prefix("Provider ").unwrap_or(&name);
    prefrontal_core_store::user_notice::own::Thing::new(id, name)
}

/// The `session.send` request for one delivery to a runner-hosted head.
///
/// In Pi the person picks the model, and the runner records each switch as the
/// session's model, so a Pi head's send names none and runs on the current one:
/// naming the attach-time model would be refused after a switch. Other heads'
/// sends name the model their accepted plan names (see [`send_model`]).
pub fn send_request(send_id: &str, prompt: &str, harness: &str, model: &Value) -> Value {
    if wire_sends_no_model(harness) {
        return json!({"send_id": send_id, "prompt": prompt});
    }
    json!({"send_id": send_id, "prompt": prompt, "model": model})
}

/// Whether selection is left to the session rather than named by the inbox send.
/// A missing or malformed model on any other head does not opt it out of selection.
pub use prefrontal_core_store::inbox::account_gate::wire_sends_no_model;

/// The model a delivery names: the accepted plan's model, or the model the host
/// started on when the plan omits the model member. An explicit null or an
/// invalid model is not a request to fall back. A head's model is changed by a plan
/// refresh, which leaves the binding's start-time model as it was. A runner
/// switches the session to whatever a send names, so naming the start-time model
/// would quietly undo the person's switch on every delivery.
pub use prefrontal_core_store::inbox::account_gate::send_model;

/// The nonblank Routing names in a selected send model, without rewriting either.
pub use prefrontal_core_store::inbox::account_gate::routing_model_pair;

// Keep inbox additions to a tool result small; the runner contract does not cap them.
pub(super) const TOOL_RESULT_PROMPT_MAX_BYTES: usize = 8 * 1024;

/// A continuation resumes work in a new run, not by interrupting an active step.
pub(super) fn mark_account_continuation_delivery(request: &mut Value) {
    use prefrontal_core_store::inbox::runner_delivery::Group;
    if let Some(request) = request.as_object_mut() {
        request.remove("_core_inbox_keep");
        request.insert("_core_inbox_delivery".into(), json!(Group::Quiet.marker()));
    }
}

/// Project durable inbox timing only after the scoped runner's describe is
/// known. The internal marker must never reach a runner, even on fallback.
pub fn project_delivery(request: &mut Value, describe: &Value) -> bool {
    use cortexkit_role_llm_runner::delivery_order::{DeliveryOrder, Mode};

    let Some(group) = request
        .as_object_mut()
        .and_then(|object| object.remove("_core_inbox_delivery"))
    else {
        return false;
    };
    let kept = request["_core_inbox_keep"] == true && supports_notice_keep(describe);
    let fits_tool_result = request["prompt"]
        .as_str()
        .is_some_and(|prompt| prompt.len() <= TOOL_RESULT_PROMPT_MAX_BYTES);
    let preferences: &[Mode] = match group.as_str() {
        _ if kept => &[Mode::Steer],
        Some("h") => &[Mode::Steer, Mode::ToolResult],
        Some("r") => &[Mode::ToolResult, Mode::Steer],
        _ => return true,
    };
    let yields = group.as_str() == Some("h")
        && crate::runner_head::declares_group(
            describe,
            cortexkit_role_llm_runner::capabilities::CALL_YIELD,
        )
        && crate::runner_head::declares_group(
            describe,
            cortexkit_role_llm_runner::capabilities::NOTICE_YIELD,
        );
    if !crate::runner_head::declares_group(describe, "delivery_order") {
        if kept && crate::runner_head::declares_group(describe, "steer") {
            request["delivery"] = json!("steer");
        }
        return true;
    }
    let Ok(declared) = serde_json::from_value::<cortexkit_role_llm_runner::describe::RoleDescribe>(
        describe.clone(),
    ) else {
        return true;
    };
    let mut order = preferences
        .iter()
        .copied()
        .find(|mode| {
            (*mode != Mode::ToolResult || fits_tool_result) && mode.is_declared_by(&declared)
        })
        .into_iter()
        .collect::<Vec<_>>();
    if Mode::IdleStart.is_declared_by(&declared) {
        order.push(Mode::IdleStart);
    }
    // Keep plain queue only when the runner declares no mode this send can use.
    if order.is_empty() {
        return true;
    }
    if yields && order.first() == Some(&Mode::Steer) {
        request["yield"] = json!(true);
    }
    request
        .as_object_mut()
        .expect("inbox send is an object")
        .extend(DeliveryOrder::new(order).to_send_members());
    true
}

fn supports_notice_keep(describe: &Value) -> bool {
    [
        cortexkit_role_llm_runner::capabilities::NOTICE_KEEP,
        cortexkit_role_llm_runner::capabilities::MESSAGE_MARKS,
    ]
    .iter()
    .all(|group| crate::runner_head::declares_group(describe, group))
}

pub const RECORDED_MARKS: &str = "_core_inbox_message_marks";

fn supports_notice_with_speaks_for(describe: &Value) -> bool {
    [
        cortexkit_role_llm_runner::capabilities::NOTICE_WITH_SPEAKS_FOR,
        cortexkit_role_llm_runner::capabilities::MESSAGE_MARKS,
    ]
    .iter()
    .all(|group| crate::runner_head::declares_group(describe, group))
}

pub fn display_name(name: &str) -> Option<&str> {
    ((1..=64).contains(&name.len()) && name.bytes().all(|byte| (b' '..=b'~').contains(&byte)))
        .then_some(name)
}

/// Freeze inbox attribution before transmission. Registry names and describe
/// groups can change while an admitted send is waiting for its receipt.
pub fn project_send(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    request: Value,
    describe: &Value,
) -> Result<Value, ErrorBody> {
    let send_id = request["send_id"].as_str().unwrap_or_default();
    let wire = !is_person_input(&request);
    let attempt = store
        .inbox_head_send_by_id(send_id, wire)
        .map_err(media_error)?;
    let attempt = match attempt {
        Some(attempt) => Some(attempt),
        None if request.get("_core_inbox_delivery").is_some() => {
            match send_id.strip_suffix("-text") {
                Some(original) => store
                    .inbox_head_send_by_id(original, wire)
                    .map_err(media_error)?,
                None => None,
            }
        }
        None => None,
    };
    project_send_with_attempt(store, agent_id, request, describe, attempt.as_ref())
}

pub fn is_person_input(request: &Value) -> bool {
    request[crate::message_marks::USER_TURN] == true || request["_core_inbox_keep"] == true
}

pub fn project_send_with_attempt(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    mut request: Value,
    describe: &Value,
    attempt: Option<&prefrontal_core_store::inbox::HeadSendAttempt>,
) -> Result<Value, ErrorBody> {
    request.as_object_mut().unwrap().remove(RECORDED_MARKS);
    if store.runner_head_is_probe(agent_id).map_err(media_error)? {
        if let Some(attempt) = attempt {
            let epoch = store
                .get_agent_row(agent_id)
                .map_err(media_error)?
                .and_then(|agent| agent.residence)
                .map(|residence| residence.epoch);
            if epoch != Some(attempt.residence_epoch)
                || attempt.phase == prefrontal_core_store::inbox::AttemptPhase::Abandoned
            {
                return Err(ErrorBody::new(
                    "scenario_old_session",
                    "This delivery was prepared for an earlier probe session, so it was not sent.",
                ));
            }
        }
    }
    let person_words = is_person_input(&request);
    let mut send = crate::runner_head::core_send_request(request, describe);
    if person_words {
        return Ok(send);
    }
    let Some(attempt) = attempt.filter(|attempt| {
        attempt.adapter == RUNNER_HEAD_ADAPTER
            && matches!(&attempt.target, InboxTarget::Head(agent) if agent == agent_id)
    }) else {
        return Ok(send);
    };
    let recorded = attempt
        .wire_request
        .as_ref()
        .ok_or_else(|| media_error("missing inbox request"))?;
    let marks = match recorded.get(RECORDED_MARKS) {
        // Older journals predate paired marks. Preserve their legacy
        // projection even when the runner has since opted into the new group.
        None => return Ok(send),
        Some(marks) if !marks.is_null() => marks.clone(),
        Some(_) => {
            if supports_notice_with_speaks_for(describe) {
                send["notice"] = json!(true);
                if let Some(author) = send["speaks_for"]["agent_id"].as_str() {
                    if let Some(agent) = store.get_agent_row(author).map_err(media_error)? {
                        if let Some(name) = display_name(&agent.name) {
                            send["speaks_for"]["name"] = json!(name);
                        }
                    }
                }
            }
            let mut marks = json!({});
            for field in ["notice", "speaks_for"] {
                if let Some(value) = send.get(field) {
                    marks[field] = value.clone();
                }
            }
            store
                .inbox_freeze_runner_marks(&attempt.attempt_id, &attempt.send_id, &marks)
                .map_err(media_error)?
                .ok_or_else(|| media_error("attempt is no longer sending"))?
        }
    };
    crate::message_marks::strip(&mut send);
    send.as_object_mut()
        .unwrap()
        .extend(marks.as_object().unwrap().clone());
    Ok(send)
}

/// Apply retention after ordinary message marks: a relayed user turn becomes
/// a notice marked to keep only when the runner opts in.
pub fn project_notice_keep(request: &mut Value, describe: &Value) {
    let keep = request
        .as_object_mut()
        .and_then(|object| object.remove("_core_inbox_keep"))
        == Some(Value::Bool(true));
    if keep
        && crate::runner_head::declares_group(
            describe,
            cortexkit_role_llm_runner::capabilities::NOTICE_KEEP,
        )
    {
        request[crate::message_marks::ALTERNATE] = json!({"notice":true});
    }
    if keep && supports_notice_keep(describe) {
        request.as_object_mut().unwrap().remove("speaks_for");
        request["notice"] = json!(true);
        request["keep"] = json!(true);
    }
}

fn media_error(error: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new(
        "runner_head_outcome_unknown",
        format!("The photo upload to the runner didn't finish: {error}"),
    )
}

#[derive(Clone, Copy)]
enum QueuedFollow {
    Admission,
    ReceiptOnly,
    Scheduler(std::time::Instant),
    /// The head is about to leave the session, which can't start the send any more.
    Leaving,
}

/// Why a send can't be settled yet, in the form of a runner's refusal.
fn send_still_open(message: impl Into<String>) -> ErrorBody {
    ErrorBody::new("runner_head_send_open", message.into())
}

async fn bounded_receipt_rpc<T>(
    call: impl std::future::Future<Output = Result<T, ErrorBody>>,
) -> Result<T, ErrorBody> {
    tokio::time::timeout(crate::llm_runner_consumer::CALL_TIMEOUT, call)
        .await
        .unwrap_or_else(|_| {
            Err(ErrorBody::new(
                "runner_head_receipt_timeout",
                "The runner didn't answer the delivery check in time; prefrontal checks again on the next pass.",
            ))
        })
}

impl RunnerHeadAdapter {
    /// Settle the inbox's half of a proven turn start before the run observer
    /// decides whether the successor continues the episode. The same receipt
    /// path handles either order of the inbox and run observations.
    pub fn reconcile_catalog_turn_receipt(
        &self,
        attempt_id: &str,
        send_id: &str,
        receipt: &Value,
        now: i64,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        if self
            .store
            .inbox_head_catalog_bound_hold(attempt_id, send_id)?
            .is_some()
        {
            if let Some(attempt) = self.store.inbox_attempt(attempt_id)? {
                self.catalog_reply(&attempt, send_id, receipt, now, false)?;
            }
        }
        Ok(())
    }

    /// Queued sends need receipt probes even if the runner emits no event.
    /// Also arm the next head refresh while a pause holds ordinary inbox work.
    pub fn next_action_at(
        &self,
        now: i64,
    ) -> Result<Option<i64>, prefrontal_core_store::CoreStoreError> {
        self.next_action_after_recovery(now, None)
    }

    pub fn next_action_after_recovery(
        &self,
        now: i64,
        recovered: Option<RunnerHeadOrphans>,
    ) -> Result<Option<i64>, prefrontal_core_store::CoreStoreError> {
        let orphaned = match &self.recovered_sends {
            Some(sends) if !sends.is_empty() => match recovered {
                Some(rows)
                    if rows.revision.is_some()
                        && self.store.inbox_scheduler_revision().ok() == rows.revision =>
                {
                    !rows.attempts.is_empty()
                }
                _ => self
                    .store
                    .inbox_runner_head_has_unreturned_attempts(sends)?,
            },
            _ => false,
        } || !self.unstamped().is_empty()
            || !self.queue_state.unsent_deferrals.lock().unwrap().is_empty();
        let queued = self.store.inbox_runner_head_queued_ids()?;
        let retry = (orphaned || !self.store.inbox_expired_runner_receipts(now)?.is_empty())
            .then_some(now.saturating_add(QUEUED_PROBE_INTERVAL_MS));
        Ok(self
            .queue_state
            .next_probe(&queued, now)
            .into_iter()
            .chain(retry)
            .chain(
                self.queue_state
                    .direct_outcomes
                    .lock()
                    .unwrap()
                    .values()
                    .map(|outcome| outcome.retry_at)
                    .min(),
            )
            .chain(
                self.queue_state
                    .pause_refreshes
                    .lock()
                    .unwrap()
                    .values()
                    .min()
                    .copied(),
            )
            .min())
    }

    /// Follow queued sends even while their head is busy. A retracted send
    /// never starts, so returning its items does not cancel a run.
    pub async fn reconcile_queued(
        &self,
        now: i64,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        self.prepare_queued_reconciliation(now, false).1.await
    }

    /// Prepare receipt follow-up before ordinary selection starts. If there are
    /// due probes, return the heads to leave out of early selection. Include
    /// every returned send: an event can advance another probe while this pass
    /// is waiting. Keep final probes for expired receipts ahead of the scheduler's
    /// sweep of unconfirmed notices.
    pub fn queued_reconciliation_for_scheduler(
        &self,
        now: i64,
    ) -> (
        Option<std::collections::HashSet<String>>,
        impl std::future::Future<Output = Result<(), prefrontal_core_store::CoreStoreError>> + '_,
    ) {
        self.prepare_queued_reconciliation(now, true)
    }

    fn prepare_queued_reconciliation(
        &self,
        now: i64,
        overlap: bool,
    ) -> (
        Option<std::collections::HashSet<String>>,
        impl std::future::Future<Output = Result<(), prefrontal_core_store::CoreStoreError>> + '_,
    ) {
        let pause_refresh = self.request_stale_pause_refreshes(now);
        let follow = QueuedFollow::Scheduler(std::time::Instant::now());
        self.retry_send_cleanup(now);
        let sends = self.store.inbox_runner_head_queued_sends();
        let heads = sends
            .as_ref()
            .ok()
            .filter(|sends| {
                overlap
                    && !sends.is_empty()
                    && {
                        let deadlines = self.queue_state.deadlines.lock().unwrap();
                        sends.iter().any(|send| {
                            deadlines
                                .get(&send.attempt_id)
                                .is_none_or(|(_, at)| *at <= now)
                        })
                    }
                    && self
                        .store
                        .inbox_expired_runner_receipts(now)
                        .is_ok_and(|rows| rows.is_empty())
            })
            .map(|sends| sends.iter().map(|send| send.agent_id.clone()).collect());
        (heads, async move {
            self.reconcile_returned_sends(now, sends?, |_| true, follow)
                .await?;
            self.reconcile_expired(now).await?;
            for owner in self.store.inbox_overdue_runner_queue_owners(now)? {
                if let Some(status) = self.queue_state.take_overdue_warning(&owner.attempt_id) {
                    tracing::warn!(
                        agent_id = %owner.agent_id,
                        attempt_id = %owner.attempt_id,
                        send_id = %owner.send_id,
                        age_ms = now.saturating_sub(owner.returned_at_ms),
                        last_send_status = %status,
                        "runner inbox send is still unsettled; new ordinary wakes can proceed without resending its items"
                    );
                }
            }
            pause_refresh
        })
    }

    fn request_stale_pause_refreshes(
        &self,
        now: i64,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        let holds = self.store.inbox_runner_head_pause_holds()?;
        let mut requested = Vec::new();
        {
            let mut deadlines = self.queue_state.pause_refreshes.lock().unwrap();
            let mut current = std::collections::HashMap::with_capacity(holds.len());
            for (head, run, send, since, first_waiting) in holds {
                let key = (head.agent_id.clone(), (run, send, since));
                let first = first_waiting
                    .max(since)
                    .saturating_add(PAUSE_REFRESH_INTERVAL_MS);
                // Updates can replace a pending item without letting its head
                // take a turn. Keep the deadline while the lane remains held.
                let mut next = deadlines.remove(&key).unwrap_or(first);
                if now >= next {
                    requested.push(head);
                    // A failed read leaves the pause in place. Don't spin on the
                    // same hold, even when there is no live stream to ask yet.
                    next = now.saturating_add(PAUSE_REFRESH_INTERVAL_MS);
                }
                current.insert(key, next);
            }
            *deadlines = current;
        }
        for binding in requested {
            self.sender.request_head_refresh(&binding);
        }
        Ok(())
    }

    /// Recheck queued notices after a mutation. Unlike the scheduler's pass, this never
    /// takes back a queued send because the head has since read some of its peer
    /// messages in `peer_inbox`; only the scheduler does that, at most once a minute.
    pub async fn reconcile_queued_where(
        &self,
        now: i64,
        keep: impl Fn(&str) -> bool,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        self.reconcile_queued_matching(now, keep, QueuedFollow::ReceiptOnly)
            .await
    }

    async fn reconcile_queued_matching(
        &self,
        now: i64,
        keep: impl Fn(&str) -> bool,
        follow: QueuedFollow,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        self.retry_send_cleanup(now);
        self.reconcile_returned_sends(
            now,
            self.store.inbox_runner_head_queued_sends()?,
            keep,
            follow,
        )
        .await
    }

    fn retry_send_cleanup(&self, now: i64) {
        self.retry_direct_outcomes(now);
        let unsent = self.queue_state.unsent_deferrals.lock().unwrap().clone();
        for id in unsent {
            if self.store.inbox_head_catalog_defer_unsent(&id, now).is_ok() {
                self.queue_state
                    .unsent_deferrals
                    .lock()
                    .unwrap()
                    .remove(&id);
            }
        }
        // A returned send whose stamp could not be written is invisible to the
        // queue query below; retry the stamp so it joins the follow-up.
        let unstamped = self.unstamped().iter().cloned().collect::<Vec<_>>();
        for id in unstamped {
            if self.store.inbox_mark_send_returned(&id, now).is_ok() {
                self.unstamped().remove(&id);
            }
        }
    }

    fn retry_direct_outcomes(&self, now: i64) {
        self.queue_state
            .direct_outcomes
            .lock()
            .unwrap()
            .retain(|id, pending| {
                if pending.retry_at > now {
                    return true;
                }
                let retry = self
                    .queue_state
                    .session_users(&pending.head)
                    .try_read_owned()
                    .map_or(true, |_following| {
                        if self.record_direct_outcome(id, pending).is_ok() {
                            return false;
                        }
                        // A write that keeps failing must not block this head until a restart.
                        let given_up =
                            now.saturating_sub(pending.returned_at) >= DIRECT_OUTCOME_LIMIT_MS;
                        if given_up {
                            self.unstamped().insert(id.to_owned());
                        }
                        !given_up
                    });
                if retry {
                    pending.delay = (pending.delay * 2).min(QUEUED_PROBE_INTERVAL_MS);
                    pending.retry_at = now.saturating_add(pending.delay);
                }
                retry
            });
    }

    async fn reconcile_returned_sends(
        &self,
        now: i64,
        sends: Vec<prefrontal_core_store::inbox::RunnerHeadQueuedSend>,
        keep: impl Fn(&str) -> bool,
        follow: QueuedFollow,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        for send in sends {
            let (id, head) = (send.attempt_id, send.agent_id);
            if !keep(&head) {
                continue;
            }
            let users = self.queue_state.session_users(&head);
            let _following = if matches!(follow, QueuedFollow::Scheduler(_)) {
                if !self.queue_state.reserve_probe(&id, &head, now, send.paused) {
                    continue;
                }
                // A pass over every head doesn't wait for one that is being
                // switched; the reserved probe comes back to it.
                let Ok(following) = users.try_read_owned() else {
                    continue;
                };
                following
            } else {
                users.read_owned().await
            };
            self.follow_queued_as(&id, now, follow).await?;
        }
        Ok(())
    }

    fn queued_send_id(attempt: &InboxAttempt) -> String {
        if attempt
            .wire_request
            .as_ref()
            .is_some_and(|request| request["_core_media"]["fallback_reason"].is_string())
        {
            format!("{}-text", attempt.send_id)
        } else {
            attempt.send_id.clone()
        }
    }

    async fn reconcile_expired(
        &self,
        now: i64,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        use cortexkit_role_llm_runner::errors::UNKNOWN_SEND;
        for attempt in self.store.inbox_expired_runner_receipts(now)? {
            let Some(head) = Self::head(&attempt) else {
                continue;
            };
            if self.store.follow_newest_holds_delivery(head)? {
                continue;
            }
            let id = &attempt.attempt_id;
            let send_id = Self::queued_send_id(&attempt);
            if self.store.inbox_send_is_final_unknown(id)? {
                self.store
                    .inbox_apply_expired_runner_receipt(id, &ReceiptOutcome::Unknown, now)?;
                continue;
            }
            let status = bounded_receipt_rpc(self.sender.queued_status(head, &send_id)).await;
            if status.as_ref().is_err_and(final_unknown_send) {
                self.settle_final_unknown_send(&attempt, &send_id, now)?;
                self.store
                    .inbox_apply_expired_runner_receipt(id, &ReceiptOutcome::Unknown, now)?;
                continue;
            }
            if let Some(wait) = status
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .and_then(sleep_send_wait)
            {
                self.queue_state.observe_send_wait(id, Some(wait), now);
                self.store.inbox_report_progress(id, now)?;
                continue;
            }
            let unreadable = match &status {
                Ok(None) => true,
                Err(error) => error.code != UNKNOWN_SEND && !send_retracted(&error.code),
                Ok(Some(_)) => false,
            };
            if unreadable
                && self
                    .queue_state
                    .send_wait(id)
                    .is_some_and(|wait| wait.is_sleep())
            {
                continue;
            }
            if self.catalog.is_some() {
                match &status {
                    Err(error) if upgrade_transient(error) => continue,
                    Err(error) if !send_retracted(&error.code) => {
                        self.catalog_unusable_status(&attempt, &send_id, now, true)?;
                        continue;
                    }
                    Ok(Some(value))
                        if self.catalog_reply(&attempt, &send_id, value, now, true)? =>
                    {
                        continue
                    }
                    Ok(None) => {
                        self.catalog_unusable_status(&attempt, &send_id, now, true)?;
                        continue;
                    }
                    _ => {}
                }
            } else if self
                .store
                .inbox_head_catalog_bound_hold(id, &Self::queued_send_id(&attempt))?
                .is_some()
            {
                continue;
            }
            let outcome = match status {
                Err(error) if upgrade_transient(&error) => continue,
                Err(error) if error.code == UNKNOWN_SEND || send_retracted(&error.code) => {
                    if self.catalog.is_some()
                        && self.catalog_terminal_refusal(
                            &attempt,
                            &Self::queued_send_id(&attempt),
                            now,
                        )?
                    {
                        continue;
                    }
                    ReceiptOutcome::Unsent(ReturnCause::Backoff)
                }
                Err(error) if is_prewrite(&error) => {
                    self.record_prewrite_refusal(id, &error, now)?;
                    continue;
                }
                Ok(Some(status)) => {
                    if let Some(retry_at_ms) = spending_decline_deadline(Ok(&status), now) {
                        self.record_spending_decline(id, retry_at_ms, now)?;
                        continue;
                    }
                    if let Some(wait) =
                        crate::llm_runner_consumer::RunnerSendWait::from_pending(&status)
                    {
                        if now >= wait.expires_at_ms() {
                            self.expire_send_wait(
                                head,
                                id,
                                &Self::queued_send_id(&attempt),
                                &status,
                                &wait,
                                now,
                            )
                            .await?;
                        }
                        continue;
                    }
                    match delivery_receipt(&status) {
                        Some(outcome) => outcome,
                        None if awaiting_delivery_receipt(&status) => continue,
                        None if status["state"] == "not_delivered" => {
                            ReceiptOutcome::Unsent(ReturnCause::Backoff)
                        }
                        None if unreceipted_failed_run(&status) => {
                            let proves_start = self.on_model_runner(head)?;
                            let refusal =
                                if let Some(refusal) = failed_run_refusal(&status, proves_start) {
                                    Some(refusal)
                                } else if let Some(run_id) = status["run_id"].as_str() {
                                    bounded_receipt_rpc(self.sender.run_status(head, run_id))
                                        .await
                                        .ok()
                                        .flatten()
                                        .as_ref()
                                        .filter(|status| {
                                            !self.catalog.as_ref().is_some_and(|policy| {
                                                policy.observes_run_code(
                                                    status["error"]["provider_code"].as_str(),
                                                )
                                            })
                                        })
                                        .filter(|status| status["state"] == "error")
                                        .and_then(|status| failed_run_refusal(status, proves_start))
                                } else {
                                    None
                                };
                            if let Some(refusal) = refusal {
                                self.record_prewrite_refusal(id, &refusal, now)?;
                                continue;
                            }
                            ReceiptOutcome::Unknown
                        }
                        None => ReceiptOutcome::Unknown,
                    }
                }
                _ => ReceiptOutcome::Unknown,
            };
            self.store
                .inbox_apply_expired_runner_receipt(id, &outcome, now)?;
        }
        Ok(())
    }

    pub async fn follow_queued(
        &self,
        attempt: &InboxAttempt,
        now: i64,
        accepted: bool,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        let follow = if accepted {
            QueuedFollow::Admission
        } else {
            QueuedFollow::ReceiptOnly
        };
        let Some(head) = Self::head(attempt) else {
            return Ok(());
        };
        let _following = self.queue_state.session_users(head).read_owned().await;
        self.follow_queued_as(&attempt.attempt_id, now, follow)
            .await
    }

    /// Settle every open send of `head` in the session it is about to leave.
    /// Call this only while that session is frozen and does no other work, so
    /// that a send it still holds can't start a turn. Returns why a send is
    /// still open, or `None` when no send has to keep the head here. A send the
    /// runner can't report on or can't take back is left open and doesn't count.
    pub async fn settle_open_sends(
        &self,
        head: &str,
        epoch: i64,
        now: i64,
    ) -> Result<Option<ErrorBody>, prefrontal_core_store::CoreStoreError> {
        let _alone = self.queue_state.session_users(head).write_owned().await;
        for id in self.store.inbox_runner_head_open_sends(head, epoch)? {
            let open = self.settle_open_send(head, &id, now).await?;
            if open.is_some() {
                return Ok(open);
            }
        }
        Ok(None)
    }

    async fn settle_open_send(
        &self,
        head: &str,
        id: &str,
        now: i64,
    ) -> Result<Option<ErrorBody>, prefrontal_core_store::CoreStoreError> {
        use cortexkit_role_llm_runner::errors::UNKNOWN_SEND;
        let Some(attempt) = self.store.inbox_attempt(id)? else {
            return Ok(None);
        };
        if self.store.inbox_send_is_final_unknown(id)? {
            return Ok(None);
        }
        if attempt.send_returned_at_ms.is_none() {
            return Ok(Some(send_still_open("the send call hasn't returned yet")));
        }
        let send_id = Self::queued_send_id(&attempt);
        if self.catalog.is_none()
            && self
                .store
                .inbox_head_catalog_bound_hold(id, &send_id)?
                .is_some()
        {
            return Ok(Some(send_still_open(
                "the model catalog holds this message",
            )));
        }
        let status = bounded_receipt_rpc(self.sender.queued_status(head, &send_id)).await;
        match &status {
            Ok(None) => return Ok(None),
            // The question failed, which proves nothing about the send.
            Err(error)
                if error.code != UNKNOWN_SEND
                    && !send_retracted(&error.code)
                    && !final_unknown_send(error) =>
            {
                return Ok(Some(error.clone()));
            }
            Ok(Some(value)) if delivery_pending(value) => {
                let Some(submission) = value["submission_id"].as_str() else {
                    return Ok(Some(send_still_open(
                        "the runner holds the message but doesn't name its submission",
                    )));
                };
                match bounded_receipt_rpc(self.sender.retract(head, submission, &send_id)).await {
                    Ok(reply) if retract_confirmed(&reply) => {
                        self.record_send_retracted(&attempt, &send_id, now)?;
                    }
                    Ok(reply) => {
                        return Ok(Some(send_still_open(format!(
                            "the runner didn't take the message back: {reply}"
                        ))));
                    }
                    Err(error) if error.code == RETRACT_UNAVAILABLE => return Ok(None),
                    Err(error) => return Ok(Some(error)),
                }
            }
            _ => {
                self.apply_queued_status(&attempt, &send_id, status, now, QueuedFollow::Leaving)
                    .await?;
            }
        }
        let open = self.store.inbox_attempt(id)?.is_some_and(|attempt| {
            attempt.phase == prefrontal_core_store::inbox::AttemptPhase::Sending
        });
        Ok(open.then(|| send_still_open("the runner's answer doesn't settle the message")))
    }

    async fn follow_queued_as(
        &self,
        id: &str,
        now: i64,
        follow: QueuedFollow,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        let Some(latest) = self.store.inbox_attempt(id)? else {
            return Ok(());
        };
        let attempt = &latest;
        if attempt.phase != prefrontal_core_store::inbox::AttemptPhase::Sending {
            return Ok(());
        }
        // A queue probe must not look up a send id whose call is still in
        // flight. `Admission` comes only from `deliver`, after the call returned.
        let accepted = matches!(follow, QueuedFollow::Admission);
        if !accepted && attempt.send_returned_at_ms.is_none() {
            return Ok(());
        }
        let Some(head) = Self::head(attempt) else {
            return Ok(());
        };
        if self.store.follow_newest_holds_delivery(head)? {
            return Ok(());
        }
        let id = &attempt.attempt_id;
        let send_id = Self::queued_send_id(attempt);
        if self.catalog.is_none()
            && self
                .store
                .inbox_head_catalog_bound_hold(id, &send_id)?
                .is_some()
        {
            return Ok(());
        }
        let status = bounded_receipt_rpc(self.sender.queued_status(head, &send_id)).await;
        if self.store.follow_newest_holds_delivery(head)? {
            return Ok(());
        }
        if self.catalog.is_none()
            && accepted
            && matches!(&status, Ok(None))
            && self.queue_state.send_wait(id).is_none()
        {
            // Without status support, admission is the receipt. Write the settlement and
            // return stamp together so failed settlement leaves the attempt visible to boot recovery.
            self.record_or_retry_direct_outcome(
                id,
                head,
                DirectEvidence::Receipt(ReceiptOutcome::Landed, None),
                now,
            );
            return Ok(());
        }
        if accepted && attempt.send_returned_at_ms.is_none() {
            self.stamp_for_followup(id, now).await;
        }
        self.apply_queued_status(attempt, &send_id, status, now, follow)
            .await
    }

    /// The runner will never start this send, so its items go back to the inbox.
    fn record_send_retracted(
        &self,
        attempt: &InboxAttempt,
        send_id: &str,
        now: i64,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        if self.catalog.is_some() && self.catalog_terminal_refusal(attempt, send_id, now)? {
            return Ok(());
        }
        self.store
            .inbox_runner_head_retracted(&attempt.attempt_id, now)
    }

    async fn apply_queued_status(
        &self,
        attempt: &InboxAttempt,
        send_id: &str,
        status: Result<Option<Value>, ErrorBody>,
        now: i64,
        follow: QueuedFollow,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        let Some(head) = Self::head(attempt) else {
            return Ok(());
        };
        let id = &attempt.attempt_id;
        let status = match status {
            Ok(status) => status,
            Err(error) if final_unknown_send(&error) => {
                return self.settle_final_unknown_send(attempt, send_id, now);
            }
            Err(error) if upgrade_transient(&error) => {
                self.report_unanswered_send_wait(id, now)?;
                return Ok(());
            }
            Err(error) if send_retracted(&error.code) => {
                return self.record_send_retracted(attempt, send_id, now);
            }
            Err(error) if error.code == cortexkit_role_llm_runner::errors::UNKNOWN_SEND => {
                // A session that is being left can't receive the send later,
                // so there is nothing to repeat under the same ID.
                if matches!(follow, QueuedFollow::Leaving) {
                    if self.catalog.is_some()
                        && self.catalog_terminal_refusal(attempt, send_id, now)?
                    {
                        return Ok(());
                    }
                } else if self.catalog.is_some() {
                    self.catalog_no_record(
                        attempt,
                        now,
                        matches!(follow, QueuedFollow::Scheduler(_)),
                    )
                    .await?;
                    return Ok(());
                }
                self.store.inbox_receipt(
                    &attempt.attempt_id,
                    &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                    now,
                )?;
                return Ok(());
            }
            Err(error) if is_prewrite(&error) => {
                if self.catalog.is_some() {
                    return Ok(());
                }
                self.record_prewrite_refusal(&attempt.attempt_id, &error, now)?;
                return Ok(());
            }
            Err(error) => {
                self.report_unanswered_send_wait(id, now)?;
                tracing::warn!(attempt_id = %attempt.attempt_id, ?error, "runner head queued status unavailable");
                return Ok(());
            }
        };
        let Some(status) = status else {
            self.report_unanswered_send_wait(id, now)?;
            return Ok(());
        };
        if let Some(wait) = sleep_send_wait(&status) {
            self.queue_state.observe_send_wait(id, Some(wait), now);
            // Sleep suspends delivery, not the validity of the queued notice.
            if let Some(submission) = status["submission_id"].as_str() {
                if self.store.inbox_runner_head_queue_state(id)? == Some(false) {
                    self.retract_queued(head, submission, send_id, id, now, false)
                        .await?;
                }
            }
            self.store.inbox_report_progress(id, now)?;
            return Ok(());
        }
        if self.catalog_reply(attempt, send_id, &status, now, false)? {
            return Ok(());
        }
        self.queue_state.observe_probe_status(id, &status);
        let wait = crate::llm_runner_consumer::RunnerSendWait::from_pending(&status);
        self.queue_state.observe_send_wait(id, wait.clone(), now);
        if delivery_pending(&status) {
            if let Some(submission) = status["submission_id"].as_str() {
                let stale = self.store.inbox_runner_head_queue_state(id)? == Some(false);
                let mut peer_read = false;
                if let QueuedFollow::Scheduler(started) = follow {
                    if !stale && wait.is_none() && status["state"] == "pending" {
                        // A slow status probe or an earlier head's send must
                        // not use up this attempt's retry interval.
                        let elapsed_ms =
                            i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
                        peer_read = self
                            .store
                            .inbox_reserve_peer_read_retract(id, now.saturating_add(elapsed_ms))?;
                    }
                }
                if stale || peer_read {
                    self.retract_queued(head, submission, send_id, id, now, peer_read)
                        .await?;
                } else if let Some(wait) = wait.as_ref().filter(|wait| now >= wait.expires_at_ms())
                {
                    self.expire_send_wait(head, id, send_id, &status, wait, now)
                        .await?;
                }
            }
            self.store.inbox_report_progress(id, now)?;
        } else if awaiting_delivery_receipt(&status) {
            // A run allocation keeps the receipt check alive but does not permit retraction.
            self.store.inbox_report_progress(id, now)?;
        } else if let Some(outcome) = delivery_receipt(&status) {
            self.store.inbox_receipt_with_rpc(
                id,
                &outcome,
                now,
                "queued_status_receipt",
                "session.send_status:unrecognized_delivery",
            )?;
        } else if unreceipted_failed_run(&status) {
            self.follow_failed_run(head, id, &status, now, "session.send_status")
                .await?;
        } else if status["state"] == "not_delivered" {
            if let Some(retry_at_ms) = spending_decline_deadline(Ok(&status), now) {
                self.record_spending_decline(id, retry_at_ms, now)?;
                return Ok(());
            }
            if status["reason"] == cortexkit_role_llm_runner::send::REASON_HOST_REFUSED {
                self.record_host_refusal(attempt, &status, now).await?;
                return Ok(());
            }
            if let Some(refusal) = self.unstarted_run_refusal(head, &status).await {
                return self.record_unstarted_refusal(id, refusal, now);
            }
            // Same backoff as a direct `not_delivered` reply: a cause that keeps
            // recurring must not turn into an immediate resend loop.
            self.record_retry_refusal(id, &Ok(status), None, now)?;
        }
        Ok(())
    }

    fn report_unanswered_send_wait(
        &self,
        id: &str,
        now: i64,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        if let Some(wait) = self
            .queue_state
            .send_wait(id)
            .filter(|wait| !wait.is_spending_wait() && now >= wait.expires_at_ms())
        {
            self.store.inbox_record_attempt_refusal(
                id,
                &format!("runner_unavailable: {}", wait.not_started()),
                now,
            )?;
        }
        Ok(())
    }

    async fn expire_send_wait(
        &self,
        head: &str,
        id: &str,
        send_id: &str,
        status: &Value,
        wait: &crate::llm_runner_consumer::RunnerSendWait,
        now: i64,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        if wait.is_spending_wait() {
            // Until the runner answers, the deadline does not prove non-delivery.
            return Ok(());
        }
        let reason = format!("runner_unavailable: {}", wait.not_started());
        self.store.inbox_record_attempt_refusal(id, &reason, now)?;
        // The last status proves the send was pending, not that it cannot start
        // now. Return its items for retry only once the runner stops that send.
        if let Some(submission) = status["submission_id"].as_str() {
            if bounded_receipt_rpc(self.sender.retract(head, submission, send_id))
                .await
                .is_ok_and(|reply| retract_confirmed(&reply))
            {
                self.store
                    .inbox_receipt(id, &ReceiptOutcome::Unsent(ReturnCause::Backoff), now)?;
            }
        }
        Ok(())
    }

    fn on_model_runner(&self, head: &str) -> Result<bool, prefrontal_core_store::CoreStoreError> {
        Ok(self
            .store
            .runner_head_binding(head)?
            .is_some_and(|binding| binding.runner_module == crate::llm_runner_consumer::MODULE_ID))
    }

    async fn follow_failed_run(
        &self,
        head: &str,
        id: &str,
        send: &Value,
        now: i64,
        source: &str,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        if self
            .catalog
            .as_ref()
            .is_some_and(|policy| policy.observes_run_code(send["error"]["provider_code"].as_str()))
        {
            self.stamp_for_followup(id, now).await;
            return Ok(());
        }
        let direct_reply = source == "session.send";
        let proves_start = !direct_reply && self.on_model_runner(head)?;
        if let Some(refusal) = failed_run_refusal(send, proves_start) {
            return self.record_prewrite_refusal(id, &refusal, now);
        }
        let mut rpc_outcome = format!("{source}:failed_without_receipt;run.status:not_requested");
        if let Some(run_id) = send["run_id"].as_str() {
            if direct_reply {
                self.stamp_for_followup(id, now).await;
            }
            match bounded_receipt_rpc(self.sender.run_status(head, run_id)).await {
                Ok(Some(status)) => {
                    if self.catalog.as_ref().is_some_and(|policy| {
                        policy.observes_run_code(status["error"]["provider_code"].as_str())
                    }) {
                        return Ok(());
                    }
                    if let Some(refusal) = (status["state"] == "error")
                        .then(|| failed_run_refusal(&status, proves_start))
                        .flatten()
                    {
                        return self.record_prewrite_refusal(id, &refusal, now);
                    }
                    rpc_outcome =
                        format!("{source}:failed_without_receipt;run.status:no_prewrite_proof");
                }
                Ok(None) => {
                    rpc_outcome = format!("{source}:failed_without_receipt;run.status:unavailable")
                }
                Err(error) if upgrade_transient(&error) => return Ok(()),
                Err(error) => {
                    tracing::warn!(
                        attempt_id = id,
                        run_id,
                        ?error,
                        "could not read the run status of a send that failed without a delivery receipt; the delivery stays unconfirmed"
                    );
                    return Ok(());
                }
            }
        }
        if direct_reply {
            self.record_or_retry_direct_outcome(
                id,
                head,
                DirectEvidence::Receipt(ReceiptOutcome::Unknown, Some(("failed_run", rpc_outcome))),
                now,
            );
        } else {
            self.store.inbox_receipt_with_rpc(
                id,
                &ReceiptOutcome::Unknown,
                now,
                "failed_run",
                &rpc_outcome,
            )?;
        }
        Ok(())
    }

    /// Why a send that ended `not_delivered` never ran. The send's own `reason` is coarse, so
    /// the code comes from the run that the runner ended for it. `None` when that run names no
    /// cause that the same send could meet again: then a plain backoff is right.
    async fn unstarted_run_refusal(&self, head: &str, send: &Value) -> Option<ErrorBody> {
        // The send's own final receipt settles this code, even when it allocated no run.
        if send["reason"]
            .as_str()
            .and_then(SpendingWait::from_code)
            .is_some()
        {
            return None;
        }
        let run_id = send["run_id"].as_str()?;
        let run = bounded_receipt_rpc(self.sender.run_status(head, run_id))
            .await
            .ok()??;
        admission_run_refusal(&run["error"]).filter(|body| {
            spending_placement_send_refusal(&body.code, body.detail.as_ref())
                || account_wait_code(&body.code)
                || unusable_model_code(&body.code)
                || permanent_refusal(body)
        })
    }

    /// The runner refused the message while it waited in the runner's queue. It never ran, so
    /// it waits here as if the runner had refused it at once.
    fn record_unstarted_refusal(
        &self,
        id: &str,
        refusal: ErrorBody,
        now: i64,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        if let Some(retry_at_ms) = spending_decline_deadline(Err(&refusal), now) {
            return self
                .record_spending_decline(id, retry_at_ms, now)
                .map(|_| ());
        }
        if spending_placement_send_refusal(&refusal.code, refusal.detail.as_ref()) {
            self.store.inbox_runner_head_spending_refusal(id, now)?;
            return Ok(());
        }
        let reply = Err(refusal);
        let Some(body) = final_refusal(&reply) else {
            return self.record_retry_refusal(id, &reply, None, now).map(|_| ());
        };
        let attempt = self.store.inbox_attempt(id)?;
        let provider = attempt
            .as_ref()
            .and_then(|attempt| sign_in_provider(&body.code, attempt));
        self.store.inbox_runner_head_final_refusal(
            id,
            &body.code,
            &body.message,
            !crate::llm_runner_consumer::refusal_rule::item_local_send_refusal(&body.code),
            now,
            Some(&body.message),
            provider,
        )?;
        Ok(())
    }

    fn record_prewrite_refusal(
        &self,
        id: &str,
        refusal: &ErrorBody,
        now: i64,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        if let Some(retry_at_ms) = spending_decline_deadline(Err(refusal), now) {
            return self
                .record_spending_decline(id, retry_at_ms, now)
                .map(|_| ());
        }
        if spending_placement_send_refusal(&refusal.code, refusal.detail.as_ref())
            || unusable_model_code(&refusal.code)
            || permanent_refusal(refusal)
        {
            return self.record_unstarted_refusal(id, refusal.clone(), now);
        }
        let reason = format!(
            "the runner refused the send before writing it, so it will be sent again: {}: {}",
            refusal.code, refusal.message
        );
        self.record_retry_refusal(id, &Err(refusal.clone()), Some(&reason), now)?;
        Ok(())
    }

    fn record_retry_refusal(
        &self,
        id: &str,
        reply: &Result<Value, ErrorBody>,
        reason: Option<&str>,
        now: i64,
    ) -> Result<prefrontal_core_store::inbox::ReceiptReport, prefrontal_core_store::CoreStoreError>
    {
        if reply
            .as_ref()
            .is_err_and(|body| body.code == PROJECT_FOLDER_CHANGING)
        {
            // A folder hold is not a request for approval. Keep the delivery
            // queued without starting the refusal notice or the slow backoff.
            return self.store.inbox_returned_send_receipt(
                id,
                &ReceiptOutcome::Unsent(ReturnCause::RetryAt {
                    retry_at_ms: now.saturating_add(1_000),
                }),
                now,
                None,
            );
        }
        if reply.as_ref().is_err_and(upgrade_transient) {
            return self.store.inbox_returned_send_receipt(
                id,
                &ReceiptOutcome::Unsent(ReturnCause::RetryAt {
                    retry_at_ms: now.saturating_add(REFUSAL_RETRY_MS),
                }),
                now,
                None,
            );
        }
        if let Some(body) = reply.as_ref().err().filter(|body| session_refusal(body)) {
            let delete_after_ms =
                crate::llm_runner_consumer::refusal_rule::session_release_deadline(
                    &body.code,
                    body.detail.as_ref(),
                );
            return self.store.inbox_runner_head_session_refusal(
                id,
                (&body.code, &body.message),
                delete_after_ms,
                now,
            );
        }
        if let Some(body) = reply
            .as_ref()
            .err()
            .filter(|body| account_wait_code(&body.code))
            .filter(|body| !routing_gave_no_answer(&body.code, body.detail.as_ref()))
        {
            let ReturnCause::RetryAt { retry_at_ms } = refusal_error_return_cause(body, now) else {
                unreachable!("an account refusal is retryable")
            };
            let nested = body
                .detail
                .as_ref()
                .and_then(|detail| {
                    detail["routing_code"]
                        .as_str()
                        .or_else(|| detail["provider_code"].as_str())
                })
                .filter(|code| *code != body.code);
            return self.store.inbox_runner_head_account_refusal(
                id,
                (&body.code, nested),
                retry_at_ms,
                now,
            );
        }
        let details = match reply {
            Err(body) => (body.code.as_str(), Some(body.message.as_str())),
            Ok(reply) => ("not_delivered", reply["reason"].as_str()),
        };
        self.store.inbox_runner_head_retry_refusal(
            id,
            details,
            reason,
            refusal_return_cause(reply, now),
            now,
        )
    }

    fn record_spending_decline(
        &self,
        id: &str,
        retry_at_ms: i64,
        now: i64,
    ) -> Result<prefrontal_core_store::inbox::ReceiptReport, prefrontal_core_store::CoreStoreError>
    {
        self.store.inbox_runner_head_account_refusal(
            id,
            (prefrontal_core_store::inbox::SPEND_LIMIT_DECLINED, None),
            retry_at_ms,
            now,
        )
    }

    async fn retract_queued(
        &self,
        head: &str,
        submission: &str,
        send_id: &str,
        id: &str,
        now: i64,
        peer_read: bool,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        match bounded_receipt_rpc(self.sender.retract(head, submission, send_id)).await {
            Ok(reply) => match reply.as_str().or_else(|| reply["state"].as_str()) {
                Some("retracted") => self.store.inbox_runner_head_retracted(id, now)?,
                Some("already_started" | "not_pending") if peer_read => {
                    self.store.inbox_stop_peer_read_retract(id)?;
                }
                _ => {}
            },
            Err(error) if peer_read && error.code == RETRACT_UNAVAILABLE => {
                self.store.inbox_stop_peer_read_retract(id)?;
            }
            Err(error) => {
                tracing::warn!(attempt_id = %id, ?error, "runner head queued retraction failed");
            }
        }
        Ok(())
    }
    pub fn new(store: Arc<AlfonsoCoreStore>, sender: Arc<dyn RunnerHeadSender>) -> Self {
        Self {
            store,
            sender,
            recovered_sends: None,
            queue_state: Arc::default(),
            catalog: None,
            #[cfg(any(test, feature = "test-support"))]
            receipt_clock: None,
        }
    }

    /// Keep poll deadlines and retries of failed return stamps across passes.
    pub fn with_queue_state(mut self, state: Arc<RunnerHeadQueueState>) -> Self {
        self.queue_state = state;
        self
    }

    fn unstamped(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeSet<String>> {
        self.queue_state
            .unstamped_returns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Sends that a previous process left `sending` before their call returned
    /// have no task waiting on them. `sends` holds their attempt IDs, as this
    /// process's inbox recovery found them.
    pub fn with_recovered_sends(mut self, sends: Option<Arc<[String]>>) -> Self {
        self.recovered_sends = sends;
        self
    }

    /// Ask the runner about each orphaned send by its saved send ID. Catalog
    /// recovery treats `unknown_send` as unresolved: the original may still
    /// land, so only a repeat under that same ID is allowed.
    pub async fn recover_unreturned(
        &self,
        now: i64,
    ) -> Result<Option<RunnerHeadOrphans>, prefrontal_core_store::CoreStoreError> {
        let Some(sends) = &self.recovered_sends else {
            return Ok(None);
        };
        // Take the revision before reading candidates so any intervening commit,
        // including recovery's own writes, makes deadline calculation check again.
        let revision = self.store.inbox_scheduler_revision().ok();
        let attempts = self.store.inbox_runner_head_unreturned_attempts(sends)?;
        for attempt in &attempts {
            let Some(head) = Self::head(attempt) else {
                continue;
            };
            if self.store.follow_newest_holds_delivery(head)? {
                continue;
            }
            let Ok(_following) = self.queue_state.session_users(head).try_read_owned() else {
                continue;
            };
            let id = attempt.attempt_id.as_str();
            if self
                .queue_state
                .direct_outcomes
                .lock()
                .unwrap()
                .contains_key(id)
            {
                continue;
            }
            let send_id = Self::queued_send_id(attempt);
            let status = bounded_receipt_rpc(self.sender.queued_status(head, &send_id)).await;
            if self.store.follow_newest_holds_delivery(head)? {
                continue;
            }
            if status.as_ref().is_err_and(final_unknown_send) {
                self.settle_final_unknown_send(attempt, &send_id, now)?;
                continue;
            }
            if self.catalog.is_some() {
                match &status {
                    Err(error) if error.code == cortexkit_role_llm_runner::errors::UNKNOWN_SEND => {
                        self.store.inbox_mark_send_returned(id, now)?;
                        self.catalog_no_record(attempt, now, true).await?;
                        continue;
                    }
                    Ok(Some(value)) => {
                        self.store.inbox_mark_send_returned(id, now)?;
                        if self.catalog_reply(attempt, &send_id, value, now, false)? {
                            continue;
                        }
                    }
                    Ok(None) => continue,
                    Err(error) if !send_retracted(&error.code) => continue,
                    _ => {}
                }
            } else if self
                .store
                .inbox_head_catalog_bound_hold(id, &send_id)?
                .is_some()
            {
                continue;
            }
            match status {
                Err(error) if upgrade_transient(&error) => continue,
                Ok(Some(_)) => {
                    self.store.inbox_mark_send_returned(id, now)?;
                    self.follow_queued_as(id, now, QueuedFollow::ReceiptOnly)
                        .await?;
                }
                Err(error) if send_retracted(&error.code) => {
                    self.record_send_retracted(attempt, &send_id, now)?;
                }
                Err(error) if error.code == cortexkit_role_llm_runner::errors::UNKNOWN_SEND => {
                    self.store.inbox_receipt(
                        id,
                        &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                        now,
                    )?;
                }
                Err(error) if is_prewrite(&error) => {
                    self.record_prewrite_refusal(id, &error, now)?;
                }
                Ok(None) => {
                    self.store.inbox_receipt_with_rpc(
                        id,
                        &ReceiptOutcome::Unknown,
                        now,
                        "orphan_recovery",
                        "session.send_status:unavailable",
                    )?;
                }
                Err(error) => {
                    self.store.inbox_receipt_with_rpc(
                        id,
                        &ReceiptOutcome::Unknown,
                        now,
                        "orphan_recovery",
                        &format!("session.send_status:error:{}", error.code),
                    )?;
                }
            }
        }
        Ok(Some(RunnerHeadOrphans { revision, attempts }))
    }

    /// The stored request is a refusal marker, or there is no request for this send id:
    /// nothing can leave core, so the members go back to pending under the
    /// normal send backoff instead of waiting for a receipt that cannot come.
    async fn refuse_unbuilt(&self, attempt: &InboxAttempt) {
        let id = attempt.attempt_id.as_str();
        let now = crate::clock::now_ms();
        #[cfg(any(test, feature = "test-support"))]
        let now = self.receipt_clock.as_ref().map_or(now, |clock| {
            clock.load(std::sync::atomic::Ordering::Relaxed)
        });
        let reason = attempt
            .wire_request
            .as_ref()
            .and_then(|request| request["inbox_request_refused"].as_str())
            .unwrap_or("the attempt holds no request for its send id")
            .to_owned();
        tracing::warn!(attempt_id = id, %reason, "runner head send refused before it went out; its items return with backoff");
        let recorded = self
            .store
            .inbox_record_attempt_refusal(id, &reason, now)
            .and_then(|_| {
                self.store
                    .inbox_receipt(id, &ReceiptOutcome::Unsent(ReturnCause::Backoff), now)
            });
        if let Err(error) = recorded {
            tracing::error!(attempt_id = id, %error, "recording a refused runner head send failed; the next pass retries");
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_receipt_clock(mut self, clock: Arc<std::sync::atomic::AtomicI64>) -> Self {
        self.receipt_clock = Some(clock);
        self
    }

    fn head(attempt: &InboxAttempt) -> Option<&str> {
        match &attempt.target {
            InboxTarget::Head(agent_id) => Some(agent_id),
            InboxTarget::Worker(_) => None,
        }
    }

    async fn record_host_refusal(
        &self,
        attempt: &InboxAttempt,
        reply: &Value,
        now: i64,
    ) -> Result<prefrontal_core_store::inbox::ReceiptReport, prefrontal_core_store::CoreStoreError>
    {
        let agent = Self::head(attempt).expect("runner head attempt");
        let run_id = reply["run_id"].as_str().unwrap_or_default();
        let result = bounded_receipt_rpc(self.sender.run_result(agent, run_id)).await;
        let cause = result
            .as_ref()
            .ok()
            .and_then(|value| value["error"]["cause"].as_str());
        let outside = result
            .as_ref()
            .ok()
            .and_then(|value| value["error"]["message"].as_str());
        let message = format!("host_refused: {}", cause.unwrap_or("unknown"));
        let report = self.store.inbox_runner_head_final_refusal(
            &attempt.attempt_id,
            cortexkit_role_llm_runner::send::REASON_HOST_REFUSED,
            &message,
            cause != Some(cortexkit_role_llm_runner::errors::causes::ATTACHMENT_UNREADABLE),
            now,
            outside,
            None,
        )?;
        if report.changed_items > 0 {
            if let Err(error) = result {
                tracing::warn!(
                    agent_id = agent,
                    run_id,
                    ?error,
                    "host refusal run result unavailable; agent held"
                );
            }
        }
        Ok(report)
    }

    fn build(&self, attempt: &InboxAttempt, bytes: &[u8]) -> Result<Value, String> {
        let agent_id = Self::head(attempt).ok_or("a runner attempt must target a head")?;
        if attempt.delivery_mode != RUNNER_HEAD_QUEUE {
            return Err(format!(
                "unsupported delivery mode {}",
                attempt.delivery_mode
            ));
        }
        let binding = self
            .store
            .runner_head_binding(agent_id)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("{agent_id} has no runner binding"))?;
        let prompt = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
        let mut request = send_request(
            &attempt.send_id,
            prompt,
            &binding.harness,
            send_model(&binding),
        );
        // Reserve the snapshot before sending so old journals without it keep
        // their legacy marks; null means the first projection is still due.
        request[RECORDED_MARKS] = Value::Null;
        if self
            .store
            .inbox_attempt_has_urgent_worker_notice(&attempt.attempt_id)
            .map_err(|error| error.to_string())?
        {
            request["core_worker_notice_urgent"] = json!(true);
        }
        Ok(request)
    }

    pub fn save_media(&self, attempt: &InboxAttempt, request: &Value) -> Result<(), ErrorBody> {
        if self
            .store
            .inbox_save_runner_request(&attempt.attempt_id, &attempt.send_id, request)
            .map_err(media_error)?
        {
            Ok(())
        } else {
            Err(media_error("attempt is no longer sending"))
        }
    }

    async fn upload_rpc<T: serde::Serialize, R: serde::de::DeserializeOwned>(
        &self,
        agent: &str,
        method: &str,
        request: &T,
    ) -> Result<R, ErrorBody> {
        let reply = self
            .sender
            .upload(
                agent,
                method,
                serde_json::to_value(request).map_err(media_error)?,
            )
            .await?;
        serde_json::from_value(reply).map_err(media_error)
    }

    async fn prepare_photos(
        &self,
        attempt: &InboxAttempt,
        agent: &str,
        request: &mut Value,
    ) -> Result<(), ErrorBody> {
        let parts = request["_core_media"]["parts"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        for (index, part) in parts.iter().enumerate() {
            let key = index.to_string();
            let bytes = crate::artifacts_v2::read_core_file(
                &self.store,
                part["artifact_id"]
                    .as_str()
                    .ok_or_else(|| media_error("missing artifact id"))?,
            )
            .map_err(|error| media_error(error.message))?;
            let digest = format!("{:x}", Sha256::digest(&bytes));
            let mime = part["mime"]
                .as_str()
                .ok_or_else(|| media_error("missing MIME"))?;
            let mut id = request["_core_media"]["uploads"][&key]
                .as_str()
                .map(str::to_owned);
            let mut received = 0;
            if let Some(upload_id) = &id {
                let status: UploadStatusReply = self
                    .upload_rpc(
                        agent,
                        ops::SESSION_UPLOAD_STATUS,
                        &UploadStatusRequest::new(upload_id),
                    )
                    .await?;
                match status.state_kind() {
                    UploadState::Committed => continue,
                    UploadState::Open => received = status.received,
                    UploadState::Gone => id = None,
                    _ => return Err(media_error("unknown upload status")),
                }
            }
            if id.is_none() {
                let begin = UploadBeginRequest::new(mime, bytes.len() as u64, &digest);
                begin.check().map_err(media_error)?;
                let begun: UploadBeginReply = self
                    .upload_rpc(agent, ops::SESSION_UPLOAD_BEGIN, &begin)
                    .await?;
                id = Some(begun.upload_id);
                request["_core_media"]["uploads"][&key] = json!(id);
                self.save_media(attempt, request)?;
            }
            let id = id.unwrap();
            if received > bytes.len() as u64 {
                return Err(media_error("upload received beyond artifact size"));
            }
            while received < bytes.len() as u64 {
                let end = (received as usize + CHUNK_MAX).min(bytes.len());
                let chunk = &bytes[received as usize..end];
                check_chunk_size(chunk.len()).map_err(media_error)?;
                let append = UploadAppendRequest::new(
                    &id,
                    received,
                    base64::engine::general_purpose::STANDARD.encode(chunk),
                );
                let reply: UploadAppendReply = self
                    .upload_rpc(agent, ops::SESSION_UPLOAD_APPEND, &append)
                    .await?;
                if reply.received != end as u64 {
                    return Err(media_error("upload append returned the wrong offset"));
                }
                received = reply.received;
            }
            let committed: UploadCommitReply = self
                .upload_rpc(
                    agent,
                    ops::SESSION_UPLOAD_COMMIT,
                    &UploadCommitRequest::new(&id),
                )
                .await?;
            if UploadState::parse(&committed.state) != UploadState::Committed
                || committed.sha256 != digest
                || committed.mime != mime
                || committed.bytes != bytes.len() as u64
            {
                return Err(media_error("upload commit did not match the artifact"));
            }
        }
        Ok(())
    }

    async fn send_with_upgrade_resend(
        &self,
        attempt: &InboxAttempt,
        agent: &str,
        request: Value,
        refused_plan: &mut Option<CreatingPlan>,
        catalog_send_error: &mut bool,
    ) -> Result<Value, ErrorBody> {
        let owner = current_readiness_owner();
        let readiness = owner.as_deref().and_then(ReadinessOwner::upgrade_readiness);
        let deadline = upgrade_readiness::deadline(crate::llm_runner_consumer::CALL_TIMEOUT);
        let mut retry = false;
        loop {
            if self.catalog.is_some() {
                let eligible = self
                    .catalog_can_dispatch(
                        &attempt.attempt_id,
                        request["send_id"].as_str().unwrap_or_default(),
                        self.receipt_now(),
                    )
                    .map_err(media_error)?;
                if !eligible {
                    if !retry {
                        self.store
                            .inbox_head_catalog_defer_unsent(
                                &attempt.attempt_id,
                                self.receipt_now(),
                            )
                            .map_err(media_error)?;
                    }
                    return Err(ErrorBody::new("runner_head_catalog_dispatch_deferred", ""));
                }
            }
            let generation =
                readiness.and_then(upgrade_readiness::RunScopeReadiness::resend_generation);
            let send = if self.catalog.is_some() {
                self.sender.send_catalog_inbox(
                    agent,
                    request.clone(),
                    refused_plan,
                    catalog_send_error,
                )
            } else {
                self.sender
                    .send_with_context(agent, request.clone(), refused_plan)
            };
            let result = if retry {
                tokio::time::timeout_at(deadline, send).await.unwrap_or_else(|_| {
                    Err(ErrorBody::new("runner_head_outcome_unknown", "the send was retried after the daemon upgrade, but its deadline passed without the runner confirming it; it may or may not have started"))
                })
            } else {
                send.await
            };
            if !result.as_ref().is_err_and(is_upgrade_refusal)
                || upgrade_readiness::wait_to_resend(readiness, generation, None, deadline).await
                    != Ok(true)
            {
                return result;
            }
            if !self
                .store
                .inbox_head_send_by_id(&attempt.send_id, false)
                .map_err(media_error)?
                .is_some_and(|latest| {
                    latest.phase == prefrontal_core_store::inbox::AttemptPhase::Sending
                        && !latest.body_cleared
                })
                || tokio::time::Instant::now() >= deadline
            {
                return result;
            }
            *refused_plan = None;
            retry = true;
        }
    }

    async fn send_with_photos(
        &self,
        attempt: &InboxAttempt,
        agent: &str,
        request: Option<Value>,
        refused_plan: &mut Option<CreatingPlan>,
        catalog_send_error: &mut bool,
    ) -> Result<Value, ErrorBody> {
        let mut request =
            request.ok_or_else(|| media_error("the attempt holds no request for its send id"))?;
        if request["_core_media"].is_null() {
            return self
                .send_with_upgrade_resend(attempt, agent, request, refused_plan, catalog_send_error)
                .await;
        }
        if request["_core_media"]["fallback_reason"].is_null() {
            let fallback = if self.sender.supports_attachments(agent).await? {
                match self.prepare_photos(attempt, agent, &mut request).await {
                    Ok(()) => None,
                    // A host that refuses one photo's type or size at
                    // upload_begin still gets the text, like a refused send.
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            cortexkit_role_llm_runner::errors::MEDIA_UNSUPPORTED
                                | cortexkit_role_llm_runner::errors::MEDIA_TOO_LARGE
                        ) =>
                    {
                        Some(error.code)
                    }
                    Err(error) if error.code == "invalid_params" => {
                        Some(super::photos::HOST_ATTACHMENTS_UNAVAILABLE.to_owned())
                    }
                    Err(error) => return Err(error),
                }
            } else {
                Some(super::photos::HOST_ATTACHMENTS_UNAVAILABLE.to_owned())
            };
            if let Some(reason) = fallback {
                request["_core_media"]["fallback_reason"] = json!(reason);
            } else {
                let mut send = request.clone();
                let count = request["_core_media"]["parts"].as_array().unwrap().len();
                send["content"] = serde_json::to_value(
                    (0..count)
                        .map(|index| {
                            ContentPart::upload(
                                request["_core_media"]["uploads"][index.to_string()]
                                    .as_str()
                                    .unwrap(),
                            )
                        })
                        .collect::<Vec<_>>(),
                )
                .map_err(media_error)?;
                send.as_object_mut().unwrap().remove("_core_media");
                let reply = self
                    .send_with_upgrade_resend(
                        attempt,
                        agent,
                        send,
                        refused_plan,
                        catalog_send_error,
                    )
                    .await;
                let reason = match &reply {
                    Err(error)
                        if matches!(
                            error.code.as_str(),
                            cortexkit_role_llm_runner::errors::MEDIA_UNSUPPORTED
                                | cortexkit_role_llm_runner::errors::MEDIA_TOO_LARGE
                        ) =>
                    {
                        error.code.clone()
                    }
                    _ => return reply,
                };
                *refused_plan = None;
                *catalog_send_error = false;
                request["_core_media"]["fallback_reason"] = json!(reason);
            }
        }
        // The fallback send ID must be bound before dispatch, including on a successor
        // whose saved request already selected the fallback.
        self.save_media(attempt, &request)?;
        let lines: Vec<String> =
            serde_json::from_value(request["_core_media"]["lines"].clone()).map_err(media_error)?;
        let reason = request["_core_media"]["fallback_reason"].as_str().unwrap();
        let mut fallback = request.clone();
        fallback["prompt"] = json!(super::photos::without_photos(
            request["prompt"].as_str().unwrap(),
            &lines,
            reason
        ));
        fallback["send_id"] = json!(format!("{}-text", attempt.send_id));
        fallback.as_object_mut().unwrap().remove("_core_media");
        self.send_with_upgrade_resend(attempt, agent, fallback, refused_plan, catalog_send_error)
            .await
    }

    async fn stamp_for_followup(&self, id: &str, now: i64) {
        if let Err(error) = self.store.inbox_mark_send_returned(id, now) {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            if let Err(retry) = self.store.inbox_mark_send_returned(id, now) {
                tracing::error!(attempt_id = id, %error, %retry, "recording that a runner head send returned failed twice; applying the reply and retrying the record");
                self.unstamped().insert(id.to_owned());
            }
        }
    }

    fn defer_before_dispatch(&self, attempt: &InboxAttempt) {
        let id = &attempt.attempt_id;
        if let Err(error) = self
            .store
            .inbox_head_catalog_defer_unsent(id, self.receipt_now())
        {
            tracing::warn!(attempt_id = id, %error, "head send deferral could not be recorded");
            self.queue_state
                .unsent_deferrals
                .lock()
                .unwrap()
                .insert(id.clone());
            self.store.inbox_changed_for(&attempt.target);
        }
    }

    pub async fn deliver(&self, attempt: InboxAttempt) {
        if attempt.body_cleared {
            tracing::warn!(attempt_id = %attempt.attempt_id, code = prefrontal_core_store::relay_record::RESULT_NO_LONGER_HELD, "runner head refuses a cleared result");
            return;
        }
        let Some(agent_id) = Self::head(&attempt).map(str::to_owned) else {
            return;
        };
        let dispatch = self.queue_state.dispatch_lock(&agent_id).read_owned().await;
        match self.store.follow_newest_holds_delivery(&agent_id) {
            Ok(false) => {}
            Ok(true) => return,
            Err(error) => {
                tracing::warn!(%error, agent_id, "Could not check the newest-chat hold before dispatch");
                return;
            }
        }
        match self.store.inbox_target_residence(&attempt.target) {
            Ok(Some(residence)) if residence.epoch == attempt.residence_epoch => {}
            Ok(_) => return,
            Err(error) => {
                tracing::warn!(%error, agent_id, "Could not recheck inbox residence before dispatch");
                return;
            }
        }
        {
            let pending = self.queue_state.direct_outcomes.lock().unwrap();
            if pending.contains_key(&attempt.attempt_id) {
                return;
            }
            if pending.values().any(|outcome| outcome.head == agent_id) {
                drop(pending);
                self.defer_before_dispatch(&attempt);
                return;
            }
        }
        let eligible = self.catalog_can_dispatch(
            &attempt.attempt_id,
            &Self::queued_send_id(&attempt),
            self.receipt_now(),
        );
        match eligible {
            Ok(true) => {}
            Ok(false) => {
                if self.catalog.is_some() {
                    self.defer_before_dispatch(&attempt);
                }
                return;
            }
            Err(error) => {
                tracing::warn!(attempt_id = %attempt.attempt_id, %error, "head send eligibility could not be checked");
                self.defer_before_dispatch(&attempt);
                return;
            }
        }
        let Some(request) = attempt
            .wire_request
            .clone()
            .filter(|request| request["send_id"].as_str() == Some(attempt.send_id.as_str()))
        else {
            self.refuse_unbuilt(&attempt).await;
            return;
        };
        match self.store.inbox_wake_record(&attempt.attempt_id) {
            Ok(Some(bytes)) => self.sender.write_wake(&bytes).await,
            Ok(None) => {}
            Err(error) => tracing::debug!(%error, "wake display bytes unavailable"),
        }
        let mut refused_plan = None;
        let mut catalog_send_error = false;
        let reply = self
            .send_with_photos(
                &attempt,
                &agent_id,
                Some(request),
                &mut refused_plan,
                &mut catalog_send_error,
            )
            .await;
        drop(dispatch);
        if reply
            .as_ref()
            .is_err_and(|error| error.code == prefrontal_core_store::fonso_admission::WAIT_CODE)
        {
            return;
        }
        if reply
            .as_ref()
            .is_err_and(|error| error.code == "runner_head_catalog_dispatch_deferred")
        {
            self.defer_before_dispatch(&attempt);
            return;
        }
        // Taken only now: a harness switch must be able to wait for this call
        // to return without holding up its reply.
        let _following = self.queue_state.session_users(&agent_id).read_owned().await;
        let now = self.receipt_now();
        let id = attempt.attempt_id.as_str();
        if reply
            .as_ref()
            .is_err_and(|error| error.code == "session_left")
        {
            if let (Some(harness), Some(runner), Some(session)) = (
                attempt.address["harness"].as_str(),
                attempt.address["runner_module"].as_str(),
                attempt.address["session"].as_str(),
            ) {
                match self.store.request_follow_newest(
                    &agent_id,
                    harness,
                    runner,
                    session,
                    attempt.residence_epoch,
                    now,
                ) {
                    Ok(true) => {
                        self.stamp_for_followup(id, now).await;
                        return;
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(%error, agent_id, "Could not remember that the runner chat left");
                        self.stamp_for_followup(id, now).await;
                        return;
                    }
                }
            }
        }
        if reply
            .as_ref()
            .is_ok_and(|send| send["state"] == "pending" && delivery_pending(send))
        {
            match self.store.inbox_runner_head_unexpected_pending(id) {
                Ok(Some(binding)) => self.sender.request_head_refresh(&binding),
                Ok(None) => {}
                Err(error) => {
                    tracing::debug!(attempt_id = id, %error, "could not check whether a queued inbox send needs a head refresh")
                }
            }
        }
        if self.catalog.is_some() {
            let handled = (|| match &reply {
                Err(error) => {
                    self.catalog_direct_error(&attempt, error, catalog_send_error, false, now)
                }
                Ok(value) => {
                    let Some(saved) = self.store.inbox_attempt(id)? else {
                        return Ok(true);
                    };
                    let handled = self.catalog_reply(
                        &saved,
                        &Self::queued_send_id(&saved),
                        value,
                        now,
                        false,
                    )?;
                    if handled
                        && self.store.inbox_attempt(id)?.is_some_and(|saved| {
                            saved.phase == prefrontal_core_store::inbox::AttemptPhase::Sending
                        })
                    {
                        self.store.inbox_mark_send_returned(id, now)?;
                    }
                    Ok(handled)
                }
            })();
            match handled {
                Ok(true) => return,
                Ok(false) => {}
                Err(error) => {
                    tracing::error!(attempt_id = id, %error, "head catalog reply could not be recorded");
                    self.stamp_for_followup(id, now).await;
                    return;
                }
            }
        }
        // When the direct reply proves an outcome, commit it with the return
        // stamp. Stamp separately only when a later probe may supply the proof.
        if let Ok(send) = &reply {
            if unreceipted_failed_run(send) {
                if let Err(error) = self
                    .follow_failed_run(&agent_id, id, send, now, "session.send")
                    .await
                {
                    tracing::error!(attempt_id = id, %error, "could not record the outcome of a send that failed without a delivery receipt");
                    self.stamp_for_followup(id, now).await;
                }
                return;
            }
        }
        // Admission isn't delivery. Keep the queue position while following the
        // receipt so an undelivered bundle isn't sent again. If the runner still
        // reports it as pending, follow-up can retract a bundle that went stale.
        if reply.as_ref().is_ok_and(awaiting_delivery_receipt) {
            if let Some(wait) = reply
                .as_ref()
                .ok()
                .and_then(crate::llm_runner_consumer::RunnerSendWait::from_pending)
            {
                self.queue_state.observe_send_wait(id, Some(wait), now);
                if let Err(error) = self
                    .follow_queued_as(id, now, QueuedFollow::Admission)
                    .await
                {
                    tracing::error!(attempt_id = id, %error, "runner head restart wait could not be followed");
                    self.stamp_for_followup(id, now).await;
                }
                return;
            }
            match self.store.inbox_runner_head_queue_state(id) {
                Ok(None) => {}
                Ok(Some(_)) => {
                    if let Err(error) = self
                        .follow_queued_as(id, now, QueuedFollow::Admission)
                        .await
                    {
                        tracing::error!(attempt_id = id, %error, "runner head queued receipt could not be recorded");
                        self.stamp_for_followup(id, now).await;
                    }
                    return;
                }
                Err(error) => {
                    self.stamp_for_followup(id, now).await;
                    tracing::error!(attempt_id = id, %error, "runner head queued currentness unavailable");
                    return;
                }
            }
        }
        if let Err(body) = &reply {
            if spending_placement_send_refusal(&body.code, body.detail.as_ref()) {
                tracing::warn!(
                    attempt_id = id,
                    agent_id,
                    ?body,
                    "runner head send stopped before spending approval could be reused"
                );
                if let Err(error) = self.store.inbox_runner_head_spending_refusal(id, now) {
                    tracing::error!(attempt_id = id, %error, "runner head spending refusal could not be recorded");
                    self.stamp_for_followup(id, now).await;
                }
                return;
            }
        }
        if let Some(retry_at_ms) = spending_decline_deadline(reply.as_ref(), now) {
            self.record_or_retry_direct_outcome(
                id,
                &agent_id,
                DirectEvidence::SpendingDeclined { retry_at_ms },
                now,
            );
            return;
        }
        let receipt = reply.as_ref().ok().and_then(delivery_receipt);
        let verdict = verdict(&reply);
        if receipt.is_none() {
            if let Verdict::Unknown(reason) = &verdict {
                if reply.as_ref().is_err_and(final_unknown_send) {
                    if let Err(error) = self.settle_final_unknown_send(
                        &attempt,
                        &Self::queued_send_id(&attempt),
                        now,
                    ) {
                        tracing::error!(attempt_id = id, %error, "runner head receipt could not be recorded");
                    }
                    return;
                }
                // No receipt is not an unsent receipt. Follow the same send ID.
                self.stamp_for_followup(id, now).await;
                tracing::warn!(attempt_id = id, agent_id, %reason, "runner head send outcome unknown");
                if let Err(error) = self.store.inbox_report_progress(id, now) {
                    tracing::error!(attempt_id = id, %error, "runner head receipt could not be recorded");
                }
                return;
            }
            // The run that the runner refused to start names the cause.
            if let Some(send) = reply.as_ref().ok().filter(|send| {
                send["state"] == "not_delivered"
                    && send["reason"] == cortexkit_role_llm_runner::send::REASON_START_REFUSED
            }) {
                self.stamp_for_followup(id, now).await;
                if let Some(refusal) = self.unstarted_run_refusal(&agent_id, send).await {
                    if let Err(error) = self.record_unstarted_refusal(id, refusal, now) {
                        tracing::error!(attempt_id = id, %error, "the refusal of a send's start could not be recorded");
                    }
                    return;
                }
            }
            if matches!(verdict, Verdict::Refused(_))
                && reply.as_ref().is_ok_and(|reply| {
                    reply["reason"] == cortexkit_role_llm_runner::send::REASON_HOST_REFUSED
                })
            {
                self.stamp_for_followup(id, now).await;
                if let Err(error) = self
                    .record_host_refusal(&attempt, reply.as_ref().unwrap(), now)
                    .await
                {
                    tracing::error!(attempt_id = id, %error, "runner head receipt could not be recorded");
                }
                return;
            }
        }
        let evidence = match (receipt, verdict) {
            (Some(outcome), _) => {
                let rpc = matches!(outcome, ReceiptOutcome::Unknown).then(|| {
                    (
                        "direct_send_reply",
                        "session.send:unrecognized_delivery".into(),
                    )
                });
                DirectEvidence::Receipt(outcome, rpc)
            }
            (None, Verdict::Landed) => DirectEvidence::Receipt(ReceiptOutcome::Landed, None),
            (None, Verdict::Refused(reason)) => {
                tracing::warn!(attempt_id = id, agent_id, %reason, "runner head send refused");
                let provider_id = reply
                    .as_ref()
                    .err()
                    .and_then(|body| sign_in_provider_id(&body.code, &attempt))
                    .map(str::to_owned);
                DirectEvidence::Refusal {
                    reply,
                    plan: refused_plan,
                    reason,
                    provider_id,
                }
            }
            (None, Verdict::Unknown(_)) => unreachable!("an unknown outcome is not recorded"),
        };
        self.record_or_retry_direct_outcome(id, &agent_id, evidence, now);
    }

    fn record_or_retry_direct_outcome(
        &self,
        id: &str,
        head: &str,
        evidence: DirectEvidence,
        now: i64,
    ) {
        let pending = DirectOutcome {
            head: head.to_owned(),
            evidence,
            returned_at: now,
            retry_at: now.saturating_add(FIRST_OUTCOME_RETRY_MS),
            delay: FIRST_OUTCOME_RETRY_MS,
        };
        if self.record_direct_outcome(id, &pending).is_err() {
            // Recording only the return time would hide this send from boot recovery.
            self.queue_state
                .direct_outcomes
                .lock()
                .unwrap()
                .insert(id.to_owned(), pending);
            self.store
                .inbox_changed_for(&InboxTarget::Head(head.to_owned()));
        }
    }

    fn record_direct_outcome(
        &self,
        id: &str,
        pending: &DirectOutcome,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        let now = pending.returned_at;
        let recorded = match &pending.evidence {
            DirectEvidence::SpendingDeclined { retry_at_ms } => {
                self.record_spending_decline(id, *retry_at_ms, now)
            }
            DirectEvidence::Receipt(outcome, rpc) => self.store.inbox_returned_send_receipt(
                id,
                outcome,
                now,
                rpc.as_ref()
                    .map(|(source, label)| (*source, label.as_str())),
            ),
            DirectEvidence::Refusal {
                reply,
                plan,
                reason,
                provider_id,
            } => {
                if reply.as_ref().is_err_and(|body| {
                    session_refusal(body) || upgrade_transient(body) || send_id_spent(&body.code)
                }) {
                    self.record_retry_refusal(id, reply, Some(reason), now)
                } else if let Some(plan) = plan.as_ref().filter(|_| {
                    reply.as_ref().is_err_and(|body| {
                        body.code != FOLDER_NOT_APPROVED && !temporary_refusal(&body.code)
                    })
                }) {
                    let code = reply.as_ref().err().map_or("", |body| body.code.as_str());
                    self.store.inbox_runner_head_creating_refusal(
                        id,
                        plan,
                        (code, reason.as_str()),
                        now,
                        reply.as_ref().err().map(|body| body.message.as_str()),
                        provider_id.as_deref().map(provider_subject),
                    )
                } else if let Some(body) = final_refusal(reply) {
                    self.store.inbox_runner_head_final_refusal(
                        id,
                        &body.code,
                        &body.message,
                        !crate::llm_runner_consumer::refusal_rule::item_local_send_refusal(
                            &body.code,
                        ),
                        now,
                        Some(&body.message),
                        provider_id.as_deref().map(provider_subject),
                    )
                } else {
                    self.record_retry_refusal(id, reply, Some(reason), now)
                }
            }
        };
        recorded.map(|_| ()).inspect_err(|error| {
            tracing::error!(attempt_id = id, %error, "runner head receipt could not be recorded");
        })
    }
}

fn final_unknown_send(error: &ErrorBody) -> bool {
    error.code == crate::llm_runner_consumer::SEND_OUTCOME_UNKNOWN
}

/// Record the most urgent delivery group represented in the prompt, as of the
/// attempt's claim at `claimed_at_ms`. Items shown only as counts contribute to the group but do not qualify for retention.
pub(super) fn mark_inbox_delivery<'a>(
    request: &mut Value,
    items: impl IntoIterator<Item = &'a InboxItem>,
    all_shown: bool,
    claimed_at_ms: i64,
) {
    use super::manifest::runner_delivery::{carries_person_words, claimed_group};

    let mut items = items.into_iter().peekable();
    let first = items.next();
    if all_shown
        && items.peek().is_none()
        && first.is_some_and(|item| carries_person_words(&item.family))
    {
        request["_core_inbox_keep"] = json!(true);
    }
    if let Some(group) = first
        .into_iter()
        .chain(items)
        .filter_map(|item| claimed_group(item, claimed_at_ms))
        .max()
    {
        request["_core_inbox_delivery"] = json!(group.marker());
    }
}

impl InboxAdapter for RunnerHeadAdapter {
    fn delivery_blocked_until(&self, target: &InboxTarget) -> Option<i64> {
        let InboxTarget::Head(head) = target else {
            return None;
        };
        self.queue_state
            .direct_outcomes
            .lock()
            .unwrap()
            .values()
            .filter(|outcome| &outcome.head == head)
            .map(|outcome| outcome.retry_at)
            .min()
    }

    fn wire_request_for_items(
        &self,
        attempt: &InboxAttempt,
        bytes: &[u8],
        items: &[InboxItem],
    ) -> Value {
        let mut request = self.wire_request(attempt, bytes);
        mark_inbox_delivery(&mut request, items, true, attempt.created_at_ms);
        let parts = items
            .iter()
            .flat_map(super::photos::parts)
            .cloned()
            .collect::<Vec<_>>();
        if !parts.is_empty() {
            request["_core_media"] = json!({"parts":parts,
                "lines":items.iter().flat_map(super::photos::lines).collect::<Vec<_>>(), "uploads":{}});
        }
        if self.catalog.is_some() {
            match self
                .store
                .inbox_head_catalog_prior_request(&attempt.attempt_id)
            {
                Ok(Some(prior)) => {
                    for field in ["dedupe_key", "expires_at_ms", RECORDED_MARKS] {
                        if let Some(value) = prior.get(field) {
                            request[field] = value.clone();
                        }
                    }
                    if !request["_core_media"].is_null() {
                        if let Some(reason) = prior["_core_media"]["fallback_reason"].as_str() {
                            request["_core_media"]["fallback_reason"] = json!(reason);
                        }
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::error!(%error, attempt_id = %attempt.attempt_id, "could not read the refused request for the head's held input")
                }
            }
        }
        request
    }

    fn wire_request(&self, attempt: &InboxAttempt, bytes: &[u8]) -> Value {
        self.build(attempt, bytes).unwrap_or_else(|reason| {
            tracing::error!(attempt_id = %attempt.attempt_id, %reason, "runner head request could not be built");
            // Stored instead of a request. It has no send_id, so it is never sent.
            json!({ "inbox_request_refused": reason })
        })
    }

    fn send(&self, attempt: &InboxAttempt) {
        let adapter = self.clone();
        let attempt = attempt.clone();
        tokio::spawn(async move { adapter.deliver(attempt).await });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chat_that_is_being_brought_back_is_asked_again_when_it_says() {
        let refused = |detail| {
            let body = ErrorBody::new("session_restoring", "not yet").with_detail(detail);
            let answer = Err(body);
            let again = match refusal_return_cause(&answer, 1_000) {
                ReturnCause::RetryAt { retry_at_ms } => Some(retry_at_ms),
                _ => None,
            };
            (final_refusal(&answer).is_some(), again)
        };
        assert_eq!(
            refused(json!({"retry_after_ms":60_000})),
            (false, Some(61_000))
        );
        let soon = Some(1_000 + REFUSAL_RETRY_MS);
        assert_eq!(refused(json!({"retry_after_ms":0})), (false, soon));
        for reason in ["needs_folder", "needs_owner"] {
            assert_eq!(refused(json!({"reason":reason})), (true, None), "{reason}");
        }
    }

    #[test]
    fn prewrite_read_errors_are_transient_only_while_upgrading() {
        use upgrade_readiness::{
            tests::{upgrade_refusal, Owner, Registered},
            Readiness, ResendGeneration,
        };
        let owner = Arc::new(Owner::new(Readiness::Ready(0)));
        let _registration = Registered::install(owner.clone());
        let prewrite = ErrorBody::new("open_failed", "no message was written");
        let durable = ErrorBody::new("variant_unsupported", "variant unavailable");
        assert!(!upgrade_transient(&prewrite));
        assert!(!upgrade_transient(&upgrade_refusal()), "option off");
        owner.set_resend(ResendGeneration::Retiring {
            current: 0,
            target: 1,
        });
        assert!(upgrade_transient(&prewrite));
        assert!(upgrade_transient(&upgrade_refusal()));
        assert!(!upgrade_transient(&durable));
        owner.set_resend(ResendGeneration::Starting(1));
        assert!(upgrade_transient(&prewrite));
        owner.set_resend(ResendGeneration::Ready(1));
        assert!(!upgrade_transient(&prewrite));
        assert!(!upgrade_transient(&durable));
    }

    #[test]
    fn admitted_states_land_and_refusals_or_unknowns_do_not() {
        for state in ["active", "paused", "finished", "pending"] {
            assert_eq!(
                verdict(&Ok(json!({"state": state}))),
                Verdict::Landed,
                "{state}"
            );
        }
        assert!(matches!(
            verdict(&Ok(json!({"state": "not_delivered", "reason": "busy"}))),
            Verdict::Refused(_)
        ));
        assert!(matches!(
            verdict(&Err(ErrorBody::new("plan_model_mismatch", "x"))),
            Verdict::Refused(_)
        ));
        assert!(matches!(
            verdict(&Err(ErrorBody::new("runner_head_outcome_unknown", "x"))),
            Verdict::Unknown(_)
        ));
        assert!(matches!(verdict(&Ok(json!({}))), Verdict::Unknown(_)));
    }

    #[test]
    fn a_pi_heads_send_names_no_model_and_other_heads_name_the_bound_one() {
        let model = json!({"provider":"anthropic","model":"claude-opus-5-5"});
        let pi = send_request("send-1", "hello", "pi", &model);
        assert!(wire_sends_no_model("pi"));
        assert_eq!(pi, json!({"send_id":"send-1","prompt":"hello"}));
        let opencode = send_request("send-2", "hello", "opencode", &model);
        assert!(!wire_sends_no_model("opencode"));
        assert_eq!(opencode["model"], model);
    }

    /// A head switched to another model keeps that model: the delivery names the
    /// accepted plan's model, never the model the host started on.
    #[test]
    fn a_delivery_names_the_plans_model_after_a_switch() {
        let started = json!({"provider":"anthropic","model":"claude-opus-5-5"});
        let switched = json!({"provider":"google","model":"antigravity-gemini-3.8-flash",
            "variant":"medium","service_tier":"standard","module":"broca","harness":"broca"});
        let mut binding = binding_with_models(started.clone(), json!({"model": switched}));
        assert_eq!(send_model(&binding), &switched);
        let request = send_request("delivery", "hello", &binding.harness, send_model(&binding));
        let body =
            crate::message_marks::wire_body(crate::runner_head::OP_SESSION_SEND, request).unwrap();
        let sent: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            sent["params"]["model"],
            json!({"provider":"google",
            "model":"antigravity-gemini-3.8-flash", "variant":"medium"})
        );
        binding.plan = json!({});
        assert_eq!(send_model(&binding), &started);
    }

    fn binding_with_models(
        model: Value,
        plan: Value,
    ) -> prefrontal_core_store::runner_head::RunnerHeadBinding {
        prefrontal_core_store::runner_head::RunnerHeadBinding {
            agent_id: "head".into(),
            runner_module: "thalamus-harness".into(),
            harness: "opencode2".into(),
            native_session: "ses_head".into(),
            project_root: "/project".into(),
            model,
            plan,
            plan_identity: "plan".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        }
    }

    #[test]
    fn malformed_inbox_selection_is_not_a_fallback_or_an_omission() {
        let started = json!({"provider":"provider-platform", "model":"model"});
        assert_eq!(
            routing_model_pair(&started),
            Some(("provider-platform", "model"))
        );
        let mut binding = binding_with_models(started, json!({}));
        for model in [
            Value::Null,
            json!("model"),
            json!({"provider":"provider"}),
            json!({"provider":"provider", "model":7}),
            json!({"provider":" ", "model":"model"}),
        ] {
            binding.plan["model"] = model.clone();
            let selected = send_model(&binding);
            assert_eq!(selected, &model);
            assert_eq!(routing_model_pair(selected), None);
            assert_eq!(
                send_request("delivery", "hello", &binding.harness, selected).get("model"),
                Some(&model)
            );
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
#[path = "runner_head_delivery_tests.rs"]
pub mod delivery_tests;

#[cfg(test)]
#[test]
fn spending_wait_inbox_retries_only_an_unwritten_send_with_growing_backoff() {
    for code in ["spend_check_unavailable", "spending_unsettled"] {
        let refusal = Err(ErrorBody::new(code, "unavailable"));
        assert!(final_refusal(&refusal).is_none());
        assert!(matches!(
            refusal_return_cause(&refusal, 123),
            ReturnCause::Backoff
        ));

        let error = json!({"state":"error", "error":{"provider_code":code}, "usage":{"steps":0}});
        assert!(run_status_prewrite_refusal(&error).is_none());

        let received = json!({"state":"finished", "reason":"error", "run_id":"run",
        "delivered":{"as":"turn","ref":"run"}, "error":{"provider_code":code}});
        assert!(!unreceipted_failed_run(&received));
        assert!(matches!(
            delivery_receipt(&received),
            Some(ReceiptOutcome::Landed)
        ));
    }
}

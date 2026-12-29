//! Phone wake alerts for held confirmations. These pushes are not user notices.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use prefrontal_core_store::confirmation_push::ConfirmationPush;
use prefrontal_core_store::CoreStoreError;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::HandlerOutcome;
use subc_protocol::ErrorBody;
use tokio::sync::{Mutex, MutexGuard};

use crate::manager_runtime::ManagerRuntime;
use crate::push_sender::{
    validate_confirmation_expiry, ConfirmationPreparationError, ConfirmationSubmitOutcome, PushKind,
};

pub const WAITING: &str = "push.confirmation_waiting";
pub const ENDED: &str = "push.confirmation_ended";
const MAX_PLAINTEXT_BYTES: usize = cortexkit_push_seal::MAX_PLAINTEXT_BYTES;
const RETRY_DELAY_MS: i64 = 30_000;
const DUE_BATCH: i64 = 64;

pub fn handles(method: &str) -> bool {
    matches!(method, WAITING | ENDED)
}

pub fn caller_permitted(principal: Option<&str>) -> bool {
    principal == Some("reserved:callosum")
}

pub struct BoundRoute<'a> {
    pub management: bool,
    pub scoped: bool,
    pub harness: &'a str,
    pub principal: Option<&'a str>,
}

pub async fn dispatch_bound(
    manager: &ManagerRuntime,
    route: Option<BoundRoute<'_>>,
    method: &str,
    params: Value,
    breaker_gate: impl FnOnce() -> Option<HandlerOutcome>,
    finish: impl FnOnce(Result<Value, ErrorBody>) -> HandlerOutcome,
) -> HandlerOutcome {
    // Connected Devices also binds routes for paired devices. Only its own
    // unscoped management route may send these alerts.
    let principal = route
        .filter(|route| route.management && !route.scoped && !route.harness.starts_with("fed-"))
        .and_then(|route| route.principal);
    if caller_permitted(principal) {
        if let Some(refusal) = breaker_gate() {
            return refusal;
        }
    }
    finish(
        prefrontal_base::heap_future::heap_future(|| {
            manager.dispatch_confirmation_push(principal, method, params)
        })
        .await,
    )
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Waiting {
    device: String,
    computer: String,
    computer_name: String,
    request_ref: String,
    expires_at_ms: i64,
    event_ms: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Ended {
    device: String,
    request_ref: String,
    event_ms: i64,
}

impl Waiting {
    fn collapse_id(&self) -> String {
        let mut hash = Sha256::new();
        hash.update(b"confirmation_waiting\0");
        hash.update((self.computer.len() as u64).to_be_bytes());
        hash.update(self.computer.as_bytes());
        hash.update(self.request_ref.as_bytes());
        format!("{:x}", hash.finalize())
    }

    fn plaintext(&self, collapse_id: &str) -> String {
        json!({
            "kind": "confirmation_waiting",
            "computer": self.computer,
            "computer_name": self.computer_name,
            "request_ref": self.request_ref,
            "expires_at_ms": self.expires_at_ms,
            "eventAtMs": self.event_ms,
            "notificationId": collapse_id,
        })
        .to_string()
    }
}

/// Order submits and withdrawals for a request without delaying the durable
/// end marker behind vault or network work. Stripes bound memory independently
/// of how many requests pass through the daemon.
pub(crate) struct ConfirmationPushLocks([Mutex<()>; 64]);

impl Default for ConfirmationPushLocks {
    fn default() -> Self {
        Self(std::array::from_fn(|_| Mutex::new(())))
    }
}

impl ConfirmationPushLocks {
    async fn lock(&self, device: &str, request_ref: &str) -> MutexGuard<'_, ()> {
        let mut hash = DefaultHasher::new();
        (device, request_ref).hash(&mut hash);
        self.0[hash.finish() as usize % self.0.len()].lock().await
    }
}

fn error(code: &str) -> ErrorBody {
    let message = match code {
        "caller_not_permitted" => "Only Connected Devices' own route may send or withdraw a waiting-confirmation alert.",
        "invalid_params" => "The alert request is malformed: device and request_ref must be 32 lowercase hex characters, computer 64, and expires_at_ms must be in the future and at most 300,000 ms ahead.",
        "store_error" => "Agent Coordination couldn't record this alert. Retry with the same request.",
        "device_unknown" => "No paired phone with this fingerprint can receive alerts.",
        "no_acknowledged_key" => "This phone hasn't acknowledged the computer's alert sender key, so it can't open the alert.",
        _ => "The alert request was refused.",
    };
    ErrorBody::new(code, message)
}

fn store_error(err: CoreStoreError) -> ErrorBody {
    eprintln!("[confirmation push] ledger operation failed: {err}");
    error("store_error")
}

fn outcome(status: &str, repeated: bool) -> Result<Value, ErrorBody> {
    match status {
        "device_unknown" | "no_acknowledged_key" => {
            let mut err = error(status);
            if repeated {
                err.detail = Some(json!({"already_sent": true}));
            }
            Err(err)
        }
        _ => Ok(json!({"status": status, "already_sent": repeated})),
    }
}

/// Exactly `len` lowercase hex characters: never a prefix, padding or another
/// case of the value Connected Devices holds.
fn is_lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// The computer's 32-byte pairing static key, as the phone already knows it.
fn is_pairing_key(computer: &str) -> bool {
    is_lower_hex(computer, 64)
}

/// `device` is the phone's Connected Devices fingerprint, the name
/// `callosum.push_targets_read` gives its push target; `request_ref` is
/// Connected Devices' keyed reference for the confirmation request.
fn validate_identity(device: &str, request_ref: &str) -> Result<(), ErrorBody> {
    if !is_lower_hex(device, 32) || !is_lower_hex(request_ref, 32) {
        return Err(error("invalid_params"));
    }
    Ok(())
}

fn stored_waiting(row: &ConfirmationPush) -> Result<Waiting, ErrorBody> {
    row.waiting_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .ok_or_else(|| error("store_error"))
}

fn waiting_status(row: &ConfirmationPush, now: i64) -> &str {
    if row.ended_event_ms.is_some() {
        "withdrawn"
    } else if row.waiting_outcome == "retry_scheduled" && row.expires_at_ms <= now {
        "not_sent"
    } else {
        &row.waiting_outcome
    }
}

fn preparation_status(err: ConfirmationPreparationError) -> &'static str {
    match err {
        ConfirmationPreparationError::DeviceUnknown => "device_unknown",
        ConfirmationPreparationError::NoAcknowledgedKey => "no_acknowledged_key",
        ConfirmationPreparationError::Retry => "retry_scheduled",
        ConfirmationPreparationError::NotSent => "not_sent",
    }
}

impl ManagerRuntime {
    pub async fn dispatch_confirmation_push(
        &self,
        principal: Option<&str>,
        method: &str,
        params: Value,
    ) -> Result<Value, ErrorBody> {
        self.dispatch_confirmation_push_at(principal, method, params, &crate::clock::now_ms)
            .await
    }

    async fn dispatch_confirmation_push_at(
        &self,
        principal: Option<&str>,
        method: &str,
        params: Value,
        now: &(dyn Fn() -> i64 + Sync),
    ) -> Result<Value, ErrorBody> {
        if !caller_permitted(principal) {
            return Err(error("caller_not_permitted"));
        }
        match method {
            WAITING => {
                let waiting =
                    serde_json::from_value(params).map_err(|_| error("invalid_params"))?;
                self.confirmation_waiting(waiting, now).await
            }
            ENDED => {
                let ended = serde_json::from_value(params).map_err(|_| error("invalid_params"))?;
                self.confirmation_ended(ended, now).await
            }
            _ => Err(error("invalid_params")),
        }
    }

    async fn confirmation_waiting(
        &self,
        waiting: Waiting,
        now: &(dyn Fn() -> i64 + Sync),
    ) -> Result<Value, ErrorBody> {
        let (device, request_ref) = (&waiting.device, &waiting.request_ref);
        validate_identity(device, request_ref)?;
        let _guard = self.confirmation_push_locks.lock(device, request_ref).await;
        if let Some(row) = self
            .store
            .confirmation_push(device, request_ref)
            .map_err(store_error)?
        {
            return outcome(waiting_status(&row, now()), true);
        }

        let start = now();
        if validate_confirmation_expiry(waiting.expires_at_ms, start).is_err()
            || !is_pairing_key(&waiting.computer)
            || waiting.plaintext(&waiting.collapse_id()).len() > MAX_PLAINTEXT_BYTES
        {
            return Err(error("invalid_params"));
        }
        let waiting_json = serde_json::to_string(&waiting).map_err(|_| error("invalid_params"))?;
        let inserted = self
            .store
            .queue_confirmation_push(
                device,
                request_ref,
                waiting.expires_at_ms,
                &waiting_json,
                start,
            )
            .map_err(store_error)?;
        if inserted {
            self.attempt_confirmation_waiting(&waiting, now).await?;
        }
        let row = self
            .store
            .confirmation_push(device, request_ref)
            .map_err(store_error)?
            .ok_or_else(|| error("store_error"))?;
        outcome(waiting_status(&row, now()), !inserted)
    }

    async fn attempt_confirmation_waiting(
        &self,
        waiting: &Waiting,
        now: &(dyn Fn() -> i64 + Sync),
    ) -> Result<(), ErrorBody> {
        let (device, request_ref) = (&waiting.device, &waiting.request_ref);
        let collapse_id = waiting.collapse_id();
        let kind = PushKind::ConfirmationWaiting {
            expires_at_ms: waiting.expires_at_ms,
        };
        let prepared = self
            .push_sender
            .prepare_confirmation(
                device,
                kind,
                &collapse_id,
                waiting.plaintext(&collapse_id).as_bytes(),
            )
            .await;
        let before_submit = now();
        let (mut status, delay) = match prepared {
            Err(err) => (preparation_status(err), None),
            Ok(submission) => {
                if !self
                    .store
                    .claim_confirmation_submit(device, request_ref, before_submit)
                    .map_err(store_error)?
                {
                    return Ok(());
                }
                let submit_at = now();
                if validate_confirmation_expiry(waiting.expires_at_ms, submit_at).is_err() {
                    return self
                        .store
                        .finish_confirmation_attempt(device, request_ref, "not_sent", submit_at)
                        .map_err(store_error);
                }
                match self
                    .push_sender
                    .submit_confirmation(device, submission, submit_at)
                    .await
                {
                    ConfirmationSubmitOutcome::Sent => ("sent", None),
                    ConfirmationSubmitOutcome::Retry { delay_ms } => ("retry_scheduled", delay_ms),
                    ConfirmationSubmitOutcome::NotSent => ("not_sent", None),
                    ConfirmationSubmitOutcome::Indeterminate => ("submit_indeterminate", None),
                }
            }
        };
        let next = now().saturating_add(delay.unwrap_or(RETRY_DELAY_MS).max(RETRY_DELAY_MS));
        if status == "retry_scheduled" && next >= waiting.expires_at_ms {
            status = "not_sent";
        }
        self.store
            .finish_confirmation_attempt(device, request_ref, status, next)
            .map_err(store_error)
    }

    async fn confirmation_ended(
        &self,
        ended: Ended,
        now: &(dyn Fn() -> i64 + Sync),
    ) -> Result<Value, ErrorBody> {
        let (device, request_ref) = (&ended.device, &ended.request_ref);
        validate_identity(device, request_ref)?;
        self.store
            .end_confirmation_push(device, request_ref, ended.event_ms, now())
            .map_err(store_error)?;

        let _guard = self.confirmation_push_locks.lock(device, request_ref).await;
        let row = self
            .store
            .confirmation_push(device, request_ref)
            .map_err(store_error)?
            .ok_or_else(|| error("store_error"))?;
        if let Some(status) = row.ended_outcome.as_deref() {
            return outcome(status, true);
        }
        outcome(
            self.finish_confirmation_end(device, request_ref, &row, now)
                .await?,
            false,
        )
    }

    // Called with the pair locked. Preparation may be interrupted and resumed,
    // but the durable outcome before submit prevents another uncertain send.
    async fn finish_confirmation_end(
        &self,
        device: &str,
        request_ref: &str,
        row: &ConfirmationPush,
        now: &(dyn Fn() -> i64 + Sync),
    ) -> Result<&'static str, ErrorBody> {
        let status = if matches!(
            row.waiting_outcome.as_str(),
            "sent" | "submit_indeterminate"
        ) {
            let waiting = stored_waiting(row)?;
            let collapse_id = waiting.collapse_id();
            let plaintext = json!({
                "kind": "retraction",
                "computer": waiting.computer,
                "request_ref": request_ref,
                "eventAtMs": row.ended_event_ms,
                "notificationId": collapse_id,
            })
            .to_string();
            match self
                .push_sender
                .prepare_confirmation(
                    device,
                    PushKind::ConfirmationRetraction,
                    &collapse_id,
                    plaintext.as_bytes(),
                )
                .await
            {
                Err(err) => match preparation_status(err) {
                    "retry_scheduled" => "not_sent",
                    status => status,
                },
                Ok(submission) => {
                    self.store
                        .set_confirmation_end_outcome(device, request_ref, "submit_indeterminate")
                        .map_err(store_error)?;
                    match self
                        .push_sender
                        .submit_confirmation(device, submission, now())
                        .await
                    {
                        ConfirmationSubmitOutcome::Sent => "withdrawn",
                        ConfirmationSubmitOutcome::Retry { .. }
                        | ConfirmationSubmitOutcome::NotSent => "not_sent",
                        ConfirmationSubmitOutcome::Indeterminate => "submit_indeterminate",
                    }
                }
            }
        } else {
            "not_sent"
        };
        self.store
            .set_confirmation_end_outcome(device, request_ref, status)
            .map_err(store_error)?;
        Ok(status)
    }

    pub(crate) fn spawn_phone_push_redispatch(self: &Arc<Self>, now: i64) {
        self.spawn_push_redispatch(now);
        self.spawn_confirmation_push_redispatch();
        self.spawn_sender_key_care(now);
    }

    fn spawn_confirmation_push_redispatch(self: &Arc<Self>) {
        if self
            .confirmation_push_redispatch_in_flight
            .swap(true, Ordering::SeqCst)
        {
            return;
        }
        let runtime = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(err) = runtime
                .redispatch_confirmation_pushes(&crate::clock::now_ms)
                .await
            {
                eprintln!("[confirmation push] redispatch failed: {}", err.code);
            }
            runtime
                .confirmation_push_redispatch_in_flight
                .store(false, Ordering::SeqCst);
        });
    }

    async fn redispatch_confirmation_pushes(
        &self,
        now: &(dyn Fn() -> i64 + Sync),
    ) -> Result<(), ErrorBody> {
        let tick = now();
        self.store
            .prune_confirmation_pushes(tick)
            .map_err(store_error)?;
        for (device, request_ref) in self
            .store
            .due_confirmation_pushes(tick, DUE_BATCH)
            .map_err(store_error)?
        {
            let _guard = self
                .confirmation_push_locks
                .lock(&device, &request_ref)
                .await;
            let Some(row) = self
                .store
                .confirmation_push(&device, &request_ref)
                .map_err(store_error)?
            else {
                continue;
            };
            let check = now();
            if row.ended_event_ms.is_some()
                && row.ended_outcome.is_none()
                && matches!(
                    row.waiting_outcome.as_str(),
                    "sent" | "submit_indeterminate"
                )
                && row.expires_at_ms > check
            {
                self.finish_confirmation_end(&device, &request_ref, &row, now)
                    .await?;
            } else if waiting_status(&row, check) == "retry_scheduled"
                && row.next_attempt_ms <= check
            {
                self.attempt_confirmation_waiting(&stored_waiting(&row)?, now)
                    .await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

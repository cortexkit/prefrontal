//! Settle existing core intents from harness terminal callbacks. The harness
//! owns delivery admission and history checks; core stores only the intent outcome.
use crate::{effects::row_to_intent, AlfonsoCoreStore};
use rusqlite::{params, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

// A callback carries its outbox sequence, recipient, admitted delivery request,
// terminal state, timestamps, and optional host encoding/message/part metadata.
// Mirror the harness ledger's serde shapes, ignoring other unknown object fields
// so additive contract changes remain readable. Examples and external source
// revisions are documented in harness_delivery/fixtures.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Callback {
    pub sequence: i64,
    pub recipient: CallbackRecipient,
    pub receipt: Receipt,
    pub resolution: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "recipient", rename_all = "snake_case")]
pub enum CallbackRecipient {
    Core {
        effect_id: String,
    },
    Provider {
        provider: String,
        delivery_id: String,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Receipt {
    pub request: DeliveryRequest,
    pub state: ReceiptState,
    pub accepted_at: u64,
    pub hold_deadline: u64,
    pub updated_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_metadata: Option<Value>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeliveryRequest {
    pub delivery_id: String,
    pub session: String,
    pub class: DeliveryClass,
    pub origin: DeliveryOrigin,
    pub text: String,
    pub caller: DeliveryCaller,
    pub hold_limit: Option<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryClass {
    Steer,
    Queue,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryOrigin {
    Person,
    SystemNotice,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "caller", rename_all = "snake_case")]
pub enum DeliveryCaller {
    Core,
    Provider {
        provider: String,
        delivery_id: String,
        scope: String,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ReceiptState {
    Accepted,
    HandedToHost,
    Landed {
        via: LandedVia,
        evidence: LandedEvidence,
    },
    NotSent {
        reason: NotSentReason,
    },
    OutcomeUnknown,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LandedVia {
    Native,
    Emulated,
    InterruptRestart,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "evidence", rename_all = "snake_case")]
pub enum LandedEvidence {
    HostHistory { message_id: String },
    EmulatedProviderCompletion { request_id: String },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum NotSentReason {
    RecheckUnavailable,
    NoLongerCurrent,
    /// The project's primary agent (the “head”) can interrupt a turn, withdrawing this delivery before the host sends it.
    WithdrawnByInterrupt,
    /// The host exited before it could confirm that this delivery landed.
    HostExitedBeforeLanding,
    AdapterRefused {
        refusal: DeliverError,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliverError {
    SteerUnsupported,
    QueueUnsupported,
    StartTurnIdleUnsupported,
    SystemNoticeUnsupported,
    HostBusy,
    SessionGone,
    NotAdmitted,
    DeliveryIdReuse,
    TransportUnavailable,
    OutcomeUnknown,
}
#[derive(Debug)]
pub struct ReceiptError {
    pub code: &'static str,
    pub message: String,
}
impl ReceiptError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

// Remember the first terminal callback and its optional resolution by sequence,
// state name, and content digest, so duplicates cannot change an intent twice.
// Do not copy the full receipt: the harness owns admission/retry metadata and
// checks the host's history to establish whether a delivery actually landed.
#[derive(Serialize, Deserialize)]
struct Applied {
    sequence: i64,
    digest: String,
    state: String,
}
#[derive(Serialize, Deserialize)]
struct Checkpoint {
    request_digest: String,
    first: Applied,
    resolution: Option<Applied>,
}
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn state_name(state: &ReceiptState) -> &'static str {
    match state {
        ReceiptState::Accepted => "accepted",
        ReceiptState::HandedToHost => "handed_to_host",
        ReceiptState::Landed { .. } => "landed",
        ReceiptState::NotSent { .. } => "not_sent",
        ReceiptState::OutcomeUnknown => "outcome_unknown",
    }
}
pub(crate) fn payload_text(payload: &Value) -> Option<String> {
    if let Some(text) = payload.get("composed_text").and_then(Value::as_array) {
        return text
            .iter()
            .map(|v| v.as_str().map(str::to_owned))
            .collect::<Option<Vec<_>>>()
            .map(|v| v.join("\n"));
    }
    let parts = payload.get("parts")?.as_array()?;
    let text = parts
        .iter()
        .filter(|p| p.get("type").and_then(Value::as_str) == Some("text"))
        .map(|p| p.get("text")?.as_str().map(str::to_owned))
        .collect::<Option<Vec<_>>>()?;
    (!text.is_empty()).then(|| text.join("\n"))
}

impl AlfonsoCoreStore {
    pub fn settle_harness_delivery(
        &self,
        callback: Callback,
        now: i64,
    ) -> Result<(), ReceiptError> {
        let CallbackRecipient::Core { effect_id } = &callback.recipient else {
            return Err(ReceiptError::new(
                "conflicting_receipt",
                "core requires a core callback recipient",
            ));
        };
        if callback.sequence <= 0 || *effect_id != callback.receipt.request.delivery_id {
            return Err(ReceiptError::new(
                "conflicting_receipt",
                "callback identity does not match its receipt",
            ));
        }
        let mut canonical = callback.clone();
        canonical.sequence = 0;
        let callback_digest = digest(
            &serde_json::to_vec(&canonical)
                .map_err(|e| ReceiptError::new("conflicting_receipt", e.to_string()))?,
        );
        let request_digest = digest(
            &serde_json::to_vec(&callback.receipt.request)
                .map_err(|e| ReceiptError::new("conflicting_receipt", e.to_string()))?,
        );
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
            let intent = tx.query_row("SELECT * FROM effect_intent WHERE effect_id=?1", [effect_id], row_to_intent).optional()?;
            let Some(intent) = intent else {
                let retained: Option<Option<String>> = tx.query_row("SELECT harness_callback_checkpoint FROM effect_intent_tombstone WHERE effect_id=?1", [effect_id], |r| r.get(0)).optional()?;
                if let Some(retained) = retained {
                    if let Some(raw) = retained {
                        let stored: Checkpoint = serde_json::from_str(&raw).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                        if stored.request_digest == request_digest && (stored.first.digest == callback_digest || stored.resolution.as_ref().is_some_and(|r| r.digest == callback_digest)) {
                            return Ok(Ok(()));
                        }
                    }
                    return Ok(Err(ReceiptError::new("conflicting_receipt", "intent is already retired and retained only as a tombstone")));
                }
                return Ok(Err(ReceiptError::new("unknown_effect", effect_id.clone())));
            };
            // New effects do not store frozen params; receipt validation still honors earlier snapshots.
            let (frozen, checkpoint): (Option<String>, Option<String>) = tx.query_row(
                "SELECT host_effect_params_json,harness_callback_checkpoint FROM effect_intent WHERE effect_id=?1", [effect_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let mut checkpoint: Option<Checkpoint> = checkpoint.map(|raw| serde_json::from_str(&raw)).transpose()
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            if let Some(stored) = &checkpoint {
                if stored.request_digest != request_digest { return Ok(Err(ReceiptError::new("conflicting_receipt", "delivery request changed"))) }
                if stored.first.digest == callback_digest || stored.resolution.as_ref().is_some_and(|r| r.digest == callback_digest) {
                    return Ok(Ok(()));
                }
                let last = stored.resolution.as_ref().unwrap_or(&stored.first);
                if callback.sequence < last.sequence || matches!(callback.receipt.state, ReceiptState::Accepted | ReceiptState::HandedToHost)
                    || (last.state == "landed" && !matches!(callback.receipt.state, ReceiptState::Landed { .. })) {
                    return Ok(Err(ReceiptError::new("backwards_transition", "callback cannot move a settled delivery backwards")));
                }
                if callback.sequence == last.sequence || !callback.resolution || last.state != "outcome_unknown" || stored.resolution.is_some() {
                    return Ok(Err(ReceiptError::new("conflicting_receipt", "delivery already has a terminal callback")));
                }
            } else {
                if crate::effects::effect_body_cleared_conn(&tx, effect_id)? {
                    return Ok(Err(ReceiptError::new(crate::relay_record::RESULT_NO_LONGER_HELD, "result no longer held")));
                }
                if callback.resolution { return Ok(Err(ReceiptError::new("backwards_transition", "resolution requires an earlier outcome_unknown callback"))) }
                let payload: Value = serde_json::from_str(&intent.payload_json).unwrap_or(Value::Null);
                let frozen: Option<Value> = frozen.and_then(|s| serde_json::from_str(&s).ok());
                let text = frozen.as_ref().and_then(|p| p.get("payload")).and_then(payload_text).or_else(|| payload_text(&payload));
                if intent.target_session.as_deref() != Some(&callback.receipt.request.session)
                    || !matches!(callback.receipt.request.caller, DeliveryCaller::Core)
                    || text.as_deref().map(|text| digest(text.as_bytes())) != Some(digest(callback.receipt.request.text.as_bytes())) {
                    return Ok(Err(ReceiptError::new("conflicting_receipt", "receipt text or target differs from the issued delivery")));
                }
                // A callback cannot revise a delivery that another path already settled.
                if matches!(intent.status, prefrontal_core::effects::types::EffectStatus::Completed | prefrontal_core::effects::types::EffectStatus::Terminal) {
                    return Ok(Err(ReceiptError::new("conflicting_receipt", "intent already settled without this callback")));
                }
            }
            let (status, error, settled) = match &callback.receipt.state {
                ReceiptState::Landed { via, evidence } => {
                    let valid = match evidence {
                        LandedEvidence::HostHistory { message_id } => !message_id.is_empty(),
                        LandedEvidence::EmulatedProviderCompletion { request_id } => !callback.resolution && matches!(via, LandedVia::Emulated) && !request_id.is_empty(),
                    };
                    if !valid { return Ok(Err(ReceiptError::new("conflicting_receipt", "landing evidence does not support this transition"))) }
                    ("completed", None, Some(now))
                }
                ReceiptState::NotSent {
                    reason: NotSentReason::HostExitedBeforeLanding,
                } if callback.resolution => (
                    "terminal",
                    Some("host_exited_before_landing".to_owned()),
                    Some(now),
                ),
                ReceiptState::NotSent { reason } if !callback.resolution => {
                    let reason = match reason {
                        NotSentReason::RecheckUnavailable => "recheck_unavailable".to_owned(),
                        NotSentReason::NoLongerCurrent => "no_longer_current".to_owned(),
                        NotSentReason::WithdrawnByInterrupt => "withdrawn_by_interrupt".to_owned(),
                        NotSentReason::HostExitedBeforeLanding => {
                            "host_exited_before_landing".to_owned()
                        }
                        NotSentReason::AdapterRefused { refusal } => serde_json::to_value(refusal).unwrap().as_str().unwrap().to_owned(),
                    };
                    // A harness not-sent callback is final for this ID, unlike a
                    // transient provider not-sent result that core may re-arm.
                    ("terminal", Some(reason), Some(now))
                }
                ReceiptState::OutcomeUnknown if !callback.resolution => ("outcome_unknown", None, None),
                _ => return Ok(Err(ReceiptError::new("backwards_transition", "only terminal callbacks and history-backed landing resolutions are accepted"))),
            };
            let applied = Applied { sequence: callback.sequence, digest: callback_digest, state: state_name(&callback.receipt.state).into() };
            if let Some(stored) = &mut checkpoint { stored.resolution = Some(applied); }
            else { checkpoint = Some(Checkpoint { request_digest, first: applied, resolution: None }); }
            let result = if let Some(metadata) = &callback.receipt.host_metadata {
                // Transport metadata does not determine request identity or core
                // policy. Preserve it as opaque outcome data and in the callback
                // digest without interpreting encoding or message/part identifiers.
                let mut state = serde_json::to_value(&callback.receipt.state).unwrap();
                state["host_metadata"] = metadata.clone();
                state.to_string()
            } else {
                serde_json::to_string(&callback.receipt.state).unwrap()
            };
            tx.execute("UPDATE effect_intent SET status=?2,result_json=?3,error_code=?4,error_json=NULL,terminal_reason=?4,settled_at=?5,
                next_reconcile_at=NULL,reconcile_deadline=NULL,host_queued_at=NULL,owner_held_since=NULL,owner_held_directory=NULL,
                hold_reason=NULL,hold_recheck_at=NULL,harness_callback_checkpoint=?6
                WHERE effect_id=?1", params![effect_id,status,result,error,settled,serde_json::to_string(&checkpoint).unwrap()])?;
            if let ReceiptState::Landed { evidence: LandedEvidence::HostHistory { message_id }, .. } = &callback.receipt.state {
                crate::phone_message::record_landing(&tx, effect_id, message_id)?;
            }
            tx.commit()?;
            Ok(Ok(()))
        }).map_err(|e| ReceiptError::new("store_error", e.to_string()))?
    }
}

#[cfg(test)]
mod tests;

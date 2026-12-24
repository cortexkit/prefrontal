use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::CatalogPolicy;
use crate::llm_runner_consumer::{
    run_status_params, LlmRunnerConsumer, LlmRunnerConsumerError, LlmRunnerDeliveredAs,
    LlmRunnerLineageRunState, LlmRunnerRunAwaits, LlmRunnerRunResultWithAwaits, LlmRunnerSendReply,
    LlmRunnerSendResponse, RunStatusEnvelope, OP_RUN_STATUS, OP_SESSION_SEND,
};

const CODE: &str = "catalog_withdrawn";

/// A caller-recorded send, including any runner-confirmed correlation known
/// before the read. A run merely targeted by the request is not correlation.
/// Use the ID actually dispatched (for example, the text send's ID after a
/// photo send was refused).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogSend {
    pub session_id: String,
    pub send_id: String,
    pub submission_id: Option<String>,
    pub run_id: Option<String>,
}

impl CatalogSend {
    fn is_named(&self) -> bool {
        !self.session_id.is_empty() && !self.send_id.is_empty()
    }

    pub(super) fn is_same_send(&self, other: &Self) -> bool {
        self.is_named() && self.session_id == other.session_id && self.send_id == other.send_id
    }

    pub(super) fn matches_reply(&self, status_for: &Self, reply: &LlmRunnerSendReply) -> bool {
        let fields = &reply.correlation;
        self.is_same_send(status_for)
            && !fields.malformed
            && uncontradicted(Some(&self.send_id), fields.send_id.as_deref())
            && uncontradicted(Some(&self.session_id), fields.session_id.as_deref())
            && uncontradicted(
                self.submission_id.as_deref(),
                fields.submission_id.as_deref(),
            )
    }
}

fn uncontradicted(expected: Option<&str>, observed: Option<&str>) -> bool {
    expected.zip(observed).is_none_or(|(a, b)| a == b)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogCause {
    /// There is no full run from which to read the cause.
    Unobserved,
    Withdrawn,
    ModelListReplaced,
    TrustRecordUnreadable,
    Other(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CatalogProof {
    Direct {
        code: String,
        message: String,
        detail: Option<Value>,
    },
    Queued {
        receipt: CatalogSend,
        reason: String,
    },
    StartedTurn {
        delivered_ref: String,
        submission_id: Option<String>,
    },
}

impl CatalogProof {
    pub fn spends_send_id(&self) -> bool {
        !matches!(self, Self::Direct { .. })
    }
}

/// Evidence for one blocked send or one stopped turn. Construct it through
/// the enabled policy after reading the actual reply, not a local verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogBlock {
    pub(super) send: CatalogSend,
    pub(super) proof: CatalogProof,
    pub(super) cause: CatalogCause,
    pub(super) completed_steps: Option<u64>,
}

impl CatalogBlock {
    pub fn send(&self) -> &CatalogSend {
        &self.send
    }

    pub fn proof(&self) -> &CatalogProof {
        &self.proof
    }

    pub fn cause(&self) -> &CatalogCause {
        &self.cause
    }

    pub fn completed_steps(&self) -> Option<u64> {
        self.completed_steps
    }
}

/// Facts from a full, correlated per-run read. Short views can signal that a
/// read is needed, but cannot provide the cause or prove progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogRun {
    pub(super) session_id: String,
    pub(super) run_id: String,
    pub(super) state: Option<LlmRunnerLineageRunState>,
    pub(super) completed_steps: Option<u64>,
    cause: Option<CatalogCause>,
}

impl CatalogRun {
    pub fn completed_steps(&self) -> Option<u64> {
        self.completed_steps
    }

    pub fn withdrawal_cause(&self) -> Option<&CatalogCause> {
        self.cause.as_ref()
    }
}

impl CatalogPolicy {
    /// Whether a run's `provider_code` names the withdrawal and holds can be taken.
    /// A session head or a run event carries the code without the cause or the
    /// progress, so read the run's full status before holding or continuing it.
    pub fn observes_run_code(&self, provider_code: Option<&str>) -> bool {
        provider_code == Some(CODE) && self.takes_holds()
    }

    /// Check correlation before treating a status reply, including `unknown`,
    /// as an outcome for the recorded send. This is not a delivery verdict.
    pub fn status_matches(
        &self,
        sent: &CatalogSend,
        status_for: &CatalogSend,
        reply: &LlmRunnerSendReply,
    ) -> bool {
        sent.matches_reply(status_for, reply)
            && uncontradicted(
                sent.run_id.as_deref(),
                turn_run(reply).or(reply.correlation.run_id.as_deref()),
            )
    }

    /// Use only on the error returned by the actual `session.send` dispatch.
    /// In particular, never pass a failed run converted to a module error.
    /// `None` also when no hold can be taken.
    pub fn direct_send_refusal(
        &self,
        sent: &CatalogSend,
        error: &LlmRunnerConsumerError,
    ) -> Option<CatalogBlock> {
        let LlmRunnerConsumerError::Module {
            method,
            code,
            message,
            detail,
        } = error
        else {
            return None;
        };
        (method == OP_SESSION_SEND)
            .then(|| self.direct_error_body(sent, code, message, detail.as_ref()))
            .flatten()
    }

    /// Like `direct_send_refusal`, for a port that returns the original RPC
    /// error body rather than the consumer's error type.
    pub fn direct_session_send_error(
        &self,
        sent: &CatalogSend,
        body: &subc_protocol::ErrorBody,
    ) -> Option<CatalogBlock> {
        self.direct_error_body(sent, &body.code, &body.message, body.detail.as_ref())
    }

    fn direct_error_body(
        &self,
        sent: &CatalogSend,
        code: &str,
        message: &str,
        detail: Option<&Value>,
    ) -> Option<CatalogBlock> {
        if code != CODE || !sent.is_named() || !self.takes_holds() {
            return None;
        }
        Some(CatalogBlock {
            send: sent.clone(),
            proof: CatalogProof::Direct {
                code: code.to_owned(),
                message: message.to_owned(),
                detail: detail.cloned(),
            },
            cause: CatalogCause::Unobserved,
            completed_steps: None,
        })
    }

    /// Use a reply from `session.send_status`. `status_for` names the route
    /// and send queried, not IDs inferred from the reply or current head. This
    /// is evidence only: ask `takes_holds` before holding anything on it.
    pub fn queued_refusal(
        &self,
        sent: &CatalogSend,
        status_for: &CatalogSend,
        reply: &LlmRunnerSendReply,
    ) -> Option<CatalogBlock> {
        let LlmRunnerSendResponse::NotDelivered { reason } = &reply.response else {
            return None;
        };
        if reason != CODE
            || !reply.correlation.explicit_not_delivered
            || !self.status_matches(sent, status_for, reply)
        {
            return None;
        }
        let receipt = CatalogSend {
            session_id: status_for.session_id.clone(),
            send_id: status_for.send_id.clone(),
            submission_id: reply.correlation.submission_id.clone(),
            run_id: reply.unreceipted_run_id.clone(),
        };
        Some(CatalogBlock {
            send: CatalogSend {
                submission_id: receipt
                    .submission_id
                    .clone()
                    .or_else(|| sent.submission_id.clone()),
                run_id: receipt.run_id.clone().or_else(|| sent.run_id.clone()),
                ..sent.clone()
            },
            proof: CatalogProof::Queued {
                receipt,
                reason: reason.clone(),
            },
            cause: CatalogCause::Unobserved,
            completed_steps: None,
        })
    }

    /// Correlate a caller-recorded send's exact turn receipt with the full
    /// run. A step receipt, or a run alone, authorizes no continuation.
    pub fn stopped_turn(
        &self,
        sent: &CatalogSend,
        status_for: &CatalogSend,
        reply: &LlmRunnerSendReply,
        run: &CatalogRun,
    ) -> Option<CatalogBlock> {
        let cause = run.cause.clone()?;
        if run.session_id != sent.session_id || !self.status_matches(sent, status_for, reply) {
            return None;
        }
        let delivered_ref = turn_run(reply)?;
        if delivered_ref != run.run_id {
            return None;
        }
        Some(CatalogBlock {
            send: CatalogSend {
                submission_id: reply
                    .correlation
                    .submission_id
                    .clone()
                    .or_else(|| sent.submission_id.clone()),
                run_id: Some(delivered_ref.to_owned()),
                ..sent.clone()
            },
            proof: CatalogProof::StartedTurn {
                delivered_ref: delivered_ref.to_owned(),
                submission_id: reply.correlation.submission_id.clone(),
            },
            cause,
            completed_steps: run.completed_steps,
        })
    }

    /// Decode facts from a full `run.status` response to a read by run ID.
    /// The status may omit `run_id`; if present it must match the request.
    pub fn full_run_status(
        &self,
        session_id: &str,
        requested_run: &str,
        status: &RunStatusEnvelope,
    ) -> Option<CatalogRun> {
        let awaits = status
            .awaits
            .as_ref()
            .and_then(|v| LlmRunnerRunAwaits::deserialize(v).ok());
        full_run(
            session_id,
            requested_run,
            status.run_id.as_deref(),
            status.state,
            status.error.as_ref(),
            awaits.as_ref(),
            status.usage.as_ref(),
        )
    }

    pub fn full_run_result(
        &self,
        session_id: &str,
        requested_run: &str,
        read: &LlmRunnerRunResultWithAwaits,
    ) -> Option<CatalogRun> {
        let result = &read.result;
        full_run(
            session_id,
            requested_run,
            Some(&result.run_id),
            Some(result.state),
            result.error.as_ref(),
            read.awaits.as_ref(),
            result.usage.as_ref(),
        )
    }

    /// Read the actual per-run status, without merging it with a short view
    /// or replacing explicit usage with session metadata.
    pub async fn read_full_run_status(
        &self,
        consumer: &LlmRunnerConsumer,
        root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        run_id: &str,
    ) -> Result<Option<CatalogRun>, LlmRunnerConsumerError> {
        let status: RunStatusEnvelope = consumer
            .call_typed_in(
                root,
                session,
                scope,
                OP_RUN_STATUS,
                run_status_params(Some(run_id)),
            )
            .await?;
        Ok(self.full_run_status(session, run_id, &status))
    }
}

pub(super) fn turn_run(reply: &LlmRunnerSendReply) -> Option<&str> {
    if reply.delivered != Some(LlmRunnerDeliveredAs::Turn) || reply.correlation.malformed {
        return None;
    }
    if !matches!(
        reply.response,
        LlmRunnerSendResponse::Active { .. }
            | LlmRunnerSendResponse::Paused { .. }
            | LlmRunnerSendResponse::Finished { .. }
    ) {
        return None;
    }
    reply
        .correlation
        .delivered_ref
        .as_deref()
        .filter(|id| !id.is_empty())
}

fn full_run(
    session_id: &str,
    requested_run: &str,
    reported_run: Option<&str>,
    state: Option<LlmRunnerLineageRunState>,
    error: Option<&Value>,
    awaits: Option<&LlmRunnerRunAwaits>,
    usage: Option<&Value>,
) -> Option<CatalogRun> {
    if session_id.is_empty()
        || requested_run.is_empty()
        || !uncontradicted(Some(requested_run), reported_run)
    {
        return None;
    }
    let cause = error
        .filter(|error| {
            state == Some(LlmRunnerLineageRunState::Error)
                && error["provider_code"].as_str() == Some(CODE)
                && error["class"].as_str() == Some("transient")
                && awaits.is_some_and(|awaits| awaits.party == "caller")
        })
        .map(|error| match error.get("cause") {
            None => CatalogCause::Withdrawn,
            Some(cause) => match cause.as_str() {
                Some("model_list_replaced") => CatalogCause::ModelListReplaced,
                Some("trust_record_unreadable") => CatalogCause::TrustRecordUnreadable,
                Some(other) => CatalogCause::Other(other.to_owned()),
                None => CatalogCause::Unobserved,
            },
        });
    Some(CatalogRun {
        session_id: session_id.to_owned(),
        run_id: requested_run.to_owned(),
        state,
        completed_steps: usage.and_then(|usage| usage["steps"].as_u64()),
        cause,
    })
}

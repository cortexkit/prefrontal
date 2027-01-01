use async_trait::async_trait;

use cortexkit_role_llm_runner::errors;
use prefrontal_base::harness_move::ports::FirstSendReceipt;
use prefrontal_core_store::runner_head::switch_harness::app::first_send_is_pending;

use super::*;
use crate::llm_runner_consumer::refusal_rule;

#[async_trait]
impl ModelRunner for Clients {
    async fn release(&self, _: &str, destination: &Chat) -> CallResult<Answer<Release, Refused>> {
        decode_release(
            self.call(BROCA, identity(destination), "session.release", json!({}))
                .await?,
        )
    }
}

impl Clients {
    /// Call the new session of a switch on the route of its staged binding, so
    /// that the head's scope stamps its owner before the head lives there.
    pub(super) async fn call_staged(
        &self,
        switch_id: &str,
        destination: &Chat,
        method: &str,
        params: Value,
    ) -> CallResult<WireReply> {
        let binding = self
            .runtime
            .store
            .app_runner_head_switch(switch_id)
            .map_err(|error| CallFailure::transport("store_error", error.to_string(), true))?
            .filter(|row| row.scope_staged)
            .and_then(|row| row.destination)
            .filter(|binding| {
                binding.runner_module == destination.runner
                    && binding.harness == destination.harness
                    && binding.native_session == destination.session
            })
            .ok_or_else(|| {
                CallFailure::transport(
                    "destination_not_staged",
                    "the switch's destination isn't staged yet",
                    true,
                )
            })?;
        let (port, _) = tokio::time::timeout(
            CALL_TIMEOUT,
            self.runtime.staged_runner_port(&binding, true),
        )
        .await
        .map_err(|_| {
            CallFailure::transport(
                "timeout",
                "opening the staged destination route timed out",
                true,
            )
        })?
        .map_err(|error| CallFailure::transport("staged_route_unavailable", error.message, true))?;
        let reply = port
            .request_staged_history(method, body(method, params)?, options(method))
            .await;
        WireReply::from_call(reply)
    }
}

fn identity(destination: &Chat) -> BindIdentity {
    BindIdentity::new(&destination.harness, &destination.session)
}

pub(super) fn installed_view(result: Value) -> CallResult<()> {
    result["version"]
        .as_u64()
        .ok_or(CallFailure::UnreadableReply)?;
    text(&result["checksum"])?;
    Ok(())
}

pub(super) fn decode_release(reply: WireReply) -> CallResult<Answer<Release, Refused>> {
    reply.answer(
        |result| match result["state"].as_str() {
            Some("pending") => Ok(Release::Pending),
            Some("deleted") => Ok(Release::Deleted),
            Some("absent") => Ok(Release::Absent),
            _ => Err(CallFailure::UnreadableReply),
        },
        |_| None,
    )
}

pub(crate) fn decode_start_send(
    result: Result<Value, subc_protocol::ErrorBody>,
) -> CallResult<Answer<FirstSendReceipt, Refused>> {
    let reply = match result {
        Err(error)
            if matches!(
                error.code.as_str(),
                "session_moving" | "move_model_mismatch" | errors::PLAN_STALE
            ) =>
        {
            return Ok(Answer::Refused(Refused {
                code: error.code,
                message: error.message,
            }));
        }
        result => result.map_err(start_failure)?,
    };
    decode_first_send_receipt(reply, false).map(Answer::Accepted)
}

pub(crate) fn decode_start_send_status(
    result: Result<Value, subc_protocol::ErrorBody>,
) -> CallResult<FirstSendReceipt> {
    decode_first_send_receipt(result.map_err(start_failure)?, true)
}

fn decode_first_send_receipt(reply: Value, following: bool) -> CallResult<FirstSendReceipt> {
    use crate::inbox::runner_head::{awaiting_delivery_receipt, verdict, Verdict};

    // A message that waits for a person can wait for days. The chat exists by then, and the
    // person may have to wake the Fonso or change its model, which an open switch forbids.
    let asleep = crate::llm_runner_consumer::RunnerSendWait::from_pending(&reply)
        .is_some_and(|wait| wait.is_sleep());
    if asleep || (following && reply["state"] == "paused") {
        return Ok(FirstSendReceipt::Landed(json!({"state": "held"})));
    }
    if first_send_is_pending(&reply) || (following && awaiting_delivery_receipt(&reply)) {
        return Ok(FirstSendReceipt::Pending);
    }
    if reply["delivered"]
        .get("as")
        .is_some_and(|kind| !matches!(kind.as_str(), Some("step" | "turn")))
    {
        return Err(CallFailure::UnreadableReply);
    }
    let proves_non_delivery = reply["state"] == "not_delivered"
        && reply["reason"]
            .as_str()
            .is_some_and(|reason| !reason.is_empty())
        && reply.get("delivered").is_none();
    let reply = Ok(reply);
    match verdict(&reply) {
        Verdict::Landed => reply
            .map(FirstSendReceipt::Landed)
            .map_err(|_| CallFailure::UnreadableReply),
        Verdict::Refused(message) if proves_non_delivery => {
            Ok(FirstSendReceipt::NotDelivered(message))
        }
        _ => Err(CallFailure::UnreadableReply),
    }
}

/// Whether a start refused with `error` may pass when the same request is sent
/// again. None of these refusals wrote anything. The runners also ask for a
/// repeat after `host_unavailable`, although the contract doesn't repeat it by
/// itself. A program that the person switched off is on again when they want it.
fn refused_for_now(error: &subc_protocol::ErrorBody) -> bool {
    let detail = error.detail.as_ref();
    errors::is_retryable_with_detail(&error.code, detail)
        || refusal_rule::retryable_refusal_code(&error.code)
        || error.code == errors::HOST_UNAVAILABLE
        || refusal_rule::switched_off(error)
        || detail.is_some_and(|detail| {
            detail["retry_after_ms"].is_number()
                || detail["class"] == errors::TRANSIENT
                || detail["retryable"] == true
        })
}

pub(crate) fn start_failure(error: subc_protocol::ErrorBody) -> CallFailure {
    match error.code.as_str() {
        "runner_head_reply_invalid" | "runner_head_broca_describe_invalid" | "invalid_reply" => {
            CallFailure::UnreadableReply
        }
        "runner_head_not_sent" | "entorhinal_unavailable" => CallFailure::Transport {
            code: "not_sent",
            owner_code: Some(error.code),
            message: error.message,
            before_dispatch: true,
        },
        "runner_head_outcome_unknown" | "transport_failure" | "timeout" => CallFailure::Transport {
            code: "transport",
            owner_code: Some(error.code),
            message: error.message,
            before_dispatch: false,
        },
        _ if refusal_rule::daemon_route_refusal("", &error.code) => {
            CallFailure::route_refused(error.code, error.message)
        }
        _ if refused_for_now(&error) => CallFailure::RefusedForNow {
            resets_at_ms: crate::routing_wait::refusal_account_wait(
                &error.code,
                error.detail.as_ref(),
                crate::clock::now_ms(),
                0,
            )
            .and_then(|wait| wait.provider_resets_at_ms),
            code: error.code,
            message: error.message,
        },
        _ => CallFailure::OwnerRefused {
            code: error.code,
            message: error.message,
        },
    }
}

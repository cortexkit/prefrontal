//! Deletes an earlier part of a chat that no longer fits it, for a person who pressed for exactly
//! that in an app. Such parts come from restores of old backups, and a runner lets only the
//! chat's owner delete one (`kept_parts` in the llm-runner contract), so Chat Views asks here.

use cortexkit_role_llm_runner::ops::SESSION_KEPT_PART_DROP;
use cortexkit_role_user_commands as wire;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::CallError;
use subc_protocol::ErrorBody;

use prefrontal_base::llm_runner_consumer::{
    refusal_rule::daemon_route_refusal, LlmRunnerConsumerError,
};
use prefrontal_core::manager::substrate::WorkerPlacement;

use crate::app_operation::quick_sessions::live::QuickRuntime;
use crate::management_request::Request;
use crate::{error_body_outcome, CoreState, HandlerOutcome};

use super::{admit, decode, response, store_error, unavailable};

pub(crate) const OP: &str = "chat.kept_part_drop";
pub(crate) const CAPABILITY: &str = "kept-part-drop/v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Drop {
    /// The session that the part belongs to, which may be one that the chat has left.
    session: wire::SessionRef,
    part: String,
    caller: wire::Caller,
}

pub(crate) async fn serve(request: Request<'_>) -> HandlerOutcome {
    if let Err(error) = admit(request.route_context.as_ref()) {
        return error_body_outcome(error);
    }
    if request.state.breaker.is_some() {
        return error_body_outcome(unavailable());
    }
    match drop_part(&request.state, request.envelope.params).await {
        Ok(reply) => response(&reply),
        Err(error) => error_body_outcome(error),
    }
}

async fn drop_part(state: &CoreState, params: Value) -> Result<Value, ErrorBody> {
    let request: Drop = decode(params)?;
    let SessionNames {
        runner,
        harness,
        session,
    } = names(&request)?;
    let call = json!({"part": request.part});
    // The chat's current session is called under its scope. A session that the chat has left has
    // none any more; the runner knows its owner by our route.
    let head = state
        .store
        .chat_command_head(runner, harness, session)
        .map_err(store_error)?;
    let (agent, result) = if let Some((agent, _)) = head {
        let reply = state
            .manager
            .call_runner_head_session(
                &agent,
                runner,
                harness,
                session,
                SESSION_KEPT_PART_DROP,
                call,
            )
            .await
            .map_err(refused);
        (Some(agent), reply)
    } else if let Some(row) = state
        .store
        .chat_command_quick_session(runner, harness, session)
        .map_err(store_error)?
    {
        let body = json!({"method": SESSION_KEPT_PART_DROP, "params": call});
        let reply = QuickRuntime(&state.manager)
            .call(&row, runner, body, true, false)
            .await
            .and_then(|reply| {
                cortexkit_role_llm_runner::wire::read_reply(reply.to_string().as_bytes())
                    .map_err(|error| CallError::OutcomeUnknown(error.to_string().into()))
            })
            .map_err(refused);
        (None, reply)
    } else {
        (
            None,
            left_session(state, runner, harness, session, call).await,
        )
    };
    tracing::info!(
        agent = agent.as_deref(),
        runner,
        harness,
        session,
        part = request.part,
        app = request.caller.app,
        device = request.caller.device,
        dropped = result
            .as_ref()
            .ok()
            .and_then(|reply| reply["dropped"].as_bool()),
        refusal = result.as_ref().err().map(|error| error.code.as_str()),
        "a person deleted a kept part of a chat"
    );
    result
}

struct SessionNames<'a> {
    runner: &'a str,
    harness: &'a str,
    session: &'a str,
}

fn names(request: &Drop) -> Result<SessionNames<'_>, ErrorBody> {
    let wire::SessionRef {
        runner,
        harness,
        session,
        ..
    } = &request.session;
    for (field, value) in [
        ("session.runner", runner),
        ("session.harness", harness),
        ("session.session", session),
        ("part", &request.part),
    ] {
        if value.trim().is_empty() {
            return Err(wire::ValidationError::new(field).refusal());
        }
    }
    request.caller.check().map_err(|error| {
        let mut refusal = error.refusal();
        if let Some(field) = refusal.detail.as_mut().and_then(|d| d.get_mut("field")) {
            *field = json!(format!("caller.{}", field.as_str().unwrap_or_default()));
        }
        refusal
    })?;
    Ok(SessionNames {
        runner,
        harness,
        session,
    })
}

async fn left_session(
    state: &CoreState,
    runner: &str,
    harness: &str,
    session: &str,
    call: Value,
) -> Result<Value, ErrorBody> {
    let placement = WorkerPlacement::new(runner, Some(harness));
    let consumer = state
        .manager
        .work
        .llm_runner_consumer_for_placement(&placement)
        .await
        .map_err(|error| {
            tracing::warn!(
                runner,
                harness,
                error = error.message,
                "no route to a left chat's runner"
            );
            unavailable()
        })?;
    consumer
        .call_replaced_head::<Value>(session, SESSION_KEPT_PART_DROP, call)
        .await
        .map_err(|error| match error {
            LlmRunnerConsumerError::Module {
                method,
                code,
                message,
                detail,
            } if !daemon_route_refusal(&method, &code) => {
                let refusal = ErrorBody::new(code, message);
                match detail {
                    Some(detail) => refusal.with_detail(detail),
                    None => refusal,
                }
            }
            error => unanswered(&error),
        })
}

/// The runner's own refusal goes back as it came. Without an answer of the runner, the caller may
/// ask again: a part that is gone already is no error.
fn refused(error: CallError) -> ErrorBody {
    match error {
        CallError::Module(body) if !daemon_route_refusal("", &body.code) => body,
        error => unanswered(&error),
    }
}

fn unanswered(error: &dyn std::fmt::Display) -> ErrorBody {
    tracing::warn!(%error, "the runner didn't answer the deletion of a kept part");
    unavailable()
}

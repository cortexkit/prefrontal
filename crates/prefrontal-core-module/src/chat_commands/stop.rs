use std::time::Duration;

use cortexkit_role_llm_runner::{
    capabilities,
    errors::{STOP_ALL_SUPERSEDED, STOP_ALL_TURN_NOT_ENDED},
    stop_all::{StopAllReply, StopAllRequest},
};
use cortexkit_role_user_commands as wire;
use serde_json::{json, Value};
use subc_client_rs::CallError;
use subc_protocol::ErrorBody;

use crate::app_operation::quick_sessions::{live::QuickRuntime, service};
use crate::CoreState;

use super::{store_error, words, Chat, NOT_APPLIED, OUTCOME_UNKNOWN};

const METHOD: &str = "session.stop_all";

async fn unavailable_at_runner(
    state: &CoreState,
    session: &wire::SessionRef,
) -> Option<&'static str> {
    let describe = super::super::chat_hosts::describe(
        &state.manager,
        session.runner.clone(),
        session.harness.clone(),
    );
    match tokio::time::timeout(Duration::from_secs(2), describe)
        .await
        .ok()
        .flatten()
    {
        Some(describe)
            if prefrontal_base::runner_head::declares_group(&describe, capabilities::STOP_ALL) =>
        {
            None
        }
        Some(_) => Some("not_supported_here"),
        None => Some("program_not_answering"),
    }
}

fn count(label: &str, value: u64) -> wire::Fact {
    wire::Fact::new(label, wire::FactValue::number(value as f64))
}

fn counts(
    values: impl IntoIterator<Item = (&'static str, u64)>,
) -> impl Iterator<Item = wire::Fact> {
    values
        .into_iter()
        .filter(|(_, value)| *value > 0)
        .map(|(label, value)| count(label, value))
}

pub(super) async fn preview(
    state: &CoreState,
    session: &wire::SessionRef,
    chat: &Chat,
    check_runner: bool,
) -> Result<(wire::Preview, Value), ErrorBody> {
    let (reply, revision) = match chat {
        Chat::Head { id, .. } => {
            let observation = state
                .store
                .runner_head_observation(id)
                .map_err(store_error)?;
            let status = if observation.paused_run.is_some() {
                "paused"
            } else {
                working(observation.busy)
            };
            (
                status,
                json!([
                    observation.current_run,
                    observation.latest_started_run,
                    observation
                        .paused_run
                        .as_ref()
                        .and_then(|pause| pause.paused_run_id())
                ]),
            )
        }
        Chat::Quick { id, .. } => {
            let row = state
                .store
                .chat_command_quick_session(&session.runner, &session.harness, &session.session)
                .map_err(store_error)?
                .ok_or_else(super::unknown_subject)?;
            (
                working(service(state).reply_working(id)),
                json!(row.last_activity_at_ms),
            )
        }
    };
    let workers = state
        .store
        .count_chat_command_workers(&session.session)
        .map_err(store_error)?;
    let sidekicks = state
        .manager
        .session_research(&session.harness, &session.session)
        .map_err(store_error)?
        .len() as u64;
    let (reviews, campaigns) = state
        .store
        .count_chat_command_consults(&session.harness, &session.session)
        .map_err(store_error)?;
    let reason =
        if reply == "off" && workers == 0 && sidekicks == 0 && reviews == 0 && campaigns == 0 {
            Some("nothing_running")
        } else if check_runner {
            unavailable_at_runner(state, session).await
        } else {
            // A run can match only an available preview. The runner itself will
            // refuse the operation if its support changed since that preview.
            None
        };
    let mut preview = wire::Preview::new("pending", reason.is_none());
    preview.reason = reason.map(str::to_owned);
    preview.effect = Some(words::STOP_EFFECT.into());
    let reply_fact = match reply {
        "building" => Some(count(words::REPLIES, 1)),
        "paused" | "unavailable" => {
            Some(wire::Fact::new(words::REPLY, wire::FactValue::state(reply)))
        }
        _ => None,
    };
    let facts: Vec<_> = reply_fact
        .into_iter()
        .chain(counts([
            (words::WORKERS, workers),
            (words::SIDEKICKS, sidekicks),
            (words::REVIEWS, reviews),
            (words::CAMPAIGNS, campaigns),
        ]))
        .collect();
    preview.facts = (!facts.is_empty()).then_some(facts);
    Ok((preview, revision))
}

fn working(busy: Option<bool>) -> &'static str {
    match busy {
        Some(true) => "building",
        Some(false) => "off",
        None => "unavailable",
    }
}

pub(super) async fn apply(
    state: &CoreState,
    session: &wire::SessionRef,
    chat: &Chat,
    request_id: &str,
    retry: bool,
) -> (wire::RunReply, bool) {
    let mut params = StopAllRequest::new(request_id);
    let result = match chat {
        Chat::Head { id, .. } => {
            let observation = match state.store.runner_head_observation(id) {
                Ok(observation) => observation,
                Err(error) => {
                    store_error(error);
                    return (wire::RunReply::new(OUTCOME_UNKNOWN), false);
                }
            };
            params.run_id = observation
                .paused_run
                .as_ref()
                .and_then(|pause| pause.paused_run_id())
                .map(str::to_owned);
            state
                .manager
                .stop_runner_head_session(
                    id,
                    &session.runner,
                    &session.harness,
                    &session.session,
                    params,
                )
                .await
        }
        Chat::Quick { id, scope } => match state.store.chat_command_quick_session(
            &session.runner,
            &session.harness,
            &session.session,
        ) {
            Ok(Some(row)) if row.id == *id && row.scope == *scope => QuickRuntime(&state.manager)
                .call(
                    &row,
                    &row.runner,
                    json!({"method":METHOD,"params":params}),
                    true,
                    false,
                )
                .await
                .and_then(|body| {
                    cortexkit_role_llm_runner::wire::read_reply(body.to_string().as_bytes())
                        .map_err(|error| CallError::OutcomeUnknown(error.into()))
                }),
            _ => Err(CallError::Module(ErrorBody::new(
                "runner_head_residence_changed",
                words::UNKNOWN_SUBJECT,
            ))),
        },
    };
    finish(result, retry)
}

fn finish(result: Result<StopAllReply, CallError>, retry: bool) -> (wire::RunReply, bool) {
    match result {
        Ok(reply) => (summarize(reply), true),
        Err(CallError::Module(error)) if error.code == STOP_ALL_TURN_NOT_ENDED => {
            (wire::RunReply::new(STOP_ALL_TURN_NOT_ENDED), false)
        }
        Err(CallError::Module(error)) if error.code == STOP_ALL_SUPERSEDED => {
            (wire::RunReply::new(NOT_APPLIED), true)
        }
        Err(CallError::Module(error))
            if matches!(
                error.code.as_str(),
                "invalid_params"
                    | "scope_owner_mismatch"
                    | "not_supported"
                    | "unsupported"
                    | "not_served"
                    | "unknown_op"
                    | "unknown_method"
                    | "runner_head_residence_changed"
            ) && !retry =>
        {
            (wire::RunReply::new(NOT_APPLIED), true)
        }
        Err(error) if error.never_forwarded() == Some(true) && !retry => {
            (wire::RunReply::new(NOT_APPLIED), true)
        }
        Err(CallError::Module(error)) if error.code == "runner_head_residence_changed" => {
            (wire::RunReply::new(OUTCOME_UNKNOWN), false)
        }
        Err(CallError::Module(_)) => (wire::RunReply::new(OUTCOME_UNKNOWN), true),
        Err(_) => (wire::RunReply::new(OUTCOME_UNKNOWN), false),
    }
}

fn summarize(reply: StopAllReply) -> wire::RunReply {
    let (mut stopped, mut paused, mut unconfirmed, mut providers_unknown, mut more) =
        (0, 0, 0, 0, 0_u64);
    for provider in &reply.providers {
        if !matches!(provider.outcome.as_str(), "answered" | "not_declared") {
            providers_unknown += 1;
        }
        more = more.saturating_add(provider.more.unwrap_or(0));
    }
    let items = reply.runner.items.iter().chain(
        reply
            .providers
            .iter()
            .flat_map(|provider| provider.items.iter().flatten()),
    );
    for item in items {
        match item["outcome"].as_str() {
            Some("stopped") => stopped += 1,
            Some("paused") => paused += 1,
            Some("already_finished") => {}
            _ => unconfirmed += 1,
        }
    }
    let incomplete = unconfirmed != 0 || providers_unknown != 0 || more != 0;
    let mut reply = wire::RunReply::new(if incomplete {
        "stop_incomplete"
    } else {
        wire::outcomes::APPLIED
    });
    let facts: Vec<_> = counts([
        (words::STOPPED, stopped),
        (words::PAUSED, paused),
        (words::COULD_NOT_STOP, unconfirmed),
        (words::PROVIDERS_UNKNOWN, providers_unknown),
        (words::ITEMS_NOT_SHOWN, more),
    ])
    .collect();
    reply.facts = (!facts.is_empty()).then_some(facts);
    reply
}

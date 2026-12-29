use prefrontal_base::worker_liveness::{
    quiet_countdown::with_countdown_clock,
    worker_liveness_service_watch::{merged_quiet_hours_for_directory, QuietHoursConfig},
};
use prefrontal_core::ask::store::AskStore;
use prefrontal_core_store::{
    ArtifactAssociation, AskAttachment, AskThreadEntry, AskWriteError, KeepForLaterChange,
    ASK_ATTACHMENTS_MAX_BYTES,
};
use serde_json::{json, Value};

use crate::op_error::ManagerOpError;
use crate::{
    error_outcome, now_ms, operator_app_authority, result_outcome, stamp_transport_caller_identity,
    CoreState, HandlerOutcome, RouteContext,
};

pub(super) const KEEP_FOR_LATER: &str = "ask.keep_for_later";
pub(super) const REOPEN: &str = "ask.reopen";

/// The quiet hours of the project that question `id` belongs to, if it has any.
pub(super) fn quiet_hours(state: &CoreState, id: &str) -> Option<QuietHoursConfig> {
    let ask = state.store.get(id).ok().flatten()?;
    let project = state.manager.work.ask_head_project_root(&ask)?;
    merged_quiet_hours_for_directory(&project).ok().flatten()
}

pub(super) fn keep_for_later(
    state: &CoreState,
    route: Option<&RouteContext>,
    params: Value,
) -> HandlerOutcome {
    if !operator_app_authority::operator_route(route) {
        return error_outcome("operator_route_required", "Keeping a question for later is a person's action: only the desktop app or a paired phone can do it.");
    }
    let invalid = || {
        error_outcome("invalid_params", "ask.keep_for_later takes id (a question id), an optional note (a string of up to 200 characters, or null to stop keeping it for later) and an optional revision (the one that the person saw; needed for a closed question).")
    };
    let Some(params) = params.as_object() else {
        return invalid();
    };
    let Some(id) = params
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return invalid();
    };
    if params
        .keys()
        .any(|key| !matches!(key.as_str(), "id" | "note" | "revision"))
    {
        return invalid();
    }
    let revision = match params.get("revision") {
        None => None,
        Some(value) => match positive_revision(value) {
            Some(revision) => Some(revision),
            None => return invalid(),
        },
    };
    let change = match params.get("note") {
        None => KeepForLaterChange::Keep(None),
        Some(Value::Null) => KeepForLaterChange::Clear,
        Some(value) => match note_text(value) {
            Some(note) => KeepForLaterChange::Keep(Some(note)),
            None => return invalid(),
        },
    };
    match with_countdown_clock(quiet_hours(state, id).as_ref(), |clock| {
        state
            .store
            .set_ask_keep_for_later_checked(id, change, revision, now_ms() as i64, clock)
    }) {
        Ok(mark) => result_outcome(json!({"id": id, "kept_for_later": mark})),
        Err(error) => state_change_error(error),
    }
}

pub(super) fn reopen(
    state: &CoreState,
    route: Option<&RouteContext>,
    params: Value,
) -> HandlerOutcome {
    if !operator_app_authority::operator_route(route) {
        return error_outcome(
            "operator_route_required",
            "Opening a question again is a person's action: only the desktop app or a paired phone can do it.",
        );
    }
    let invalid = || {
        error_outcome("invalid_params", "ask.reopen takes id (a question id), revision (the one that the person saw) and an optional note: a string of up to 200 characters.")
    };
    let Some(params) = params.as_object() else {
        return invalid();
    };
    if params
        .keys()
        .any(|key| !matches!(key.as_str(), "id" | "note" | "revision"))
    {
        return invalid();
    }
    let Some(id) = params
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return invalid();
    };
    let Some(revision) = params.get("revision").and_then(positive_revision) else {
        return invalid();
    };
    let note = match params.get("note") {
        None => None,
        Some(value) => match note_text(value) {
            Some(note) => Some(note),
            None => return invalid(),
        },
    };
    match state
        .store
        .reopen_user_ask(id, revision, note, now_ms() as i64)
    {
        Ok(opened) => result_outcome(json!(opened)),
        Err(error) => state_change_error(error),
    }
}

fn positive_revision(value: &Value) -> Option<i64> {
    value.as_i64().filter(|revision| *revision > 0)
}

pub(super) fn note_text(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|note| note.chars().take(201).count() <= 200)
}

fn state_change_error(error: AskWriteError) -> HandlerOutcome {
    if let Some(refusal) = error.refusal() {
        return match &refusal.detail {
            Some(detail) => HandlerOutcome::ErrorWithDetail {
                code: refusal.code.into(),
                message: refusal.message.clone(),
                detail: detail.clone(),
            },
            None => error_outcome(refusal.code, refusal.message.as_str()),
        };
    }
    if let Some(moving) = ManagerOpError::agent_move(&error.to_string()) {
        return error_outcome(moving.code, moving.message);
    }
    tracing::warn!(%error, "ask state change failed");
    error_outcome(
        "internal_error",
        "The question couldn't be changed. Try again.",
    )
}

/// Append context to question `id`, and let the countdown that rested for this reply go on.
pub(super) fn append_context(
    state: &CoreState,
    id: &str,
    text: &str,
    attachments: &[AskAttachment],
    associations: &[ArtifactAssociation],
) -> Result<(Vec<AskThreadEntry>, Vec<String>), AskWriteError> {
    with_countdown_clock(quiet_hours(state, id).as_ref(), |clock| {
        state.store.append_ask_context_with_associations(
            id,
            text,
            attachments,
            associations,
            ASK_ATTACHMENTS_MAX_BYTES,
            now_ms() as i64,
            clock,
        )
    })
}

/// Stamp the session for appending, revising, and dismissing an ask. Head
/// ownership across sessions is checked separately against the verified route.
/// Dismissing also admits the daemon-attested operator for asks addressed to
/// the operator; the store enforces that audience restriction.
/// `ask.append_context` names it `callerSession`; `ask.update_user_ask`,
/// `ask.resolve_user_ask` and `ask.resolve_user_ask_checked` name it
/// `askerSessionID`. A bound route supplies its
/// own caller session, ignoring params; a request without a route loses that
/// session field and fails closed. For dismissals, the caller-supplied operator
/// flag is discarded on every route and set only from the route: the attested
/// operator or a daemon-stamped local desktop route.
/// Before these fields are normalized, a non-operator write must authenticate
/// a live session.
pub(super) fn stamp_ask_mutation_caller_identity(
    method: &str,
    params: &mut Value,
    route: Option<&RouteContext>,
) {
    let Some(object) = params.as_object_mut() else {
        return;
    };
    match method {
        "ask.append_context" => {
            stamp_transport_caller_identity(object, route, &["callerHarness", "callerSession"]);
        }
        "ask.request_clarification" => {
            // Clarification is a user action: only the daemon-attested operator
            // may file it. The caller-supplied flag is discarded on every
            // route and set only from the operator route (the attested phone or
            // a daemon-stamped local desktop route), the same stamping
            // `ask.persist_answer` and `ask.resolve_user_ask` use.
            object.remove("callerOperatorAuthenticated");
            if operator_app_authority::operator_route(route) {
                object.insert("callerOperatorAuthenticated".to_string(), json!(true));
            }
        }
        "ask.update_user_ask" | "ask.resolve_user_ask" | "ask.resolve_user_ask_checked" => {
            if method != "ask.update_user_ask" {
                object.remove("callerOperatorAuthenticated");
                if operator_app_authority::operator_route(route) {
                    object.insert("callerOperatorAuthenticated".to_string(), json!(true));
                }
            }
            match route {
                Some(route) => {
                    object.insert("askerSessionID".to_string(), json!(route.session));
                }
                None => {
                    object.remove("askerSessionID");
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod open_again_tests;
#[cfg(test)]
mod tests;

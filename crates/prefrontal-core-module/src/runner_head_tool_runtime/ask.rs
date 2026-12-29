use prefrontal_base::worker_liveness::quiet_countdown::with_countdown_clock;
use prefrontal_core_store::KeepForLaterChange;

use super::{invalid_argument, trimmed, CoreState, ErrorBody, ProgramReply, RouteContext, Value};
use crate::ask_operator::{note_text, quiet_hours};
use serde_json::json;

pub(super) fn validate_park_arguments(args: &Value) -> Result<(), ErrorBody> {
    let park = args["action"] == "park";
    let allowed = |key: &str| matches!(key, "action" | "id") || (park && key == "note");
    if trimmed(&args["id"]).is_none()
        || (park && note_text(&args["note"]).is_none_or(str::is_empty))
        || args
            .as_object()
            .is_none_or(|args| args.keys().any(|key| !allowed(key)))
    {
        return Err(invalid_argument(
            "park takes id and note (why the question waits, at most 200 characters); unpark takes only id.",
        ));
    }
    Ok(())
}

pub(super) async fn park(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    let id = trimmed(&args["id"])
        .ok_or_else(|| invalid_argument("id is required to park or unpark a question."))?;
    let parked = args["action"] == "park";
    let change = if parked {
        KeepForLaterChange::Keep(note_text(&args["note"]))
    } else {
        KeepForLaterChange::Clear
    };
    let agent = crate::ask_route_identity::ask_owner_on_route("ask.list", Some(route), state).await;
    let result = with_countdown_clock(quiet_hours(state, id).as_ref(), |clock| {
        state.store.set_ask_parked_by_asker(
            id,
            change,
            &route.session,
            agent.as_deref(),
            now,
            clock,
        )
    });
    let mark = result.map_err(|error| {
        if let Some(refusal) = error.refusal() {
            let reply = ErrorBody::new(refusal.code, refusal.message.clone());
            if let Some(detail) = &refusal.detail {
                reply.with_detail(detail.clone())
            } else {
                reply
            }
        } else if let Some(moving) = crate::op_error::ManagerOpError::agent_move(&error.to_string())
        {
            ErrorBody::new(moving.code, moving.message)
        } else {
            tracing::warn!(%error, "asker park write failed");
            ErrorBody::new(
                "internal_error",
                "The question couldn't be changed. Try again.",
            )
        }
    })?;
    let text = if parked {
        format!("{id} · parked. It stays open under the user's parked questions with your note, and nothing settles it. Bring it back with unpark when what it waits for has happened.")
    } else {
        format!("{id} · open again under the user's questions. They get no new alert for it.")
    };
    Ok(ProgramReply::structured(
        text,
        json!({"id": id, "kept_for_later": mark}),
    ))
}

//! The room, meeting and peer inbox tools a runner-hosted head is served in
//! full (see `prefrontal_core_module::runner_head_tools`).
//!
//! Each calls the core ops that serve every other caller, with the same
//! parameters, and core renders every reply. The caller is always the
//! head the route was re-pointed at, never an agent or session named in the
//! arguments. The same handlers serve head programs so their actions and
//! caller checks cannot drift from direct calls.

use super::*;
use subc_protocol::ErrorBody;

use crate::codemode_head_runtime::{self, ProgramReply};

#[path = "runner_head_external_rooms.rs"]
pub(crate) mod external;

/// `room` and `meeting` as the head tools serve them: a call on an `ext:`
/// room goes to Chat Bots, `room list` adds the head's external rooms after
/// its fleet rooms, and every other call is [`room_tool`].
pub(super) async fn room_tool_routed(
    state: &CoreState,
    route: &RouteContext,
    tool: &str,
    args: &Value,
    key: &str,
    now: i64,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<ProgramReply, ErrorBody> {
    let is_external = tool == "room" && external::external_room(args).is_some();
    let mut result = if tool == "room" {
        if let Some(room) = external::external_room(args) {
            external::room_action(state, route, room, args, key).await
        } else if args["action"] == "list" {
            let fleet = room_tool(state, route, tool, args, key, now, verified)?;
            return Ok(external::with_external_rooms(state, route, fleet).await);
        } else {
            room_tool(state, route, tool, args, key, now, verified)
        }
    } else {
        room_tool(state, route, tool, args, key, now, verified)
    };
    if let Ok(reply) = &mut result {
        crate::work_id_notice::append_room_post_notice(
            state.store.as_ref(),
            tool,
            args,
            is_external,
            reply,
        );
    }
    result
}

/// Meeting actions are open to a head whose persona selected the meetings
/// tool group, read from the head's latest accepted plan routes. A caller that
/// isn't a live head gets none.
pub(super) fn meetings_enabled(state: &CoreState, route: &RouteContext) -> Result<bool, ErrorBody> {
    use prefrontal_core_module::head_directory::HeadDirectory;
    let Ok(head) = state.store.as_ref().resolve_head(&route.session) else {
        return Ok(false);
    };
    let routes = state
        .store
        .accepted_head_routes(&head.agent_id)
        .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
    Ok(prefrontal_core_module::codemode_head::meetings_admitted(
        &routes, "meeting",
    ))
}

/// `room` and `meeting`: one `rooms.tool` call as the head, which validates
/// the action and its parameters, runs it and renders the reply. `key` is the
/// host call id, so create, invite, join, post and the retry-safe meeting
/// actions dedupe a replayed call.
pub(super) fn room_tool(
    state: &CoreState,
    route: &RouteContext,
    tool: &str,
    args: &Value,
    key: &str,
    now: i64,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<ProgramReply, ErrorBody> {
    let reply = super::runner_head_tool_runtime::room_op_with_attestation(
        state,
        route,
        crate::operations::Op::RoomsTool,
        json!({
            "harness": route.harness,
            "sessionId": route.session,
            "callerDirectory": route.caller_project_from_stamp_or_unstamped_route().folder,
            "tool": tool,
            "meetings": meetings_enabled(state, route)?,
            "input": args,
            "nowMs": now,
            "logicalCallId": key,
        }),
        verified,
    )?;
    Ok(ProgramReply::text(codemode_head_runtime::text(reply)?))
}

/// `peer_inbox`: `list` and `read` run exactly as a program's call does;
/// `discard` removes one message from the head's own inbox by its message id
/// (`pmid`).
pub(super) async fn peer_inbox(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    mode: external::ConversationMode,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    if args["action"] == "conversation" {
        return external::conversation(state, route, args, mode).await;
    }
    if args["action"] != "discard" {
        return codemode_head_runtime::peer_inbox(state, route, args, now).await;
    }
    let render = |input: Value| {
        codemode_head_runtime::op(state, route, crate::operations::Op::PeerRender, input)
    };
    let Some(pmid) = args["pmid"]
        .as_str()
        .map(str::trim)
        .filter(|pmid| !pmid.is_empty())
    else {
        return Ok(ProgramReply::text(codemode_head_runtime::text(
            render(
                json!({"operation": "tool_error", "kind": "pmid_required", "action": "discard"}),
            )
            .await?,
        )?));
    };
    let discarded = codemode_head_runtime::op(
        state,
        route,
        crate::operations::Op::PeerDiscardMessage,
        json!({
            "id": pmid,
            "toSessionID": route.session,
            "callerDirectory": route.caller_project_from_stamp_or_unstamped_route().folder,
            "callerHarness": route.harness,
            "discardedAt": now,
        }),
    )
    .await?;
    Ok(ProgramReply::text(codemode_head_runtime::text(
        render(json!({"operation": "inbox_discard", "pmid": pmid, "discarded": discarded})).await?,
    )?))
}

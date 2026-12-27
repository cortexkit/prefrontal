//! Peer messages a workspace head sends and reads as itself: the seat check and
//! the dispatch behind it.

use super::*;

pub(in crate::dispatch) fn workspace_peer_not_admitted() -> OpError {
    OpError {
        detail: None,
        code: "workspace_peer_not_admitted",
        message: "This call needs a running workspace head as its caller.".into(),
        retry_after_ms: None,
    }
}

#[derive(Clone, Copy)]
pub(crate) struct WorkspacePeer<'a> {
    pub(crate) agent_id: &'a str,
    pub(crate) harness: &'a str,
    pub(crate) session: &'a str,
}

fn object(params: &mut Value) -> Result<&mut Map<String, Value>, OpError> {
    params
        .as_object_mut()
        .ok_or_else(|| invalid("peer params must be a JSON object."))
}

fn store_error(error: prefrontal_core::peer_messages::PeerMessageStoreError) -> OpError {
    store_err(error.to_string())
}

pub(super) fn enqueue_message(
    mut params: Value,
    store: &SharedStore,
    caller: WorkspacePeer<'_>,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<Value, OpError> {
    let fields = object(&mut params)?;
    let WorkspacePeer {
        agent_id,
        harness,
        session,
        ..
    } = caller;
    fields.insert("fromSessionID".into(), json!(session));
    fields.insert("fromHarness".into(), json!(harness));
    require_resolved_attestation(params.get("attest"), verified)?;
    normalize_enqueue_send_id(&mut params)?;
    stamp_registry_sender_name(&mut params, store, harness)?;
    if !addressed_peer_request(&params) {
        return Err(invalid("peer.enqueue_message requires an addressed target"));
    }
    addressed_enqueue(params, store, PeerReplyScope::Agent(agent_id), verified)
}

pub(super) fn list_peers(
    mut params: Value,
    store: &SharedStore,
    caller: WorkspacePeer<'_>,
    roster: Option<
        &Result<
            crate::agent_registry_ops::WorkspacePeerRoster,
            crate::agent_registry_ops::RegistryOpError,
        >,
    >,
) -> Result<Value, OpError> {
    let fields = object(&mut params)?;
    let WorkspacePeer {
        harness, session, ..
    } = caller;
    fields.insert("addedBySessionID".into(), json!(session));
    fields.insert("callerHarness".into(), json!(harness));
    peer_list(store, &params, roster)
}

pub(super) fn get_inbox_message(
    mut params: Value,
    store: &SharedStore,
    caller: WorkspacePeer<'_>,
) -> Result<Value, OpError> {
    let _ = object(&mut params)?;
    let WorkspacePeer { agent_id, .. } = caller;
    let id = string_param(&params, "id")?;
    to_value(
        store
            .get_peer_message_for_agent(&id, agent_id, false)
            .map_err(store_error)?,
    )
}

pub(super) fn list_inbox(
    mut params: Value,
    store: &SharedStore,
    caller: WorkspacePeer<'_>,
) -> Result<Value, OpError> {
    let fields = object(&mut params)?;
    let WorkspacePeer {
        agent_id, session, ..
    } = caller;
    fields.insert("toSessionID".into(), json!(session));
    let diagnostics = params["withScopeDiagnostics"] == true;
    let state = inbox_state(&params)?;
    let input: ListInboxInput = decode(params, "peer.list_inbox")?;
    let mut messages = to_value(
        store
            .list_peer_messages_for_agent(agent_id, &input, state)
            .map_err(store_error)?,
    )?;
    attach_inbox_sender_names(store, &mut messages)?;
    if diagnostics {
        Ok(json!({"messages":messages,"otherScopeCount":0,"otherScopes":[]}))
    } else {
        Ok(messages)
    }
}

pub(super) fn count_inbox(
    mut params: Value,
    store: &SharedStore,
    caller: WorkspacePeer<'_>,
) -> Result<Value, OpError> {
    object(&mut params)?;
    to_value(
        store
            .count_peer_inbox_for_agent(caller.agent_id, inbox_state(&params)?)
            .map_err(store_error)?,
    )
}

pub(super) fn mark_or_discard(
    mut params: Value,
    store: &SharedStore,
    caller: WorkspacePeer<'_>,
    discard: bool,
) -> Result<Value, OpError> {
    let _ = object(&mut params)?;
    let WorkspacePeer { agent_id, .. } = caller;
    let id = string_param(&params, "id")?;
    let at = timestamp_param(&params, if discard { "discardedAt" } else { "readAt" });
    let changed = store
        .mark_peer_message_for_agent(&id, agent_id, at, discard)
        .map_err(store_error)?;
    if discard {
        Ok(json!(changed))
    } else {
        Ok(json!({"ok":true,"changed":changed}))
    }
}

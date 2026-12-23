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

pub(in crate::dispatch) fn dispatch_workspace(
    op: &str,
    mut params: Value,
    store: &SharedStore,
    agent_id: &str,
    harness: &str,
    session: &str,
    roster: Option<
        &Result<
            crate::agent_registry_ops::WorkspacePeerRoster,
            crate::agent_registry_ops::RegistryOpError,
        >,
    >,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<Value, OpError> {
    let fields = params
        .as_object_mut()
        .ok_or_else(|| invalid("peer params must be a JSON object."))?;
    let store_error =
        |error: prefrontal_core::peer_messages::PeerMessageStoreError| store_err(error.to_string());
    match op {
        "enqueue_message" => {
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
        "list_peers" => {
            fields.insert("addedBySessionID".into(), json!(session));
            fields.insert("callerHarness".into(), json!(harness));
            peer_list(store, &params, roster)
        }
        "get_message" | "get_inbox_message" => {
            let id = string_param(&params, "id")?;
            to_value(
                store
                    .get_peer_message_for_agent(&id, agent_id, op == "get_message")
                    .map_err(store_error)?,
            )
        }
        "list_messages" => to_value(
            store
                .list_peer_messages_for_agent(agent_id, None)
                .map_err(store_error)?,
        ),
        "list_inbox" => {
            fields.insert("toSessionID".into(), json!(session));
            let diagnostics = params["withScopeDiagnostics"] == true;
            let state = inbox_state(&params)?;
            let input: ListInboxInput = decode(params, "peer.list_inbox")?;
            let mut messages = to_value(
                store
                    .list_peer_messages_for_agent(agent_id, Some((&input, state)))
                    .map_err(store_error)?,
            )?;
            attach_inbox_sender_names(store, &mut messages)?;
            if diagnostics {
                Ok(json!({"messages":messages,"otherScopeCount":0,"otherScopes":[]}))
            } else {
                Ok(messages)
            }
        }
        "count_inbox" => to_value(
            store
                .count_peer_inbox_for_agent(agent_id, inbox_state(&params)?)
                .map_err(store_error)?,
        ),
        "mark_read" | "discard_message" => {
            let discard = op == "discard_message";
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
        other => Err(OpError {
            detail: None,
            code: "unknown_method",
            message: format!("unknown method 'peer.{other}'"),
            retry_after_ms: None,
        }),
    }
}

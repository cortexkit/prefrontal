//! Name the recipient's board items in existing event notices. Boards remain
//! agent-owned: a notice asks for an update, never changes an item's state.
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};

/// Keep board lookup instructions alongside the durable notice, rather than
/// copying board state into its payload. The board may change while delivery is
/// queued, so the reference is resolved only at the handoff boundary.
pub fn board_notice_metadata(session: &str, references: &[String]) -> Value {
    json!({
        "session": session,
        "references": references,
    })
}

pub fn attach_board_notice_metadata(payload: &mut Value, session: &str, references: &[String]) {
    if !references.is_empty() {
        payload["board_notice"] = board_notice_metadata(session, references);
    }
}

/// Resolve a durable board-notice marker immediately before sending the prompt.
/// The stored text remains unchanged, so a retry can see a newer live board.
pub fn render_board_notice_payload(store: &AlfonsoCoreStore, payload: &mut Value) {
    let Some(metadata) = payload.get("board_notice").cloned() else {
        return;
    };
    let Some(session) = metadata.get("session").and_then(Value::as_str) else {
        return;
    };
    let references = metadata
        .get("references")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let Some(text) = payload
        .pointer("/parts/0/text")
        .and_then(Value::as_str)
        .map(str::to_owned)
    else {
        return;
    };
    payload["parts"][0]["text"] = json!(board_notice_text(store, session, &references, text));
    if let Some(object) = payload.as_object_mut() {
        object.remove("board_notice");
    }
}

pub fn board_notice_text(
    store: &AlfonsoCoreStore,
    session: &str,
    references: &[String],
    text: String,
) -> String {
    use prefrontal_core_store::agent_registry::ResolveSessionAgent;
    let Ok(ResolveSessionAgent::Live(agent)) = store.resolve_live_agent_id_by_session_id(session)
    else {
        return text;
    };
    let Some((harness, current)) = store
        .get_agent_row(&agent)
        .ok()
        .flatten()
        .as_ref()
        .and_then(crate::agent_registry_ops::residence_owner)
    else {
        return text;
    };
    if current != session {
        return text;
    }
    let owner = prefrontal_core::rooms::RoomIdentity::new(harness, current);
    let matches = match store.board_waiting_items(&owner, references) {
        Ok(matches) => matches,
        Err(error) => {
            eprintln!("[board] notice lookup failed for {session}: {error}");
            return text;
        }
    };
    let mut lines = matches
        .direct
        .into_iter()
        .map(|(lane, item)| {
            format!(
                "Board: lane {}, item {} waits on this. Update it: done, active, or a new wait.",
                quoted(&lane),
                quoted(&item)
            )
        })
        .filter(|line| !text.contains(line))
        .collect::<Vec<_>>();
    if matches.indirect_count > 0 {
        let summary = match matches.indirect_count {
            1 => "Board: 1 more item waits on this through another item. Leave it; it follows that item.".to_owned(),
            n => format!("Board: {n} more items wait on this through other items. Leave them; they follow those items."),
        };
        if !text.contains(&summary) {
            lines.push(summary);
        }
    }
    if lines.is_empty() {
        return text;
    }
    crate::wake_external_events::append_inside_system_reminder(
        &text,
        &format!("\n{}", lines.join("\n")),
    )
}

// JSON quoting keeps a lane/item on one line; escaping angle brackets also
// prevents authored board text from closing the system-reminder envelope.
fn quoted(value: &str) -> String {
    serde_json::to_string(value)
        .unwrap_or_default()
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
}

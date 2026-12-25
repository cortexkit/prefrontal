//! Limits on a scenario probe, an agent session started for scripted trials, and
//! the message core itself sends to check that a runner works.

use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::inbox::{InboxItem, InboxTarget};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::inbox::{family_a::CoreTemplates, render};

/// Narrows the plan of a scenario probe: an agent session started with
/// `probe: true` for scripted trials, whose acting tool calls core records
/// instead of running.
/// A probe keeps only reading tools, context management and core's own tools.
/// Provider items added by capability with no preset (such as federated calls
/// or flow management) act through their own module, which core can't stub,
/// so a probe plan leaves them out. A provider whose tools are left out also
/// loses the system text it serves for them, such as the codemode provider's
/// guidance, so the probe's text never describes a tool it doesn't have.
pub fn confine_plan(spec: &mut crate::fetch_plan::plan::PlanSpec) {
    let mut dropped = std::collections::BTreeSet::new();
    spec.tool_items.retain(|item| {
        let kept = prefrontal_core::is_self(&item.item.provider) || item.item.preset.is_some();
        if !kept {
            dropped.insert(item.item.provider.clone());
        }
        kept
    });
    spec.system_text_items.retain(|item| {
        !dropped.contains(&item.provider)
            || spec
                .tool_items
                .iter()
                .any(|tool| tool.item.provider == item.provider)
    });
    for item in &mut spec.tool_items {
        if prefrontal_core::is_self(&item.item.provider) {
            let exclude = item
                .item
                .params
                .entry("exclude")
                .or_insert_with(|| json!([]));
            if let Some(exclude) = exclude.as_array_mut() {
                exclude.extend([json!("browser_use"), json!("computer_use")]);
            }
            item.tools
                .retain(|tool| !matches!(tool.name.as_str(), "browser_use" | "computer_use"));
        }
    }
}

pub fn refuse(code: &str) -> ErrorBody {
    ErrorBody::new(code, format!("The scenario operation was refused: {code}."))
}

pub fn scope_is_probe(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    scope: Option<&subc_protocol::scope::ScopeStamp>,
) -> Result<bool, ErrorBody> {
    let Some(scope) = scope else {
        return Ok(false);
    };
    let agent = if let Some(agent) = &scope.attributes.agent_id {
        Some(agent.clone())
    } else if let Some(parent) = &scope.parent {
        store
            .session_scope_for_ref(&parent.scope_ref)
            .map_err(|_| refuse("probe_store"))?
            .and_then(|row| row.agent_id)
    } else {
        None
    };
    match agent {
        Some(agent) => store
            .runner_head_is_probe(&agent)
            .map_err(|_| refuse("probe_store")),
        None => Ok(false),
    }
}

/// The workspace an agent belongs to. A head's row stores no workspace (or its
/// own project id), so heads take their project's placement; agents without a
/// project keep the workspace stored on their row.
fn placement_workspace(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    agent: &prefrontal_core_store::agent_registry::AgentRow,
) -> Result<Option<String>, ErrorBody> {
    store
        .agent_placement_workspace(agent)
        .map_err(|_| refuse("scenario_store"))
}

pub fn check_room(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    agent_id: &str,
    room_id: &str,
) -> Result<(), ErrorBody> {
    use prefrontal_core::rooms::RoomStore;
    let probe = store
        .get_agent_row(agent_id)
        .map_err(|_| refuse("scenario_store"))?
        .ok_or_else(|| refuse("probe_workspace_required"))?;
    let workspace =
        placement_workspace(store, &probe)?.ok_or_else(|| refuse("probe_workspace_required"))?;
    let room = store
        .get_room(room_id)
        .map_err(|_| refuse("scenario_room_outside_workspace"))?
        .ok_or_else(|| refuse("scenario_room_outside_workspace"))?;
    let mut includes_probe = false;
    for member in &room.members {
        let id = member
            .agent_id
            .clone()
            .or(store
                .find_live_agent_id_by_residence_session(
                    &member.identity.harness,
                    &member.identity.session_id,
                )
                .map_err(|_| refuse("scenario_store"))?)
            .ok_or_else(|| refuse("scenario_room_outside_workspace"))?;
        let agent = store
            .get_agent_row(&id)
            .map_err(|_| refuse("scenario_store"))?
            .filter(|agent| agent.terminal.is_none())
            .ok_or_else(|| refuse("scenario_room_outside_workspace"))?;
        if placement_workspace(store, &agent)?.as_deref() != Some(workspace.as_str()) {
            return Err(refuse("scenario_room_outside_workspace"));
        }
        includes_probe |= agent.agent_id == agent_id;
    }
    // Chairs are members too; created_by is historical and may name a session
    // that a chair has since replaced.
    if !includes_probe {
        return Err(refuse("scenario_room_outside_workspace"));
    }
    Ok(())
}

pub fn nonce() -> Result<String, ErrorBody> {
    use rand_core::RngCore;
    let mut bytes = [0; 16];
    rand_core::OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| refuse("scenario_random_unavailable"))?;
    Ok(crate::digest_hex::lower_hex(&bytes))
}

// Broca's AuthRequest is the source of this per-send auth shape.
#[derive(serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Auth {
    method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    account: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pool: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    credential_id: Option<String>,
}

impl Auth {
    pub fn routing_pool(&self) -> Result<Option<&str>, ErrorBody> {
        if self.method != "apikey" {
            return Ok(None);
        }
        self.pool.as_deref().map(Some).ok_or_else(|| {
            ErrorBody::new(
                "scenario_auth_pool_required",
                "An API-key probe on Broca needs auth.pool, naming routing's key pool (for example anthropic-platform). Routing admits a paid key only on a decision for that pool.",
            )
                .with_detail(serde_json::json!({"field":"auth.pool"}))
        })
    }
}

/// A message in the person's name for `agent_id`, which exists only in memory. It
/// passes through the same template and bundle renderers as a claimed inbox item.
pub fn person_item(agent_id: &str, text: &str, id: &str) -> InboxItem {
    let content = Content::template(
        "user_message.input.v1",
        json!({"text":text}).as_object().unwrap().clone(),
    );
    InboxItem {
        item_id: id.into(),
        insert_seq: 0,
        principal: "user".into(),
        delegated_source: "user_message".into(),
        target: InboxTarget::Head(agent_id.into()),
        family: "user_message".into(),
        source: json!({"scenario":id}),
        body_cleared: false,
        dnd_exempt: false,
        notice: Notice::new(id, content, Attention::Wake),
        state: ItemState::Pending,
        retired_reason: None,
        landing_kind: None,
        attempt_id: None,
        legacy_effect_id: None,
        notice_state: "pending".into(),
        notice_attempt_id: None,
        read_at_ms: None,
        created_at_ms: 0,
        terminal_at_ms: None,
    }
}

pub fn send(
    item: &InboxItem,
    send_id: &str,
    harness: &str,
    model: &Value,
) -> Result<Value, ErrorBody> {
    let templates = CoreTemplates::without_store();
    let mode = render::RenderMode::Idle;
    let prepared = render::PreparedItem::prepare(item, None, mode, &templates, None)
        .map_err(|_| refuse("scenario_render_failed"))?;
    let bytes = render::assemble_delivery(&[&prepared], mode, &templates, None, None);
    let prompt = std::str::from_utf8(&bytes).map_err(|_| refuse("scenario_render_failed"))?;
    let mut send = crate::inbox::runner_head::send_request(send_id, prompt, harness, model);
    render::mark_runner_delivery(&mut send, &[&prepared], false);
    if prefrontal_core_store::inbox::runner_delivery::carries_person_words(&item.family) {
        send["_core_inbox_keep"] = json!(true);
    }
    if let Some(group) = prefrontal_core_store::inbox::runner_delivery::group(
        &item.family,
        &item.source,
        item.notice.attention,
    ) {
        send["_core_inbox_delivery"] = json!(group.marker());
    }
    Ok(send)
}

#[cfg(test)]
mod tests {
    use crate::fetch_plan::plan::{PlanItem, PlanSpec, ToolItem, CORE_PROVIDER};
    use serde_json::json;

    fn item(provider: &str, preset: Option<&str>) -> ToolItem {
        let mut item = PlanItem::new(provider, "head", json!({}));
        item.preset = preset.map(str::to_owned);
        ToolItem {
            item,
            tools: Vec::new(),
        }
    }

    #[test]
    fn probe_plan_drops_provider_items_core_cannot_stub() {
        let mut spec = PlanSpec::default();
        spec.tool_items = vec![
            item("aft", Some("reader")),
            item(CORE_PROVIDER, Some("runner_head")),
            item("callosum", None),
            item("basal", None),
        ];
        super::confine_plan(&mut spec);
        let kept: Vec<_> = spec
            .tool_items
            .iter()
            .map(|item| item.item.provider.as_str())
            .collect();
        assert_eq!(kept, ["aft", CORE_PROVIDER]);
    }
}

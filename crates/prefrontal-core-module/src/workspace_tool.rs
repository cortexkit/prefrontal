use std::collections::BTreeMap;

use prefrontal_core_module::runner_head_tools::{self, WORKSPACE};
use prefrontal_core_store::workspace_read::{
    WorkspaceRead, WorkspaceReadRefusal, WorkspaceSnapshot,
};
use serde::Deserialize;

use super::*;

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Input {
    Agents {},
    Board { agent_id: String },
    Work { agent_id: String },
    Asks { agent_id: String },
}

impl Input {
    fn read(&self) -> WorkspaceRead<'_> {
        match self {
            Self::Agents {} => WorkspaceRead::Agents,
            Self::Board { agent_id } => WorkspaceRead::Board(agent_id),
            Self::Work { agent_id } => WorkspaceRead::Work(agent_id),
            Self::Asks { agent_id } => WorkspaceRead::Asks(agent_id),
        }
    }

    fn remote_view(&self) -> &'static str {
        match self {
            Self::Board { .. } => "board",
            Self::Work { .. } => "work",
            Self::Asks { .. } => "asks",
            Self::Agents {} => unreachable!("the workspace roster is local"),
        }
    }
}

fn refusal(code: &str) -> subc_protocol::ErrorBody {
    let message = match code {
        "not_workspace_head" => "Only a workspace head can use the workspace tool.".to_owned(),
        "target_outside_workspace" => "That Fonso isn't in your workspace, or its project has moved out of it. workspace(action=\"agents\") lists the ones you can read.".to_owned(),
        "invalid_params" => "workspace needs action; board, work and asks also need agent_id.".to_owned(),
        "store_error" => "Prefrontal couldn't read the workspace records. Try again in a minute.".to_owned(),
        other => format!("workspace couldn't run from this chat ({other})."),
    };
    subc_protocol::ErrorBody::new(code, message)
}

fn storage(error: prefrontal_core_store::CoreStoreError) -> subc_protocol::ErrorBody {
    tracing::warn!(%error, "workspace tool read failed");
    refusal("store_error")
}

pub(super) async fn handle_call(
    state: &CoreState,
    route: &RouteContext,
    call: &ToolCallEnvelope,
) -> HandlerOutcome {
    if let Err(outcome) = crate::runner_head_admission::check_call_key(call.call_key.as_deref()) {
        return outcome;
    }
    match execute(state, route, call).await {
        Ok(value) => codemode_head_runtime::program_result(tool_success_record(value)),
        Err(error) => codemode_head_runtime::refusal(error),
    }
}

/// Whether the workspace head behind `route` may make this call now, and which
/// head that is. An answer from before an await no longer counts after it.
fn admit(
    state: &CoreState,
    route: &RouteContext,
    call: &ToolCallEnvelope,
) -> Result<String, subc_protocol::ErrorBody> {
    let binding = route_runner_head(state, route)
        .map_err(|_| refusal("store_error"))?
        .ok_or_else(|| refusal("not_workspace_head"))?;
    let head_route =
        codemode_head_runtime::runner_head_route(&state.store, route, &binding, WORKSPACE)
            .map_err(|error| match error.code.as_str() {
                "store_error" => refusal("store_error"),
                _ => refusal("not_workspace_head"),
            })?;
    // Report a missing workspace head seat before checking the runner plan's
    // permission to use this tool. The snapshot read rechecks the seat before opening data.
    if !state
        .store
        .workspace_tool_allowed(&binding.agent_id)
        .map_err(storage)?
    {
        return Err(refusal("not_workspace_head"));
    }
    check_scoped_carrier_operation(state, Some(route), WORKSPACE, &call.arguments)
        .map_err(|error| refusal(&error.code))?;
    let root = head_route
        .caller_project_from_stamp_or_unstamped_route()
        .folder
        .unwrap_or_else(|| Path::new(&binding.project_root));
    check_current_tool_config(state, root, WORKSPACE).map_err(|error| refusal(&error.code))?;
    if !call.schema_pin.is_null() {
        call.check_owned_tool(runner_head_tools::catalog_tool(WORKSPACE))?;
    }
    Ok(binding.agent_id)
}

async fn execute(
    state: &CoreState,
    route: &RouteContext,
    call: &ToolCallEnvelope,
) -> Result<Value, subc_protocol::ErrorBody> {
    let head = admit(state, route, call)?;
    let input: Input =
        serde_json::from_value(call.arguments.clone()).map_err(|_| refusal("invalid_params"))?;
    let read = || {
        state
            .store
            .workspace_read(&head, input.read(), now_ms() as i64)
            .map_err(storage)?
            .map_err(|error| match error {
                WorkspaceReadRefusal::NotWorkspaceHead => refusal("not_workspace_head"),
                WorkspaceReadRefusal::TargetOutsideWorkspace => refusal("target_outside_workspace"),
            })
    };
    let mut value = match read()? {
        WorkspaceSnapshot::HeldElsewhere => {
            let agent = input
                .read()
                .target()
                .expect("only a target read can be remote");
            let view = input.remote_view();
            let claim = state.store.entorhinal_residence(agent).map_err(storage)?;
            let claim = claim.filter(|claim| claim.status == "held_elsewhere");
            let box_id = claim.as_ref().and_then(|claim| claim.holder_box.as_deref());
            let remote = state
                .manager
                .fleet_share
                .workspace(box_id, agent, view)
                .await;
            // The caller can have lost its seat, runner or tool during the wait.
            admit(state, route, call)?;
            if let WorkspaceSnapshot::Local(rows) = read()? {
                return Ok(rows);
            }
            // A response is usable only while the project remains visible to
            // the caller and the queried computer still holds the same claim.
            let current = state.store.entorhinal_residence(agent).map_err(storage)?;
            let current = current.filter(|claim| claim.status == "held_elsewhere");
            let same_holder = current.as_ref().map(|c| (&c.holder_box, c.epoch))
                == claim.as_ref().map(|c| (&c.holder_box, c.epoch));
            return Ok(match (remote, same_holder) {
                (Ok(rows), true) => rows,
                (Err(reason), _) => elsewhere(agent, view, current.as_ref(), reason),
                (Ok(_), false) => elsewhere(
                    agent,
                    view,
                    current.as_ref(),
                    prefrontal_core_module::fleet_share_client::Unavailable::Offline,
                ),
            });
        }
        WorkspaceSnapshot::Local(value) => value,
    };
    if let Some(agents) = value.get_mut("agents").and_then(Value::as_array_mut) {
        let health: BTreeMap<String, Value> = state
            .manager
            .fleet_view()
            .snapshot()
            .full_rows()
            .into_iter()
            .filter_map(|row| {
                Some((
                    row["agentId"].as_str()?.to_owned(),
                    row["board"]["statusText"].clone(),
                ))
            })
            .collect();
        for agent in agents {
            if agent["residence"] == "held_elsewhere" {
                agent["health"] = json!("held_elsewhere");
                continue;
            }
            agent["health"] = agent["agent_id"]
                .as_str()
                .and_then(|id| health.get(id))
                .cloned()
                .unwrap_or(Value::Null);
        }
    }
    Ok(value)
}

fn elsewhere(
    agent: &str,
    view: &str,
    claim: Option<&prefrontal_core_store::entorhinal_residence::EntorhinalResidence>,
    reason: prefrontal_core_module::fleet_share_client::Unavailable,
) -> Value {
    json!({
        "agent_id":agent,
        "view":view,
        "residence":"held_elsewhere",
        "holder_box":claim.and_then(|claim| claim.holder_box.as_deref()),
        "holder_name":claim.and_then(|claim| claim.holder_name.as_deref()),
        "reason":reason,
        "message":"This head runs on another computer that couldn't be reached, so its data isn't shown here.",
    })
}

use super::*;
use prefrontal_core_store::fleet_waits::Admissions;

pub(crate) fn refresh_read(state: &CoreState, request: &MethodEnvelope) {
    let owners = if request.method == "board.versions" {
        request.params["agentIds"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .filter(|(index, _)| request.params["boardVersionRefusals"][*index].is_null())
            .filter_map(|(_, id)| id.as_str().map(str::to_owned))
            .collect()
    } else {
        request.params["agentId"]
            .as_str()
            .map(str::to_owned)
            .into_iter()
            .collect()
    };
    state
        .manager
        .fleet_share
        .start_board_wait_refresh(&state.store, owners);
}

/// Each wait ref with this prefix that the update supplies.
fn wait_refs<'a>(operations: &'a Value, prefix: &'static str) -> Vec<&'a str> {
    let Some(ops) = operations.as_array() else {
        return Vec::new();
    };
    if prefrontal_core_store::check_board_update_counts(ops).is_err() {
        return Vec::new();
    }
    let mut links = Vec::new();
    for op in ops {
        let items: &[Value] = match prefrontal_core_store::board_op_name(op) {
            Some("lane") => op["lane"]["items"]
                .as_array()
                .or_else(|| op["items"].as_array())
                .map(Vec::as_slice)
                .unwrap_or_default(),
            Some("add_item") => std::slice::from_ref(&op["item"]),
            Some("item") => std::slice::from_ref(op),
            _ => continue,
        };
        links.extend(
            items
                .iter()
                .filter_map(|item| item["wait"]["ref"].as_str()?.strip_prefix(prefix)),
        );
    }
    links
}

/// The longest that a board update waits for Automations to name an automation's author.
const OWN_FLOW_WAIT: std::time::Duration = std::time::Duration::from_secs(3);

/// An automation that a Fonso wrote itself is known only to Automations, until it delivers
/// for the first time. A wait on such a one is asked for before the board's writer opens;
/// without an answer the update refuses the wait, as for any flow it can't place.
async fn note_own_flows(state: &CoreState, agent: &str, operations: &Value) {
    let flows = wait_refs(operations, "flow:")
        .into_iter()
        .map(str::to_owned)
        .collect::<std::collections::BTreeSet<_>>();
    if flows.is_empty() {
        return;
    }
    let unknown = match state
        .store
        .flows_unknown_to_board(agent, flows.into_iter().collect())
    {
        Ok(unknown) if !unknown.is_empty() => unknown,
        _ => return,
    };
    let basal = state.manager.flows.basal_client();
    // Scripts first: only what isn't one is looked for among the running copies.
    let own = async {
        let mut own = basal.own_running_flows(agent, &unknown).await?;
        let rest: Vec<_> = unknown
            .iter()
            .filter(|flow| !own.contains(flow))
            .cloned()
            .collect();
        if !rest.is_empty() {
            own.extend(basal.own_live_instances(agent, &rest).await?);
        }
        Ok::<_, prefrontal_base::basal_core_client::BasalCoreError>(own)
    };
    match tokio::time::timeout(OWN_FLOW_WAIT, own).await {
        Ok(Ok(own)) => {
            for flow in own {
                if let Err(error) = state.store.note_own_flow(agent, &flow) {
                    tracing::warn!(%agent, %flow, %error, "couldn't note a Fonso's own automation for its board");
                }
            }
        }
        Ok(Err(error)) => {
            tracing::warn!(%agent, ?unknown, ?error, "Automations didn't say whose an automation is that a board item waits on")
        }
        Err(_) => {
            tracing::warn!(%agent, ?unknown, "Automations took too long to say whose an automation is that a board item waits on")
        }
    }
}

pub(crate) async fn admissions(state: &CoreState, operations: &Value) -> Admissions {
    let links = wait_refs(operations, "item:");
    state
        .manager
        .fleet_share
        .admit_board_waits(&state.store, links.into_iter())
        .await
}

pub(crate) async fn render(
    state: &CoreState,
    route: &RouteContext,
    params: Value,
) -> Result<Value, dispatch::OpError> {
    let caller = route
        .scope
        .as_ref()
        .and_then(|scope| scope.attributes.agent_id.as_deref());
    let admissions = match params["args"]["verb"].as_str() {
        Some("show") => {
            if let Some(agent) = caller {
                state
                    .manager
                    .fleet_share
                    .start_board_wait_refresh(&state.store, vec![agent.to_owned()]);
            }
            None
        }
        Some("update") => {
            let ops = &params["args"]["ops"];
            if let Some(agent) = caller {
                note_own_flows(state, agent, ops).await;
            }
            Some(admissions(state, ops).await)
        }
        _ => None,
    };
    use crate::management_request::store::{call, StoreContext};
    use crate::operations::Op;
    call(
        Op::BoardRender,
        params,
        &state.store,
        StoreContext {
            board_admissions: admissions.as_ref(),
            ..StoreContext::default()
        },
    )
}

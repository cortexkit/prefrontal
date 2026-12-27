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

pub(crate) async fn admissions(state: &CoreState, operations: &Value) -> Admissions {
    let Some(ops) = operations.as_array() else {
        return Admissions::default();
    };
    if prefrontal_core_store::check_board_update_counts(ops).is_err() {
        return Admissions::default();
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
                .filter_map(|item| item["wait"]["ref"].as_str()?.strip_prefix("item:")),
        );
    }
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
        Some("update") => Some(admissions(state, &params["args"]["ops"]).await),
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

use prefrontal_core_module::fleet_share_client::{BOARD_ITEM, WAITS_ON, WORKSPACE_READ};
use prefrontal_core_store::workspace_read::WorkspaceRead;
use serde::Deserialize;
use subc_protocol::scope::{FederatedPeerClass, ScopeKind};

use super::*;

pub(super) mod board;

#[cfg(test)]
mod relay_tests;

const QUERIES: [&str; 3] = [BOARD_ITEM, WAITS_ON, WORKSPACE_READ];

#[test]
fn fleet_share_manifest_pins_the_automatic_computer_only_query_share() {
    let advertised = manifest(
        prefrontal_core::MODULE_ID,
        &ProjectsRegistryConfig::default(),
    );
    let expected = ["fleet.board_item", "fleet.waits_on", "fleet.workspace_read"];
    let value = serde_json::to_value(advertised).unwrap();
    assert_eq!(
        value["role_declarations"]["peer-sharing/v1"],
        json!({"shares":[{
            "id":"alfonso-coordination",
            "label":"Fonso coordination across your computers",
            "description":"Your other computers can read the boards, delegated work and open questions of the Fonsos this computer runs, so board waits and a workspace head's overview work across computers. Read only.",
            "operations":expected,
            "peer_classes":["computer"],
        }]})
    );
    assert!(value["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&json!("scope-federated/v1")));
    let served = served_operations();
    for method in expected {
        let matches: Vec<_> = served.iter().filter(|op| op.name == method).collect();
        assert_eq!(matches.len(), 1, "{method}");
        assert_eq!(matches[0].kind, ManagementOperationKind::Query);
    }
}

pub(super) fn operations() -> impl Iterator<Item = ManagementOperation> {
    QUERIES.into_iter().map(|name| ManagementOperation {
        name: name.into(),
        kind: ManagementOperationKind::Query,
        description: Some(
            match name {
                BOARD_ITEM => "Read one board item of a Fonso this computer runs, for a wait on another computer.",
                WAITS_ON => "List the board waits stored on this computer that name a Fonso.",
                _ => "Read the board, work or open questions of a Fonso this computer runs, for a workspace head on another computer.",
            }
            .into(),
        ),
    })
}

pub(super) fn declaration() -> serde_json::Map<String, Value> {
    json!({"shares":[{
        "id":"alfonso-coordination",
        "label":"Fonso coordination across your computers",
        "description":"Your other computers can read the boards, delegated work and open questions of the Fonsos this computer runs, so board waits and a workspace head's overview work across computers. Read only.",
        "operations":QUERIES,
        "peer_classes":["computer"],
    }]})
    .as_object()
    .expect("share declaration is an object")
    .clone()
}

fn admitted(route: &RouteContext) -> bool {
    route.surface == RouteSurface::Management
        && route.fed_operator
        && route.harness.strip_prefix("fed-computer:").is_some_and(|fingerprint| !fingerprint.is_empty())
        && route.scope.as_ref().filter(|scope| scope.kind == ScopeKind::Federated)
            .and_then(|scope| scope.attributes.federated.as_ref())
            .is_some_and(|facts| {
                facts.peer_class == FederatedPeerClass::Computer
                    && matches!(&facts.origin_principal, Some(subc_protocol::Principal::Reserved { module_id })
                        if module_id == prefrontal_core::MODULE_ID)
            })
}

pub(super) fn dispatch(
    state: &CoreState,
    route: Option<&RouteContext>,
    request: &MethodEnvelope,
) -> Option<HandlerOutcome> {
    if !QUERIES.contains(&request.method.as_str()) {
        return None;
    }
    if !route.is_some_and(admitted) {
        return Some(error_outcome(
            "paired_prefrontal_required",
            "Only Agent Coordination on one of your paired computers can call this.",
        ));
    }
    if let Some(evidence) = state.breaker.as_ref() {
        return Some(breaker_refusal(evidence));
    }
    Some(
        match read(&state.store, &request.method, request.params.clone()) {
            Ok(value) => json_response(json!({"result":value})),
            Err(error) => error_body_outcome(error),
        },
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ItemInput {
    owner_agent_id: String,
    item_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WaitsInput {
    agent_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceInput {
    agent_id: String,
    view: WorkspaceView,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum WorkspaceView {
    Board,
    Work,
    Asks,
}

fn invalid() -> subc_protocol::ErrorBody {
    subc_protocol::ErrorBody::new("invalid_params", "The query's parameters are invalid.")
}

fn id(value: &str) -> Result<&str, subc_protocol::ErrorBody> {
    if value.trim().is_empty() || value.contains('/') || value.chars().any(char::is_control) {
        return Err(invalid());
    }
    Ok(value)
}

fn storage(error: impl std::fmt::Display) -> subc_protocol::ErrorBody {
    tracing::warn!(%error, "fleet share read failed");
    subc_protocol::ErrorBody::new(
        "store_error",
        "This computer couldn't read its own records just now. Try again.",
    )
}

fn not_held_here() -> subc_protocol::ErrorBody {
    subc_protocol::ErrorBody::new("not_held_here", "This computer doesn't run that Fonso.")
}

pub(super) fn read(
    store: &SharedStore,
    method: &str,
    params: Value,
) -> Result<Value, subc_protocol::ErrorBody> {
    // A claim on disk can outlive a disconnected follower or a process restart.
    if !store.entorhinal_residence_is_current() {
        return Err(not_held_here());
    }
    let now = now_ms() as i64;
    match method {
        BOARD_ITEM => {
            let input: ItemInput = serde_json::from_value(params).map_err(|_| invalid())?;
            let item = store
                .fleet_board_item(id(&input.owner_agent_id)?, id(&input.item_id)?)
                .map_err(storage)?
                .ok_or_else(not_held_here)?;
            Ok(json!({"item":item}))
        }
        WAITS_ON => {
            let input: WaitsInput = serde_json::from_value(params).map_err(|_| invalid())?;
            let waits = store
                .fleet_waits_on_agent(id(&input.agent_id)?, now)
                .map_err(|error| storage(error.message()))?;
            Ok(json!({"waits":waits}))
        }
        WORKSPACE_READ => {
            let input: WorkspaceInput = serde_json::from_value(params).map_err(|_| invalid())?;
            let agent = id(&input.agent_id)?;
            let requested = match input.view {
                WorkspaceView::Board => WorkspaceRead::Board(agent),
                WorkspaceView::Work => WorkspaceRead::Work(agent),
                WorkspaceView::Asks => WorkspaceRead::Asks(agent),
            };
            store
                .fleet_workspace_read(requested, now)
                .map_err(storage)?
                .ok_or_else(not_held_here)
        }
        _ => unreachable!("fleet sharing dispatch only calls queries"),
    }
}

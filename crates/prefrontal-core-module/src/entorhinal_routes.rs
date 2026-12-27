//! Internal services reached only by Entorhinal's verified route principal.

use super::*;
use prefrontal_core_module::agent_move::{self, EngramDoor};
use subc_protocol::{ErrorBody, Principal};

const END_ACCOUNT_WAIT: &str = "runner_head.end_account_wait";
/// What a caller names in `route.open` when its strict readers skip the causes in a detail.
const CAUSES: &str = "causes/v1";

/// Whether the route's caller named `CAUSES`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct ReadsCauses(bool);

pub(super) fn with_internal_services(mut roles: Vec<ProviderRole>) -> Vec<ProviderRole> {
    roles.push(internal_service(
        prefrontal_core_module::catalog_generation::CATALOG_CONSUMER_SERVICE_ID,
        &[
            prefrontal_core_module::catalog_consumer::CHECK_OP,
            prefrontal_core_module::catalog_consumer::PREFETCH_OP,
        ],
    ));
    roles.push(internal_service(
        agent_move::SERVICE_ID,
        &agent_data_operations(),
    ));
    roles
}

fn agent_data_operations() -> Vec<&'static str> {
    let mut ops = cortexkit_role_agent_data::REQUIRED_OPS.to_vec();
    ops.push(END_ACCOUNT_WAIT);
    ops
}

fn require_end_account_wait(scoped: bool, caller: Option<&Principal>) -> Result<(), ErrorBody> {
    if !scoped && agent_move::caller_admitted(caller) {
        return Ok(());
    }
    Err(ErrorBody::new(
        "caller_forbidden",
        "ending an account wait requires unscoped reserved:entorhinal",
    ))
}

fn internal_service(service_id: &str, operations: &[&str]) -> ProviderRole {
    serde_json::from_value(json!({
        "role": "internal_service",
        "service_id": service_id,
        "transport": "bulk",
        "agent_facing": false,
        "operations": operations,
    }))
    .expect("Entorhinal service role matches the subc manifest schema")
}

pub(super) fn bind(
    req: &RouteBindRequest,
    state: &CoreState,
    route: &RouteContext,
    connection: u64,
) -> Option<BindDecision> {
    let mut route = route.clone();
    if let RouteSurface::AgentData(reads_causes) = &mut route.surface {
        let capabilities = req.consumer_capabilities.as_deref().unwrap_or_default();
        *reads_causes = ReadsCauses(capabilities.iter().any(|name| name == CAUSES));
        if !agent_move::caller_admitted(req.principal.as_ref()) {
            return Some(BindDecision::reject(
                "caller_forbidden",
                "agent-data requires reserved:entorhinal",
            ));
        }
    } else if matches!(&req.target, RouteTarget::InternalService { service_id, .. } if service_id == prefrontal_core_module::catalog_generation::CATALOG_CONSUMER_SERVICE_ID)
    {
        if let Err(refusal) =
            prefrontal_core_module::catalog_consumer::require_entorhinal(req.principal.as_ref())
        {
            return Some(BindDecision::reject(refusal.code, refusal.message));
        }
        route.surface = RouteSurface::CatalogConsumer;
        route.fed_operator = false;
    } else {
        return None;
    }
    let mut bindings = state
        .route_contexts
        .lock()
        .expect("route bindings poisoned");
    if bindings.connection != connection {
        return Some(retired_bind());
    }
    bindings.records.insert(req.handle, route);
    Some(BindDecision::accept())
}

/// The move contract reads these details strictly: a reader that doesn't know `causes` would
/// refuse the whole detail, and the move wouldn't end.
fn refusal_detail(mut detail: Value, reads_causes: ReadsCauses) -> Value {
    if !reads_causes.0 {
        if let Some(detail) = detail.as_object_mut() {
            detail.remove("causes");
        }
    }
    detail
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_move_names_its_causes_only_to_a_caller_that_reads_them() {
        use cortexkit_role_agent_data::errors::ParticipantFailedDetail;

        let detail = json!({"reason":"move_provider_missing:word-guard","causes":[{"code":"move_part_missing"}]});
        assert!(serde_json::from_value::<ParticipantFailedDetail>(detail.clone()).is_err());
        let strict = refusal_detail(detail.clone(), ReadsCauses(false));
        assert_eq!(
            serde_json::from_value::<ParticipantFailedDetail>(strict).unwrap(),
            ParticipantFailedDetail::new("move_provider_missing:word-guard")
        );
        assert_eq!(refusal_detail(detail.clone(), ReadsCauses(true)), detail);
    }

    #[test]
    fn end_account_wait_rejects_all_but_unscoped_entorhinal() {
        let sample: Value = serde_json::from_str(include_str!(
            "../../../test-vectors/end-account-wait-v1/another-caller.json"
        ))
        .unwrap();
        let entorhinal = Principal::Reserved {
            module_id: "entorhinal".into(),
        };
        let other_module = Principal::Reserved {
            module_id: "broca".into(),
        };
        assert!(require_end_account_wait(false, Some(&entorhinal)).is_ok());
        for (scoped, caller) in [
            (true, Some(&entorhinal)),
            (false, Some(&other_module)),
            (false, Some(&Principal::Direct)),
            (false, Some(&Principal::Unverified)),
            (false, None),
        ] {
            let error = require_end_account_wait(scoped, caller).unwrap_err();
            assert_eq!(serde_json::to_value(error).unwrap(), sample["reply"]);
        }
    }

    #[test]
    fn manifest_advertises_agent_data_on_the_private_bulk_service() {
        let manifest = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
        let manifest = serde_json::to_value(manifest).unwrap();
        let capabilities = manifest["capabilities"]["provides"].as_array().unwrap();
        assert_eq!(
            capabilities
                .iter()
                .filter(|cap| *cap == "agent-data/v1")
                .count(),
            1
        );
        let roles = manifest["provides"].as_array().unwrap();
        let declarations: Vec<_> = roles
            .iter()
            .filter(|role| role["service_id"] == "agent-data")
            .collect();
        assert_eq!(
            declarations,
            vec![&json!({
                "role": "internal_service",
                "service_id": "agent-data",
                "transport": "bulk",
                "agent_facing": false,
                "operations": agent_data_operations(),
            })]
        );
        for role in roles
            .iter()
            .filter(|role| role["service_id"] != "agent-data")
        {
            if let Some(operations) = role["operations"].as_array() {
                for op in cortexkit_role_agent_data::REQUIRED_OPS {
                    assert!(!operations.iter().any(|name| name == *op));
                }
            }
        }
    }
}

pub(super) async fn agent_data(
    state: &CoreState,
    route: Option<&RouteContext>,
    envelope: &MethodEnvelope,
    connection_file: &Path,
) -> Option<HandlerOutcome> {
    let route = route.and_then(|route| match route.surface {
        RouteSurface::AgentData(reads_causes) => Some((route, reads_causes)),
        _ => None,
    });
    if route.is_none() && !envelope.method.starts_with("agent_data.") {
        return None;
    }
    let Some((route, reads_causes)) = route else {
        return Some(error_outcome(
            "caller_forbidden",
            "agent-data requires the agent-data internal service",
        ));
    };
    if envelope.method == END_ACCOUNT_WAIT {
        if let Err(error) = require_end_account_wait(route.scope.is_some(), route.carrier.as_ref())
        {
            return Some(error_body_outcome(error));
        }
        let ended = state
            .manager
            .runner_head_end_account_wait(envelope.params.clone())
            .await;
        return Some(match ended {
            Ok(reply) => result_outcome(reply),
            Err(error) => error_body_outcome(error),
        });
    }
    let door = EngramDoor::new(connection_file);
    let root = prefrontal_core_module::artifacts_v2::artifact_store_location();
    let reply = agent_move::handle(
        state.store.clone(),
        &door,
        Some(state.manager.as_ref()),
        &root,
        route.carrier.as_ref(),
        &envelope.method,
        &envelope.params,
        now_ms() as i64,
    )
    .await;
    Some(match reply {
        Ok(reply) => result_outcome(reply),
        Err(err) => match err
            .detail
            .map(|detail| refusal_detail(detail, reads_causes))
        {
            Some(detail) => HandlerOutcome::ErrorWithDetail {
                code: err.code.as_str().to_owned(),
                message: err.message,
                detail,
            },
            None => error_outcome(err.code.as_str(), err.message),
        },
    })
}

use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

use crate::{error_outcome, operator_app_authority::operator_route, result_outcome};
use crate::{HandlerOutcome, RouteContext};

#[cfg(test)]
pub(crate) use prefrontal_base::agent_purpose::OP;

pub(crate) fn dispatch(
    store: &AlfonsoCoreStore,
    route: Option<&RouteContext>,
    params: Value,
) -> HandlerOutcome {
    if !operator_route(route) {
        return error_outcome(
            "caller_not_admitted",
            "Setting purpose requires an operator route.",
        );
    }
    match prefrontal_base::agent_purpose::set(store, params) {
        Ok(reply) => result_outcome(reply),
        Err(error)
            if error.code == "purpose_too_long"
                && crate::operator_app_authority::operator_app(route) =>
        {
            HandlerOutcome::ErrorWithDetail {
                code: error.code.into(),
                message: error.message,
                detail: serde_json::json!({"most": prefrontal_core_store::agent_purpose::MAX_PURPOSE_SCALARS}),
            }
        }
        Err(error) => error_outcome(error.code, error.message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RouteBindRequest, RouteHandle, RouteTarget};
    use serde_json::json;
    use subc_client_rs::test_support::ModuleHarness;
    use subc_protocol::{BindIdentity, Principal};

    async fn call(
        module: &mut ModuleHarness,
        route: RouteHandle,
        method: &str,
        params: Value,
    ) -> Value {
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
            )
            .await;
        serde_json::from_slice(&module.read_reply(route, corr).await.body).unwrap()
    }

    fn bind(channel: u16, harness: &str, session: &str, principal: Principal) -> RouteBindRequest {
        RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            BindIdentity::new(harness, session),
        )
        .with_principal(principal)
    }

    #[tokio::test]
    async fn set_purpose_admits_operator_routes_without_widening_details() {
        let (handler, head) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        let id = state
            .store
            .find_live_agent_id_by_residence_session("opencode", "ses_caller")
            .unwrap()
            .unwrap();
        let operations: Vec<_> = crate::served_operations()
            .into_iter()
            .filter(|op| op.name == OP)
            .collect();
        assert_eq!(operations.len(), 1);
        assert_eq!(
            operations[0].kind,
            subc_protocol::manifest::ManagementOperationKind::Mutate
        );

        let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
        let head = module
            .bind_route(
                bind(401, "opencode", "ses_caller", Principal::Direct)
                    .with_scope(head.scope.unwrap()),
            )
            .await;
        let callosum = || Principal::Reserved {
            module_id: "callosum".into(),
        };
        let app = module
            .bind_route(bind(402, "ck-app", "phone", callosum()))
            .await;
        let phone = module
            .bind_route(bind(403, "fed-phone:test-device", "phone", callosum()))
            .await;
        let desktop = module
            .bind_route(crate::operator_app_authority::desktop_bind_request(
                404,
                "alfonso-desktop",
                "desktop",
            ))
            .await;
        let spoof = module
            .bind_route(bind(405, "ck-app", "not-phone", Principal::Direct))
            .await;

        let purpose = "🧑".repeat(500);
        let params = json!({"agent_id": id, "purpose": format!("\u{2003}{purpose}\n")});
        for route in [head, spoof] {
            let reply = call(&mut module, route, OP, params.clone()).await;
            assert_eq!(reply["code"], "caller_not_admitted", "{reply}");
        }
        assert!(state
            .store
            .agent_hire_metadata(&id)
            .unwrap()
            .purpose
            .is_none());

        let reply = call(&mut module, app, OP, params.clone()).await;
        assert_eq!(reply["result"], json!({"agent_id": id, "purpose": purpose}));
        let details = json!({"agentId": id});
        let refused = call(&mut module, app, "agent.details", details.clone()).await;
        assert_eq!(refused["code"], "operator_carrier_required", "{refused}");
        let shown = call(&mut module, phone, "agent.details", details).await;
        assert_eq!(shown["result"]["purpose"], purpose);

        let over_limit = json!({"agent_id": id, "purpose": "🧑".repeat(501)});
        let reply = call(&mut module, phone, OP, over_limit).await;
        assert_eq!(reply["code"], "purpose_too_long", "{reply}");
        let reply = call(&mut module, desktop, OP, json!({"agent_id": id})).await;
        assert_eq!(reply["code"], "invalid_request", "{reply}");
        assert_eq!(
            state
                .store
                .agent_hire_metadata(&id)
                .unwrap()
                .purpose
                .as_deref(),
            Some(purpose.as_str())
        );

        for (route, clear) in [
            (desktop, Value::Null),
            (phone, json!("")),
            (app, json!("\u{2003}\n")),
        ] {
            let set = call(&mut module, route, OP, params.clone()).await;
            assert_eq!(set["result"]["purpose"], purpose, "{set}");
            let reply = call(
                &mut module,
                route,
                OP,
                json!({"agent_id": id, "purpose": clear}),
            )
            .await;
            assert_eq!(reply["result"], json!({"agent_id": id, "purpose": null}));
            assert!(state
                .store
                .agent_hire_metadata(&id)
                .unwrap()
                .purpose
                .is_none());
        }
        module.shutdown().await;
    }
}

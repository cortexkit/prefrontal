use super::*;
use prefrontal_core_module::scope_owner::{
    self, describe_agent::OP, AcceptedSync, RunScopeOwner, ScopeOwner, ScopeSyncPort,
};
use std::sync::Mutex;
use subc_client_rs::{test_support::ModuleHarness, ScopeCallError};
use subc_protocol::{scope::ScopeStamp, Principal};

#[derive(Clone, Default)]
struct DescribePort {
    stamp: Arc<Mutex<Option<ScopeStamp>>>,
    calls: Arc<Mutex<Vec<(Principal, String)>>>,
    fail: Arc<AtomicBool>,
}

#[async_trait]
impl ScopeSyncPort for DescribePort {
    async fn scope_metadata(
        &self,
        owner: Principal,
        scope_ref: String,
    ) -> Result<Option<ScopeStamp>, ScopeCallError> {
        self.calls.lock().unwrap().push((owner, scope_ref));
        if self.fail.load(Ordering::Acquire) {
            return Err(ScopeCallError::ConnectionClosed);
        }
        Ok(self.stamp.lock().unwrap().clone())
    }

    async fn scope_sync(
        &self,
        _: u64,
        _: Vec<subc_protocol::scope::ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        panic!("scope.describe_agent must not publish scopes")
    }
}

struct RegisteredOwner(Arc<dyn RunScopeOwner>);

impl Drop for RegisteredOwner {
    fn drop(&mut self) {
        scope_owner::clear_current_scope_owner(&self.0);
    }
}

async fn bind(
    module: &mut ModuleHarness,
    serial: u16,
    harness: &str,
    principal: Principal,
    scope: Option<ScopeStamp>,
) -> RouteHandle {
    let mut request = RouteBindRequest::new(
        RouteHandle::detached(serial, 1),
        RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        subc_protocol::BindIdentity::new(harness, "scope-reader"),
    )
    .with_principal(principal);
    if let Some(scope) = scope {
        request = request.with_scope(scope);
    }
    module.bind_route(request).await
}

async fn request(module: &mut ModuleHarness, route: RouteHandle, params: Value) -> Value {
    let corr = module
        .send_request(
            route,
            serde_json::to_vec(&json!({"method": OP, "params": params})).unwrap(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    serde_json::from_slice(&reply.body).unwrap()
}

#[tokio::test]
async fn scope_owner_describe_agent_returns_the_daemon_stamp_only_to_operators() {
    let (handler, head_route) =
        super::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let head_stamp = head_route.scope.unwrap();
    let agent_id = head_stamp.attributes.agent_id.clone().unwrap();
    let row = state
        .store
        .session_scope_for_agent(&agent_id)
        .unwrap()
        .unwrap();
    let core = Principal::Reserved {
        module_id: prefrontal_core::MODULE_ID.into(),
    };
    let live = json!({
        "owner": core,
        "ref": row.scope_ref,
        "scope_epoch": row.scope_epoch + 7,
        "kind": "head",
        "attributes": {"agent_id": agent_id},
        "owner_authorized": true,
        "workdir": "/daemon/head",
        "project_id": "pj-daemon",
    });
    let port = DescribePort::default();
    *port.stamp.lock().unwrap() = Some(serde_json::from_value(live.clone()).unwrap());
    let owner: Arc<dyn RunScopeOwner> = Arc::new(ScopeOwner::new(
        Arc::clone(&state.store),
        port.clone(),
        prefrontal_core::MODULE_ID,
    ));
    scope_owner::set_current_scope_owner(Arc::clone(&owner));
    let _registered = RegisteredOwner(owner);

    assert!(ManagerRuntime::handles(OP));
    let advertised: Vec<_> = manager_manifest_operations()
        .into_iter()
        .filter(|op| op.name == OP)
        .collect();
    assert_eq!(advertised.len(), 1);
    assert_eq!(
        advertised[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );

    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let params = json!({"agent_id": agent_id});
    let expected = json!({
        "agent_id": agent_id,
        "scope_ref": row.scope_ref,
        "stored_epoch": row.scope_epoch,
        "live": live,
    });
    for (serial, harness, principal) in [
        (
            920,
            "fed-phone:scope-reader",
            Principal::Reserved {
                module_id: "callosum".into(),
            },
        ),
        (
            921,
            "fed-desktop:scope-reader",
            Principal::Reserved {
                module_id: "callosum".into(),
            },
        ),
        (922, "desktop", Principal::Direct),
    ] {
        let route = if principal == Principal::Direct {
            module
                .bind_route(crate::operator_app_authority::desktop_bind_request(
                    serial,
                    harness,
                    "scope-reader",
                ))
                .await
        } else {
            bind(&mut module, serial, harness, principal, None).await
        };
        let reply = request(&mut module, route, params.clone()).await;
        assert_eq!(reply["result"], expected, "{harness}: {reply}");
    }
    assert_eq!(
        *port.calls.lock().unwrap(),
        vec![(core, row.scope_ref.clone()); 3]
    );

    for (serial, harness, principal, scope) in [
        (923, "opencode", Principal::Direct, Some(head_stamp)),
        (924, "fed-phone:spoof", Principal::Direct, None),
        (
            925,
            "module",
            Principal::Reserved {
                module_id: "plexus".into(),
            },
            None,
        ),
        (926, "opencode", Principal::Unverified, None),
    ] {
        let code = if scope.is_some() {
            "carrier_op_not_permitted"
        } else {
            "operator_carrier_required"
        };
        let route = bind(&mut module, serial, harness, principal, scope).await;
        let reply = request(&mut module, route, params.clone()).await;
        assert_eq!(reply["code"], code, "{harness}: {reply}");
    }
    assert_eq!(port.calls.lock().unwrap().len(), 3);

    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            927,
            "desktop",
            "scope-reader",
        ))
        .await;
    let without_location = json!({
        "owner": {"kind": "reserved", "module_id": prefrontal_core::MODULE_ID},
        "ref": row.scope_ref,
        "scope_epoch": row.scope_epoch + 8,
        "kind": "head",
        "attributes": {"agent_id": agent_id},
        "owner_authorized": true,
    });
    *port.stamp.lock().unwrap() = Some(serde_json::from_value(without_location.clone()).unwrap());
    let reply = request(&mut module, desktop, params.clone()).await;
    assert_eq!(reply["result"]["live"], without_location);
    assert!(reply["result"]["live"].get("workdir").is_none());
    assert!(reply["result"]["live"].get("project_id").is_none());

    *port.stamp.lock().unwrap() = None;
    let reply = request(&mut module, desktop, params.clone()).await;
    assert_eq!(
        reply["result"],
        json!({
            "agent_id": agent_id,
            "scope_ref": row.scope_ref,
            "stored_epoch": row.scope_epoch,
            "live": null,
        })
    );
    port.fail.store(true, Ordering::Release);
    let reply = request(&mut module, desktop, params.clone()).await;
    assert_eq!(reply["code"], "scope_describe_failed");
    assert!(reply.get("result").is_none());
    assert_eq!(port.calls.lock().unwrap().len(), 6);

    for invalid in [json!({}), json!({"agent_id": " "}), json!({"agent_id": 7})] {
        let reply = request(&mut module, desktop, invalid).await;
        assert_eq!(reply["code"], "invalid_params");
    }
    let reply = request(&mut module, desktop, json!({"agent_id": "missing"})).await;
    assert_eq!(reply["code"], "not_found");
    assert_eq!(port.calls.lock().unwrap().len(), 6);
    module.shutdown().await;
}

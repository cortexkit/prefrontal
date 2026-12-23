use crate::bind_identity_tests::{initialized_handler_with_store, session_state_admit};
use crate::{dispatch, CoreHandler, RouteContext};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_module::scope_owner::scope_record;
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::session_scope::SessionScopeRow;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_client_rs::{ModuleHandler, RouteBindRequest, RouteHandle};
use subc_protocol::{scope::ScopeStamp, BindIdentity, Principal, RouteTarget};

fn stamp(row: &SessionScopeRow) -> ScopeStamp {
    let record = scope_record(row, prefrontal_core::MODULE_ID);
    ScopeStamp::new(
        Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        record.scope_ref,
        record.scope_epoch,
        record.kind,
    )
    .with_attributes(record.attributes)
    .with_parent(record.parent)
    .with_owner_authorized(true)
}

async fn bind(
    handler: &CoreHandler,
    channel: u16,
    harness: &str,
    session: &str,
    principal: Principal,
    scope: Option<ScopeStamp>,
) -> RouteContext {
    let handle = RouteHandle::detached(channel, 1);
    let mut request = RouteBindRequest::new(
        handle,
        RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        BindIdentity::new(harness, session),
    )
    .with_principal(principal);
    if let Some(scope) = scope {
        request = request.with_scope(scope);
    }
    handler.on_bind(&request).await;
    handler
        .state()
        .unwrap()
        .route_contexts
        .lock()
        .unwrap()
        .records[&handle]
        .clone()
}

#[tokio::test]
async fn marked_board_routes_bind_owner_authority_to_the_actual_head() {
    let (handler, root) =
        initialized_handler_with_store(|descriptor| AlfonsoCoreStore::open(descriptor), |_| {});
    let state = handler.state().unwrap();
    let store = &state.store;
    store
        .seed_board_boot_agent_for_tests("ag_head", "ses_head", AgentRole::Head)
        .unwrap();
    store.register_head_session_scope("ag_head", 2).unwrap();
    store
        .record_task(
            &prefrontal_core::manager::RecordTaskInput {
                background_task_id: "bg_board_owner".into(),
                parent_session_id: Some("ses_head".into()),
                parent_directory: Some(root.to_string_lossy().into_owned()),
                owner_provider_id: Some("provider-test".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                substrate: Some("opencode".into()),
                agent: Some("mason".into()),
                ..Default::default()
            },
            3,
        )
        .unwrap();
    let task = store.get_task("bg_board_owner").unwrap().unwrap();
    store
        .set_task_session("bg_board_owner", "ses_worker", task.row_version, 4)
        .unwrap();
    let head = stamp(&store.session_scope_for_agent("ag_head").unwrap().unwrap());
    let worker = stamp(
        &store
            .session_scope_for_task("bg_board_owner")
            .unwrap()
            .unwrap(),
    );
    let head = bind(
        &handler,
        11,
        "opencode",
        "ses_head",
        Principal::Direct,
        Some(head),
    )
    .await;

    let worker = bind(
        &handler,
        12,
        "opencode",
        "ses_worker",
        Principal::Direct,
        Some(worker),
    )
    .await;
    let phone = bind(
        &handler,
        13,
        "fed-phone:baa6a4f7006ef70e",
        "ckios-install",
        Principal::Reserved {
            module_id: "callosum".into(),
        },
        None,
    )
    .await;

    let mut target = json!({"session":"ses_head","harness":"opencode"});
    session_state_admit(&handler, Some(&phone), "board.state", &mut target).unwrap();
    assert_eq!(target, json!({"session":"ses_head","harness":"opencode"}));
    let denied = session_state_admit(
        &handler,
        Some(&head),
        "board.ack",
        &mut json!({"agentId":"ag_other", "seq":1}),
    )
    .unwrap_err();
    assert_eq!(denied.code, "session_scope_mismatch");
    let denied = session_state_admit(
        &handler,
        Some(&worker),
        "board.ack",
        &mut json!({"agentId":"ag_head", "seq":1}),
    )
    .unwrap_err();
    assert_eq!(denied.code, "caller_not_head");

    let call = |route: &RouteContext, method: &str, mut input: Value| {
        session_state_admit(&handler, Some(route), method, &mut input)
            .map_err(|error| error.message)?;
        dispatch::dispatch(method, input, store, None).map_err(|error| error.message)
    };
    assert_eq!(
        call(&head, "board.register_primary", json!({})).unwrap()["applied"],
        true
    );
    let before = store.board_change_snapshot().unwrap();
    for (route, claimed) in [(&worker, "ses_worker"), (&phone, "ses_head")] {
        assert_eq!(
            call(route, "board.register_primary", json!({"session":claimed})).unwrap()["applied"],
            false
        );
        assert_eq!(
            call(
                route,
                "board.question_leak",
                json!({"session":claimed,"sendId":"non-head"})
            )
            .unwrap(),
            json!({"seq":0,"questionLeakRecorded":false})
        );
        let post =
            json!({"session":claimed, "lane":"status", "text":"not a head", "sendId":"non-head"});
        assert!(call(route, "board.post", post)
            .unwrap_err()
            .starts_with("Only this agent's current head session"));
        let update = json!({"session":claimed,"ops":[{"op":"retire","blockId":"report","sendId":"non-head"}]});
        assert!(call(route, "board.update", update)
            .unwrap_err()
            .contains("Only this agent's current head session"));
        let show = json!({"session":claimed,"nowMs":5,"args":{"verb":"show"}});
        assert!(call(route, "board.render", show)
            .unwrap_err()
            .starts_with("Only this agent's current head session"));
    }
    assert_eq!(store.board_change_snapshot().unwrap(), before);

    let post =
        json!({"lane":"artifacts","kind":"link","blockId":"report","props":{},"sendId":"head"});
    let first = call(&head, "board.post", post.clone()).unwrap();
    assert_eq!(
        first,
        json!({"seq":1,"blockId":"report","rev":1,"superseded":false})
    );
    assert_eq!(call(&head, "board.post", post).unwrap(), first);
    assert_eq!(
        call(
            &head,
            "board.retire",
            json!({"blockId":"report","sendId":"retire"})
        )
        .unwrap(),
        json!({"seq":2})
    );
    let ask = json!({"question":"Proceed?","sendId":"ask"});
    let first = call(&head, "board.ask", ask.clone()).unwrap();
    assert_eq!(first["seq"], 3);
    assert_eq!(
        first["blockId"],
        format!("ask-{}", first["requestID"].as_str().unwrap())
    );
    assert_eq!(call(&head, "board.ask", ask).unwrap(), first);
}

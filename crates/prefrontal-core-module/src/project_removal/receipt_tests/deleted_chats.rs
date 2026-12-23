use super::*;
use subc_client_rs::{RouteBindRequest, RouteHandle};
use subc_protocol::scope::{ScopeKind, ScopeStamp};
use subc_protocol::{BindIdentity, RouteTarget};

const DELETED_CHATS: &str = "project.removal_deleted_chats";
const QUICK_GONE: &str = "quick-gone";
const WORKER_GONE: &str = "alfonso:bg_review_gone";

async fn bind_module(
    module: &mut ModuleHarness,
    channel: u16,
    module_id: &str,
    harness: &str,
    scoped: bool,
) -> RouteHandle {
    let request = RouteBindRequest::new(
        RouteHandle::detached(channel, 1),
        RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        BindIdentity::new(harness, "project-removal-reader"),
    )
    .with_principal(Principal::Reserved {
        module_id: module_id.into(),
    });
    let request = if scoped {
        request.with_scope(ScopeStamp::new(
            Principal::Reserved {
                module_id: module_id.into(),
            },
            "example-scope".to_owned(),
            1,
            ScopeKind::Worker,
        ))
    } else {
        request
    };
    module.bind_route(request).await
}

fn chat(session_id: &str, outcome: &str) -> Value {
    json!({"runner":"broca", "harness":"broca", "session_id":session_id,
           "incarnation":"example-incarnation", "outcome":outcome})
}

#[tokio::test]
async fn project_removal_deleted_chats_reports_only_confirmed_deletions() {
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    state.store.adopt_daemon_machine_id(COMPUTER, NOW).unwrap();
    let fleet = Fleet::new(&[
        ("quick-idle", 2, "completed"),
        (QUICK_GONE, 3, "completed"),
        (RACED, 4, "completed"),
        (WORKER_GONE, 5, "completed"),
    ]);
    for session in ["quick-idle", QUICK_GONE, RACED] {
        add_quick(&state, session);
    }
    add_mason(
        &state,
        "bg_review_gone",
        "completed",
        true,
        json!({"module":"broca","harness":"broca"}),
    );
    let review = super::super::review(&state, fleet.as_ref(), json!({"project_id": PROJECT}))
        .await
        .unwrap();
    let digest = review["review_digest"].as_str().unwrap();
    assert_eq!(review["groups"][0]["chats"].as_array().unwrap().len(), 3);
    assert_eq!(review["groups"][1]["chats"].as_array().unwrap().len(), 1);

    // Two chats vanished after review, and a message changed a third.
    {
        let mut heads = fleet.heads.lock().unwrap();
        heads.remove(QUICK_GONE).unwrap();
        heads.remove(WORKER_GONE).unwrap();
        heads.get_mut(RACED).unwrap().0 += 1;
    }
    fleet.worker_offline.store(true, Relaxed);
    *fleet.receipts.lock().unwrap() = vec![
        receipt(
            &removal_id(8),
            PROJECT,
            json!([ours(digest, &["quick_sessions", "worker_chats"])]),
        ),
        receipt(
            &removal_id(9),
            PROJECT,
            json!([ours(digest, &["memories_local"])]),
        ),
    ];
    let removals = Removals {
        store: Arc::clone(&state.store),
        quick: Arc::clone(quick_sessions::service(&state)),
        port: fleet.clone(),
    };
    assert!(removals.pass().await);

    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let occipital = bind_module(&mut module, 1121, "occipital", "occipital", false).await;
    let local =
        json!({"principal":"reserved:occipital", "surface":"management", "harness":"occipital"});
    let desktop = bind(&mut module, 1122, Principal::Direct).await;
    let operator = json!({"principal":"direct", "surface":"management", "harness":"ck-desktop"});
    macro_rules! readback {
        ($id:expr) => {
            exchange(&mut module, occipital, &local, DELETED_CHATS, json!({"removal_id": removal_id($id)})).await
        };
    }
    let mixed = readback!(8);
    let quick_done = json!({"group":"quick_sessions", "status":"done", "chats":[
        chat(QUICK_GONE, "already_gone"), chat("quick-idle", "deleted"),
    ]});
    assert_eq!(
        mixed["reply"]["result"],
        json!({
            "removal_id": removal_id(8), "project_id": PROJECT, "computer": COMPUTER,
            "review_id": review["review_id"], "review_digest": digest, "receipt":"known",
            "groups":[quick_done, {"group":"worker_chats", "status":"pending"}],
        }),
        "{mixed}"
    );

    fleet.worker_offline.store(false, Relaxed);
    assert!(!removals.pass().await);
    let done = readback!(8);
    assert_eq!(
        done["reply"]["result"]["groups"],
        json!([
            quick_done, {"group":"worker_chats", "status":"done", "chats":[chat(WORKER_GONE, "already_gone")]},
        ])
    );
    assert_eq!(*fleet.erased.lock().unwrap(), [WORKER_GONE]);
    assert!(fleet
        .cleaned
        .lock()
        .unwrap()
        .iter()
        .any(|id| id == "qs_quick-gone"));
    let progress = exchange(
        &mut module,
        desktop,
        &operator,
        STATUS,
        json!({"removal_id": removal_id(8)}),
    )
    .await;
    assert_eq!(
        progress["reply"]["result"]["groups"],
        json!([
            {"group":"quick_sessions", "scope":"this_computer", "status":"done", "deleted":2, "kept_changed":1},
            {"group":"worker_chats", "scope":"this_computer", "status":"done", "deleted":1, "kept_changed":0},
        ])
    );

    let verdict = readback!(9);
    assert_eq!(
        verdict["reply"]["result"],
        json!({
            "removal_id": removal_id(9), "project_id": PROJECT, "computer": COMPUTER,
            "review_id": review["review_id"], "review_digest": digest, "receipt":"known", "groups":[
                {"group":"memories_local", "status":"review_mismatch"},
            ],
        })
    );
    let none = readback!(10);
    assert_eq!(
        none["reply"]["result"],
        json!({
            "removal_id": removal_id(10), "computer": COMPUTER, "receipt":"none", "groups":[],
        })
    );
    state.store.record_project_removal(&removal_id(11), &json!({"project_id":PROJECT, "groups":[{
        "group":"quick_sessions", "chats":[{
            "chat":{"runner":"broca", "harness":"broca", "session_id":"quick-idle"},
            "revision":{"incarnation":"example-incarnation", "history_version":0, "last_ordinal":2},
            "state":"deleted",
        }],
    }]}).to_string(), false).unwrap();
    assert_eq!(
        readback!(11)["reply"]["result"],
        json!({
            "removal_id":removal_id(11), "project_id":PROJECT, "computer":COMPUTER,
            "review_id":null, "review_digest":null, "receipt":"known",
            "groups":[{"group":"quick_sessions", "status":"done"}],
        })
    );

    let mut refusals = vec![
        exchange(
            &mut module,
            desktop,
            &operator,
            DELETED_CHATS,
            json!({"removal_id":removal_id(8)}),
        )
        .await,
    ];
    for (channel, module_id, harness, scoped) in [
        (1123, "astrocyte", "occipital", false),
        (1124, "occipital", "fed-app:remote", false),
        (1125, "occipital", "occipital", true),
    ] {
        let route = bind_module(&mut module, channel, module_id, harness, scoped).await;
        let label = json!({"principal":format!("reserved:{module_id}"), "surface":"management", "harness":harness, "scoped":scoped});
        refusals.push(
            exchange(
                &mut module,
                route,
                &label,
                DELETED_CHATS,
                json!({"removal_id":removal_id(8)}),
            )
            .await,
        );
    }
    for refusal in &refusals {
        assert_eq!(refusal["reply"]["code"], "occipital_required", "{refusal}");
    }
    for params in [
        json!({"removal_id":removal_id(8), "extra":true}),
        json!({}),
        json!({"removal_id":""}),
        json!({"removal_id":"x".repeat(129)}),
    ] {
        let invalid = exchange(&mut module, occipital, &local, DELETED_CHATS, params).await;
        assert_eq!(invalid["reply"]["code"], "invalid_params", "{invalid}");
        assert_eq!(
            invalid["reply"]["detail"]["field"], "removal_id",
            "{invalid}"
        );
        refusals.push(invalid);
    }
    assert_samples(BTreeMap::from([
        ("deleted-chats-known.json", mixed),
        ("deleted-chats-verdict.json", verdict),
        ("deleted-chats-no-receipt.json", none),
        ("deleted-chats-refusals.json", json!(refusals)),
    ]));
}

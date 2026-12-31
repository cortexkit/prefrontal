use super::{owners::Reply, *};
use cortexkit_role_llm_runner::session_hold::{
    apply, SessionHoldReply, SessionHoldRequest, SessionHoldState,
};
use prefrontal_core_store::inbox::MoveHoldOwner;
use std::sync::Mutex;

#[path = "session_hold/move_out.rs"]
mod move_out;

#[derive(Default)]
struct Runner {
    supports_hold: bool,
    away: bool,
    hold: Option<SessionHoldState>,
    queued: bool,
    started: bool,
    requests: Vec<SessionHoldRequest>,
}

fn script(rig: &Rig, runner: Arc<Mutex<Runner>>) {
    rig.state
        .store
        .register_head_session_scope(AGENT, crate::now_ms() as i64)
        .unwrap();
    scope_owner::scope_set_changed();
    rig.owners.script(move |call| {
        if call.owner != THALAMUS {
            return None;
        }
        let mut runner = runner.lock().unwrap();
        match call.method.as_str() {
            "role.describe" => Some(Reply::Answer(Ok(json!({"result": {
                "capabilities": if runner.supports_hold { vec!["session_hold"] } else { vec![] },
                "majors": [{"version":"llm-runner/v1","ops":["session.hold"]}]
            }})))),
            "session.hold" => {
                assert!(runner.supports_hold, "an unadvertised operation was called");
                let request: SessionHoldRequest =
                    serde_json::from_value(call.params.clone()).unwrap();
                assert_eq!(request.reason.as_deref(), Some("agent_asleep"));
                assert_eq!(call.route["identity"]["session"], app::tests::OLD);
                runner.requests.push(request.clone());
                if runner.away {
                    return Some(Reply::Answer(Err(
                        json!({"code":"module_unavailable","message":"Runner away"}),
                    )));
                }
                let previous = runner
                    .hold
                    .clone()
                    .unwrap_or_else(|| SessionHoldState::new(false, 0));
                let (state, _) = apply(&previous, &request);
                if !state.on && runner.queued {
                    runner.queued = false;
                    runner.started = true;
                }
                let reply = SessionHoldReply::new(state.clone(), u64::from(runner.queued));
                runner.hold = Some(state);
                Some(Reply::Answer(Ok(json!({"result":reply}))))
            }
            _ => None,
        }
    });
}

async fn dnd(rig: &Rig, method: &str, owner: MoveHoldOwner, until: Option<i64>) -> Value {
    let mut params = json!({"scope":{"kind":"agent_move","agent_id":AGENT}});
    if let Some(until) = until {
        params["until_ms"] = json!(until);
    }
    rig.state
        .manager
        .dispatch_operator_dnd(method, params, true, Some(owner))
        .await
        .unwrap()
}

fn on(runner: &Mutex<Runner>) -> bool {
    runner
        .lock()
        .unwrap()
        .hold
        .as_ref()
        .is_some_and(|hold| hold.on)
}

#[tokio::test]
async fn session_hold_sleep_precedes_reply_and_wake_releases_runner_queue() {
    let rig = Rig::new("opencode2", false).await;
    let runner = Arc::new(Mutex::new(Runner {
        supports_hold: true,
        ..Default::default()
    }));
    script(&rig, runner.clone());
    assert_eq!(
        dnd(&rig, "dnd.set", MoveHoldOwner::Person, None).await["held"],
        true
    );
    assert!(
        on(&runner),
        "Sleep must be confirmed before dnd.set answers"
    );
    runner.lock().unwrap().queued = true;
    assert_eq!(
        dnd(&rig, "dnd.clear", MoveHoldOwner::Person, None).await["held"],
        false
    );
    assert!(!on(&runner));
    assert!(
        runner.lock().unwrap().started,
        "the runner starts its queued submission on wake"
    );

    let before = runner.lock().unwrap().requests.len();
    let now = crate::now_ms() as i64;
    dnd(&rig, "dnd.set", MoveHoldOwner::Restart, Some(now + 60_000)).await;
    assert_eq!(runner.lock().unwrap().requests.len(), before);
    dnd(&rig, "dnd.set", MoveHoldOwner::Person, None).await;
    let before = runner.lock().unwrap().requests.len();
    dnd(&rig, "dnd.clear", MoveHoldOwner::Restart, None).await;
    assert_eq!(runner.lock().unwrap().requests.len(), before);
    assert!(on(&runner));
    rig.close().await;
}

fn ready(ready: bool) -> Option<subc_client_rs::CatalogList> {
    let mut list = owner_catalog();
    list["modules"][0]["ready"] = json!(ready);
    Some(serde_json::from_value(list).unwrap())
}

#[tokio::test]
async fn session_hold_release_only_cleans_up_on_wake_but_does_not_read_untouched_chats() {
    let rig = Rig::new("opencode2", false).await;
    rig.state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO module_config (key, value_json, updated_at) VALUES
             ('runner_head_session_hold.first_upgrade_program_version', 'null', 1)",
                [],
            )
        })
        .unwrap();
    assert!(rig
        .state
        .store
        .runner_head_wanted_holds()
        .unwrap()
        .is_empty());
    let runner = Arc::new(Mutex::new(Runner {
        supports_hold: true,
        hold: Some(SessionHoldState::new(true, 12).with_reason("agent_asleep")),
        ..Default::default()
    }));
    script(&rig, runner.clone());
    assert_eq!(
        dnd(&rig, "dnd.set", MoveHoldOwner::Person, None).await["held"],
        true
    );
    assert!(runner.lock().unwrap().requests.is_empty());
    dnd(&rig, "dnd.clear", MoveHoldOwner::Person, None).await;
    let runner = runner.lock().unwrap();
    assert!(!runner.hold.as_ref().unwrap().on);
    assert_eq!(runner.requests[0].rev, 0);
    assert!(runner.requests.iter().all(|request| !request.on));
    drop(runner);
    rig.close().await;
}

#[tokio::test]
async fn session_hold_wake_survives_runner_downgrade_and_is_read_on_return() {
    let rig = Rig::new("opencode2", false).await;
    let runner = Arc::new(Mutex::new(Runner {
        supports_hold: true,
        ..Default::default()
    }));
    script(&rig, runner.clone());
    let (catalog, changes) = tokio::sync::watch::channel(ready(true));
    let watch = prefrontal_core_module::runner_head_runtime::spawn_session_hold_reconcile_for_test(
        rig.state.manager.clone(),
        changes,
    );
    dnd(&rig, "dnd.set", MoveHoldOwner::Person, None).await;
    assert!(on(&runner));
    let sent = runner.lock().unwrap().requests.len();
    runner.lock().unwrap().supports_hold = false;
    catalog.send(ready(false)).unwrap();
    dnd(&rig, "dnd.clear", MoveHoldOwner::Person, None).await;
    assert!(on(&runner));
    let wanted = rig
        .state
        .store
        .runner_head_wanted_hold(AGENT)
        .unwrap()
        .unwrap();
    assert!(!wanted.on_at(crate::now_ms() as i64));
    assert!(rig
        .state
        .store
        .runner_head_hold_evidence(&wanted.chat)
        .unwrap()
        .confirmed
        .is_none());
    assert_eq!(runner.lock().unwrap().requests.len(), sent);

    runner.lock().unwrap().supports_hold = true;
    runner.lock().unwrap().queued = true;
    catalog.send(ready(true)).unwrap();
    rig.wait(
        "the returning runner must lift the hold before starting its message",
        || runner.lock().unwrap().started,
    )
    .await;
    let runner = runner.lock().unwrap();
    assert!(!runner.hold.as_ref().unwrap().on);
    assert!(runner.requests[sent..]
        .iter()
        .any(|request| request.rev == 0));
    drop(runner);
    watch.abort();
    let _ = watch.await;
    rig.close().await;
}

#[tokio::test]
async fn session_hold_boot_roster_retries_without_another_change() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static DENIED: AtomicUsize = AtomicUsize::new(0);
    let rig = Rig::new("opencode2", false).await;
    let runner = Arc::new(Mutex::new(Runner {
        supports_hold: true,
        hold: Some(SessionHoldState::new(true, 12).with_reason("agent_asleep")),
        queued: true,
        ..Default::default()
    }));
    script(&rig, runner.clone());
    rig.state
        .store
        .mark_live_runner_head_holds_unknown()
        .unwrap();
    // The roster names the hold table only inside a subquery, which this fault
    // lets pass, so the fault takes a table that the roster joins directly.
    rig.state
        .store
        .deny_sql_table_read("agent_move_freeze", &DENIED);
    let (_catalog, changes) = tokio::sync::watch::channel(ready(true));
    let watch = prefrontal_core_module::runner_head_runtime::spawn_session_hold_reconcile_for_test(
        rig.state.manager.clone(),
        changes,
    );
    rig.wait("the boot roster read failed", || {
        format!("{:?}", rig.logs.entries()).contains("Reading wanted runner session holds failed")
    })
    .await;
    assert_ne!(DENIED.load(Ordering::SeqCst), 0);
    assert!(on(&runner));
    rig.state.store.clear_sql_fault();
    rig.wait("the roster retry lets the queued submission start", || {
        runner.lock().unwrap().started
    })
    .await;
    assert!(!on(&runner));
    watch.abort();
    let _ = watch.await;
    rig.close().await;
}

#[tokio::test]
async fn session_hold_arrival_is_unknown_and_person_wrote_and_deadline_wake() {
    let mut rig = Rig::new("opencode2", false).await;
    // The local binding has just been adopted and no local hold evidence came with it.
    let runner = Arc::new(Mutex::new(Runner {
        supports_hold: true,
        hold: Some(SessionHoldState::new(true, 12).with_reason("agent_asleep")),
        ..Default::default()
    }));
    script(&rig, runner.clone());
    rig.state
        .store
        .mark_live_runner_head_holds_unknown()
        .unwrap();
    let (_catalog, changes) = tokio::sync::watch::channel(ready(true));
    let watch = prefrontal_core_module::runner_head_runtime::spawn_session_hold_reconcile_for_test(
        rig.state.manager.clone(),
        changes,
    );
    rig.wait("an adopted chat with no Sleep claim was woken", || {
        !on(&runner)
    })
    .await;
    assert_eq!(runner.lock().unwrap().requests[0].rev, 0);

    dnd(&rig, "dnd.set", MoveHoldOwner::Person, None).await;
    assert!(on(&runner));
    rig.route = rig
        .module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(198, 1),
                RouteTarget::ManagementSurface {
                    module_id: PREFRONTAL_MODULE_ID.into(),
                },
                BindIdentity::new("occipital", ""),
            )
            .with_principal(Principal::Reserved {
                module_id: "occipital".into(),
            }),
        )
        .await;
    let wrote = rig.request("agent.person_wrote", json!({
        "runner":THALAMUS,"harness":"opencode2","session":app::tests::OLD,"written_at_ms":crate::now_ms()
    })).await;
    assert_eq!(wrote["woke"], true);
    rig.wait("the person's message lifted the runner hold", || {
        !on(&runner)
    })
    .await;

    let until = crate::now_ms() as i64 + 750;
    dnd(&rig, "dnd.set", MoveHoldOwner::Person, Some(until)).await;
    assert!(on(&runner));
    rig.wait(
        "the Sleep deadline lifted the runner hold without another event",
        || !on(&runner),
    )
    .await;
    watch.abort();
    let _ = watch.await;
    rig.close().await;
}

#[tokio::test]
async fn session_hold_runner_return_and_newer_revision_reconcile_latest_claim() {
    // The highest revision that the contract allows, and it may only lift a hold.
    const HIGHEST: u64 = (1 << 53) - 1;
    let rig = Rig::new("opencode2", false).await;
    let runner = Arc::new(Mutex::new(Runner {
        supports_hold: true,
        ..Default::default()
    }));
    script(&rig, runner.clone());
    rig.state
        .store
        .mark_live_runner_head_holds_unknown()
        .unwrap();
    dnd(&rig, "dnd.clear", MoveHoldOwner::Person, None).await;
    assert_eq!(runner.lock().unwrap().requests.len(), 1);
    runner.lock().unwrap().hold = Some(SessionHoldState::new(false, HIGHEST - 2));
    dnd(&rig, "dnd.set", MoveHoldOwner::Person, None).await;
    assert!(on(&runner));
    assert_eq!(runner.lock().unwrap().requests[2].rev, HIGHEST - 1);
    dnd(&rig, "dnd.clear", MoveHoldOwner::Person, None).await;
    assert!(!on(&runner));

    // Start the outage with a fresh revision history for the fake chat.
    rig.state
        .store
        .mark_live_runner_head_holds_unknown()
        .unwrap();
    runner.lock().unwrap().hold = None;
    runner.lock().unwrap().away = true;
    let (catalog, changes) = tokio::sync::watch::channel(ready(false));
    let watch = prefrontal_core_module::runner_head_runtime::spawn_session_hold_reconcile_for_test(
        rig.state.manager.clone(),
        changes,
    );
    let sleep = tokio::time::timeout(
        Duration::from_secs(3),
        dnd(&rig, "dnd.set", MoveHoldOwner::Person, None),
    )
    .await
    .unwrap();
    assert_eq!(sleep["held"], true);
    assert!(!on(&runner));
    runner.lock().unwrap().away = false;
    catalog.send(ready(true)).unwrap();
    rig.wait("the returning runner receives the hold", || on(&runner))
        .await;

    runner.lock().unwrap().away = true;
    catalog.send(ready(false)).unwrap();
    dnd(&rig, "dnd.clear", MoveHoldOwner::Person, None).await;
    dnd(&rig, "dnd.set", MoveHoldOwner::Person, None).await;
    dnd(&rig, "dnd.clear", MoveHoldOwner::Person, None).await;
    assert!(on(&runner));
    runner.lock().unwrap().away = false;
    catalog.send(ready(true)).unwrap();
    rig.wait(
        "a Wake during the outage does not leave a hold behind",
        || !on(&runner),
    )
    .await;
    watch.abort();
    let _ = watch.await;
    rig.close().await;
}

#[tokio::test]
async fn session_hold_is_not_called_without_its_feature_group() {
    let rig = Rig::new("opencode2", false).await;
    let runner = Arc::new(Mutex::new(Runner::default()));
    script(&rig, runner.clone());
    assert_eq!(
        dnd(&rig, "dnd.set", MoveHoldOwner::Person, None).await["held"],
        true
    );
    assert!(rig
        .owners
        .calls()
        .iter()
        .any(|call| call.method == "role.describe"));
    assert!(runner.lock().unwrap().requests.is_empty());
    rig.close().await;
}

#[tokio::test]
async fn session_hold_is_not_rewritten_after_restart_when_sleep_still_wants_it() {
    let rig = Rig::new("opencode2", false).await;
    let runner = Arc::new(Mutex::new(Runner {
        supports_hold: true,
        ..Default::default()
    }));
    script(&rig, runner.clone());
    dnd(&rig, "dnd.set", MoveHoldOwner::Person, None).await;
    assert!(on(&runner));
    let calls = runner.lock().unwrap().requests.len();

    let Rig {
        state,
        daemon,
        scopes,
        mut module,
        root,
        ..
    } = rig;
    module.shutdown().await;
    drop(module);
    scopes.abort();
    let _ = scopes.await;
    drop(state);

    let sqlite = root.join("store.sqlite");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "route-bind-scope-test",
            sqlite.to_string_lossy(),
        ))
        .unwrap(),
    );
    let manager =
        ManagerRuntime::new_for_tests(store.clone(), root.join("subc.json"), sqlite, root);
    let scopes = sync_scopes(store);
    let params = json!({"scope":{"kind":"agent_move","agent_id":AGENT}});
    assert_eq!(
        manager
            .dispatch_operator_dnd("dnd.set", params.clone(), true, Some(MoveHoldOwner::Person))
            .await
            .unwrap()["held"],
        true
    );
    assert_eq!(runner.lock().unwrap().requests.len(), calls);
    manager
        .dispatch_operator_dnd("dnd.clear", params, true, Some(MoveHoldOwner::Person))
        .await
        .unwrap();
    assert!(!on(&runner));
    scopes.abort();
    let _ = scopes.await;
    daemon.abort();
    let _ = daemon.await;
}

#[tokio::test]
async fn session_hold_reaches_the_staged_chat_before_the_first_send() {
    let rig = Rig::new("opencode2", false).await;
    let mut describe: Value = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-head-selection-v2/after/role.describe.json"
    )))
    .unwrap();
    describe["result"]["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("session_hold"));
    describe["result"]["majors"][0]["ops"]
        .as_array_mut()
        .unwrap()
        .push(json!("session.hold"));
    let mut state = SessionHoldState::new(false, 0);
    rig.owners.script(move |call| {
        if call.owner != BROCA {
            return None;
        }
        match call.method.as_str() {
            "role.describe" => Some(Reply::Answer(Ok(describe.clone()))),
            "session.hold" => {
                let request = serde_json::from_value(call.params.clone()).unwrap();
                (state, _) = apply(&state, &request);
                Some(Reply::Answer(Ok(
                    json!({"result":SessionHoldReply::new(state.clone(), 0)}),
                )))
            }
            "session.send" => {
                assert!(
                    state.on,
                    "the destination must be held before its first send"
                );
                Some(Reply::Answer(Ok(
                    json!({"result":{"state":"pending","submission_id":"first-send"}}),
                )))
            }
            _ => None,
        }
    });
    dnd(&rig, "dnd.set", MoveHoldOwner::Person, None).await;
    let id = rig.drive_legacy_copy(BROCA);
    rig.owners.settle_release.notify_one();
    rig.wait(
        "Sleep does not stop cutover of the queued first send",
        || rig.row(&id).state == SwitchState::Done,
    )
    .await;
    let binding = rig.state.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(binding.runner_module, BROCA);
    let evidence = rig
        .state
        .store
        .runner_head_hold_evidence(&(&binding).into())
        .unwrap();
    assert!(evidence.confirmed.is_some_and(|(on, _)| on));
    assert!(
        rig.held(),
        "ending the move did not end the person's Sleep claim"
    );
    rig.close().await;
}

use prefrontal_base::harness_move::ports::{Answer, ExportFile, TranslateRefusal, Translation};
use tokio::sync::oneshot;

use super::*;

const ID: &str = "broca-scope-restart";
const DESTINATION: &str = "ses_000000000000000000000000000000c1";

fn seed_unstaged_import(store: &AlfonsoCoreStore) {
    let source = store.runner_head_binding(AGENT).unwrap().unwrap();
    let now = now_ms() as i64;
    assert_eq!(
        store
            .start_app_runner_head_switch(ID, AGENT, Some(&source), BROCA, &source.model, now)
            .unwrap(),
        StartSwitch::Held
    );
    assert!(store.mark_runner_head_switch_drained(ID, now).unwrap());
    assert!(store
        .pin_app_runner_head_switch_destination_name(ID, DESTINATION, now)
        .unwrap());
    for (from, to) in [
        (SwitchStep::Hold, SwitchStep::WrapUp),
        (SwitchStep::WrapUp, SwitchStep::Translate),
        (SwitchStep::Translate, SwitchStep::Import),
    ] {
        assert!(store
            .set_app_runner_head_switch_step(ID, from, to, SwitchStepState::Running, None, now)
            .unwrap());
    }
    let file: ExportFile = serde_json::from_value(json!({
        "source":{"harness":"opencode2","session":source.native_session,"path":"/fake/export","sha256":"b".repeat(64)},
        "source_map":{"path":"/fake/export-map","sha256":"c".repeat(64)},"tag_floor":1
    })).unwrap();
    assert!(store
        .mark_app_runner_head_switch_call_attempted(ID, SwitchCall::Translate, now)
        .unwrap());
    assert!(store
        .record_app_runner_head_switch_call_reply(
            ID,
            SwitchCall::Translate,
            &json!(Answer::<_, TranslateRefusal>::Accepted(Translation::Broca(
                file
            ))),
            now,
        )
        .unwrap());
}

#[tokio::test]
async fn broca_import_view_and_first_send_keep_the_staged_scope_across_restart() {
    let rig = Rig::new("opencode2", false).await;
    seed_unstaged_import(&rig.state.store);
    let before = rig.row(ID);
    assert_eq!(before.app.unwrap().step, SwitchStep::Import);
    assert!(!before.scope_staged);
    rig.state
        .store
        .register_head_session_scope(AGENT, now_ms() as i64)
        .unwrap();
    let source_scope = rig
        .state
        .store
        .session_scope_for_agent(AGENT)
        .unwrap()
        .unwrap();

    // Keep the first driver on its own runtime so shutting it down cancels any
    // in-flight work, not the fake daemon or its record of the import route.
    let mut first_run = true;
    rig.owners.script(move |call| {
        (call.method == "move.run" && std::mem::take(&mut first_run))
            .then_some(super::owners::Reply::Silence)
    });
    let (stop, stopped) = oneshot::channel();
    let manager = Arc::clone(&rig.state.manager);
    let driver = tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let registry = prefrontal_core_module::harness_move_clients::registry(&manager);
                registry.signal(ID);
                let _ = stopped.await;
            });
    });
    rig.wait("copy did not pass the point of no return", || {
        rig.owners
            .calls()
            .iter()
            .any(|call| call.method == "move.run")
    })
    .await;
    assert!(rig.row(ID).scope_staged);
    assert!(rig
        .row(ID)
        .app
        .unwrap()
        .call_replies
        .contains_key(&SwitchCall::Import));
    stop.send(()).unwrap();
    driver.await.unwrap();

    let Rig {
        state,
        owners,
        daemon,
        scopes,
        mut module,
        root,
        ..
    } = rig;
    module.shutdown().await;
    drop(module);
    scopes.abort();
    assert!(scopes.await.unwrap_err().is_cancelled());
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
        ManagerRuntime::new_for_tests(store.clone(), root.join("subc.json"), sqlite, root.clone());
    use prefrontal_core_module::persona_selection_test_support::{
        default_persona_pin, publish_catalog,
    };
    publish_catalog(&manager, &root, &[default_persona_pin(&root)]).await;
    let scopes = sync_scopes(store.clone());
    owners.settle_release.notify_one();
    prefrontal_core_module::harness_move_clients::registry(&manager)
        .start_existing()
        .unwrap();
    assert!(
        eventually(|| {
            let row = store.app_runner_head_switch(ID).unwrap().unwrap();
            row.state == SwitchState::Done && row.app.unwrap().done_notice_sent
        })
        .await,
        "restarted switch did not finish; owner calls: {:?}",
        names(&owners.calls())
    );

    let calls = owners.switch_calls();
    let history_and_send: Vec<_> = calls
        .iter()
        .filter(|call| {
            matches!(
                call.method.as_str(),
                "session.import" | "session.install_view" | "session.send"
            )
        })
        .collect();
    assert_eq!(
        history_and_send
            .iter()
            .map(|call| call.method.as_str())
            .collect::<Vec<_>>(),
        ["session.import", "session.install_view", "session.send"],
    );
    for call in &history_and_send {
        assert_eq!(
            call.route["target"],
            json!(RouteTarget::ManagementSurface {
                module_id: BROCA.into()
            }),
            "{} target",
            call.method
        );
        assert_eq!(
            call.route["identity"],
            json!(BindIdentity::new(BROCA, DESTINATION)),
            "{} bind",
            call.method
        );
        assert_eq!(
            call.route["scope"]["owner"],
            json!(Principal::Reserved {
                module_id: PREFRONTAL_MODULE_ID.into()
            }),
            "{} scope owner",
            call.method
        );
        assert_eq!(
            call.route["scope"]["ref"],
            json!(source_scope.scope_ref),
            "{} scope ref",
            call.method
        );
        assert_eq!(
            call.route["scope"]["scope_epoch"],
            json!(source_scope.scope_epoch + 1),
            "{} scope epoch",
            call.method
        );
    }
    assert_eq!(history_and_send[2].params["send_id"], format!("{ID}:first"));
    scopes.abort();
    daemon.abort();
    let _ = scopes.await;
    let _ = daemon.await;
}

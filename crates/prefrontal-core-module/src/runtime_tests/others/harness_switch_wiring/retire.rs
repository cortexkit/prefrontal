use std::sync::atomic::Ordering;

use prefrontal_core_store::agent_identity_replica::{
    IdentityAgent, IdentityEntry, IdentityPage, IdentitySnapshot,
};
use tokio::sync::Notify;

use super::*;

fn retire(store: &AlfonsoCoreStore) {
    store.prepare_deferred_migration_indexes().unwrap();
    let now = now_ms() as i64;
    let incarnation = "0123456789abcdef".to_owned();
    let mut row: IdentityAgent = serde_json::from_value(json!({
        "agent_id":AGENT, "name":"Switch App Head", "tag":"switch-app-head", "role":"head",
        "project_id":"switch-app-project", "workspace_id":null, "labels":[], "avatar":null,
        "github_identity":null, "status":"live", "merged_into":null,
        "supervisor_agent_id":null, "request_key":null, "name_version":1,
        "name_normalization_version":1, "created_at_ms":1, "updated_at_ms":1,
        "terminal_at_ms":null, "agent_generation":1
    }))
    .unwrap();
    prefrontal_core_module::identity_test_support::await_first_identity_import(store);
    let epoch = store.begin_agent_identity_sync("test").unwrap();
    store
        .replace_agent_identity_snapshot(
            &IdentitySnapshot {
                incarnation: incarnation.clone(),
                generation: 1,
                agents: vec![row.clone()],
                claims: vec![],
            },
            epoch,
            now,
        )
        .unwrap();
    store.activate_agent_identity_replica(now).unwrap();
    row.status = "retired".into();
    row.terminal_at_ms = Some(now);
    row.updated_at_ms = now;
    row.agent_generation = 2;
    store
        .apply_agent_identity_page(
            &IdentityPage {
                incarnation,
                generation: 2,
                cursor: 2,
                entries: vec![IdentityEntry {
                    seq: 2,
                    op: "agent.dispose".into(),
                    agent_id: AGENT.into(),
                    agent_generation: 2,
                    row,
                    claims: vec![],
                    old_display_name: None,
                    new_display_name: None,
                    status: None,
                    merged_into: None,
                }],
            },
            epoch,
            now,
        )
        .unwrap();
    assert_eq!(store.retired_agents_for_cleanup().unwrap(), [AGENT]);
}

fn cleanup(rig: &Rig) -> JoinHandle<()> {
    let manager = Arc::clone(&rig.state.manager);
    let drivers = app::drivers(&rig.state).clone();
    tokio::spawn(async move {
        manager
            .run_retired_agent_cleanup(&Notify::new(), &drivers)
            .await;
    })
}

fn stoppable_cleanup(rig: &Rig) -> (JoinHandle<()>, tokio::sync::oneshot::Sender<()>) {
    let manager = Arc::clone(&rig.state.manager);
    let drivers = app::drivers(&rig.state).clone();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        manager
            .run_retired_agent_cleanup_until(&Notify::new(), &drivers, stopped)
            .await;
    });
    (task, stop)
}

async fn stop_cleanup(task: JoinHandle<()>) {
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}

fn releases(owners: &Owners, destination: &str) -> Vec<Call> {
    owners
        .calls()
        .into_iter()
        .filter(|call| {
            call.method == "session.release" && call.route["identity"]["session"] == destination
        })
        .collect()
}

fn assert_source_released(rig: &Rig) {
    let calls = releases(&rig.owners, app::tests::OLD);
    assert_eq!(calls.len(), 1, "release must target the switch source");
    assert_eq!(calls[0].owner, THALAMUS);
    assert_eq!(
        calls[0].route["identity"],
        json!(BindIdentity::new("opencode2", app::tests::OLD))
    );
    assert!(calls[0].route["scope"].is_null());
    assert_eq!(calls[0].params, json!({}));
    assert_eq!(
        source_release(rig).unwrap().outcome.as_deref(),
        Some("deleted")
    );
}

fn source_release(
    rig: &Rig,
) -> Option<prefrontal_core_store::runner_session_release::RunnerSessionRelease> {
    rig.state
        .store
        .runner_session_release(rig.root.to_str().unwrap(), app::tests::OLD)
        .unwrap()
}

fn release_status(rig: &Rig, id: &str) -> Value {
    rig.row(id).app.unwrap().progress.unwrap_or_default()["retirement_release"]["status"].clone()
}

async fn stuck_before_start(rig: &mut Rig, to: &str) -> (String, String) {
    rig.owners.reject_first_view.store(true, Ordering::SeqCst);
    let id = rig.drive_legacy_copy(to);
    rig.wait("first view rejection did not stop the switch", || {
        rig.row(&id).state == SwitchState::Stuck
    })
    .await;
    let row = rig.row(&id);
    let destination = row.destination.unwrap().native_session;
    let app = row.app.unwrap();
    assert_eq!(app.step, SwitchStep::FirstView);
    assert_eq!(app.stopped.unwrap().code, SwitchStopCode::ViewRejected);
    assert!(app.point_of_no_return_at_ms.is_some());
    (id, destination)
}

#[tokio::test]
async fn retirement_releases_a_stuck_unstarted_destination_once() {
    for (to, owner) in [(BROCA, BROCA), ("claude-code", THALAMUS)] {
        let mut rig = Rig::new("opencode2", false).await;
        let (id, destination) = stuck_before_start(&mut rig, to).await;
        rig.owners.settle_release.notify_one();
        retire(&rig.state.store);
        let row = rig.row(&id);
        rig.state
            .store
            .start_app_runner_head_switch(
                &id,
                AGENT,
                None,
                &row.target_harness,
                &row.target_model,
                now_ms() as i64,
            )
            .unwrap();
        assert_eq!(rig.row(&id).state, SwitchState::Stuck);
        let task = cleanup(&rig);
        rig.wait("retirement did not end the switch", || {
            rig.row(&id).app.unwrap().ended_at_ms.is_some()
        })
        .await;
        rig.wait("retirement did not confirm the destination release", || {
            release_status(&rig, &id) == "accepted"
        })
        .await;
        let row = rig.row(&id);
        assert_eq!(row.state, SwitchState::Aborted);
        assert!(!row.scope_staged);
        assert!(!rig.held());
        let calls = releases(&rig.owners, &destination);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].owner, owner);
        assert_eq!(calls[0].params, json!({}));
        rig.owners.settle_release.notify_one();
        assert_eq!(
            rig.state
                .manager
                .work
                .run_runner_session_release_pass()
                .await
                .released,
            1
        );
        assert_source_released(&rig);
        assert_eq!(source_release(&rig).unwrap().reason, "switch_source");
        stop_cleanup(task).await;
        rig.close().await;
    }
}

#[tokio::test]
async fn retirement_cleanup_does_not_resend_a_recorded_release_after_restart() {
    let mut rig = Rig::new("opencode2", false).await;
    let (id, destination) = stuck_before_start(&mut rig, BROCA).await;
    retire(&rig.state.store);
    let (task, stop) = stoppable_cleanup(&rig);
    rig.wait("destination release outcome was not recorded", || {
        release_status(&rig, &id) == "accepted"
    })
    .await;
    // Aborting the loop can detach its blocking receipt write with the store clone
    // still alive. Stop between passes and join the task before reopening the store.
    stop.send(()).unwrap();
    task.await.unwrap();
    assert_eq!(releases(&rig.owners, &destination).len(), 1);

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
        AlfonsoCoreStore::reopen_agent_identity_for_test(&prefrontal_core_store::dev_descriptor(
            "route-bind-scope-test",
            sqlite.to_string_lossy(),
        ))
        .unwrap(),
    );
    // The destination reply and the cleanup receipt are separate writes. A restart can
    // leave the receipt unfinished, but must not make the destination actionable again.
    let now = now_ms() as i64;
    assert!(store
        .end_retired_app_switches(AGENT, now)
        .unwrap()
        .is_empty());
    let manager = Arc::new(ManagerRuntime::new_for_tests(
        Arc::clone(&store),
        root.join("subc.json"),
        sqlite,
        root.clone(),
    ));
    let drivers = prefrontal_core_module::harness_move_clients::registry(&manager);
    let task = {
        let manager = Arc::clone(&manager);
        tokio::spawn(async move {
            manager
                .run_retired_agent_cleanup(&Notify::new(), &drivers)
                .await;
        })
    };

    owners.settle_release.notify_one();
    assert_eq!(
        manager
            .work
            .run_runner_session_release_pass_at(now)
            .await
            .released,
        1
    );
    let source = store
        .runner_session_release(root.to_str().unwrap(), app::tests::OLD)
        .unwrap()
        .unwrap();
    assert_eq!(source.reason, "switch_source");
    assert_eq!(source.finished_at_ms, Some(now));
    assert_eq!(source.outcome.as_deref(), Some("deleted"));
    assert!(
        eventually(|| store.retired_agents_for_cleanup().unwrap().is_empty()).await,
        "retirement cleanup did not complete after the releases were confirmed"
    );

    owners.settle_release.notify_one();
    assert_eq!(
        manager
            .work
            .run_runner_session_release_pass_at(now + 1_000)
            .await
            .released,
        0
    );
    assert_eq!(releases(&owners, &destination).len(), 1);
    assert_eq!(releases(&owners, app::tests::OLD).len(), 1);
    stop_cleanup(task).await;
    daemon.abort();
    let _ = daemon.await;
}

#[tokio::test]
async fn retirement_ends_a_stuck_switch_without_releasing_its_started_destination() {
    for reply_held in [false, true] {
        let rig = Rig::new("opencode2", false).await;
        rig.owners
            .hold_first_send
            .store(reply_held, Ordering::SeqCst);
        let id = rig.drive_legacy_copy(BROCA);
        rig.wait("first send did not reach expected milestone", || {
            if reply_held {
                rig.owners
                    .calls()
                    .iter()
                    .any(|call| call.method == "session.send")
            } else {
                rig.row(&id)
                    .destination
                    .is_some_and(|binding| binding.adopted_at_ms.is_some())
            }
        })
        .await;
        let row = rig.row(&id);
        let app = row.app.unwrap();
        assert!(app.attempted_calls.contains(&SwitchCall::FirstSend));
        assert_eq!(app.first_send_reply.is_none(), reply_held);
        let destination = row.destination.unwrap().native_session;
        assert!(rig
            .state
            .store
            .mark_app_runner_head_switch_stuck(
                &id,
                SwitchStopCode::TimedOut,
                "test stopped cutover",
                now_ms() as i64,
            )
            .unwrap());
        retire(&rig.state.store);
        let task = cleanup(&rig);
        rig.wait("retirement did not end the switch", || {
            rig.row(&id).state == SwitchState::Aborted
        })
        .await;
        assert_eq!(release_status(&rig, &id), "start_attempted");
        assert!(releases(&rig.owners, &destination).is_empty());
        stop_cleanup(task).await;
        rig.close().await;
    }
}

#[tokio::test]
async fn retirement_retries_release_after_a_lost_reply() {
    let mut rig = Rig::new("opencode2", false).await;
    let (id, destination) = stuck_before_start(&mut rig, BROCA).await;
    rig.owners
        .drop_next_broca_release_reply
        .store(true, Ordering::SeqCst);
    retire(&rig.state.store);
    let task = cleanup(&rig);
    rig.wait(
        "transport failure lost the pending destination release",
        || release_status(&rig, &id) == "accepted",
    )
    .await;
    assert_eq!(releases(&rig.owners, &destination).len(), 2);
    stop_cleanup(task).await;
    rig.close().await;
}

#[tokio::test]
async fn retirement_records_a_terminal_release_failure() {
    for (reply, status) in [
        (
            Err(json!({"code":"unauthorized","message":"not the first principal"})),
            "refused",
        ),
        (Ok(json!({"result":{"state":"unexpected"}})), "unreadable"),
    ] {
        let mut rig = Rig::new("opencode2", false).await;
        let (id, destination) = stuck_before_start(&mut rig, BROCA).await;
        rig.owners.reply_to_broca_release(reply);
        retire(&rig.state.store);
        let task = cleanup(&rig);
        rig.wait("terminal release failure was not recorded", || {
            release_status(&rig, &id) == status
        })
        .await;
        assert_eq!(rig.row(&id).state, SwitchState::Aborted);
        assert_eq!(releases(&rig.owners, &destination).len(), 1);
        stop_cleanup(task).await;
        rig.close().await;
    }
}

#[tokio::test]
async fn retirement_releases_a_running_post_point_switch_source_without_closing_the_switch() {
    let rig = Rig::new("opencode2", true).await;
    let id = rig.drive_legacy_copy(BROCA);
    rig.wait("switch did not reach move.run", || {
        rig.owners
            .calls()
            .iter()
            .any(|call| call.method == "move.run")
    })
    .await;
    let row = rig.row(&id);
    assert_eq!(row.state, SwitchState::Running);
    assert!(row.app.unwrap().point_of_no_return_at_ms.is_some());
    let destination = row.destination.unwrap().native_session;
    retire(&rig.state.store);
    {
        let wake = Notify::new();
        let drivers = app::drivers(&rig.state);
        let mut cleanup =
            std::pin::pin!(rig.state.manager.run_retired_agent_cleanup(&wake, drivers));
        assert!(futures_util::poll!(&mut cleanup).is_pending());
    }
    let row = rig.row(&id);
    assert_eq!(row.state, SwitchState::Running);
    assert!(row.app.unwrap().ended_at_ms.is_none());
    assert!(rig.held());
    assert!(releases(&rig.owners, &destination).is_empty());
    rig.owners.settle_release.notify_one();
    assert_eq!(
        rig.state
            .manager
            .work
            .run_runner_session_release_pass()
            .await
            .released,
        1
    );
    assert_source_released(&rig);
    assert_eq!(source_release(&rig).unwrap().reason, "switch_source");
    rig.owners.settle_move_run.notify_one();
    rig.close().await;
}

#[tokio::test]
async fn a_switch_that_stops_after_the_retirement_cleanup_still_releases_its_destination() {
    // Magic Context answers move.run late, and with a source that went on meanwhile.
    let rig = Rig::new("opencode2", true).await;
    let id = rig.drive_legacy_copy(BROCA);
    rig.wait("switch did not reach move.run", || {
        rig.owners
            .calls()
            .iter()
            .any(|call| call.method == "move.run")
    })
    .await;
    let destination = rig.row(&id).destination.unwrap().native_session;
    retire(&rig.state.store);
    let task = cleanup(&rig);
    rig.wait(
        "the cleanup did not finish beside the running switch",
        || {
            rig.state
                .store
                .retired_agents_for_cleanup()
                .unwrap()
                .is_empty()
        },
    )
    .await;
    assert_eq!(rig.row(&id).state, SwitchState::Running);

    rig.owners.settle_move_run.notify_one();
    rig.wait("the stopped switch kept its unused destination", || {
        release_status(&rig, &id) == "accepted"
    })
    .await;
    assert_eq!(rig.row(&id).state, SwitchState::Aborted);
    assert!(!rig.held());
    assert_eq!(releases(&rig.owners, &destination).len(), 1);
    stop_cleanup(task).await;
    rig.close().await;
}

#[tokio::test]
async fn retirement_thaws_an_untranslated_switch_source_before_releasing_it() {
    let rig = Rig::new("opencode2", false).await;
    let id = "frozen-before-translate";
    insert_open_switch(&rig.state.store, id);
    retire(&rig.state.store);
    rig.owners.settle_release.notify_one();
    assert_eq!(
        rig.state
            .manager
            .work
            .run_runner_session_release_pass()
            .await
            .released,
        0
    );
    assert!(releases(&rig.owners, app::tests::OLD).is_empty());

    let task = cleanup(&rig);
    rig.wait("retirement did not drive a normal thaw and abort", || {
        rig.row(id).state == SwitchState::Aborted
    })
    .await;
    assert_eq!(
        rig.state
            .manager
            .work
            .run_runner_session_release_pass()
            .await
            .released,
        1
    );
    assert_source_released(&rig);
    assert_eq!(source_release(&rig).unwrap().reason, "agent_terminal");
    let calls = rig.owners.switch_calls();
    assert_eq!(
        names(&calls),
        [
            (THALAMUS, "harness_move.abort"),
            (THALAMUS, "session.release")
        ]
    );
    stop_cleanup(task).await;
    rig.close().await;
}

fn old_aborted_row(rig: &Rig, id: &str) {
    // Older versions could close the switch without creating a source-release row.
    rig.state.store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE runner_head_harness_switch SET phase='aborted',state='aborted',scope_staged=0,ended_at_ms=1 WHERE switch_id=?1",
        [id],
    )).unwrap();
    assert!(source_release(rig).is_none());
}

#[tokio::test]
async fn first_release_pass_backfills_an_already_aborted_post_point_switch() {
    let mut rig = Rig::new("opencode2", false).await;
    let (id, _) = stuck_before_start(&mut rig, BROCA).await;
    old_aborted_row(&rig, &id);
    let manager = ManagerRuntime::new_for_tests(
        Arc::clone(&rig.state.store),
        rig.root.join("subc.json"),
        rig.root.join("store.sqlite"),
        rig.root.clone(),
    );
    let now = now_ms() as i64;
    rig.owners.settle_release.notify_one();
    assert_eq!(
        manager
            .work
            .run_runner_session_release_pass_at(now)
            .await
            .released,
        1
    );
    assert_eq!(
        manager
            .work
            .run_runner_session_release_pass_at(now + 1_000)
            .await
            .released,
        0
    );
    assert_source_released(&rig);
    rig.close().await;
}

#[tokio::test]
async fn refused_switch_source_release_retries_at_its_durable_backoff() {
    let mut rig = Rig::new("opencode2", false).await;
    let (id, _) = stuck_before_start(&mut rig, BROCA).await;
    old_aborted_row(&rig, &id);
    rig.owners.reply_to_source_release(Err(json!({
        "code":"scope_owner_mismatch", "message":"test rejected source release"
    })));
    let work = &rig.state.manager.work;
    let now = now_ms() as i64;
    assert_eq!(
        work.run_runner_session_release_pass_at(now).await.deferred,
        1
    );
    let pending = source_release(&rig).unwrap();
    assert_eq!(pending.attempts, 1);
    assert_eq!(pending.next_attempt_at_ms, now + 1_000);
    assert!(pending.last_error.unwrap().contains("scope_owner_mismatch"));
    assert!(pending.finished_at_ms.is_none());

    assert_eq!(
        work.run_runner_session_release_pass_at(now + 999)
            .await
            .released,
        0
    );
    assert_eq!(releases(&rig.owners, app::tests::OLD).len(), 1);
    rig.owners.settle_release.notify_one();
    assert_eq!(
        work.run_runner_session_release_pass_at(now + 1_000)
            .await
            .released,
        1
    );
    let confirmed = source_release(&rig).unwrap();
    assert_eq!(confirmed.attempts, 2);
    assert_eq!(confirmed.finished_at_ms, Some(now + 1_000));
    assert_eq!(confirmed.outcome.as_deref(), Some("deleted"));
    assert_eq!(releases(&rig.owners, app::tests::OLD).len(), 2);
    rig.close().await;
}

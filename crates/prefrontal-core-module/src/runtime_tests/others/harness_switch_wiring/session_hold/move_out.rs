use super::*;
use cortexkit_role_agent_data::errors::{ErrorBody, RefusalCode};
use prefrontal_core_module::agent_move::{handle, MoveDoor};

const CUT: &str = "11111111111111111111111111111111";

struct ExportDoor<'a> {
    runner: &'a Mutex<Runner>,
    sleep_rev: u64,
}

#[async_trait::async_trait]
impl MoveDoor for ExportDoor<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        assert_eq!(method, "session.admit");
        let runner = self.runner.lock().unwrap();
        let hold = runner.hold.as_ref().unwrap();
        assert!(
            !hold.on && hold.rev > self.sleep_rev,
            "runner hold must be lifted before the stream is written"
        );
        Ok(
            json!({"durableOffset": params["fromOffset"].as_u64().unwrap() + params["bytes"].as_str().unwrap().len() as u64 / 2}),
        )
    }
}

async fn move_call(rig: &Rig, door: &ExportDoor<'_>, op: &str) -> Result<Value, ErrorBody> {
    handle(
        rig.state.store.clone(),
        door,
        Some(rig.state.manager.as_ref()),
        &rig.root,
        Some(&Principal::Reserved {
            module_id: "entorhinal".into(),
        }),
        op,
        &json!({"cutId": CUT, "refs": [{"ref_kind": "agent", "ref": AGENT}]}),
        crate::now_ms() as i64,
    )
    .await
}

async fn sleeping_source() -> (Rig, Arc<Mutex<Runner>>, u64) {
    let rig = Rig::new("opencode2", false).await;
    rig.state.store.with_board_write_for_test(|conn| conn.execute(
        "INSERT INTO entorhinal_residence (agent_id,status,epoch,observed_at_ms) VALUES (?1,'held_here',1,1)",
        [AGENT],
    )).unwrap();
    let runner = Arc::new(Mutex::new(Runner {
        supports_hold: true,
        ..Default::default()
    }));
    script(&rig, runner.clone());
    dnd(&rig, "dnd.set", MoveHoldOwner::Person, None).await;
    let sleep_rev = runner.lock().unwrap().hold.as_ref().unwrap().rev;
    assert!(on(&runner));
    (rig, runner, sleep_rev)
}

#[tokio::test]
async fn session_hold_move_prepare_lifts_sleep_until_abort() {
    let (rig, runner, sleep_rev) = sleeping_source().await;
    let door = ExportDoor {
        runner: &runner,
        sleep_rev,
    };
    let prepared = move_call(&rig, &door, "agent_data.prepare").await.unwrap();
    assert_eq!(
        rig.state.store.agent_move_cut(CUT).unwrap().unwrap().step,
        "prepared"
    );
    let (off_rev, calls) = {
        let runner = runner.lock().unwrap();
        let hold = runner.hold.as_ref().unwrap();
        assert!(!hold.on && hold.rev > sleep_rev);
        (hold.rev, runner.requests.len())
    };
    let (_catalog, changes) = tokio::sync::watch::channel(ready(true));
    let watch = prefrontal_core_module::runner_head_runtime::spawn_session_hold_reconcile_for_test(
        rig.state.manager.clone(),
        changes,
    );
    let wanted = rig
        .state
        .store
        .runner_head_wanted_hold(AGENT)
        .unwrap()
        .unwrap();
    assert_eq!(wanted.person_claim, Some(None));
    assert!(!wanted.on_at(crate::now_ms() as i64));
    assert_eq!(
        move_call(&rig, &door, "agent_data.prepare").await.unwrap(),
        prepared
    );
    assert_eq!(runner.lock().unwrap().requests.len(), calls);
    assert!(rig.held());

    move_call(&rig, &door, "agent_data.abort").await.unwrap();
    rig.wait("an aborted move restores the runner's Sleep hold", || {
        on(&runner)
    })
    .await;
    assert!(runner.lock().unwrap().hold.as_ref().unwrap().rev > off_rev);
    watch.abort();
    let _ = watch.await;
    rig.close().await;
}

#[tokio::test]
async fn session_hold_move_prepare_retries_above_an_unanswered_revision() {
    let (rig, runner, sleep_rev) = sleeping_source().await;
    let door = ExportDoor {
        runner: &runner,
        sleep_rev,
    };
    runner.lock().unwrap().away = true;
    let error = move_call(&rig, &door, "agent_data.prepare")
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::Unavailable);
    assert_eq!(
        rig.state.store.agent_move_cut(CUT).unwrap().unwrap().step,
        "none"
    );
    assert!(rig.held());

    let unanswered = runner.lock().unwrap().requests.last().unwrap().rev;
    assert!(unanswered > sleep_rev);
    let store = &rig.state.store;
    let wanted = store.runner_head_wanted_hold(AGENT).unwrap().unwrap();
    let evidence = store.runner_head_hold_evidence(&wanted.chat).unwrap();
    assert_eq!(evidence.sent_rev, Some(unanswered));
    assert_eq!(evidence.confirmed, Some((true, sleep_rev)));

    runner.lock().unwrap().away = false;
    move_call(&rig, &door, "agent_data.prepare").await.unwrap();
    let runner = runner.lock().unwrap();
    assert!(runner.requests.last().unwrap().rev > unanswered);
    assert!(!runner.hold.as_ref().unwrap().on);
    drop(runner);
    rig.close().await;
}

use super::*;
use crate::harness_switch_app::{
    self as app,
    tests::{seed_source, AGENT},
};
use prefrontal_core_store::runner_head::switch_harness::{
    app::{AppSwitchCancel, AppSwitchPostpoint, SwitchStep, SwitchStepState, SwitchStopCode},
    StartSwitch,
};

#[tokio::test]
async fn all_switch_operations_require_the_trusted_desktop_or_a_paired_device() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path.clone()).await;
    let state = rig.state();
    seed_source(&state.store, "opencode2");
    let scoped = rig
        .bind(
            64,
            "opencode",
            "ses_caller",
            Principal::Direct,
            head.scope.clone(),
        )
        .await;
    let unstamped = rig
        .bind(65, "desktop", "desktop", Principal::Direct, None)
        .await;
    let terminal = rig
        .bind(66, "terminal", "shell", Principal::Direct, None)
        .await;
    let paired_app = rig
        .bind(
            67,
            "fed-app:valid-key",
            "other-desktop",
            Principal::Reserved {
                module_id: "callosum".into(),
            },
            None,
        )
        .await;
    let spoofed = rig.spoofed_phone(68).await;
    let desktop = rig.desktop(69).await;
    let phone = rig.phone(70).await;
    let changes = state.store.change_feed().subscribe(Some(&[app::TABLE]));
    for (method, params, admitted_code) in [
        (
            app::START,
            json!({"agentId": AGENT, "harness":"pi"}),
            "invalid_params",
        ),
        (app::CANCEL, json!({"switchId":"missing"}), "switch_unknown"),
        (app::STATUS, json!({"agentId": AGENT}), ""),
        (app::WATCH, json!({"agentId": AGENT}), ""),
    ] {
        for route in [scoped, unstamped, terminal, spoofed] {
            let corr = rig.send(route, method, params.clone()).await;
            assert_eq!(
                rig.next(route, corr).await.error(),
                "operator_carrier_required",
                "{method}"
            );
        }
        for route in [desktop, phone, paired_app] {
            let corr = rig.send(route, method, params.clone()).await;
            let result = rig.next(route, corr).await;
            if !admitted_code.is_empty() {
                assert_eq!(result.error(), admitted_code, "{method}");
            } else if method == app::WATCH {
                assert_eq!(result.notice(), json!({"kind":"resync","switch":null}));
            } else {
                assert!(matches!(result, Reply::Response(body) if body == json!({"switch":null})));
            }
        }
    }
    assert!(changes.take().is_none());
    assert!(state
        .store
        .open_runner_head_switch_for_agent(AGENT)
        .unwrap()
        .is_none());
    let unknown = rig
        .send(phone, app::WATCH, json!({"agentId":"unknown-agent"}))
        .await;
    assert_eq!(rig.next(phone, unknown).await.error(), "agent_unknown");
    rig.module.shutdown().await;
}

fn begin(store: &prefrontal_core_store::AlfonsoCoreStore, id: &str, now: i64) {
    let source = store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(
        store
            .start_app_runner_head_switch(
                id,
                AGENT,
                Some(&source),
                "claude-code",
                &source.model,
                now
            )
            .unwrap(),
        StartSwitch::Held
    );
}

#[tokio::test]
async fn agent_watch_coalesces_writes_during_resync_and_wakes_on_progress_only() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    seed_source(store, "opencode2");
    let phone = rig.phone(197).await;
    let params = json!({"agentId":AGENT});
    let release = stall_emits(phone.channel);
    let emit_started = Arc::clone(
        &STALLED_CHANNELS
            .lock()
            .unwrap()
            .get(&phone.channel)
            .unwrap()
            .started,
    );
    let corr = rig.send(phone, app::WATCH, params.clone()).await;
    tokio::time::timeout(FRAME_WAIT, emit_started.notified())
        .await
        .unwrap();

    begin(store, "app-live", 1);
    assert!(store
        .set_app_runner_head_switch_step(
            "app-live",
            SwitchStep::Hold,
            SwitchStep::WrapUp,
            SwitchStepState::Running,
            None,
            2
        )
        .unwrap());
    assert!(store
        .record_app_runner_head_switch_progress(
            "app-live",
            &json!({"done":10}),
            SwitchStepState::Waiting,
            Some(100),
            3
        )
        .unwrap());
    assert!(store
        .record_app_runner_head_switch_progress(
            "app-live",
            &json!({"done":20}),
            SwitchStepState::Waiting,
            Some(100),
            4
        )
        .unwrap());
    release.send_replace(true);
    assert_eq!(
        rig.next(phone, corr).await.notice(),
        json!({"kind":"resync","switch":null})
    );
    let change = rig.next(phone, corr).await.notice();
    assert_eq!(change["kind"], "changes");
    assert_eq!(change["switch"]["switchId"], "app-live");
    assert_eq!(
        change["switch"]["steps"][1],
        json!({"name":"wrap_up","state":"waiting","untilMs":100,"progress":{"done":20}})
    );
    rig.quiet(phone, corr, Duration::from_millis(100)).await;

    assert!(store
        .record_app_runner_head_switch_progress(
            "app-live",
            &json!({"done":30}),
            SwitchStepState::Waiting,
            Some(100),
            5
        )
        .unwrap());
    let change = rig.next(phone, corr).await.notice();
    assert_eq!(change["kind"], "changes");
    assert_eq!(change["switch"]["steps"][1]["progress"], json!({"done":30}));
    assert_eq!(
        rig.read(phone, app::STATUS, params).await.unwrap()["switch"],
        change["switch"]
    );
    rig.module.shutdown().await;
}

async fn next_switch_patch(rig: &mut Rig, phone: RouteHandle, corr: u64) -> Value {
    tokio::time::timeout(FRAME_WAIT, async {
        loop {
            let frame = rig.next(phone, corr).await.notice();
            assert_eq!(frame["kind"], "changes");
            if let Some(row) = frame["agents"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["agentId"] == AGENT && row.get("switch").is_some())
            {
                return row["switch"].clone();
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn fleet_watch_publishes_running_stuck_and_terminal_switch_patches() {
    const DESTINATION: &str = "ses_00000000000000000000000000000042";
    let mut rig = Rig::new().await;
    let state = rig.state();
    let store = &state.store;
    seed_source(store, "opencode2");
    let view = Arc::clone(state.manager.fleet_view());
    let phone = rig.phone(198).await;
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let initial = rig.next(phone, corr).await.notice();
    let row = switch_agent_row(&initial);
    assert!(row.get("switch").is_none());

    begin(store, "app-abort", 1);
    assert_eq!(
        next_switch_patch(&mut rig, phone, corr).await,
        summary("app-abort", "running")
    );
    view.check_drift_now_for_test().await;
    assert_eq!(
        store
            .cancel_app_runner_head_switch("app-abort", "Cancelled in a test.", 2)
            .unwrap(),
        AppSwitchCancel::Started
    );
    assert!(store.abort_runner_head_switch("app-abort", 3).unwrap());
    assert_eq!(next_switch_patch(&mut rig, phone, corr).await, Value::Null);
    let full = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert!(switch_agent_row(&full).get("switch").is_none());

    begin(store, "app-done", 4);
    assert_eq!(
        next_switch_patch(&mut rig, phone, corr).await,
        summary("app-done", "running")
    );
    assert!(store
        .mark_runner_head_switch_drained("app-done", 5)
        .unwrap());
    let mut destination = store.runner_head_binding(AGENT).unwrap().unwrap();
    destination.harness = "claude-code".into();
    destination.native_session = DESTINATION.into();
    destination.plan_identity = "destination-plan".into();
    destination.adopted_at_ms = None;
    destination.host_started_at_ms = None;
    assert!(store
        .stage_runner_head_switch("app-done", &destination, 6)
        .unwrap());
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint("app-done", 7)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    assert!(store
        .mark_app_runner_head_switch_stuck(
            "app-done",
            SwitchStopCode::TimedOut,
            "Timed out in a test.",
            8
        )
        .unwrap());
    assert_eq!(
        next_switch_patch(&mut rig, phone, corr).await,
        summary("app-done", "stuck")
    );
    view.check_drift_now_for_test().await;
    assert_eq!(
        store
            .start_app_runner_head_switch(
                "unused",
                AGENT,
                None,
                "claude-code",
                &destination.model,
                9
            )
            .unwrap(),
        StartSwitch::AlreadyHeld("app-done".into())
    );
    assert_eq!(
        next_switch_patch(&mut rig, phone, corr).await,
        summary("app-done", "running")
    );
    assert!(store
        .record_runner_head_switch_host_start("app-done", &json!({}), 10)
        .unwrap());
    assert!(store
        .confirm_runner_head_switch_adopted("app-done", 11)
        .unwrap());
    assert!(store.finish_runner_head_switch("app-done", 12).unwrap());
    assert_eq!(next_switch_patch(&mut rig, phone, corr).await, Value::Null);
    let full = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    let row = switch_agent_row(&full);
    assert_eq!(row["residence"]["session"], DESTINATION);
    assert!(row.get("switch").is_none());
    view.check_drift_now_for_test().await;
    assert!(view.drift().1.iter().all(|event| event.field != "switch"));
    rig.module.shutdown().await;
}

fn summary(id: &str, state: &str) -> Value {
    json!({"switchId":id,"state":state,"to":{"harness":"claude-code"}})
}

fn switch_agent_row(fleet: &Value) -> &Value {
    fleet["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["agentId"] == AGENT)
        .unwrap_or_else(|| panic!("switch agent omitted from {fleet}"))
}

use super::*;
use prefrontal_core_store::runner_head::switch_harness::{app::SwitchStopCode, StartSwitch};

#[tokio::test]
async fn computer_move_prepare_refuses_an_open_app_harness_switch() {
    let rig = Rig::new();
    rig.sql("UPDATE runner_head_binding SET runner_module='thalamus-harness', harness='opencode2' WHERE agent_id='head';
             UPDATE agent_residence SET residence_harness='opencode2' WHERE agent_id='head';");
    let source = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    let model = json!({"provider":"anthropic","model":"claude"});
    assert_eq!(
        rig.store
            .start_app_runner_head_switch("switch", AGENT, Some(&source), "claude-code", &model, 21)
            .unwrap(),
        StartSwitch::Held
    );

    let prepare = || async {
        let error = rig
            .call(&Door::default(), "agent_data.prepare", &request(CUT))
            .await
            .unwrap_err();
        assert_eq!(error.code, RefusalCode::Busy);
        assert_eq!(
            serde_json::to_value(error).unwrap()["detail"]["refs"][0]["reason_code"],
            "harness_switch"
        );
        assert!(rig.store.agent_move_cut(CUT).unwrap().is_none());
    };

    prepare().await;
    rig.store
        .cancel_app_runner_head_switch("switch", "cancelled", 22)
        .unwrap();
    assert!(rig
        .store
        .mark_app_runner_head_switch_stuck(
            "switch",
            SwitchStopCode::AbortUnconfirmed,
            "cleanup unconfirmed",
            23
        )
        .unwrap());
    prepare().await;
}

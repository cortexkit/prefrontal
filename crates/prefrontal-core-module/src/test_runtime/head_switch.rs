//! Seats an agent's head on one session and switches it to another.

use prefrontal_core_store::runner_head::switch_harness::StartSwitch;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;

/// The session the head leaves.
pub const OLD_SESSION: &str = "ses_left_behind";

pub const NEW_SESSION: &str = "ses_000000000000000000000000000000af";

/// A second live head, whose session owns none of the first head's work.
pub const OTHER_HEAD_SESSION: &str = "ses_other_head";

/// Give the work a fixture recorded under `fixture_session` to a head in
/// [`OLD_SESSION`], then switch that head to [`NEW_SESSION`] on Claude Code.
/// The rename is needed because a head's harness accepts only its own form of
/// session name, and many fixtures record a plain word.
pub fn seat_and_switch_head(store: &AlfonsoCoreStore, fixture_session: &str) {
    let agent = "switched-head";
    store
        .with_board_write_for_test(|c| {
            for sql in [
                "UPDATE consult SET caller_session=?2 WHERE caller_session=?1",
                "UPDATE manager_task SET parent_session_id=?2 WHERE parent_session_id=?1",
            ] {
                c.execute(sql, [fixture_session, OLD_SESSION])?;
            }
            Ok(())
        })
        .unwrap();
    store
        .register_inbox_test_head(agent, "opencode2", OLD_SESSION)
        .unwrap();
    store
        .register_inbox_test_head("other-head", "opencode2", OTHER_HEAD_SESSION)
        .unwrap();
    let source = RunnerHeadBinding {
        agent_id: agent.into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode2".into(),
        native_session: OLD_SESSION.into(),
        project_root: "/fixture".into(),
        model: json!({"provider":"anthropic","model":"test"}),
        plan: json!({}),
        plan_identity: "source-plan".into(),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
                    model_json,plan_json,plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
                 VALUES(?1,?2,?3,?4,?5,?6,'{}',?7,1,1,1,1)",
                rusqlite::params![
                    source.agent_id,
                    source.runner_module,
                    source.harness,
                    source.native_session,
                    source.project_root,
                    source.model.to_string(),
                    source.plan_identity
                ],
            )
        })
        .unwrap();
    let destination = RunnerHeadBinding {
        harness: "claude-code".into(),
        native_session: NEW_SESSION.into(),
        plan_identity: "destination-plan".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
        ..source.clone()
    };
    let id = "test-switch";
    let now = crate::clock::now_ms();
    assert_eq!(
        store
            .start_app_runner_head_switch(
                id,
                agent,
                Some(&source),
                &destination.harness,
                &destination.model,
                now
            )
            .unwrap(),
        StartSwitch::Held
    );
    assert!(store.mark_runner_head_switch_drained(id, now).unwrap());
    assert!(store
        .stage_runner_head_switch(id, &destination, now)
        .unwrap());
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint(id, now)
            .unwrap(),
        prefrontal_core_store::runner_head::switch_harness::app::AppSwitchPostpoint::Entered
    );
    assert!(store.authorize_runner_head_switch_start(id).unwrap());
    assert!(store
        .record_runner_head_switch_host_start(
            id,
            &json!({"applied_plan_digest": destination.plan_identity}),
            now
        )
        .unwrap());
    assert!(store.confirm_runner_head_switch_adopted(id, now).unwrap());
    assert!(store.finish_runner_head_switch(id, now).unwrap());
}

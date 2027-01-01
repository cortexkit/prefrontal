use super::app::*;
use super::*;
use crate::runner_head_typed::PreparedText;
use crate::user_notice::own::{
    ChangeGivenUp, ChangeStop, ChangeStuck, ChangeWhy, OwnNotice, Thing,
};
use crate::{agent_move::PrepareSource, dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;

mod chats;
mod consults;
mod sealed;

const AGENT: &str = "switch-head";
const OLD_SESSION: &str = "ses_old_source";
const NEW_SESSION: &str = "ses_000000000000000000000000000000af";
const HOUR: i64 = 3_600_000;

fn fixture() -> (ScratchDir, AlfonsoCoreStore, RunnerHeadBinding) {
    let dir = ScratchDir::new("app-switch-store");
    let store = open_migrated_for_tests(&dev_descriptor(
        "app-switch-store",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .register_inbox_test_head(AGENT, "opencode2", OLD_SESSION)
        .unwrap();
    let source = RunnerHeadBinding {
        agent_id: AGENT.into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode2".into(),
        native_session: OLD_SESSION.into(),
        project_root: "/fixture".into(),
        model: model(),
        plan: json!({}),
        plan_identity: "source-plan".into(),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    store.with_conn(|c| c.execute(
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,
          plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,1,1,1,1)",
        params![source.agent_id,source.runner_module,source.harness,source.native_session,source.project_root,
            source.model.to_string(),source.plan.to_string(),source.plan_identity],
    )).unwrap();
    (dir, store, source)
}

fn model() -> Value {
    json!({"provider":"anthropic","model":"test"})
}

fn start_app(store: &AlfonsoCoreStore, source: &RunnerHeadBinding, harness: &str) {
    assert_eq!(
        store
            .seed_legacy_copy_switch("app", AGENT, Some(source), harness, &model(), 10)
            .unwrap(),
        StartSwitch::Held
    );
}

fn app(store: &AlfonsoCoreStore) -> AppSwitchProgress {
    store
        .app_runner_head_switch("app")
        .unwrap()
        .unwrap()
        .app
        .unwrap()
}

fn begin_move(store: &AlfonsoCoreStore) -> PrepareSource {
    let cut = "11111111111111111111111111111111";
    let request = json!({"cutId":cut,"refs":[{"ref_kind":"agent","ref":AGENT}]});
    store
        .begin_agent_move(AGENT, cut, &request["refs"], &request, 500)
        .unwrap()
}

fn destination(
    source: &RunnerHeadBinding,
    harness: &str,
    runner_module: &str,
) -> RunnerHeadBinding {
    RunnerHeadBinding {
        harness: harness.into(),
        runner_module: runner_module.into(),
        native_session: NEW_SESSION.into(),
        plan: Value::Null,
        plan_identity: String::new(),
        host_started_at_ms: None,
        adopted_at_ms: None,
        ..source.clone()
    }
}

fn held(store: &AlfonsoCoreStore) -> bool {
    store.with_read(|c| c.query_row("SELECT EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE layer='move_hold' AND agent_id=?1)", [AGENT], |r| r.get(0))).unwrap()
}

#[test]
fn replaying_abort_detail_migration_keeps_the_saved_reason() {
    let (dir, store, source) = fixture();
    start_app(&store, &source, "claude-code");
    assert!(store
        .set_app_runner_head_switch_step(
            "app",
            SwitchStep::Hold,
            SwitchStep::WrapUp,
            SwitchStepState::Running,
            None,
            11,
        )
        .unwrap());
    let detail = json!({"reason":"transcript_behind"});
    assert!(store
        .begin_app_runner_head_switch_wrap_up_abort(
            "app",
            SwitchStopCode::WrapUpFailed,
            "The wrap-up failed.",
            &detail,
            12,
        )
        .unwrap());
    store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM cortexkit_schema_version WHERE namespace='runner_head' AND version=22",
                [],
            )
        })
        .unwrap();
    drop(store);

    let store = open_migrated_for_tests(&dev_descriptor(
        "app-switch-store",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let progress = app(&store);
    assert_eq!(
        progress.abort.unwrap().reason.detail.as_ref(),
        Some(&detail)
    );
    assert_eq!(progress.stopped.unwrap().detail.as_ref(), Some(&detail));
}

#[test]
fn same_target_and_model_only_coalesce_for_the_same_origin() {
    let (_dir, store, source) = fixture();
    seed_operator_switch(&store, "operator", &source, 10, "open", "running");
    let app = |id| {
        store
            .seed_legacy_copy_switch(id, AGENT, Some(&source), "claude-code", &model(), 10)
            .unwrap()
    };
    let open = store
        .open_runner_head_switch_for_agent(AGENT)
        .unwrap()
        .unwrap();
    assert_eq!(open.origin, "operator");
    assert!(open.app.is_none());
    assert_eq!(app("app"), StartSwitch::Busy(Some("operator".into())));
    assert!(store
        .latest_app_runner_head_switch(AGENT)
        .unwrap()
        .is_none());
    assert!(store.abort_runner_head_switch("operator", 11).unwrap());
    assert_eq!(app("app"), StartSwitch::Held);
    assert_eq!(app("other"), StartSwitch::AlreadyHeld("app".into()));
    assert_eq!(open_agent_origin(&store), "app");
}

#[test]
fn a_finished_operator_row_stays_readable() {
    let (_dir, store, source) = fixture();
    seed_operator_switch(&store, "operator", &source, 10, "committed", "done");
    let row = store.runner_head_switch("operator").unwrap().unwrap();
    assert_eq!(row.origin, "operator");
    assert_eq!(row.phase, SwitchPhase::Committed);
    assert!(row.app.is_none());
    assert!(store
        .open_runner_head_switch_for_agent(AGENT)
        .unwrap()
        .is_none());
    assert!(store
        .latest_app_runner_head_switch(AGENT)
        .unwrap()
        .is_none());
}

fn seed_operator_switch(
    store: &AlfonsoCoreStore,
    id: &str,
    source: &RunnerHeadBinding,
    now: i64,
    phase: &str,
    state: &str,
) {
    store.with_conn(|c| c.execute(
        "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
            target_harness,target_model_json,origin,phase,state,started_at_ms)
         VALUES(?1,?2,?3,1,'claude-code',?4,'operator',?5,?6,?7)",
        params![id, AGENT, serde_json::to_string(source).unwrap(), model().to_string(), phase, state, now],
    )).unwrap();
}

fn open_agent_origin(store: &AlfonsoCoreStore) -> String {
    store
        .open_runner_head_switch_for_agent(AGENT)
        .unwrap()
        .unwrap()
        .origin
}

#[test]
fn cancel_and_move_memory_have_one_winner() {
    use std::sync::Barrier;

    let (_dir, store, source) = fixture();
    start_app(&store, &source, "claude-code");
    assert!(store.mark_runner_head_switch_drained("app", 11).unwrap());
    let gate = Barrier::new(2);
    let (cancel, enter) = std::thread::scope(|scope| {
        let task = scope.spawn(|| {
            gate.wait();
            store
                .cancel_app_runner_head_switch("app", "cancelled by a person", 13)
                .unwrap()
        });
        gate.wait();
        let enter = store
            .enter_app_runner_head_switch_postpoint("app", 14)
            .unwrap();
        (task.join().unwrap(), enter)
    });
    match (cancel, enter) {
        (AppSwitchCancel::Started, AppSwitchPostpoint::Aborting) => {
            let chain = app(&store);
            assert!(!chain.cancellable);
            assert_eq!(chain.steps[&chain.step], SwitchStepState::Failed);
            assert_eq!(chain.cancel_at_ms, Some(13));
            assert_eq!(chain.retry_deadline_ms, Some(13 + HOUR));
            assert_eq!(chain.stopped.unwrap().code, SwitchStopCode::Cancelled);
            assert_eq!(
                store
                    .cancel_app_runner_head_switch("app", "replacement", 20)
                    .unwrap(),
                AppSwitchCancel::Unchanged
            );
            assert!(held(&store));
            assert!(store.abort_runner_head_switch("app", 21).unwrap());
            assert!(!held(&store));
        }
        (AppSwitchCancel::NotCancellable, AppSwitchPostpoint::Entered) => {
            assert_eq!(app(&store).point_of_no_return_at_ms, Some(14));
            assert_eq!(app(&store).retry_deadline_ms, Some(14 + HOUR));
            assert!(app(&store).abort.is_none());
            assert!(!store.abort_runner_head_switch("app", 20).unwrap());
            assert!(held(&store));
        }
        outcomes => panic!("expected one winning write, got {outcomes:?}"),
    }
}

#[test]
fn point_of_no_return_rejects_an_undrained_or_changed_source() {
    let (_dir, store, source) = fixture();
    start_app(&store, &source, "broca");
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint("app", 11)
            .unwrap(),
        AppSwitchPostpoint::SourceReceived
    );
    assert!(store.mark_runner_head_switch_drained("app", 12).unwrap());
    store
        .with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            // Model a switch opened at an earlier epoch without changing the
            // fixture's current binding or its referencing rows.
            tx.execute(
                "UPDATE runner_head_harness_switch SET source_epoch=0 WHERE switch_id='app'",
                [],
            )?;
            tx.commit_at(12)
        })
        .unwrap();
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint("app", 13)
            .unwrap(),
        AppSwitchPostpoint::SourceReceived
    );
    let app = app(&store);
    assert!(app.cancellable);
    assert_eq!(app.point_of_no_return_at_ms, None);
    assert_eq!(app.retry_deadline_ms, None);
}

fn land_on_source(store: &AlfonsoCoreStore, now: i64) {
    store
        .with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            record_landing(&tx, AGENT, 1)?;
            tx.commit_at(now)
        })
        .unwrap();
}

#[test]
fn delivery_veto_is_at_the_point_of_no_return_for_an_app_switch() {
    for late in [false, true] {
        let (_dir, store, source) = fixture();
        let id = "app";
        start_app(&store, &source, "claude-code");
        assert!(store.mark_runner_head_switch_drained(id, 11).unwrap());
        let target = destination(&source, "claude-code", "thalamus-harness");
        assert!(store.stage_runner_head_switch(id, &target, 12).unwrap());
        if late {
            assert_eq!(
                store
                    .enter_app_runner_head_switch_postpoint(id, 13)
                    .unwrap(),
                AppSwitchPostpoint::Entered
            );
        }
        if !late {
            // Until the hold is over, a landed message belongs to what moves.
            land_on_source(&store, 13);
            assert!(
                !store
                    .runner_head_switch(id)
                    .unwrap()
                    .unwrap()
                    .source_received
            );
            assert!(store
                .set_app_runner_head_switch_step(
                    id,
                    SwitchStep::Hold,
                    SwitchStep::WrapUp,
                    SwitchStepState::Running,
                    None,
                    13,
                )
                .unwrap());
        }
        land_on_source(&store, 14);
        assert!(
            store
                .runner_head_switch(id)
                .unwrap()
                .unwrap()
                .source_received
        );
        if !late {
            assert_eq!(
                store
                    .enter_app_runner_head_switch_postpoint(id, 15)
                    .unwrap(),
                AppSwitchPostpoint::SourceReceived
            );
        }
        assert_eq!(store.authorize_runner_head_switch_start(id).unwrap(), late);
        assert!(store.runner_head_switch(id).unwrap().unwrap().scope_staged);
    }
}

#[test]
fn try_again_on_move_failed_keeps_the_hold_and_durably_requires_recheck() {
    let (_dir, store, source) = fixture();
    sealed::start_sealed(&store, &source, "broca");
    sealed::frozen(&store, 11);
    assert!(store.mark_runner_head_switch_drained("app", 11).unwrap());
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint("app", 12)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint("app", 15)
            .unwrap(),
        AppSwitchPostpoint::AlreadyEntered
    );
    assert_eq!(app(&store).retry_deadline_ms, Some(12 + HOUR));
    assert_eq!(
        store
            .cancel_app_runner_head_switch("app", "too late", 16)
            .unwrap(),
        AppSwitchCancel::NotCancellable
    );
    assert!(store
        .set_app_runner_head_switch_step(
            "app",
            SwitchStep::CodeHistory,
            SwitchStep::MoveMemory,
            SwitchStepState::Running,
            None,
            17
        )
        .unwrap());
    assert!(store
        .mark_app_runner_head_switch_stuck("app", SwitchStopCode::MoveFailed, "refused", 20)
        .unwrap());
    assert!(matches!(
        begin_move(&store),
        PrepareSource::Busy("harness_switch")
    ));
    assert!(held(&store));
    let stuck = store.latest_app_runner_head_switch(AGENT).unwrap().unwrap();
    assert_eq!(
        (stuck.phase, stuck.state),
        (SwitchPhase::Open, SwitchState::Stuck)
    );
    assert_eq!(
        stuck.app.unwrap().steps[&SwitchStep::MoveMemory],
        SwitchStepState::Failed
    );
    assert_eq!(
        store
            .start_sealed_runner_head_switch("new", AGENT, None, "broca", &model(), 2 * HOUR)
            .unwrap(),
        StartSwitch::AlreadyHeld("app".into())
    );
    assert!(store.runner_head_switch("new").unwrap().is_none());
    let resumed = app(&store);
    assert_eq!(resumed.point_of_no_return_at_ms, Some(12));
    assert_eq!(resumed.retry_deadline_ms, Some(3 * HOUR));
    assert!(!resumed.cancellable && resumed.recheck);
    assert!(resumed.stopped.is_none());
    assert_eq!(resumed.stuck_episode, 1);
    assert_eq!(
        resumed.steps[&SwitchStep::MoveMemory],
        SwitchStepState::Running
    );
    assert!(store
        .set_app_runner_head_switch_recheck("app", false, 2 * HOUR + 1)
        .unwrap());
    assert!(!app(&store).recheck);
}

#[test]
fn refusal_reason_survives_cancel_and_an_unconfirmed_abort_chain() {
    let (_dir, store, source) = fixture();
    start_app(&store, &source, "broca");
    assert!(store
        .mark_app_runner_head_switch_call_attempted("app", SwitchCall::Freeze, 11)
        .unwrap());
    assert!(store
        .begin_app_runner_head_switch_abort(
            "app",
            SwitchStep::Hold,
            SwitchStopCode::SourceReceived,
            "old chat received a delivery",
            12
        )
        .unwrap());
    assert_eq!(
        store
            .cancel_app_runner_head_switch("app", "cancel", 13)
            .unwrap(),
        AppSwitchCancel::Unchanged
    );
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint("app", 14)
            .unwrap(),
        AppSwitchPostpoint::Aborting
    );
    assert!(store
        .record_app_runner_head_switch_call_reply(
            "app",
            SwitchCall::Freeze,
            &json!({"busy":false}),
            15
        )
        .unwrap());
    assert_eq!(app(&store).retry_deadline_ms, Some(12 + HOUR));
    assert!(store
        .mark_app_runner_head_switch_stuck(
            "app",
            SwitchStopCode::AbortUnconfirmed,
            "cleanup unconfirmed",
            12 + HOUR
        )
        .unwrap());
    assert!(!store.abort_runner_head_switch("app", 13 + HOUR).unwrap());
    assert_eq!(
        store
            .seed_legacy_copy_switch("new", AGENT, None, "broca", &model(), 2 * HOUR)
            .unwrap(),
        StartSwitch::AlreadyHeld("app".into())
    );
    let resumed = app(&store);
    assert_eq!(resumed.steps[&SwitchStep::Hold], SwitchStepState::Failed);
    assert_eq!(resumed.retry_deadline_ms, Some(3 * HOUR));
    assert_eq!(
        resumed.stopped.unwrap().code,
        SwitchStopCode::SourceReceived
    );
    assert_eq!(
        resumed.call_replies[&SwitchCall::Freeze],
        json!({"busy":false})
    );
    assert!(store.abort_runner_head_switch("app", 2 * HOUR + 1).unwrap());
    let aborted = store.runner_head_switch("app").unwrap().unwrap();
    assert_eq!(aborted.state, SwitchState::Aborted);
    assert_eq!(
        aborted.app.unwrap().stopped.unwrap().message,
        "old chat received a delivery"
    );
    assert_eq!(
        store.app_runner_head_switches_needing_driver().unwrap(),
        vec!["app"]
    );
    assert!(!store
        .mark_app_runner_head_switch_stuck_notice_sent("app", 2, 2 * HOUR + 2)
        .unwrap());
    assert!(store
        .mark_app_runner_head_switch_stuck_notice_sent("app", 1, 2 * HOUR + 2)
        .unwrap());
    // The switch still owes the notices about its end.
    assert_eq!(
        store.app_runner_head_switches_needing_driver().unwrap(),
        vec!["app"]
    );
    assert!(store
        .mark_app_runner_head_switch_stalled_notices_sent("app", 2 * HOUR + 3)
        .unwrap());
    assert!(store
        .app_runner_head_switches_needing_driver()
        .unwrap()
        .is_empty());
}

#[test]
fn only_a_switch_that_this_version_gave_up_owes_a_notice() {
    let (_dir, store, source) = fixture();
    let refuse = |code: SwitchStopCode| {
        start_app(&store, &source, "claude-code");
        if code == SwitchStopCode::Cancelled {
            assert_eq!(
                store
                    .cancel_app_runner_head_switch("app", "cancelled", 12)
                    .unwrap(),
                AppSwitchCancel::Started
            );
        } else {
            assert!(store
                .begin_app_runner_head_switch_abort("app", SwitchStep::Hold, code, "refused", 12)
                .unwrap());
        }
        assert!(store.abort_runner_head_switch("app", 13).unwrap());
    };
    let person = "app:given_up:person";
    let tell = || {
        store
            .send_app_runner_head_switch_stalled_notice(
                "app",
                AppSwitchStall::GivenUp,
                ChangeGivenUp {
                    fonso: Thing::new(AGENT, "Mara"),
                    from: Thing::new("opencode2", "OpenCode 2"),
                    to: Thing::new("claude-code", "Claude Code"),
                    reason: ChangeStop::NotPossible(ChangeWhy::Other),
                }
                .content(),
                || 14,
            )
            .unwrap();
        switch_notice(&store, person).is_some()
    };
    let change = |sql: &str| {
        store
            .with_board_write_for_test(|c| c.execute(sql, []))
            .unwrap();
    };

    refuse(SwitchStopCode::Cancelled);
    assert!(!app(&store).given_up_notice && !tell());
    assert!(store
        .app_runner_head_switches_needing_driver()
        .unwrap()
        .is_empty());
    change("UPDATE runner_head_harness_switch SET switch_id='cancelled'");

    refuse(SwitchStopCode::FreezeRefused);
    let ended = app(&store);
    assert!(ended.given_up_notice && !ended.done_notice_sent);
    assert_eq!(ended.progress, None);
    // An older version ended a switch the same way, but without the mark.
    change("UPDATE runner_head_harness_switch SET progress_json=NULL WHERE switch_id='app'");
    assert!(!app(&store).given_up_notice && !tell());
    assert!(store
        .app_runner_head_switches_needing_driver()
        .unwrap()
        .is_empty());
    change("UPDATE runner_head_harness_switch SET switch_id='older' WHERE switch_id='app'");

    refuse(SwitchStopCode::FreezeRefused);
    assert_eq!(
        store.app_runner_head_switches_needing_driver().unwrap(),
        vec!["app"]
    );
    assert!(tell());
    assert!(store
        .mark_app_runner_head_switch_stalled_notices_sent("app", 15)
        .unwrap());
    assert!(app(&store).done_notice_sent);
    assert!(store
        .app_runner_head_switches_needing_driver()
        .unwrap()
        .is_empty());
}

#[test]
fn progress_stays_durable_and_a_view_refusal_resumes_at_start() {
    let (_dir, store, source) = fixture();
    sealed::start_sealed(&store, &source, "claude-code");
    let initial = app(&store);
    assert_eq!(initial.started_at_ms, 10);
    assert_eq!(initial.steps.len(), 11);
    assert!(initial
        .steps
        .values()
        .all(|s| *s == SwitchStepState::Pending));

    sealed::frozen(&store, 11);
    assert!(store.mark_runner_head_switch_drained("app", 11).unwrap());
    assert!(store
        .set_app_runner_head_switch_step(
            "app",
            SwitchStep::Hold,
            SwitchStep::WrapUp,
            SwitchStepState::Running,
            None,
            12
        )
        .unwrap());
    let progress = json!({"state":"waiting","reason":"capacity","wrapup":{"done_messages":42}});
    assert!(store
        .record_app_runner_head_switch_progress(
            "app",
            &progress,
            SwitchStepState::Waiting,
            Some(99),
            13
        )
        .unwrap());
    assert!(!store
        .record_app_runner_head_switch_progress(
            "app",
            &progress,
            SwitchStepState::Waiting,
            Some(99),
            14
        )
        .unwrap());
    let waiting = app(&store);
    assert_eq!(waiting.progress, Some(progress));
    assert_eq!(waiting.until_ms, Some(99));
    assert_eq!(waiting.steps[&SwitchStep::Hold], SwitchStepState::Done);
    assert_eq!(waiting.steps[&SwitchStep::WrapUp], SwitchStepState::Waiting);

    for (from, to, now) in [
        (SwitchStep::WrapUp, SwitchStep::Export, 15),
        (SwitchStep::Export, SwitchStep::Import, 16),
        (SwitchStep::Import, SwitchStep::Check, 17),
    ] {
        assert!(store
            .set_app_runner_head_switch_step("app", from, to, SwitchStepState::Running, None, now)
            .unwrap());
    }
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint("app", 20)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    assert!(store
        .set_app_runner_head_switch_step(
            "app",
            SwitchStep::CodeHistory,
            SwitchStep::MoveMemory,
            SwitchStepState::Running,
            None,
            20
        )
        .unwrap());
    assert!(store
        .mark_app_runner_head_switch_stuck("app", SwitchStopCode::SourceAdvanced, "advanced", 21)
        .unwrap());
    assert_eq!(
        store
            .start_sealed_runner_head_switch("new", AGENT, None, "claude-code", &model(), 22)
            .unwrap(),
        StartSwitch::AlreadyHeld("app".into())
    );
    let resumed = app(&store);
    assert_eq!(resumed.step, SwitchStep::Start);
    assert_eq!(
        resumed.steps[&SwitchStep::FirstView],
        SwitchStepState::Failed
    );
    assert_eq!(resumed.steps[&SwitchStep::Start], SwitchStepState::Running);
    assert!(resumed.stopped.is_none());
    assert!(resumed.until_ms.is_none());
}

#[test]
fn broca_adoption_needs_a_pinned_plan_and_an_accepted_first_send() {
    use crate::runner_head_session_hold::{Chat, Evidence};
    use crate::runner_head_typed::{PlanRoutes, RouteProjection};
    let (_dir, store, source) = fixture();
    let before = RouteProjection {
        selected_groups: ["prefrontal:board/v1".into()].into(),
        head_program_tools: true,
        ..Default::default()
    };
    let after = RouteProjection {
        selected_groups: ["prefrontal:ask/v1".into()].into(),
        head_program_tools: true,
        ..Default::default()
    };
    let source_plan =
        crate::runner_head_typed::PreparedPlan::new(&source.plan_identity, &source.plan)
            .unwrap()
            .with_route_projection(Some(before.clone()));
    store
        .with_conn(|c| {
            crate::runner_head_typed::initialize_admission_conn(c, AGENT, None, &source_plan)?;
            c.execute(
                "INSERT INTO runner_head_observation(agent_id, observation_json) VALUES (?1, ?2)",
                params![AGENT, r#"{"cursor":42,"busy":true}"#],
            )?;
            c.execute_batch(
                "INSERT INTO persona_source_content(digest,source_utf8) VALUES ('switch-template','{}');
                 INSERT INTO persona_source_revision VALUES ('switch-persona','swe-head','{}','switch-template',1);",
            )?;
            c.execute(
                "INSERT INTO runner_head_plan_persona VALUES (?1,0,'switch-persona',1,NULL), (?1,6,'switch-persona',2,NULL)",
                [AGENT],
            )?;
            Ok(())
        })
        .unwrap();
    let id = "app";
    start_app(&store, &source, "broca");
    assert!(store.mark_runner_head_switch_drained(id, 11).unwrap());
    assert!(store
        .pin_app_runner_head_switch_destination_name(id, NEW_SESSION, 12)
        .unwrap());
    let mut target = destination(&source, "broca", "broca");
    assert!(store.stage_runner_head_switch(id, &target, 13).unwrap());
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint(id, 14)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );

    let reply = json!({"state":"active","run_id":"run-first"});
    assert!(store
        .mark_app_runner_head_switch_call_attempted(id, SwitchCall::FirstSend, 15)
        .unwrap());
    assert!(!store
        .record_app_runner_head_switch_first_send(
            id,
            0,
            &FirstSendReceipt::Landed(reply.clone()),
            16
        )
        .unwrap());
    assert!(!store.confirm_runner_head_switch_adopted(id, 17).unwrap());
    target.plan_identity = source.plan_identity.clone();
    target.plan = source.plan.clone();
    assert!(
        store
            .pin_runner_head_switch_route_plan(id, &target, Some(after.clone()))
            .unwrap()
            == PlanPin::Pinned
    );
    assert_eq!(
        store.applied_head_route_plan(&source).unwrap(),
        (source.plan.clone(), PlanRoutes::Projected(Some(before)))
    );
    assert!(!store.confirm_runner_head_switch_adopted(id, 18).unwrap());
    let chat = Chat::from(&target);
    // The request may have landed even though the runner never answered.
    let attempted = Evidence {
        confirmed: Some((false, 0)),
        sent_rev: Some(19),
    };
    assert!(store
        .record_staged_runner_head_hold(&chat, &attempted)
        .unwrap());
    assert!(store
        .record_app_runner_head_switch_first_send(id, 0, &FirstSendReceipt::Pending, 19)
        .unwrap());
    assert!(!store.confirm_runner_head_switch_adopted(id, 19).unwrap());
    assert!(store
        .record_app_runner_head_switch_first_send(
            id,
            0,
            &FirstSendReceipt::Landed(reply.clone()),
            19
        )
        .unwrap());
    assert!(store.confirm_runner_head_switch_adopted(id, 20).unwrap());
    assert!(store.confirm_runner_head_switch_adopted(id, 21).unwrap());
    let adopted = store.runner_head_switch(id).unwrap().unwrap();
    assert!(adopted.host_start_reply.is_none());
    assert_eq!(adopted.destination.unwrap().adopted_at_ms, Some(20));
    assert_eq!(adopted.app.unwrap().first_send_reply, Some(reply));
    assert_eq!(store.runner_head_binding(AGENT).unwrap(), Some(source));
    assert!(held(&store));
    assert!(store.finish_runner_head_switch(id, 22).unwrap());
    let evidence = store.runner_head_hold_evidence(&chat).unwrap();
    assert_eq!(evidence.confirmed, Some((false, 0)));
    assert_eq!(
        evidence.sent_rev,
        Some(19),
        "Wake must outrank a delayed staging hold"
    );
    assert!(!held(&store));
    let target = RunnerHeadBinding {
        adopted_at_ms: Some(20),
        ..target
    };
    assert_eq!(
        store.runner_head_binding(AGENT).unwrap(),
        Some(target.clone())
    );
    assert_eq!(
        store.applied_head_route_plan(&target).unwrap(),
        (target.plan.clone(), PlanRoutes::Projected(Some(after)))
    );
    let observation: Option<String> = store
        .with_read(|c| {
            c.query_row(
                "SELECT observation_json FROM runner_head_observation WHERE agent_id=?1",
                [AGENT],
                |row| row.get(0),
            )
            .optional()
        })
        .unwrap();
    assert_eq!(observation.as_deref(), Some("{}"));
    let head = store.typed_runner_head_for(&target).unwrap().unwrap();
    assert_eq!(head.generation, 0);
    assert_eq!(head.state.applied_ref, Some(0));
    let personas = store.runner_head_plan_personas(AGENT).unwrap();
    assert!(personas.in_effect.is_none() && personas.waiting.is_none());
    let entry = store.typed_runner_head_journal(AGENT, 0).unwrap().unwrap();
    assert_eq!(
        entry.plan_identity.as_deref(),
        Some(target.plan_identity.as_str())
    );
    let target_plan =
        crate::runner_head_typed::PreparedPlan::new(&target.plan_identity, &target.plan).unwrap();
    assert_eq!(entry.plan_key.as_deref(), Some(target_plan.key()));
    // Adoption of the already-bound session must be able to reuse its typed state.
    assert_eq!(
        store
            .record_typed_runner_head_plan_mode(&target, false, 23)
            .unwrap(),
        target
    );
    let done = store.app_runner_head_switch(id).unwrap().unwrap();
    assert_eq!(
        (done.phase, done.state),
        (SwitchPhase::Committed, SwitchState::Done)
    );
    let done = done.app.unwrap();
    assert_eq!(done.steps[&SwitchStep::Start], SwitchStepState::Done);
    assert_eq!(done.ended_at_ms, Some(22));
    assert!(done.done_notice_sent);
    assert!(store
        .app_runner_head_switches_needing_driver()
        .unwrap()
        .is_empty());
    store
        .with_read(|c| {
            let residence = crate::agent_registry::load_agent(c, AGENT)?
                .unwrap()
                .residence
                .unwrap();
            assert_eq!(residence.epoch, 2);
            assert_eq!(residence.harness, ResidenceHarness::Broca);
            assert_eq!(
                serde_json::from_str::<Value>(&residence.address_json).unwrap()["session"],
                NEW_SESSION
            );
            Ok(())
        })
        .unwrap();
}

fn switch_notice(store: &AlfonsoCoreStore, key: &str) -> Option<(Option<i64>, String)> {
    store
        .with_read(|c| {
            c.query_row(
                "SELECT resolved_at,state FROM user_notice
                 WHERE sender_kind='system' AND sender_id='system' AND key=?1",
                [key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
        })
        .unwrap()
}

fn fleet_attention(store: &AlfonsoCoreStore) -> i64 {
    store
        .with_read(|c| {
            c.query_row(
                "SELECT count(*) FROM user_notice WHERE subject_agent_id=?1 AND state='unread'
                 AND expired_at IS NULL AND delivered_severity IN ('attention','urgent')",
                [AGENT],
                |r| r.get(0),
            )
        })
        .unwrap()
}

#[test]
fn a_stuck_app_switch_notice_resolves_on_resume_and_stays_closed_after_finish() {
    let (_dir, store, source) = fixture();
    let source_plan =
        crate::runner_head_typed::PreparedPlan::new(&source.plan_identity, &source.plan).unwrap();
    store
        .with_conn(|c| {
            crate::runner_head_typed::initialize_admission_conn(c, AGENT, None, &source_plan)?;
            c.execute(
                "INSERT INTO runner_head_observation(agent_id, observation_json) VALUES (?1, ?2)",
                params![AGENT, r#"{"cursor":42,"busy":true}"#],
            )?;
            Ok(())
        })
        .unwrap();
    let id = "app";
    sealed::start_sealed(&store, &source, "broca");
    sealed::frozen(&store, 11);
    assert!(store.mark_runner_head_switch_drained(id, 11).unwrap());
    assert!(store
        .pin_app_runner_head_switch_destination_name(id, NEW_SESSION, 12)
        .unwrap());
    let mut target = destination(&source, "broca", "broca");
    assert!(store.stage_runner_head_switch(id, &target, 13).unwrap());
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint(id, 14)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    assert!(store
        .mark_app_runner_head_switch_call_attempted(id, SwitchCall::FirstSend, 15)
        .unwrap());
    target.plan_identity = "broca-plan".into();
    target.plan = json!({"sealed":true});
    assert!(store.pin_runner_head_switch_plan(id, &target).unwrap());
    assert!(store
        .record_app_runner_head_switch_first_send(
            id,
            0,
            &FirstSendReceipt::Landed(json!({"state":"active","run_id":"run-first"})),
            16
        )
        .unwrap());

    // The move times out after its point of no return; the driver tells the person.
    assert!(store
        .mark_app_runner_head_switch_stuck(id, SwitchStopCode::TimedOut, "timed out", 20)
        .unwrap());
    let key = "app:stuck:1";
    let stuck = ChangeStuck {
        fonso: Thing::new(AGENT, "Mara"),
        to: Thing::new("broca", "CortexKit"),
    };
    store
        .send_app_runner_head_switch_stuck_notice(id, 1, stuck.content(), || 21)
        .unwrap();
    assert!(store
        .mark_app_runner_head_switch_stuck_notice_sent(id, 1, 21)
        .unwrap());
    assert_eq!(switch_notice(&store, key), Some((None, "unread".into())));

    // The person tries again and the move finishes.
    assert_eq!(
        store
            .start_sealed_runner_head_switch("again", AGENT, None, "broca", &model(), 30)
            .unwrap(),
        StartSwitch::AlreadyHeld(id.into())
    );
    assert_eq!(
        switch_notice(&store, key),
        Some((Some(30), "resolved".into()))
    );
    // A notice send that read the stuck state before the resume must not raise it again.
    store
        .send_app_runner_head_switch_stuck_notice(id, 1, stuck.content(), || {
            panic!("sent after resume")
        })
        .unwrap();
    assert!(store.confirm_runner_head_switch_adopted(id, 31).unwrap());
    assert!(store
        .mark_app_runner_head_switch_call_attempted(id, SwitchCall::Leave, 32)
        .unwrap());
    assert!(store
        .record_app_runner_head_switch_call_reply(id, SwitchCall::Leave, &json!(true), 32)
        .unwrap());
    assert!(store.finish_runner_head_switch(id, 32).unwrap());
    let done = store.app_runner_head_switch(id).unwrap().unwrap();
    assert_eq!(
        (done.phase, done.state),
        (SwitchPhase::Committed, SwitchState::Done)
    );

    let (resolved_at, state) = switch_notice(&store, key).unwrap();
    assert!(
        resolved_at.is_some(),
        "the switch finished, but its 'stopped before it finished, try again' notice is still open ({state})"
    );
    assert_eq!(
        fleet_attention(&store),
        0,
        "the fleet row still counts the stale stuck notice as unread attention"
    );
}

#[test]
fn finished_switch_leaves_no_unreferenced_runner_head_content() {
    let (_dir, store, mut source) = fixture();
    let shared = json!([{"template":"shared"}]);
    let unique = json!([{"template":"old session only"}]);
    source.plan = json!({"senders":[{"templates":shared},{"templates":unique}]});
    let source_plan = PreparedPlan::new(&source.plan_identity, &source.plan).unwrap();
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE runner_head_binding SET plan_json=?2 WHERE agent_id=?1",
                params![AGENT, source_plan.full_json()],
            )?;
            initialize_admission_conn(c, AGENT, None, &source_plan)?;
            ensure_observation_row(c, AGENT)
        })
        .unwrap();
    let head = store.typed_runner_head(AGENT).unwrap().unwrap();
    let text = PreparedText::new(&[json!({"provider":"p","text":"old session"})]).unwrap();
    let mut next = head.state.clone();
    next.applied_system_text = text.snapshot();
    assert!(store
        .record_typed_runner_head_state(&source, &head.state, &next, Some(&text), 9)
        .unwrap());
    let counts = || -> (i64, i64, i64) {
        store
            .with_read(|c| {
                c.query_row(
                    "SELECT (SELECT count(*) FROM runner_head_plan),
                        (SELECT count(*) FROM runner_head_text_item),
                        (SELECT count(*) FROM runner_head_template_bundle)",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
            })
            .unwrap()
    };
    assert_eq!(counts(), (1, 1, 2));

    let id = "app";
    start_app(&store, &source, "broca");
    assert!(store.mark_runner_head_switch_drained(id, 11).unwrap());
    assert!(store
        .pin_app_runner_head_switch_destination_name(id, NEW_SESSION, 12)
        .unwrap());
    let mut target = destination(&source, "broca", "broca");
    assert!(store.stage_runner_head_switch(id, &target, 13).unwrap());
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint(id, 14)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    assert!(store
        .mark_app_runner_head_switch_call_attempted(id, SwitchCall::FirstSend, 15)
        .unwrap());
    target.plan_identity = "broca-plan".into();
    target.plan = json!({"sealed":true,"senders":[{"templates":shared}]});
    assert!(store.pin_runner_head_switch_plan(id, &target).unwrap());
    assert!(store
        .record_app_runner_head_switch_first_send(
            id,
            0,
            &FirstSendReceipt::Landed(json!({"state":"active","run_id":"run-first"})),
            19,
        )
        .unwrap());
    assert!(store.confirm_runner_head_switch_adopted(id, 20).unwrap());
    assert!(store.finish_runner_head_switch(id, 22).unwrap());

    assert_eq!(
        counts(),
        (1, 0, 1),
        "only the new plan and its shared bundle should remain"
    );
    let target_key = PreparedPlan::content_key(&target.plan).unwrap();
    assert_eq!(
        store.expand_runner_head_plan(&target_key).unwrap(),
        Some(target.plan)
    );
}

/// A head moved onto Antigravity needs every harness check on the head's path
/// to accept it: the switch target, the residence, a residence flip and the
/// head's session scope. A harness no check lists is still refused.
#[test]
fn antigravity_passes_every_head_harness_check_and_an_unknown_harness_does_not() {
    let (_dir, store, source) = fixture();
    let unknown = store
        .seed_legacy_copy_switch(
            "unknown",
            AGENT,
            Some(&source),
            "unknown-runner",
            &model(),
            10,
        )
        .unwrap_err();
    assert!(
        format!("{unknown:?}").contains("CHECK constraint failed"),
        "{unknown:?}"
    );
    start_app(&store, &source, "antigravity");
    assert_eq!(
        store
            .app_runner_head_switch("app")
            .unwrap()
            .unwrap()
            .target_harness,
        "antigravity"
    );

    store
        .with_conn(|c| {
            // These rows check the harness lists only; the agent, machine and
            // scope rows they would reference aren't written.
            c.pragma_update(None, "foreign_keys", "OFF")?;
            c.execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
                 VALUES('antigravity-machine','local','local') ON CONFLICT DO NOTHING",
                [],
            )?;
            let machine: String = c.query_row(
                "SELECT machine_id FROM machine_binding WHERE binding_kind='local'",
                [],
                |r| r.get(0),
            )?;
            let residence = |harness: &str| {
                c.execute(
                    "UPDATE agent_residence SET residence_harness=?2 WHERE agent_id=?1",
                    params![AGENT, harness],
                )
            };
            let scope = |scope_ref: &str, harness: &str| {
                c.execute(
                    "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,created_at,updated_at)
                     VALUES(?1,'head',1,?2,?1,1,1)",
                    params![scope_ref, harness],
                )
            };
            let flip = |id: &str, harness: &str| {
                c.execute(
                    "INSERT INTO residence_flip(agent_id,flip_id,canonical_input_hash,starting_epoch,
                        source_machine_id,source_harness,source_address_json,destination_machine_id,
                        destination_harness,destination_address_json,mode,phase,started_at_ms,updated_at_ms)
                     VALUES(?1,?2,?3,0,?4,?5,'{}',?4,?5,'{}','forced','failed',1,1)",
                    params![AGENT, id, "0".repeat(64), machine, harness],
                )
            };
            refused_by_check(residence("unknown-runner"));
            refused_by_check(scope("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "unknown-runner"));
            refused_by_check(flip("unknown-flip", "unknown-runner"));
            assert_eq!(residence("antigravity")?, 1);
            assert_eq!(scope("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "antigravity")?, 1);
            assert_eq!(flip("antigravity-flip", "antigravity")?, 1);
            let integrity: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
            assert_eq!(integrity, "ok");
            c.pragma_update(None, "foreign_keys", "ON")?;
            Ok(())
        })
        .unwrap();
}

/// A new residence must pass the same harness check as an updated residence.
#[test]
fn a_cut_store_accepts_an_antigravity_residence_and_refuses_an_unknown_one() {
    let dir = ScratchDir::new("antigravity-cut-store");
    let path = dir.join("store.db");
    let _store = crate::open_migrated_for_tests(&dev_descriptor(
        "antigravity-cut-store",
        path.to_string_lossy(),
    ))
    .unwrap();
    // A plain connection without foreign keys, so the row needs no agent or
    // machine.
    let c = rusqlite::Connection::open(&path).unwrap();
    c.pragma_update(None, "foreign_keys", "OFF").unwrap();
    let residence = |agent: &str, harness: &str| {
        c.execute(
            "INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,
                residence_address_json,residence_epoch,residence_state,updated_at_ms)
             VALUES(?1,'machine',?2,'{\"session\":\"ses_x\"}',1,'live',1)",
            params![agent, harness],
        )
    };
    refused_by_check(residence("unknown", "unknown-runner"));
    assert_eq!(residence("antigravity", "antigravity").unwrap(), 1);
}

fn refused_by_check(result: rusqlite::Result<usize>) {
    let error = result.unwrap_err();
    assert!(
        error.to_string().contains("CHECK constraint failed"),
        "{error:?}"
    );
}

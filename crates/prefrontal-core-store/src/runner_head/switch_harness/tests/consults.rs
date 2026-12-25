use super::*;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::types::{ConsultCasOutcome, ConsultPhase, TerminalNotifyIntent};
use std::collections::BTreeMap;

const OTHER: &str = "other-head";

fn consult(store: &AlfonsoCoreStore, id: &str, caller: &str, harness: Option<&str>, phase: &str) {
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO consult(consult_id,caller_kind,caller_session,caller_harness,caller_directory,
                    prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,
                    caller_project_id,caller_project_id_provisional)
                 VALUES(?1,'primary',?2,?3,'/fixture','{}','{}',?4,1,1,'/fixture','p',0)",
                params![id, caller, harness, phase],
            )
        })
        .unwrap();
}

/// The head's open review and finished one, a review its worker started, one
/// another agent owns under the head's session name, and another head's.
fn seed(store: &AlfonsoCoreStore) {
    store
        .register_inbox_test_head(OTHER, "opencode2", "ses_other")
        .unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO manager_task(background_task_id,parent_session_id,session_id,task_state,
                    status_snapshot,time_created,time_updated)
                 VALUES('bg_worker',?1,'ses_worker','running','running',1,1)",
                [OLD_SESSION],
            )
        })
        .unwrap();
    consult(store, "ct_open", OLD_SESSION, Some("opencode2"), "gather");
    consult(store, "ct_done", OLD_SESSION, None, "done");
    consult(store, "ct_worker", "ses_worker", Some("broca"), "gather");
    consult(store, "ct_lent", OLD_SESSION, Some("opencode2"), "gather");
    consult(store, "ct_other", "ses_other", Some("opencode2"), "gather");
    store
        .with_board_write_for_test(|c| {
            assert_eq!(
                c.query_row(
                    "SELECT agent_id FROM work_owner WHERE kind='consult' AND id='ct_worker'",
                    [],
                    |r| r.get::<_, String>(0)
                )?,
                AGENT
            );
            c.execute(
                "UPDATE work_owner SET agent_id=?1 WHERE kind='consult' AND id='ct_lent'",
                [OTHER],
            )
        })
        .unwrap();
}

type Caller = (Option<String>, Option<String>);

fn callers(store: &AlfonsoCoreStore) -> BTreeMap<String, Caller> {
    store
        .with_read(|c| {
            c.prepare("SELECT consult_id,caller_session,caller_harness FROM consult")?
                .query_map([], |r| Ok((r.get(0)?, (r.get(1)?, r.get(2)?))))?
                .collect()
        })
        .unwrap()
}

fn caller(session: &str, harness: Option<&str>) -> Caller {
    (Some(session.into()), harness.map(Into::into))
}

fn adopt(store: &AlfonsoCoreStore, source: &RunnerHeadBinding) {
    let target = RunnerHeadBinding {
        plan: json!({}),
        plan_identity: "destination-plan".into(),
        ..destination(source, "claude-code", "thalamus-harness")
    };
    assert_eq!(
        store
            .start_app_runner_head_switch("sw", AGENT, Some(source), "claude-code", &model(), 10)
            .unwrap(),
        StartSwitch::Held
    );
    assert!(store.mark_runner_head_switch_drained("sw", 11).unwrap());
    assert!(store.stage_runner_head_switch("sw", &target, 12).unwrap());
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint("sw", 12)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    assert!(store.authorize_runner_head_switch_start("sw").unwrap());
    assert!(store
        .record_runner_head_switch_host_start(
            "sw",
            &json!({"applied_plan_digest":"destination-plan"}),
            13
        )
        .unwrap());
    assert!(store.confirm_runner_head_switch_adopted("sw", 14).unwrap());
}

#[test]
fn a_finished_switch_moves_only_the_heads_own_consults() {
    let (_dir, store, source) = fixture();
    seed(&store);
    let before = callers(&store);
    adopt(&store, &source);
    assert_eq!(callers(&store), before, "nothing moves before the commit");

    // The rows that would tell a board, a stall watch or a consult driver
    // that a consult progressed.
    let progress = || {
        store
            .with_read(|c| {
                c.prepare(
                    "SELECT c.consult_id||':'||c.phase||':'||c.phase_epoch||':'||c.updated_at
                        ||':'||IFNULL(c.recovery_order_at,'')||':'||IFNULL(m.moved_at_ms,'')
                     FROM consult c LEFT JOIN owned_execution_movement m
                       ON m.kind='consult' AND m.execution_id=c.consult_id ORDER BY 1",
                )?
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    let progress_before = progress();
    let boards = store.board_change_snapshot().unwrap().0;
    assert!(store.finish_runner_head_switch("sw", 15).unwrap());

    let mut expected = before;
    expected.insert("ct_open".into(), caller(NEW_SESSION, Some("claude-code")));
    expected.insert("ct_done".into(), caller(NEW_SESSION, None));
    assert_eq!(callers(&store), expected);
    assert_eq!(progress(), progress_before);
    let (after, by_agent) = store.board_change_snapshot().unwrap();
    assert!(
        after - boards <= by_agent.len() as i64,
        "each board may change once for the whole commit: {boards} -> {after}, {by_agent:?}"
    );
}

#[test]
fn an_aborted_switch_leaves_the_heads_consults_alone() {
    let (_dir, store, source) = fixture();
    seed(&store);
    let before = callers(&store);
    assert_eq!(
        store
            .start_app_runner_head_switch("sw", AGENT, Some(&source), "claude-code", &model(), 10)
            .unwrap(),
        StartSwitch::Held
    );
    assert!(store.mark_runner_head_switch_drained("sw", 11).unwrap());
    assert!(store
        .stage_runner_head_switch(
            "sw",
            &destination(&source, "claude-code", "thalamus-harness"),
            12
        )
        .unwrap());
    assert_eq!(
        store
            .cancel_app_runner_head_switch("sw", "cancel", 13)
            .unwrap(),
        AppSwitchCancel::Started
    );
    assert!(store.abort_runner_head_switch("sw", 14).unwrap());
    assert_eq!(callers(&store), before);
}

#[test]
fn a_consult_that_finishes_after_the_switch_tells_the_head() {
    let (_dir, store, source) = fixture();
    seed(&store);
    adopt(&store, &source);
    assert!(store.finish_runner_head_switch("sw", 15).unwrap());
    let target = store
        .get_consult("ct_open")
        .unwrap()
        .unwrap()
        .caller_session;
    assert_eq!(target.as_deref(), Some(NEW_SESSION));
    let notify = TerminalNotifyIntent {
        effect_id: "notify-consult-ct_open".into(),
        target_session: target,
        owner_provider: "fixture".into(),
        intent_epoch: 0,
        transport: Some("live_server".into()),
        payload_json: json!({"parts":[{"type":"text","text":"Athena verdict"}]}).to_string(),
        next_reconcile_at: 16,
        reconcile_deadline: 116,
    };
    assert!(matches!(
        store
            .terminalize_consult_with_intents(
                "ct_open",
                ConsultPhase::Gather,
                0,
                ConsultPhase::Failed,
                "fixture",
                &notify,
                16,
            )
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
    let items = store
        .inbox_pending_items(&crate::inbox::InboxTarget::Head(AGENT.into()))
        .unwrap();
    let families: Vec<_> = items.iter().map(|item| item.family.as_str()).collect();
    assert_eq!(families, ["consult_completion"]);
}

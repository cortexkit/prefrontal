use super::{request, request_op, ManagerRuntime, ModuleHarness, RouteHandle, Value};
use prefrontal_base::llm_runner_consumer::status_snapshot_from_envelope;
use prefrontal_core::manager::task_record::FinalizationIntentSpec;
use prefrontal_core::manager::{ManagerTaskStore, TaskCasOutcome};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;

const TASK: &str = "bg_f_silent";
const ITEM: &str = "wi_bg_f_silent";
const SESSION: &str = "session-bg_f_silent";
const RUN: &str = "run_4eadc185837a6391d6034336";

pub(super) async fn capture(
    manager: &ManagerRuntime,
    store: &AlfonsoCoreStore,
    module: &mut ModuleHarness,
    desktop: RouteHandle,
) -> Value {
    const WORK_ROW: &str = "work.row";
    let cases: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/thalamus-effort-unavailable-v1/cases.json"
    ))
    .unwrap();
    let mut first = cases["confirmed"]["run.status"].clone();
    let effort = first["error"]["detail"]["causes"][0].clone();
    first["error"]["module"] = json!("not-the-runner-we-called");
    let model = json!({"providerID":"anthropic-platform","modelID":"claude-opus-5-6","variant":"xhigh",
        "runner":{"module":"thalamus-harness","harness":"opencode2"}});
    store.with_board_write_for_test(|conn| {
        conn.execute("UPDATE manager_task SET task_state='running',status_snapshot='running',recovery_state='live',
            substrate='thalamus-opencode',owner_provider_id='substrate:broca',completed_at=NULL,terminal_reason=NULL,
            model_json=?2,substrate_run_json=?3 WHERE background_task_id=?1",
            rusqlite::params![TASK, model.to_string(), json!({"latest_run_id": RUN}).to_string()])?;
        Ok(())
    }).unwrap();

    end_run(manager, store, first, RUN, 450).await;
    let failed = store.get_task(TASK).unwrap().unwrap();
    let progress: Value = serde_json::from_str(failed.progress_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        progress["runnerCauses"],
        json!({"module":"thalamus-harness","causes":[effort]})
    );

    // Read the same terminal row through both app requests after finalization.
    // Fix the clock-dependent completion stamp in the capture.
    store.with_board_write_for_test(|conn| {
        conn.execute("UPDATE manager_task SET completed_at=450,finalized_at=460 WHERE background_task_id=?1", [TASK])?;
        Ok(())
    }).unwrap();
    let params = json!({"id":ITEM});
    let reply = request_op(module, desktop, WORK_ROW, params.clone()).await;
    let own = json!({"code":"task_run_failed","group":"other"});
    let expected = json!([own, effort]);
    assert_eq!(reply["result"]["causes"], expected);
    assert_eq!(
        reply["result"]["failure"],
        "Its model run ended with an error. provider code provider.no-route"
    );
    assert_eq!(details_causes(module, desktop).await, expected);

    // A follow-up on the retained session must clear the old terminal causes.
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE manager_task SET finalized_at=NULL WHERE background_task_id=?1",
                [TASK],
            )?;
            Ok(())
        })
        .unwrap();
    let prompt = FinalizationIntentSpec {
        effect_id: "runner-causes-follow-up".into(),
        effect_type: "prompt_session".into(),
        target_session: Some(SESSION.into()),
        owner_provider: "substrate:broca".into(),
        intent_epoch: 0,
        transport: Some("in_process".into()),
        payload_json: "{}".into(),
        next_reconcile_at: 500,
        reconcile_deadline: None,
    };
    assert!(matches!(
        store
            .claim_follow_up(TASK, failed.row_version, &prompt, 500)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let revived = store.get_task(TASK).unwrap().unwrap();
    let progress: Value = serde_json::from_str(revived.progress_json.as_deref().unwrap()).unwrap();
    assert!(progress.get("runnerCauses").is_none());
    const RETRY_RUN: &str = "run-effort-retry";
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE manager_task SET substrate_run_json=?2 WHERE background_task_id=?1",
                rusqlite::params![TASK, json!({"latest_run_id": RETRY_RUN}).to_string()],
            )?;
            Ok(())
        })
        .unwrap();
    end_run(
        manager,
        store,
        cases["missing"]["run.status"].clone(),
        RETRY_RUN,
        550,
    )
    .await;
    let retry = request_op(module, desktop, WORK_ROW, params.clone()).await;
    assert_eq!(retry["result"]["causes"], json!([own]));
    assert_eq!(details_causes(module, desktop).await, json!([own]));

    json!({"request":{"method":WORK_ROW,"params":params},"route":{"principal":"direct","harness":"ckdesk"},"reply":reply})
}

async fn end_run(
    manager: &ManagerRuntime,
    store: &AlfonsoCoreStore,
    mut status: Value,
    run: &str,
    now: i64,
) {
    status["run_id"] = json!(run);
    let snapshot = status_snapshot_from_envelope(serde_json::from_value(status).unwrap());
    let task = store.get_task(TASK).unwrap().unwrap();
    assert!(
        manager
            .work
            .handle_broca_provider_error(
                manager.work_context().ports,
                &task,
                SESSION,
                &snapshot,
                now
            )
            .await
    );
    assert_eq!(
        store
            .get_task(TASK)
            .unwrap()
            .unwrap()
            .terminal_reason
            .as_deref(),
        Some("session_error")
    );
}

async fn details_causes(module: &mut ModuleHarness, desktop: RouteHandle) -> Value {
    let details = request(module, desktop, json!({"agentId":"agent_99999999"})).await;
    let row = details["result"]["work"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == ITEM)
        .unwrap();
    row["causes"].clone()
}

#[test]
fn unreadable_and_empty_runner_causes_are_ignored() {
    use prefrontal_core::manager::runner_causes::RunnerCauses;

    for causes in [
        json!("unreadable"),
        json!([{"code":"missing_group"}]),
        json!([]),
    ] {
        assert!(RunnerCauses::from_error("broca", &json!({"detail":{"causes":causes}})).is_none());
    }
}

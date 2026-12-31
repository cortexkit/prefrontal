use crate::clock::now_ms;
use crate::effect_dispatch::EffectDispatchInput;
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::work_recovery_items::BrocaSessionErrorOutcome;
use crate::manager_runtime::work_session_items::{
    broca_context_overflow_cause, broca_permanent_error_detail,
};
use crate::manager_runtime::work_settlement_items::run_scoped_finalization_ids;
use crate::manager_runtime::ManagerRuntime;
use crate::runtime_tests::lifecycle::task_lifecycle::{
    completion_notice, provider_retry_error, provider_retry_fixture, script_broca_status,
    seed_noticed_broca_task, set_latest_run, stream_cut_transcript_message, worker_prompts,
};
use crate::task_lifecycle::broca_provider_retry::{
    broca_admission_retry_wait, broca_provider_retry_wait,
};
use crate::task_lifecycle::broca_resume::{
    broca_admission_refusal, broca_admission_retry_delay_ms, broca_interrupt_resume_state,
};
use crate::work_run_state::parse_llm_runner_run_state;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::effects::ReconcileBackoff;
use prefrontal_core::manager::canonical::CanonicalPart;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use serde_json::{json, Value};
use std::time::Duration;

const ADMISSION_REFUSED_RUN: &str = "run-sid-Example000000000000015";
const ADMISSION_REFUSED_TEXT: &str = "the routing module refused to choose a provider account for this send (account_selection_unavailable)";

fn admission_refusal_error(class: &str) -> Value {
    json!({"class":class, "provider_code":"account_selection_refused",
        "message":ADMISSION_REFUSED_TEXT, "retry_after_ms":3_000})
}

async fn observe_admission_refusal(rt: &ManagerRuntime, task_id: &str, error: Value, now: i64) {
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let run = parse_llm_runner_run_state(&task)
        .status_run_id()
        .unwrap()
        .to_string();
    let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(
        json!({"state":"error", "run_id":run, "error":error}),
    );
    rt.work
        .worker_liveness_apply_broca_terminal(rt.work_context().ports, &task, &snapshot, now, true)
        .await;
}

#[tokio::test]
async fn broca_transient_admission_refusal_waits_without_spending_outage_budget() {
    let rt = runtime();
    let (task_id, session) = ("bg_admission_refusal", "ses_admission_refusal");
    seed_noticed_broca_task(&rt, task_id, session);
    set_latest_run(&rt, task_id, ADMISSION_REFUSED_RUN);
    let now = now_ms();
    for at in [now, now + 2_999, now + 3_000, now + 3_600_000] {
        observe_admission_refusal(&rt, task_id, admission_refusal_error("transient"), at).await;
    }
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    let effect = format!("mason-account-resume-{task_id}-{ADMISSION_REFUSED_RUN}");
    let intent = rt
        .store
        .get_intent(&effect)
        .unwrap()
        .expect("one durable continuation");
    assert_eq!(intent.next_reconcile_at, Some(now + 3_000));
    let wait =
        crate::routing_wait::RoutingWait::from_error_json(intent.error_json.as_deref()).unwrap();
    assert_eq!(wait.deadline, i64::MAX);
    assert_eq!(wait.reason, "account_selection_refused");
    let resume = broca_interrupt_resume_state(task.progress_json.as_deref());
    assert_eq!(resume.count, 0);
    assert!(resume.outage_resume_at.is_empty());
    assert!(worker_prompts(&rt, "broca-interrupt-resume-").is_empty());
    assert_eq!(intent.target_session.as_deref(), Some(session));
}

#[tokio::test]
async fn broca_non_transient_admission_refusal_fails_without_resume() {
    let rt = runtime();
    let (task_id, session) = ("bg_permanent_refusal", "ses_permanent_refusal");
    seed_noticed_broca_task(&rt, task_id, session);
    set_latest_run(&rt, task_id, ADMISSION_REFUSED_RUN);
    observe_admission_refusal(&rt, task_id, admission_refusal_error("permanent"), now_ms()).await;
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("error"));
    assert!(task
        .last_error
        .as_deref()
        .unwrap()
        .contains("account_selection_refused"));
    assert!(broca_admission_retry_wait(&task).is_none());
    assert!(worker_prompts(&rt, "broca-interrupt-resume-").is_empty());
    let (_, notice_id) = run_scoped_finalization_ids(&task);
    assert!(completion_notice(&rt, &notice_id).unwrap().is_some());
}

#[tokio::test]
async fn spend_declined_coding_worker_ends_without_sending_the_brief_again() {
    let (rt, _, sends) = provider_retry_fixture("transient", false);
    let task_id = "bg_provider_retry";
    crate::test_runtime::head_notices::register_parent_head(&rt, "ses_spend_declined_owner");
    rt.store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE manager_task SET parent_session_id='ses_spend_declined_owner',parent_provider_id='prov' WHERE background_task_id=?1",
        [task_id],
    )).unwrap();
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let mut routing: Value = task
        .routing_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .unwrap()
        .unwrap_or(json!({}));
    let now = now_ms();
    routing["spendRestriction"] = json!({"scope":"project", "switch_attempts":0});
    rt.store
        .set_live_task_model_and_routing(
            task_id,
            task.model_json.as_deref().unwrap(),
            &routing.to_string(),
            task.row_version,
            now,
        )
        .unwrap();
    let mut sample: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("other-key-at-limit.json").unwrap(),
    )
    .unwrap();
    sample["run_result"]["error"]["detail"]["limit"]["reason"] = json!("declined");
    let error = sample["run_result"]["error"].clone();
    observe_admission_refusal(&rt, task_id, error.clone(), now).await;
    observe_admission_refusal(&rt, task_id, error, now + 60_000).await;
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    assert!(sends.lock().unwrap().is_empty());
    assert!(rt
        .store
        .get_intent("spend-model-move-bg_provider_retry-run-provider-1")
        .unwrap()
        .is_none());
    assert_eq!(task.task_state.as_deref(), Some("error"));
    assert_eq!(
        task.terminal_reason.as_deref(),
        Some("spend_limit_declined")
    );
    let (_, notice) = run_scoped_finalization_ids(&task);
    assert!(completion_notice(&rt, &notice).unwrap().is_some());
}

#[tokio::test]
async fn broca_admission_refusal_holds_nudges_then_sends_fresh_same_session_prompt() {
    let (rt, _, sends) = provider_retry_fixture("transient", false);
    let now = now_ms();
    observe_admission_refusal(
        &rt,
        "bg_provider_retry",
        admission_refusal_error("transient"),
        now,
    )
    .await;
    let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
    assert!(crate::routing_wait::mason_task_wait(&rt.store, &task).is_some());
    let outcome = rt.dispatch_effect(BROCA_SUBSTRATE_OWNER, EffectDispatchInput {
        effect_id:"stall-nudge-during-admission-wait".into(), task_id:Some("bg_provider_retry".into()),
        effect_type:"prompt_session".into(), target_session:Some("ses_provider_retry".into()),
        owner_provider:BROCA_SUBSTRATE_OWNER.into(), transport:Some("in_process".into()),
        payload:json!({"target_session_id":"ses_provider_retry","prompt":"automatic reminder","broca_automatic_prompt":true}),
        reconcile_deadline:None,
    }).await.unwrap();
    assert!(
        matches!(outcome, DispatchOutcome::Deferred { .. }),
        "{outcome:?}"
    );
    assert!(sends.lock().unwrap().is_empty());
    let intent = rt
        .store
        .get_intent("mason-account-resume-bg_provider_retry-run-provider-1")
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(3_000)).await;
    rt.reconcile_substrate_intent(&intent, now + 3_000, &ReconcileBackoff::default())
        .await;
    let sent = sends.lock().unwrap();
    assert_eq!(sent.len(), 1);
    let prompt = sent[0]["prompt"].as_str().unwrap();
    assert_eq!(prompt, "<system-reminder>\nYour run stopped because no model account was free. An account is free again. Continue the task from where you stopped: your session and checkout are unchanged, so don't start over or redo finished steps.\n</system-reminder>");
    assert!(
        !prompt.contains("implement the exact original turn"),
        "{prompt}"
    );
    assert_ne!(sent[0]["send_id"], "initial-prompt-bg_provider_retry");
    drop(sent);
    let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
    assert_eq!(task.session_id.as_deref(), Some("ses_provider_retry"));
    script_broca_status(&rt, json!({"state":"active", "run_id":"run-provider-2"}));
    assert!(matches!(
        rt.work
            .broca_session_error(
                rt.work_context().ports,
                "ses_provider_retry",
                Some("Broca run finished with reason error".into()),
                now + 3_001
            )
            .await,
        BrocaSessionErrorOutcome::Handled { terminal: false }
    ));
}

#[tokio::test]
async fn broca_transient_provider_error_after_output_keeps_provider_retry_path() {
    let (rt, _, _) = provider_retry_fixture("transient", false);
    rt.work
        .unconditional_completion_sweep_transcripts
        .lock()
        .unwrap()
        .insert(
            "ses_provider_retry".into(),
            vec![stream_cut_transcript_message(
                "assistant",
                now_ms(),
                true,
                vec![CanonicalPart::ToolCall {
                    name: "bash".into(),
                    in_flight: None,
                    input: json!({"command":"git commit"}),
                    state: None,
                    call_id: Some("already-produced-output".into()),
                    started_at: Some(now_ms()),
                }],
            )],
        );
    let mut error = provider_retry_error("transient");
    error["message"] = json!(format!(
        "provider failed after output, quoting a previous refusal: {ADMISSION_REFUSED_TEXT}"
    ));
    observe_admission_refusal(&rt, "bg_provider_retry", error, now_ms()).await;
    let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
    assert!(!broca_provider_retry_wait(&task).unwrap().replay_turn);
    let resume = broca_interrupt_resume_state(task.progress_json.as_deref());
    assert!(resume.admission_retry.is_none());
    assert!(resume.resumes.is_empty());
}

#[test]
fn broca_admission_refusal_requires_typed_transient_code_and_honors_delay() {
    let classify = |error| {
        broca_admission_refusal(
            &crate::llm_runner_consumer::decode_run_status_reply_for_test(
                json!({"run_id":ADMISSION_REFUSED_RUN,"state":"error","error":error}),
            ),
        )
    };
    for key in ["provider_code", "code"] {
        for code in ["account_selection_refused", "account_selection_unavailable"] {
            let mut error = json!({"class":"transient", "message":ADMISSION_REFUSED_TEXT});
            error[key] = json!(code);
            assert!(!classify(error.clone()).unwrap().counted());
            error["class"] = json!("permanent");
            assert!(classify(error).is_none());
        }
    }
    assert!(classify(json!({"class":"transient", "message":ADMISSION_REFUSED_TEXT})).is_none());
    assert_eq!(
        broca_admission_retry_delay_ms(&json!({"retry_after_ms":3_000, "retry_after_secs":9})),
        3_000
    );
    assert_eq!(
        broca_admission_retry_delay_ms(&json!({"retry_after_secs":3.5})),
        3_500
    );
    for error in [
        json!({}),
        json!({"retry_after_ms":-1}),
        json!({"retry_after_ms":"invalid"}),
    ] {
        assert_eq!(broca_admission_retry_delay_ms(&error), 5_000);
    }
}

#[test]
fn signed_reasoning_cause_terminal_error_and_admission_readers() {
    let mut previous = None;
    for &(name, bytes) in crate::broca_run_error_cause_samples::STATUS {
        let snapshot = crate::llm_runner_consumer::run_error_cause_tests::status(bytes);
        assert!(broca_admission_refusal(&snapshot).is_none(), "{name}");
        let error = snapshot.error.as_ref().unwrap();
        assert!(broca_context_overflow_cause(error).is_none(), "{name}");
        let detail = broca_permanent_error_detail(error).unwrap();
        assert!(detail.contains("class permanent"), "{name}: {detail}");
        assert!(
            detail.contains("provider code request_invalid"),
            "{name}: {detail}"
        );
        if let Some(previous) = &previous {
            assert_eq!(&detail, previous, "{name}");
        }
        previous = Some(detail);
    }
}

#[tokio::test]
async fn broca_admission_refusal_with_current_run_output_keeps_provider_retry_path() {
    for output in [
        json!({"usage":{"output_tokens":1}}),
        json!({"step":{"attempt":1,"attempt_started_at_ms":1,"last_content_at_ms":2,"started_at_ms":1,"step_id":1}}),
    ] {
        let (rt, _, _) = provider_retry_fixture("transient", false);
        let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
        let mut reply = json!({"state":"error","run_id":"run-provider-1","error":admission_refusal_error("transient")});
        reply
            .as_object_mut()
            .unwrap()
            .extend(output.as_object().unwrap().clone());
        let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(reply);
        assert!(
            snapshot.usage.is_some()
                || snapshot.step.as_ref().unwrap().last_content_at_ms.is_some()
        );
        rt.work
            .worker_liveness_apply_broca_terminal(
                rt.work_context().ports,
                &task,
                &snapshot,
                now_ms(),
                true,
            )
            .await;
        let task = rt.store.get_task("bg_provider_retry").unwrap().unwrap();
        assert!(
            broca_provider_retry_wait(&task).is_some(),
            "output keeps the existing provider-error policy"
        );
        assert!(broca_admission_retry_wait(&task).is_none());
        assert!(broca_interrupt_resume_state(task.progress_json.as_deref())
            .resumes
            .is_empty());
    }
}

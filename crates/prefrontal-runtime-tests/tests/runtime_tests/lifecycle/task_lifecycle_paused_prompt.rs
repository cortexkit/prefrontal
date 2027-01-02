//! A prompt held by an open worker pause must not keep delivery health degraded.
//!
//! The reconcile pass skips every send of a paused worker, so a prompt left
//! `outcome_unknown` just before the pause would otherwise stay open until the
//! resume (an account pause can last days). These tests pin how such a prompt
//! ends: settled delivered from the run record, held without a send, or closed
//! with the task's terminal reason.

use crate::clock::now_ms;
use crate::effect_dispatch::EffectDispatchInput;
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::ManagerRuntime;
use crate::runtime_tests::lifecycle::task_lifecycle::seed_running_broca_task;
use crate::work_run_state::parse_llm_runner_run_state;
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::effects::types::{EffectStatus, IntentOutcome, RecordIntentInput};
use prefrontal_core::effects::ReconcileBackoff;
use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use serde_json::{json, Value};

fn record_unknown_prompt(rt: &ManagerRuntime, task: &str, session: &str, effect: &str, at: i64) {
    rt.store
        .record_intent(
            &RecordIntentInput {
                effect_id: effect.into(),
                task_id: Some(task.into()),
                effect_type: "prompt_session".into(),
                target_session: Some(session.into()),
                owner_provider: BROCA_SUBSTRATE_OWNER.into(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: json!({"target_session_id": session,
                    "parts": [{"type": "text", "text": "Carry on."}]})
                .to_string(),
                reconcile_deadline: None,
            },
            at,
        )
        .unwrap();
    rt.store
        .settle_intent(effect, 0, &IntentOutcome::OutcomeUnknown, at)
        .unwrap();
}

/// Record in the worker's run state that `effect` went out as a queued send and
/// that Broca admitted it as the start of `run`, the way the run-state recorder
/// keeps a run's admitting request.
fn record_send_started_run(rt: &ManagerRuntime, task: &str, effect: &str, run: &str) {
    let mut state = parse_llm_runner_run_state(&rt.store.get_task(task).unwrap().unwrap());
    let send = state.send_by_id(effect).cloned().unwrap_or_else(|| {
        crate::llm_runner_consumer::RecordedSend {
            send_id: effect.into(),
            request: json!({"send_id": effect, "prompt": "Carry on."}).into(),
            project_root: None,
            scope: None,
        }
    });
    state.send_requests.insert(effect.into(), send.clone());
    state.run_sends.insert(run.into(), send);
    state.latest_run_id = Some(run.into());
    state.active_run_id = None;
    rt.store
        .set_task_substrate_run_json(
            task,
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
}

fn pause(rt: &ManagerRuntime, task: &str) {
    assert!(rt
        .store
        .record_task_pause(task, "ses_broca_parent", "account wait", None, now_ms())
        .unwrap());
}

fn in_backlog(rt: &ManagerRuntime, effect: &str) -> bool {
    rt.store
        .list_unsettled_critical_intents()
        .unwrap()
        .iter()
        .any(|row| row.effect_id == effect)
}

/// A continuation prompt can start a run that ends on an account limit before
/// the worker is paused with the prompt still unknown. The run Broca admitted
/// for the send shows the worker got it, so the next pass settles it delivered,
/// without a runner and without sending anything.
#[tokio::test]
async fn paused_prompt_whose_run_started_then_errored_settles_delivered() {
    let rt = runtime();
    let (task, session) = ("bg_paused_run_errored", "ses_paused_run_errored");
    let effect = "work-prompt-paused-run-errored";
    seed_running_broca_task(&rt, task, session);
    record_unknown_prompt(&rt, task, session, effect, now_ms());
    record_send_started_run(&rt, task, effect, "run-errored-on-account-limit");
    pause(&rt, task);

    rt.run_reconcile_tick().await;

    let settled = rt.store.get_intent(effect).unwrap().unwrap();
    assert_eq!(
        settled.status,
        EffectStatus::Completed,
        "the run the send started is delivery evidence even though that run errored"
    );
    let result: Value = serde_json::from_str(settled.result_json.as_deref().unwrap()).unwrap();
    assert_eq!(result["confirmation"], "run_status");
    assert!(!in_backlog(&rt, effect));
    assert!(
        rt.work.worker_is_paused(task),
        "settling the prompt leaves the pause alone"
    );
}

/// The reply to a finish reminder can be lost while the run it started goes on. That run shows
/// that the worker got it, so the next pass settles it instead of waiting until the run ends.
#[tokio::test]
async fn a_finish_reminder_whose_run_is_under_way_settles_delivered() {
    let rt = runtime();
    let (task, session) = ("bg_reminder_running", "ses_reminder_running");
    let effect = format!("committed-idle-finalize-{task}");
    seed_running_broca_task(&rt, task, session);
    record_unknown_prompt(&rt, task, session, &effect, now_ms());
    record_send_started_run(&rt, task, &effect, "run-of-the-reminder");
    assert!(in_backlog(&rt, &effect));

    rt.run_reconcile_tick().await;

    let settled = rt.store.get_intent(&effect).unwrap().unwrap();
    assert_eq!(settled.status, EffectStatus::Completed);
    assert!(!in_backlog(&rt, &effect));
}

/// Broca first answered `unknown_send` for the prompt, so it stayed unknown and was
/// never sent again. The worker's run then became readable and named the send as the
/// start of its run, and the worker was paused. The next pass settles the prompt from
/// that run record, with no further `session.send` or `session.send_status`.
#[test]
fn unknown_send_then_readable_run_settles_while_the_worker_is_paused() {
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::{
        BrocaHandler, ScriptedBroca,
    };
    use std::sync::{Arc, Mutex};
    let rt = runtime();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let (task, session) = ("bg_unknown_then_run", "ses_unknown_then_run");
            let effect = "work-prompt-unknown-then-run";
            seed_running_broca_task(&rt, task, session);
            let calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
            let handler_calls = Arc::clone(&calls);
            let handler: BrocaHandler = Arc::new(move |_session: String, request: Value| {
                let calls = Arc::clone(&handler_calls);
                Box::pin(async move {
                    let method = request["method"].as_str().unwrap_or_default().to_owned();
                    calls.lock().unwrap().push(method.clone());
                    match method.as_str() {
                        "session.send" => Ok(json!({"state": "unknown"})),
                        "session.send_status" => Err(json!({"code": "unknown_send",
                            "message": "no record of this send"})),
                        other => Err(json!({"code": "unexpected_call",
                            "message": format!("unexpected Broca call {other}")})),
                    }
                })
            });
            let broca = ScriptedBroca::new(handler);
            *broca.description.lock().unwrap() = json!({
                "majors": [{"version": "llm-runner/v1"}],
                "capabilities": ["send_status"],
            });
            rt.work
                .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
            let outcome = rt
                .dispatch_effect(
                    BROCA_SUBSTRATE_OWNER,
                    EffectDispatchInput {
                        effect_id: effect.into(),
                        task_id: Some(task.into()),
                        effect_type: "prompt_session".into(),
                        target_session: Some(session.into()),
                        owner_provider: BROCA_SUBSTRATE_OWNER.into(),
                        transport: Some("in_process".into()),
                        payload: json!({"target_session_id": session,
                            "parts": [{"type": "text", "text": "Carry on."}]}),
                        reconcile_deadline: None,
                    },
                )
                .await
                .unwrap();
            assert_eq!(outcome, DispatchOutcome::OutcomeUnknown);
            let intent = rt.store.get_intent(effect).unwrap().unwrap();
            rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
                .await;
            assert_eq!(
                rt.store.get_intent(effect).unwrap().unwrap().status,
                EffectStatus::OutcomeUnknown,
                "unknown_send proves nothing, so the prompt stays unknown and is not resent"
            );
            let count = |method: &str| {
                calls
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|m| *m == method)
                    .count()
            };
            assert_eq!(
                (count("session.send"), count("session.send_status")),
                (1, 1)
            );

            record_send_started_run(&rt, task, effect, "run-read-later");
            pause(&rt, task);
            rt.store.reschedule_reconcile(effect, now_ms()).unwrap();
            rt.run_reconcile_tick().await;

            assert_eq!(
                rt.store.get_intent(effect).unwrap().unwrap().status,
                EffectStatus::Completed
            );
            assert_eq!(
                (count("session.send"), count("session.send_status")),
                (1, 1),
                "settling a paused prompt reads only the stored run record"
            );
        });
}

/// Without delivery evidence a paused worker's prompt is neither sent nor settled:
/// it waits for the resume, and the pause keeps it out of the delivery backlog.
#[tokio::test]
async fn paused_prompt_without_run_evidence_waits_for_the_resume_outside_the_backlog() {
    let rt = runtime();
    let (task, session) = ("bg_paused_no_evidence", "ses_paused_no_evidence");
    let effect = "work-prompt-paused-no-evidence";
    seed_running_broca_task(&rt, task, session);
    record_unknown_prompt(&rt, task, session, effect, now_ms() - 600_000);
    pause(&rt, task);

    rt.run_reconcile_tick().await;

    let held = rt.store.get_intent(effect).unwrap().unwrap();
    assert_eq!(held.status, EffectStatus::OutcomeUnknown);
    assert_eq!(
        held.reconcile_attempts, 0,
        "a held prompt spends no reconcile attempt"
    );
    assert!(!in_backlog(&rt, effect));
    rt.store.end_task_pause(task, "resumed", now_ms()).unwrap();
    assert!(
        in_backlog(&rt, effect),
        "after the resume an unsettled prompt is a delivery backlog again"
    );
}

/// A paused worker that is then cancelled leaves its held prompt with nothing to
/// deliver to. The prompt ends superseded with the task's terminal state as its
/// reason, rather than staying unknown.
#[tokio::test]
async fn terminal_task_leaves_no_paused_prompt_unknown() {
    let rt = runtime();
    let (task, session) = ("bg_paused_then_cancelled", "ses_paused_then_cancelled");
    let effect = "work-prompt-paused-then-cancelled";
    seed_running_broca_task(&rt, task, session);
    pause(&rt, task);
    let running = rt.store.get_task(task).unwrap().unwrap();
    let cancelled = TaskStateUpdate {
        task_state: Some("cancelled".into()),
        status_snapshot: Some("cancelled".into()),
        ..Default::default()
    };
    assert!(matches!(
        rt.store
            .terminalize_with_intents(
                task,
                &cancelled,
                running.row_version,
                &[],
                false,
                false,
                now_ms()
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    // Recorded after the terminal transition committed, so that transition did not
    // settle it; the reconcile pass must.
    record_unknown_prompt(&rt, task, session, effect, now_ms() - 600_000);

    rt.run_reconcile_tick().await;

    let ended = rt.store.get_intent(effect).unwrap().unwrap();
    assert_eq!(ended.status, EffectStatus::Superseded);
    assert_eq!(
        ended.terminal_reason.as_deref(),
        Some("task_terminal:cancelled")
    );
    assert!(!in_backlog(&rt, effect));
}

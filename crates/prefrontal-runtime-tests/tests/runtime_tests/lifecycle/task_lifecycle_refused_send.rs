use crate::effect_dispatch::EffectExecutor;
use crate::llm_runner_consumer::refused_send::SlotPrompt;
use prefrontal_core::manager::store::ManagerTaskStore;

use crate::clock::now_ms;
use crate::effect_dispatch::EffectDispatchInput;
use crate::manager_runtime::tests::runtime;
use crate::manager_runtime::work_delivery_items::slot_prompt;
use crate::manager_runtime::work_prompt_items::TransitionResult;
use crate::manager_runtime::work_recovery_items::broca_quota_record;
use crate::manager_runtime::ManagerRuntime;
use crate::runtime_tests::lifecycle::task_lifecycle::{
    mason_plan_spec, named_account_wall_status, notice_text, operational_notice, poll_broca,
    script_broca_status, seed_running_broca_task, set_latest_run, wait_for_slot_prompt_dispatch,
};
use crate::task_lifecycle::broca_resume::broca_interrupt_resume_state;
use crate::work_run_state::{parse_llm_runner_run_state, worker_substrate};
use prefrontal_core::effects::dispatch::DispatchOutcome;
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::effects::types::{EffectStatus, RecordIntentInput};
use prefrontal_core::effects::ReconcileBackoff;
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::candidacy::{CandidateReason, SessionCandidacy};
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::store::{TaskCasOutcome, TaskStateUpdate};
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use prefrontal_core_store::dev_descriptor;
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
};
use std::time::Duration;

use crate::runtime_tests::runner::llm_runner_consumer_stream::FakeSubcDaemon;

fn routing_refusal_golden(permanent: bool) -> Value {
    use sha2::{Digest, Sha256};
    // Broca's pinned wire goldens are copied byte-for-byte, including no final newline.
    let (bytes, hash) = if permanent {
        (
            include_bytes!(
                "../../../../prefrontal-core-module/src/llm_runner_consumer/fixtures/account_selection_refused.admission_conflict.json"
            )
            .as_slice(),
            "dd54e79088fd3443de13d848f3949d7ad4c1743f7b9b9cc436d4d923d8533780",
        )
    } else {
        (
            include_bytes!(
                "../../../../prefrontal-core-module/src/llm_runner_consumer/fixtures/account_selection_refused.pool_exhausted.json"
            )
            .as_slice(),
            "786bfd039451ebb5f5cecd0d7f45428acc2b23ca518d90299ba656dc9963602e",
        )
    };
    assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash);
    serde_json::from_slice(bytes).unwrap()
}

pub(crate) async fn connect_refusal_daemon(rt: &ManagerRuntime, daemon: &FakeSubcDaemon) {
    rt.work.set_llm_runner_consumer_for_test(Arc::new(
        crate::llm_runner_consumer::LlmRunnerConsumer::connect(daemon.connection_file())
            .await
            .unwrap()
            .with_worker_store(rt.store.clone()),
    ));
}

async fn send_refusal_prompt(
    rt: &ManagerRuntime,
    id: &str,
    key: &str,
    steer: bool,
) -> DispatchOutcome {
    let task = rt.store.get_task(id).unwrap().unwrap();
    let mut payload = json!({"target_session_id":task.session_id,"parts":[{"type":"text","text":"implement precisely this instruction"}]});
    if steer {
        crate::llm_runner_consumer::request_steer(&mut payload);
    }
    rt.dispatch_effect(
        BROCA_SUBSTRATE_OWNER,
        EffectDispatchInput {
            effect_id: key.into(),
            task_id: Some(id.into()),
            effect_type: "prompt_session".into(),
            target_session: task.session_id,
            owner_provider: BROCA_SUBSTRATE_OWNER.into(),
            transport: None,
            payload,
            reconcile_deadline: Some(now_ms() + 1_000),
        },
    )
    .await
    .unwrap()
}

#[test]
fn mason_permanent_open_refusal_reports_launch_failed_but_started_run_stays_interrupted() {
    for started in [false, true] {
        let rt = runtime();
        let daemon = FakeSubcDaemon::for_refused_send_tests("mason-permanent-open-report");
        daemon.set_send_error(Some(json!({"code":"open_failed", "message":"Sample invalid runner configuration", "detail":{"class":"permanent"}})));
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        executor.block_on(async {
            connect_refusal_daemon(&rt, &daemon).await;
            *rt.work.dispatch_outcome_override.lock().unwrap() = None;
            let id = "bg_open_refusal_report";
            seed_running_broca_task(&rt, id, "ses_open_refusal_report");
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute("UPDATE manager_task SET agent='mason', routing_json=?2 WHERE background_task_id=?1", rusqlite::params![id, json!({"decisionID":"D"}).to_string()]).unwrap();
            rt.store.routing_report_register_decision("D", None, now_ms()).unwrap();
            if started {
                set_latest_run(&rt, id, "runner-started");
                rt.store.routing_report_track_run("D", "runner-started", id).unwrap();
            }
            let plan = crate::fetch_plan::plan::build_plan(&mason_plan_spec()).unwrap();
            let outcome = rt.work.dispatch_initial_effect(rt.work_context().ports, id, "ses_open_refusal_report", BROCA_SUBSTRATE_OWNER, "first-open-report".into(), json!({
                "target_session_id":"ses_open_refusal_report",
                "parts":[{"type":"text", "text":"Sample implementation request"}],
                crate::llm_runner_consumer::SESSION_SEND_FRAME_KEY:true,
                crate::llm_runner_consumer::SEND_PLAN_KEY:{"plan":plan.value,"identity":plan.identity,"composition_digest":plan.composition_digest}
            })).await.unwrap();
            assert!(matches!(outcome, DispatchOutcome::Terminal { error_code: Some(ref code), .. } if code == "open_failed"), "{outcome:?}");
            let task = rt.store.get_task(id).unwrap().unwrap();
            rt.work.finalize_terminal(rt.work_context().ports, &task, TaskTransitionEvent::SessionError, "open_failed", None, false).await.unwrap();
            let (end, wait, usage_expected): (String, Option<i64>, bool) = conn.query_row("SELECT end_json,freeze_at_ms-ended_at_ms,usage_expected FROM routing_report_run WHERE decision_id='D'", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
            let expected = if started { json!({"decision_id":"D", "outcome":"interrupted"}) } else { json!({"decision_id":"D", "outcome":"launch_failed", "runner_code":"open_failed"}) };
            assert_eq!(serde_json::from_str::<Value>(&end).unwrap()["report"], expected);
            if started {
                assert_eq!(wait, Some(crate::routing_report::USAGE_WAIT_MS));
            } else if let Some(wait) = wait {
                assert_eq!(wait, 0);
            } else {
                assert_eq!(conn.query_row("SELECT count(*) FROM routing_report_delivery WHERE decision_id='D'", [], |r| r.get::<_, i64>(0)).unwrap(), 1);
            }
            assert_eq!(usage_expected, started);
            assert_eq!(conn.query_row("SELECT count(*) FROM routing_report_run WHERE decision_id='D'", [], |r| r.get::<_, i64>(0)).unwrap(), 1);
            assert_eq!(daemon.sends().len(), 1);
        });
    }
}

/// Send one of Broca's refusal bodies to a mason, on its launch send or on a later send
/// after a run started. A final code ends that send by its code, saves the launch failure
/// only while no run started and never resends the refused bytes; a retryable one keeps
/// the send and resends exactly those bytes when due, with no launch failure.
fn assert_mason_send_refusal(label: &str, body: &Value, retryable: bool, launch: bool) {
    assert_mason_send_refusal_kind(label, body, retryable, launch, false);
}

fn assert_mason_send_refusal_kind(
    label: &str,
    body: &Value,
    retryable: bool,
    launch: bool,
    steer: bool,
) {
    assert_mason_send_outcome(
        label,
        body,
        retryable,
        launch,
        steer,
        body["code"].as_str().unwrap(),
    );
}

fn assert_mason_send_outcome(
    label: &str,
    body: &Value,
    retryable: bool,
    launch: bool,
    steer: bool,
    terminal_code: &str,
) {
    let rt = runtime();
    static CASE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let case = CASE.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let daemon = FakeSubcDaemon::for_refused_send_tests(&format!("mason-sample-{case}-{launch}"));
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        *rt.work.dispatch_outcome_override.lock().unwrap() = None;
        let id = "bg_sample_refusal";
        let session = "ses_sample_refusal";
        seed_running_broca_task(&rt, id, session);
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute("UPDATE manager_task SET agent='mason' WHERE background_task_id=?1", [id]).unwrap();
        // A mason's sends follow its loaded fetch plan.
        let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
        state.plan = Some(crate::fetch_plan::admission::PlanRecord { identity: "loaded".into(), composition_digest: "loaded".into(), send_id: "first-send".into(), baseline: Some(json!({})), granted_capabilities: vec![] });
        rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();
        daemon.set_send_error(Some(body.clone()));
        let key = if launch {
            let task = rt.store.get_task(id).unwrap().unwrap();
            rt.store.update_task_state(id, &TaskStateUpdate { task_state: Some("starting".into()), ..Default::default() }, task.row_version, now_ms()).unwrap();
            format!("initial-prompt-{id}")
        } else {
            set_latest_run(&rt, id, "run-before-refusal");
            "follow-up-sample".to_string()
        };
        let outcome = send_refusal_prompt(&rt, id, &key, steer).await;
        let task = rt.store.get_task(id).unwrap().unwrap();
        let state = parse_llm_runner_run_state(&task);
        if retryable {
            assert_eq!(outcome, DispatchOutcome::OutcomeUnknown, "{label}");
            assert_eq!(state.permanent_open_refusal, None, "{label}: no launch failure");
            let queue = slot_prompt(&task).unwrap_or_else(|| panic!("{label}: the send is kept"));
            assert_eq!(queue.refused_sends.len(), 1, "{label}");
            if body["code"] == "account_selection_refused" && body["detail"]["routing_detail"]["reason"] == "concurrency_full" {
                assert_eq!(crate::routing_wait::mason_task_wait(&rt.store, &task).unwrap().0, "concurrency_full");
                let hold: String = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().query_row(
                    "SELECT hold_reason FROM effect_intent WHERE effect_id=?1", [&key], |r| r.get(0)).unwrap();
                assert_eq!(hold, "account_wait");
            }
            daemon.set_send_error(None);
            make_refused_send_due(&rt, id);
            let intent = rt.store.get_intent(&key).unwrap().unwrap();
            rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default()).await;
            let sends = daemon.sends();
            assert_eq!(sends.len(), 2, "{label}: one refused attempt and one resend");
            assert_eq!(sends[0], sends[1], "{label}: the resend repeats the refused request");
        } else {
            assert!(
                matches!(&outcome, DispatchOutcome::Terminal { error_code: Some(code), .. } if code == terminal_code),
                "{label}: {outcome:?}"
            );
            assert!(slot_prompt(&task).is_none(), "{label}: a final refusal is not kept");
            let open = matches!(body["code"].as_str(), Some("open_failed" | "variant_unsupported"));
            assert_eq!(
                state.permanent_open_refusal.as_deref(),
                (open && launch).then(|| body["code"].as_str().unwrap()),
                "{label}: a launch failure is saved only while no run started"
            );
            daemon.set_send_error(None);
            assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 0, "{label}");
            assert_eq!(
                rt.store.get_intent(&key).unwrap().unwrap().status,
                EffectStatus::Terminal,
                "{label}"
            );
            rt.run_reconcile_tick().await;
            assert_eq!(daemon.sends().len(), 1, "{label}: the refused bytes are never sent again");
        }
    });
}

#[test]
fn spending_placement_changed_ends_the_worker_launch_and_prompt() {
    let direct: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-spending-placement-v1/placement.session.send.reply.json"
    ))
    .unwrap();
    for (launch, steer) in [(true, false), (false, true)] {
        assert_mason_send_outcome(
            "changed spending placement",
            &direct,
            false,
            launch,
            steer,
            "spending_placement_changed",
        );
    }
}

#[test]
fn spending_placement_changed_fails_the_worker_after_a_runner_pause() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("spending-placement-resume");
    let bytes = include_bytes!(
        "../../../../../test-vectors/broca-spending-placement-v1/resumed.run.status.reply.json"
    );
    let result: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-spending-placement-v1/resumed.run.result.reply.json"
    ))
    .unwrap();
    let run = result["result"]["run_id"].as_str().unwrap();
    let wire: Value = serde_json::from_slice(bytes).unwrap();
    daemon.set_prompt_status(wire["result"].clone(), result["result"].clone());
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        let (id, session) = ("bg_spending_resume", "ses_spending_resume");
        seed_running_broca_task(&rt, id, session);
        set_latest_run(&rt, id, run);
        let mut status = crate::llm_runner_consumer::run_error_cause_tests::status(bytes);
        status.run_id = Some(run.to_owned());
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert!(
            rt.work
                .handle_broca_terminal_status(
                    rt.work_context().ports,
                    &task,
                    session,
                    BROCA_SUBSTRATE_OWNER,
                    &status,
                    now_ms()
                )
                .await
        );
        let failed = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(failed.task_state.as_deref(), Some("error"));
        assert_eq!(
            failed.terminal_reason.as_deref(),
            Some("spending_placement_changed")
        );
        assert!(daemon.sends().is_empty());
    });
}

#[test]
fn open_transient_1113_worker_launch_and_steer() {
    use crate::broca_open_transient_samples::{value, SEND};
    for pair in SEND {
        for (bytes, retryable) in pair.bodies() {
            for (launch, steer) in [(true, false), (false, true)] {
                assert_mason_send_refusal_kind(pair.name, &value(bytes), retryable, launch, steer);
            }
        }
    }
}

#[test]
fn broca_samples_worker_creating_send() {
    for sample in crate::broca_refusal_samples::CONVERTING {
        assert_mason_send_refusal(sample.name, &sample.body(), sample.retryable, true);
    }
}

#[test]
fn broca_samples_worker_followup() {
    for sample in crate::broca_refusal_samples::CONVERTING {
        assert_mason_send_refusal(sample.name, &sample.body(), sample.retryable, false);
    }
}

#[test]
fn broca_samples_worker_concurrency_creating_send_and_followup() {
    for launch in [true, false] {
        let sample = &crate::broca_refusal_samples::CONCURRENCY;
        assert_mason_send_refusal(sample.name, &sample.body(), true, launch);
    }
}

#[test]
fn broca_samples_concurrency_pause_and_fifteen_minute_reprobe() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("broca-concurrency-reprobe");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let (id, session, key) = ("bg_broca_concurrency", "ses_broca_concurrency", "broca-concurrency-send");
        connect_refusal_daemon(&rt, &daemon).await;
        seed_running_broca_task(&rt, id, session);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE manager_task SET agent='mason' WHERE background_task_id=?1", [id]).unwrap();
        let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
        state.plan = Some(crate::fetch_plan::admission::PlanRecord { identity:"loaded".into(), composition_digest:"loaded".into(), send_id:"first-send".into(), baseline:Some(json!({})), granted_capabilities:vec![] });
        rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();
        daemon.set_prompt_status(json!({"state":"error"}), json!({"state":"error"}));
        let body = crate::broca_refusal_samples::CONCURRENCY.body();
        daemon.set_send_error(Some(body.clone()));
        assert_eq!(send_refusal_prompt(&rt, id, key, false).await, DispatchOutcome::OutcomeUnknown);
        let start = 1_794_700_030_000 - 3 * 24 * 60 * 60_000;
        let consumer = rt.work.llm_runner_consumer_for_substrate(worker_substrate(&rt.store.get_task(id).unwrap().unwrap()).unwrap()).await.unwrap();
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(start));
        let sender = rt.work.llm_runner_effect_executor(consumer).with_account_retry_clock_for_test(clock.clone());
        make_refused_send_due(&rt, id);
        edit_refused_queue(&rt, id, |queue| {
            for send in &mut queue.refused_sends { send.retry_at = start - 1; }
        });
        conn.execute("UPDATE effect_intent SET hold_recheck_at=?2,next_reconcile_at=?2,error_json=json_set(error_json,'$.routingWait.retry_at',?2) WHERE effect_id=?1", rusqlite::params![key, start - 1]).unwrap();
        let intent = rt.store.get_intent(key).unwrap().unwrap();
        let mut payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
        payload["refused_send_retry"] = json!(true);
        sender.execute_effect(key, &intent.effect_type, payload, intent.transport.as_deref()).await.unwrap();
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(slot_prompt(&task).unwrap().refused_sends[0].retry_at, 1_794_700_030_000);
        rt.work.reconcile_mason_account_pause(rt.work_context().ports, &task, start).await;
        assert!(rt.work.worker_is_paused(id));
        assert!(rt.store.get_task_pause(id).unwrap().unwrap().reason.contains("concurrency_full"));
        let task = rt.store.get_task(id).unwrap().unwrap();
        rt.work.reconcile_mason_account_pause(rt.work_context().ports, &task, start + 15 * 60_000 - 1).await;
        assert!(rt.work.worker_is_paused(id));
        rt.work.reconcile_mason_account_pause(rt.work_context().ports, &task, start + 15 * 60_000).await;
        assert!(!rt.work.worker_is_paused(id));
        let task = rt.store.get_task(id).unwrap().unwrap();
        let send = slot_prompt(&task).unwrap().refused_sends.remove(0);
        assert_eq!(send.retry_at, start + 15 * 60_000);
        assert_eq!(send.refusal, body);
        assert!(rt.work.run_gate_eval(rt.work_context().ports, session, BROCA_SUBSTRATE_OWNER, CandidateReason::Idle).await.unwrap().is_none());
        assert_eq!(conn.query_row("SELECT count(*) FROM inbox_item", [], |r| r.get::<_, i64>(0)).unwrap(), 0, "no stall or turn-failure notice");
    });
}

/// One resolution refusal on a mason's launch send, with its `detail.class` as sent,
/// absent, flipped and unknown: every variant gets the same outcome.
fn assert_mason_launch_refusal_sample(name: &str, retryable: bool) {
    use crate::broca_refusal_class_samples::{class_variants, sample};
    for (index, body) in class_variants(&sample(name)).into_iter().enumerate() {
        assert_mason_send_refusal(&format!("{name}#{index}"), &body, retryable, true);
    }
}

#[test]
fn mason_launch_refused_open_failed_classed_permanent_ends_by_code_alone() {
    assert_mason_launch_refusal_sample("core-plan-send/model_no_catalog_row.after.json", false);
}

#[test]
fn mason_launch_refused_bare_open_failed_ends_by_code_alone() {
    assert_mason_launch_refusal_sample("core-plan-send/model_no_catalog_row.before.json", false);
}

#[test]
fn mason_launch_refused_variant_without_route_tier_ends_by_code_alone() {
    assert_mason_launch_refusal_sample("core-plan-send/variant_no_route_tier.after.json", false);
}

#[test]
fn mason_launch_refused_undefined_variant_ends_by_code_alone() {
    assert_mason_launch_refusal_sample("core-plan-send/variant_not_defined.after.json", false);
}

#[test]
fn mason_launch_refused_transient_resends_the_same_bytes() {
    assert_mason_launch_refusal_sample("core-plan-send/catalog_not_loaded.after.json", true);
}

/// The vault credential listing not loaded yet is an ordinary `transient`: the send is
/// kept and resent, and it saves no launch failure; its cause is only description.
#[test]
fn mason_launch_refused_credentials_not_loaded_resends_the_same_bytes() {
    assert_mason_launch_refusal_sample("core-plan-send/credentials_unavailable.after.json", true);
}

/// Broca refusing a launch send because it is stopping for a restart is an ordinary
/// `transient`: the send is kept and resent once due.
#[test]
fn mason_launch_refused_while_broca_stops_resends_the_same_bytes() {
    assert_mason_launch_refusal_sample("core-plan-send/module_stopping.after.json", true);
}

/// Broca's final account refusal (`account_selection_final`) ends the launch at once,
/// even when classed transient. `detail.routing_code` preserves the routing refusal
/// code, but the launch neither retries nor waits for an account.
#[test]
fn mason_launch_refused_account_selection_final_ends_at_once() {
    let body = json!({"code":"account_selection_final",
        "message":"the routing module refused to choose a provider account for this send (account_not_authorized)",
        "detail":{"routing_code":"account_not_authorized","class":"transient","decision_id":"acd-final"}});
    assert_mason_send_refusal("account_selection_final", &body, false, true);
}

/// A keyed resend of a send Broca already admitted, refused while Broca stops, is kept
/// and resent with the same bytes; after the restart Broca answers it from its record
/// with the original run, and core takes that answer as the original run.
#[test]
fn mason_keyed_resend_refused_while_broca_stops_is_accepted_with_its_original_run() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("mason-stop-resend");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        *rt.work.dispatch_outcome_override.lock().unwrap() = None;
        let id = "bg_stop_resend";
        seed_running_broca_task(&rt, id, "ses_stop_resend");
        set_latest_run(&rt, id, "run-original");
        daemon.set_send_error(Some(crate::broca_refusal_class_samples::sample(
            "core-plan-send/module_stopping_resend.after.json",
        )));
        let key = "follow-up-stop-resend";
        assert_eq!(
            send_refusal_prompt(&rt, id, key, false).await,
            DispatchOutcome::OutcomeUnknown
        );
        assert_eq!(
            slot_prompt(&rt.store.get_task(id).unwrap().unwrap())
                .unwrap()
                .refused_sends
                .len(),
            1
        );
        daemon.set_send_error(None);
        daemon.set_send_reply(
            json!({"state":"finished","run_id":"run-original","reason":"completed",
            "delivered":{"as":"turn","ref":"run-original"}}),
        );
        make_refused_send_due(&rt, id);
        let intent = rt.store.get_intent(key).unwrap().unwrap();
        rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
            .await;
        let sends = daemon.sends();
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0], sends[1], "the resend keeps its send id and bytes");
        assert!(matches!(
            rt.store.get_intent(key).unwrap().unwrap().status,
            EffectStatus::Completed | EffectStatus::WaitingOnRun
        ));
        let state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
        assert_eq!(state.latest_run_id.as_deref(), Some("run-original"));
        assert!(slot_prompt(&rt.store.get_task(id).unwrap().unwrap()).is_none());
    });
}

/// A code this build does not know is final even when classed transient, and the
/// contract's `session_released` may be sent again even when classed permanent.
#[test]
fn mason_launch_refusal_codes_outside_the_samples_follow_the_contract_list() {
    let unknown = json!({"code":"future_refusal","message":"later","detail":{"class":"transient"}});
    assert_mason_send_refusal("unknown code", &unknown, false, true);
    let released =
        json!({"code":"session_released","message":"released","detail":{"class":"permanent"}});
    assert_mason_send_refusal("session_released", &released, true, true);
}

#[test]
fn thalamus_session_retention_worker_retries_once_at_deletion() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("worker-session-release-deadline");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        *rt.work.dispatch_outcome_override.lock().unwrap() = None;
        let (id, session, key) = ("bg_released", "ses_released", "released-follow-up");
        seed_running_broca_task(&rt, id, session);
        set_latest_run(&rt, id, "previous-run");
        let start = now_ms();
        let delete_after = start + 60_000;
        let mut body: Value = serde_json::from_slice(include_bytes!(
            "../../../../../test-vectors/thalamus-session-retention-v1/session-released.json"
        )).unwrap();
        body["detail"]["delete_after_ms"] = json!(delete_after);
        daemon.set_send_error(Some(body));
        assert_eq!(send_refusal_prompt(&rt, id, key, false).await, DispatchOutcome::OutcomeUnknown);
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(slot_prompt(&task).unwrap().refused_sends[0].retry_at, delete_after);
        let intent = rt.store.get_intent(key).unwrap().unwrap();
        rt.reconcile_substrate_intent(&intent, delete_after - 1, &ReconcileBackoff::default()).await;
        assert_eq!(daemon.sends().len(), 1);

        let consumer = rt.work.llm_runner_consumer_for_substrate(worker_substrate(&task).unwrap()).await.unwrap();
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(delete_after));
        let sender = rt.work.llm_runner_effect_executor(consumer).with_account_retry_clock_for_test(clock);
        let mut payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
        payload["refused_send_retry"] = json!(true);
        let (outcome, _) = sender.execute_effect(key, &intent.effect_type, payload, intent.transport.as_deref()).await.unwrap();
        assert!(matches!(outcome, DispatchOutcome::Terminal { error_code: Some(code), .. } if code == "session_released"));
        let sends = daemon.sends();
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0], sends[1]);
        assert!(slot_prompt(&rt.store.get_task(id).unwrap().unwrap()).is_none());
    });
}

#[test]
fn session_retention_worker_send_refusals_follow_the_contract_list() {
    for (bytes, code, retryable) in [
        (
            include_bytes!("../../../../../test-vectors/broca-session-retention-1123/retention.conflict.send.json").as_slice(),
            "retention_conflict",
            false,
        ),
        (
            include_bytes!("../../../../../test-vectors/broca-session-retention-1123/retention.released.send.json").as_slice(),
            "session_released",
            true,
        ),
    ] {
        let body: Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(body["code"], code);
        assert_mason_send_refusal(code, &body, retryable, false);
    }
}

/// Each resolution refusal on a mason's later send, after a run started: the same
/// decision, and no launch failure for a route that already ran.
#[test]
fn mason_resend_refusal_samples_decide_by_code_alone() {
    use crate::broca_refusal_class_samples::{sample, FINAL, RETRYABLE};
    for name in FINAL {
        assert_mason_send_refusal(name, &sample(name), false, false);
    }
    for name in RETRYABLE {
        assert_mason_send_refusal(name, &sample(name), true, false);
    }
}

fn edit_refused_queue(rt: &ManagerRuntime, id: &str, edit: impl FnOnce(&mut SlotPrompt)) {
    let task = rt.store.get_task(id).unwrap().unwrap();
    let mut queue = slot_prompt(&task).expect("refused send must be durable in slot_prompt");
    edit(&mut queue);
    assert!(matches!(
        rt.store
            .update_slot_prompt(
                id,
                Some(&serde_json::to_string(&queue).unwrap()),
                task.row_version,
                now_ms()
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
}

fn make_refused_send_due(rt: &ManagerRuntime, id: &str) {
    edit_refused_queue(rt, id, |queue| {
        for send in &mut queue.refused_sends {
            send.retry_at = now_ms() - 1;
        }
    });
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
        "UPDATE effect_intent SET hold_recheck_at=?2,next_reconcile_at=?2,error_json=json_set(error_json,'$.routingWait.retry_at',?2) WHERE task_id=?1 AND hold_reason='account_wait' AND status IN ('sent_pending','outcome_unknown')",
        rusqlite::params![id, now_ms() - 1],
    ).unwrap();
}

async fn wait_for_refused_send_admission(rt: &ManagerRuntime, key: &str) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if rt.store.get_intent(key).unwrap().is_some_and(|intent| {
                matches!(
                    intent.status,
                    EffectStatus::Completed | EffectStatus::WaitingOnRun
                )
            }) && rt.work.prompts_in_flight.lock().unwrap().is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("a due refused send must be resent and admitted");
}

#[test]
fn mason_account_outage_parks_then_resumes_same_session_once() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("mason-account-outage");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
    daemon.set_prompt_status(json!({"state":"error","run_id":"run-before-outage"}), json!({"state":"error","run_id":"run-before-outage"}));
    connect_refusal_daemon(&rt, &daemon).await;
    *rt.work.dispatch_outcome_override.lock().unwrap() = None;
    let (id, session) = ("bg_account_outage", "ses_account_outage");
    seed_running_broca_task(&rt, id, session);
    set_latest_run(&rt, id, "run-before-outage");
    let worktree = json!({"path":rt.core_ctx.project_root,"branch":"retained-branch","baseSha":"abc","repoRoot":rt.core_ctx.project_root});
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
        "UPDATE manager_task SET agent='mason',worktree_json=?2 WHERE background_task_id=?1", rusqlite::params![id,worktree.to_string()]).unwrap();
    let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
    state.plan = Some(crate::fetch_plan::admission::PlanRecord { identity:"loaded".into(),composition_digest:"loaded".into(),send_id:"first-send".into(),baseline:Some(json!({})),granted_capabilities:vec![] });
    rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();
    let before = rt.store.get_task(id).unwrap().unwrap();
    let now = now_ms();
    // A provider failure naming an exhausted account first tries a sibling account. That resume send
    // reaches real Broca admission and is refused by the fake routing reply.
    // Broca returns `account_selection_refused` and carries the original pool
    // refusal code only in `detail.routing_code`.
    daemon.set_send_error(Some(json!({"code":"account_selection_refused","message":"pool unavailable",
        "detail":{"routing_code":"account_pool_reserve_limited","class":"transient",
            "retry_after_s":7200,"retry_after_secs":7200.0}})));
    let status = named_account_wall_status("weekly-account", now + 7 * 24 * 60 * 60_000);
    assert!(rt.work.handle_broca_terminal_status(rt.work_context().ports, &before, session, BROCA_SUBSTRATE_OWNER, &status, now).await);
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(task.task_state.as_deref(), Some("running"));
    assert!(task.terminal_reason.is_none());
    let queue = slot_prompt(&task).expect("admission refusal parks the continuation");
    let send = &queue.refused_sends[0];
    assert!(send.retry_at >= now + 7200_000, "honor routing's full horizon, not a wait cap");
    let intent = rt.store.get_intent(&send.effect_id).unwrap().unwrap();
    let hold: (String, i64) = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().query_row(
        "SELECT hold_reason,hold_recheck_at FROM effect_intent WHERE effect_id=?1",
        [&send.effect_id], |r| Ok((r.get(0)?,r.get(1)?)),
    ).unwrap();
    assert_eq!(hold.0, "account_wait");
    assert_eq!(Some(hold.1), intent.next_reconcile_at);
    assert!(hold.1 >= now + 900_000 && hold.1 <= now_ms() + 900_000);
    assert!(hold.1 < send.retry_at, "re-check admission before the real horizon");
    rt.refresh_health_store_snapshot(now + 121_000);
    assert_eq!(rt.domain_health_at(now + 121_000).status, subc_client_rs::HealthStatus::Ok);
    assert_eq!(daemon.sends().len(), 1);
    rt.reconcile_substrate_intent(&intent, now + 1, &ReconcileBackoff::default()).await;
    assert_eq!(daemon.sends().len(), 1, "no admission before routing's retry time");
    assert!(rt.work.worker_is_paused(id), "a long account wait uses paused-work reminders");
    assert!(rt.store.get_task_pause(id).unwrap().unwrap().reason.contains("account_pool_reserve_limited"));
    let (state, _) = crate::work_run_state::for_task(&rt.store, &task, None, now).unwrap();
    assert_eq!(state.unwrap().waiting_on.as_deref(), Some("account_pool_reserve_limited"));
    assert!(rt.work.run_gate_eval(rt.work_context().ports, session, BROCA_SUBSTRATE_OWNER, CandidateReason::Idle).await.unwrap().is_none());
    daemon.set_send_error(None);
    daemon.set_send_reply(json!({"state":"active","run_id":"run-after-outage","delivered":{"as":"turn","ref":"run-after-outage"}}));
    make_refused_send_due(&rt, id);
    rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default()).await;
    assert!(!rt.work.worker_is_paused(id), "due account retry must reacquire its model slot and leave the pause: {:?}", rt.store.get_task(id).unwrap());
    assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 0, "the admitted continuation leaves no retry to promote");
    assert_eq!(daemon.sends().len(), 2, "one refused send and one admitted continuation; task={:?}; intent={:?}", rt.store.get_task(id).unwrap(), rt.store.get_intent(&send.effect_id).unwrap());
    assert_eq!(daemon.sends()[0], daemon.sends()[1], "a refusal retries exactly the retained send");
    let after = rt.store.get_task(id).unwrap().unwrap();
    assert_eq!(after.session_id, before.session_id);
    assert_eq!(after.worktree_json, before.worktree_json);
    let resume = broca_interrupt_resume_state(after.progress_json.as_deref());
    assert_eq!(resume.count, 0);
    assert!(resume.outage_resume_at.is_empty(), "account waits consume neither resume allowance");
    assert!(slot_prompt(&after).is_none());
    assert!(!rt.work.worker_is_paused(id), "the same-session admission automatically ends the account pause");
    });
}

#[test]
fn refused_send_due_account_recheck_refreshes_refusal_before_horizon() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("account-recheck-horizon");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        *rt.work.dispatch_outcome_override.lock().unwrap() = None;
        let (id, effect) = ("bg_recheck_horizon", "account-recheck-horizon");
        seed_running_broca_task(&rt, id, "ses_recheck_horizon");
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE manager_task SET agent='research' WHERE background_task_id=?1",
            [id],
        )
        .unwrap();
        daemon.set_send_error(Some(
            json!({"code":"account_selection_refused", "message":"first refusal",
            "detail":{"routing_code":"account_pool_reserve_limited","retry_after_secs":236099}}),
        ));
        assert!(matches!(
            send_refusal_prompt(&rt, id, effect, false).await,
            DispatchOutcome::OutcomeUnknown
        ));
        let first = rt.store.get_intent(effect).unwrap().unwrap();
        let first_wait =
            crate::routing_wait::RoutingWait::from_error_json(first.error_json.as_deref()).unwrap();
        assert!(first_wait.retry_at > first.next_reconcile_at.unwrap() + 86_400_000);
        assert_eq!(daemon.sends().len(), 1);

        conn.execute(
            "UPDATE effect_intent SET next_reconcile_at=?2,hold_recheck_at=?2 WHERE effect_id=?1",
            rusqlite::params![effect, now_ms() - 1],
        )
        .unwrap();
        daemon.set_send_error(Some(
            json!({"code":"account_selection_refused", "message":"fresh refusal",
            "detail":{"routing_code":"account_pool_exhausted","retry_after_secs":236100}}),
        ));
        let due = rt.store.get_intent(effect).unwrap().unwrap();
        let before = now_ms();
        rt.reconcile_substrate_intent(&due, before, &ReconcileBackoff::default())
            .await;
        let next = rt.store.get_intent(effect).unwrap().unwrap();
        let next_wait =
            crate::routing_wait::RoutingWait::from_error_json(next.error_json.as_deref()).unwrap();
        assert_eq!(
            daemon.sends().len(),
            2,
            "the stored re-check, not the horizon, authorizes admission"
        );
        assert_eq!(daemon.sends()[0], daemon.sends()[1]);
        assert_eq!(next_wait.reason, "account_pool_exhausted");
        assert!(next_wait.retry_at >= before + 236_100_000);
        assert!(next.next_reconcile_at.unwrap() >= before + 900_000);
        assert!(next.next_reconcile_at.unwrap() <= now_ms() + 900_000);
    });
}

#[test]
fn obsolete_account_continuation_cannot_reopen_a_completed_mason_submission() {
    obsolete_account_continuation_after_newer_run(true);
}

#[test]
fn obsolete_account_continuation_cannot_join_a_newer_running_mason() {
    obsolete_account_continuation_after_newer_run(false);
}

fn obsolete_account_continuation_after_newer_run(completed: bool) {
    for retained_refusal in [true, false] {
        let rt = runtime();
        let daemon = FakeSubcDaemon::for_refused_send_tests("obsolete-account-continuation");
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        executor.block_on(async {
            let (id, session, old_run, new_run) = ("bg_old_account_continuation", "ses_old_account_continuation", "run-account-a", "run-mason");
            seed_running_broca_task(&rt, id, session);
            let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
            conn.execute("UPDATE manager_task SET agent='mason',started_at=1000 WHERE background_task_id=?1", [id]).unwrap();
            let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
            state.latest_run_id = Some(old_run.into());
            state.plan = Some(crate::fetch_plan::admission::PlanRecord {
                identity:"loaded".into(), composition_digest:"loaded".into(), send_id:"first-send".into(),
                baseline:Some(json!({})), granted_capabilities:vec![],
            });
            rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();
            daemon.set_prompt_status(json!({"state":"error","run_id":old_run}), json!({"state":"error","run_id":old_run}));
            daemon.set_send_error(Some(json!({"code":"account_selection_refused","message":"routing refused every account for this model",
                "detail":{"routing_code":"account_pool_reserve_limited","class":"transient","retry_after_secs":7200.0}})));
            connect_refusal_daemon(&rt, &daemon).await;
            *rt.work.dispatch_outcome_override.lock().unwrap() = None;
            let now = now_ms();
            let before = rt.store.get_task(id).unwrap().unwrap();
            assert!(rt.work.handle_broca_terminal_status(rt.work_context().ports, &before, session, BROCA_SUBSTRATE_OWNER,
                &named_account_wall_status("account-a", now + 7 * 24 * 60 * 60_000), now).await);
            let waiting = rt.store.get_task(id).unwrap().unwrap();
            assert_eq!(broca_quota_record(&waiting).unwrap()["run"], old_run);
            let effect_id = format!("account-reprobe-{id}-{old_run}");
            assert_eq!(slot_prompt(&waiting).unwrap().refused_sends[0].effect_id, effect_id);
            rt.work.reconcile_mason_account_pause(rt.work_context().ports, &waiting, now).await;
            assert!(rt.work.worker_is_paused(id));
            assert_eq!(daemon.sends().len(), 1, "only the original refused continuation was attempted");
            make_refused_send_due(&rt, id);
            if !retained_refusal {
                rt.store.clear_slot_prompt(id, None, now).unwrap();
            } else {
                // Existing continuations predate the explicit failed-run field.
                conn.execute("UPDATE effect_intent SET payload_json=json_remove(payload_json,'$.broca_account_retry_run') WHERE effect_id=?1", [&effect_id]).unwrap();
            }
            let stale_intent = rt.store.get_intent(&effect_id).unwrap().unwrap();

            let task = rt.store.get_task(id).unwrap().unwrap();
            let mut state = parse_llm_runner_run_state(&task);
            state.record_active_reply("owner-resume", crate::llm_runner_consumer::SendDelivery::Queue, new_run.into());
            state.last_account_admission_at = Some(now_ms() + 1);
            if completed {
                let submitted = crate::finalization_contract::submitted_mason_task("passed", json!({
                    "status":"completed", "changed_files":[], "notes":["finished newer run"],
                }));
                let submission_state = parse_llm_runner_run_state(&submitted);
                state.mason_submissions = submission_state.mason_submissions;
                state.mason_run_anchors = submission_state.mason_run_anchors;
                state.mason_submit_tool = Some(true);
                state.observe_run(new_run, Some(HarnessRunObservation::Completed));
            }
            rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();
            let status = json!({"state":if completed { "completed" } else { "active" },"run_id":new_run});
            daemon.set_prompt_status(status.clone(), status.clone());
            daemon.set_send_error(None);
            script_broca_status(&rt, status);
            let task = rt.store.get_task(id).unwrap().unwrap();
            assert!(broca_quota_record(&task).is_none(), "run A's quota cannot drive run B's recovery");

            // A failed effect retirement must roll back both progress cleanup
            // and hold release; otherwise the next pass can admit the old send.
            conn.execute_batch("CREATE TRIGGER fail_account_retirement BEFORE UPDATE OF status ON effect_intent
                WHEN NEW.status='superseded' BEGIN SELECT RAISE(ABORT,'test retirement failure'); END;").unwrap();
            rt.work.reconcile_mason_account_pause(rt.work_context().ports, &task, now_ms()).await;
            assert!(rt.work.worker_is_paused(id));
            assert_eq!(rt.store.get_task(id).unwrap().unwrap().progress_json, task.progress_json);
            assert_eq!(rt.store.get_intent(&effect_id).unwrap().unwrap().status, stale_intent.status);
            conn.execute_batch("DROP TRIGGER fail_account_retirement").unwrap();

            rt.reconcile_substrate_intent(&stale_intent, now_ms(), &ReconcileBackoff::default()).await;
            let retired = rt.store.get_task(id).unwrap().unwrap();
            assert!(!rt.work.worker_is_paused(id), "later-run proof releases the automatic hold");
            assert!(crate::routing_wait::mason_task_wait(&rt.store, &retired).is_none());
            assert!(rt.store.routing_wait_for_task(id).unwrap().is_none());
            assert!(slot_prompt(&retired).is_none(), "no refused quota send survives retirement");
            let progress: Value = serde_json::from_str(retired.progress_json.as_deref().unwrap()).unwrap();
            assert!(progress.get("brocaQuotaExhausted").is_none());
            assert!(progress.get("masonAccountPauseAt").is_none());
            assert!(progress.get("masonAccountPauseCause").is_none());
            let intent = rt.store.get_intent(&effect_id).unwrap().unwrap();
            assert_eq!(intent.status, EffectStatus::Superseded);
            assert!(intent.next_reconcile_at.is_none());
            let hold: (Option<String>, Option<i64>) = conn.query_row(
                "SELECT hold_reason,hold_recheck_at FROM effect_intent WHERE effect_id=?1", [&effect_id],
                |row| Ok((row.get(0)?,row.get(1)?))).unwrap();
            assert_eq!(hold, (None, None));

            // Also exercise the last send boundary with an already captured
            // payload, independently of the retired due-intent guard.
            let consumer = rt.work.llm_runner_consumer_for_session(session).await.unwrap();
            rt.work.llm_runner_effect_executor(consumer).execute_effect(&effect_id, "prompt_session",
                serde_json::from_str(&stale_intent.payload_json).unwrap(), None).await.unwrap();
            assert_eq!(daemon.sends().len(), 1, "obsolete continuation must never start or join another turn");
            assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 0, "retired refused sends cannot return through the slot queue");
            if completed {
                rt.work.unconditional_completion_sweep_transcripts.lock().unwrap().insert(session.into(), vec![]);
                *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result { result_json:"{}".into() });
                let mut candidate = SessionCandidacy::new(1000, BROCA_SUBSTRATE_OWNER.into(), None);
                candidate.last_status = CanonicalStatus::Idle;
                rt.work.insert_candidacy(rt.work_context().ports, session.into(), candidate);
                rt.work.run_gate_eval(rt.work_context().ports, session, BROCA_SUBSTRATE_OWNER, CandidateReason::Idle).await.unwrap();
                let finished = rt.store.get_task(id).unwrap().unwrap();
                assert_eq!(finished.task_state.as_deref(), Some("completed"), "the newer recorded result completes normally: {finished:?}");
                let declarations = rt.store.list_task_result_declarations(id).unwrap();
                assert_eq!(declarations.len(), 1);
                assert_eq!(crate::delivery::work_surface_delivery_header(declarations[0].result_text.as_deref())["declarationSource"], "submit_tool");
            } else {
                assert_eq!(retired.task_state.as_deref(), Some("running"));
                assert_eq!(parse_llm_runner_run_state(&retired).active_run_id.as_deref(), Some(new_run));
            }
            assert_eq!(daemon.sends().len(), 1);
        });
    }
}

#[test]
fn mason_account_outage_reprobes_every_fifteen_minutes_without_replacing_the_send() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("mason-periodic-account-probe");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let (id, session, key) = ("bg_periodic_account_probe", "ses_periodic_account_probe", "periodic-account-send");
        daemon.set_prompt_status(json!({"state":"error"}), json!({"state":"error"}));
        connect_refusal_daemon(&rt, &daemon).await;
        seed_running_broca_task(&rt, id, session);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE manager_task SET agent='mason' WHERE background_task_id=?1", [id]).unwrap();
        let mut state = parse_llm_runner_run_state(&rt.store.get_task(id).unwrap().unwrap());
        state.plan = Some(crate::fetch_plan::admission::PlanRecord {
            identity:"loaded".into(), composition_digest:"loaded".into(), send_id:"first-send".into(),
            baseline:Some(json!({})), granted_capabilities:vec![],
        });
        rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();
        let start = now_ms();
        let reset = start + 3 * 24 * 60 * 60_000;
        let refusal = json!({"code":"account_limit_exhausted","message":"pool unavailable",
            "detail":{"class":"transient","reset_at_ms":reset}});
        daemon.set_send_error(Some(refusal.clone()));
        assert_eq!(send_refusal_prompt(&rt, id, key, false).await, DispatchOutcome::OutcomeUnknown);
        let before = rt.store.get_task(id).unwrap().unwrap();
        let original = slot_prompt(&before).unwrap().refused_sends[0].clone();
        rt.work.reconcile_mason_account_pause(rt.work_context().ports, &before, start).await;
        assert!(rt.work.worker_is_paused(id));
        let pause = rt.store.get_task_pause(id).unwrap().unwrap();
        let retry = prefrontal_core_store::local_time::local_time(reset, start);
        assert_eq!(pause.reason, format!("Paused automatically: no model account can take it (account_limit_exhausted). Prefrontal asks routing again every 15 minutes, and at {retry} at the latest, and resumes it in the same session as soon as an account is free."));
        let consumer = rt.work.llm_runner_consumer_for_substrate(worker_substrate(&before).unwrap()).await.unwrap();
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(start));
        let sender = rt.work.llm_runner_effect_executor(consumer).with_account_retry_clock_for_test(clock.clone());
        for attempt in 1..=2 {
            let due = start + attempt * 15 * 60_000;
            let task = rt.store.get_task(id).unwrap().unwrap();
            rt.work.reconcile_mason_account_pause(rt.work_context().ports, &task, due - 1).await;
            assert!(rt.work.worker_is_paused(id), "each pause lasts fifteen minutes");
            rt.work.reconcile_mason_account_pause(rt.work_context().ports, &task, due).await;
            assert!(!rt.work.worker_is_paused(id), "a provider reset days away must not prevent the fifteen-minute reprobe");
            let task = rt.store.get_task(id).unwrap().unwrap();
            let retained = slot_prompt(&task).unwrap().refused_sends.remove(0);
            assert_eq!(retained.retry_at, due);
            assert_eq!(retained.refusal, original.refusal, "provider evidence is unchanged");
            assert_eq!(retained.recorded.send_id, original.recorded.send_id);
            assert_eq!(retained.recorded.scope, original.recorded.scope);
            assert_eq!(crate::routing_wait::mason_task_wait(&rt.store, &task).unwrap().2, due);
            // A sweep between reopening and admission must not re-pause stale evidence.
            rt.work.reconcile_mason_account_pause(rt.work_context().ports, &task, due).await;
            assert!(!rt.work.worker_is_paused(id));
            let intent = rt.store.get_intent(key).unwrap().unwrap();
            assert_eq!(intent.next_reconcile_at, Some(due));
            let wait = crate::routing_wait::RoutingWait::from_error_json(intent.error_json.as_deref()).unwrap();
            assert_eq!(wait.retry_at, due);
            let mut payload: Value = serde_json::from_str(&intent.payload_json).unwrap();
            payload["refused_send_retry"] = json!(true);
            clock.store(due, std::sync::atomic::Ordering::Relaxed);
            sender.execute_effect(key, &intent.effect_type, payload, intent.transport.as_deref()).await.unwrap();
            assert_eq!(daemon.sends().len(), 1 + attempt as usize, "the retained send really retries admission");
            let task = rt.store.get_task(id).unwrap().unwrap();
            assert_eq!(slot_prompt(&task).unwrap().refused_sends[0].attempts, attempt as u32);
            rt.work.reconcile_mason_account_pause(rt.work_context().ports, &task, due).await;
            assert!(rt.work.worker_is_paused(id), "a fresh refusal starts the next pause");
            assert_eq!(rt.store.get_task_pause(id).unwrap().unwrap().paused_at, due);
            let (since, last_reminded): (i64, Option<i64>) = conn.query_row(
                "SELECT p.reminder_since,p.last_reminded_at
                 FROM manager_task t JOIN manager_task_pause p USING(background_task_id) WHERE background_task_id=?1",
                [id], |row| Ok((row.get(0)?,row.get(1)?))).unwrap();
            assert_eq!(since, start);
            assert_eq!(last_reminded, None);
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM inbox_item", [], |row| row.get::<_, i64>(0)).unwrap(), 0,
                "automatic pause, resume and same-cause re-pause send no head notice");
        }
        assert!(daemon.sends().iter().all(|send| *send == daemon.sends()[0]));
        let after = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(after.session_id, before.session_id);
        assert_eq!(after.worktree_json, before.worktree_json);
    });
}

#[test]
fn mason_account_evidence_ends_when_a_later_run_starts_even_if_it_is_interrupted() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("mason-obsolete-account-wait");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let (id, session) = ("bg_obsolete_account_wait", "ses_obsolete_account_wait");
        seed_running_broca_task(&rt, id, session);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE manager_task SET agent='mason' WHERE background_task_id=?1", [id]).unwrap();
        let old = now_ms() - 60_000;
        let future = old + 3 * 24 * 60 * 60_000;
        let request = RecordIntentInput {
            effect_id:"old-account-wait".into(), task_id:Some(id.into()), effect_type:"prompt_session".into(),
            target_session:Some(session.into()), owner_provider:BROCA_SUBSTRATE_OWNER.into(), intent_epoch:0,
            transport:None, payload_json:json!({"target_session_id":session}).to_string(), reconcile_deadline:None,
        };
        let wait = crate::routing_wait::mason_account_wait("account_limit_exhausted",
            Some(&json!({"reset_at_ms":future})), old, 0).unwrap();
        rt.store.record_routing_retry_effect(&request, &wait.reason, &wait.error_json(), future, old).unwrap();
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert!(crate::routing_wait::mason_task_wait(&rt.store, &task).is_some());
        let mut state = parse_llm_runner_run_state(&task);
        state.record_active_reply("owner-resume", crate::llm_runner_consumer::SendDelivery::Queue, "run-after-account-wait".into());
        let interrupted = crate::llm_runner_consumer::decode_run_status_reply_for_test(
            json!({"state":"interrupted","run_id":"run-after-account-wait"}));
        state.observe_run("run-after-account-wait", Some(HarnessRunObservation::Interrupted));
        state.observe_ended_run(&interrupted, now_ms());
        rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();
        daemon.set_prompt_status(json!({"state":"interrupted","run_id":"run-after-account-wait"}),
            json!({"state":"interrupted","run_id":"run-after-account-wait"}));
        connect_refusal_daemon(&rt, &daemon).await;
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert!(crate::routing_wait::mason_task_wait(&rt.store, &task).is_none(), "an admitted later run disproves the old account wait even after interruption");
        // Legacy snapshots have the admitting send identity but no admission clock.
        state.last_account_admission_at = None;
        state.run_sends.insert("run-after-account-wait".into(), crate::llm_runner_consumer::RecordedSend {
            send_id:"owner-resume".into(), request:json!({}).into(), project_root:None, scope:None,
        });
        let mut admitting = request.clone();
        admitting.effect_id = "owner-resume".into();
        rt.store.record_intent(&admitting, old - 1).unwrap();
        conn.execute("UPDATE effect_intent SET status='completed',settled_at=?2 WHERE effect_id=?1",
            rusqlite::params!["owner-resume",now_ms()]).unwrap();
        rt.store.set_task_substrate_run_json(id, Some(&serde_json::to_string(&state).unwrap()), now_ms()).unwrap();
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert!(crate::routing_wait::mason_task_wait(&rt.store, &task).is_some(), "a late receipt settlement alone cannot prove the run started after the account evidence");
        conn.execute("UPDATE effect_intent SET created_at=?2 WHERE effect_id=?1", rusqlite::params!["owner-resume",old + 1]).unwrap();
        assert!(crate::routing_wait::mason_task_wait(&rt.store, &task).is_none(), "a known run's later-created admitting request proves admission followed the account evidence");
        rt.work.reconcile_mason_account_pause(rt.work_context().ports, &task, now_ms()).await;
        assert!(!rt.work.worker_is_paused(id), "a non-account interruption cannot revive obsolete quota evidence");
        assert!(rt.store.get_task_pause(id).unwrap().is_none());
        assert!(rt.store.routing_wait_for_task(id).unwrap().is_some(), "the old provider evidence is retained, not erased");
        let head = task.parent_session_id.as_deref().unwrap();
        assert!(rt.store.record_task_account_pause(id, head, "old automatic account hold", "account_limit_exhausted", now_ms()).unwrap());
        let task = rt.store.get_task(id).unwrap().unwrap();
        static DENIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        rt.store.deny_sql_table_read("effect_intent", &DENIED);
        rt.work.reconcile_mason_account_pause(rt.work_context().ports, &task, now_ms()).await;
        assert!(rt.work.worker_is_paused(id), "an unreadable wait ledger is not evidence that the account pause ended");
        assert!(DENIED.load(std::sync::atomic::Ordering::Relaxed) > 0);
        rt.store.clear_sql_fault();
        rt.work.reconcile_mason_account_pause(rt.work_context().ports, &task, now_ms()).await;
        assert!(!rt.work.worker_is_paused(id), "positive later-run proof also releases an already recorded automatic hold");
        assert_eq!(rt.store.get_intent("old-account-wait").unwrap().unwrap().next_reconcile_at, Some(future),
            "releasing an obsolete hold must not schedule its old send");
        rt.store.record_task_pause(id, head, "owner hold", None, now_ms()).unwrap();
        let owned = rt.store.get_task(id).unwrap().unwrap();
        rt.work.reconcile_mason_account_pause(rt.work_context().ports, &owned, now_ms()).await;
        assert!(rt.work.worker_is_paused(id), "even obsolete account evidence never releases an owner pause");
        rt.store.end_task_pause(id, "resumed", now_ms()).unwrap();
        let mut fresh = request;
        fresh.effect_id = "new-account-wait".into();
        rt.store.record_routing_retry_effect(&fresh, &wait.reason, &wait.error_json(), future, now_ms()).unwrap();
        assert!(crate::routing_wait::mason_task_wait(&rt.store, &task).is_some(), "old evidence must not shadow a fresh account refusal");
    });
}

#[test]
fn broca_retryable_refusal_resends_identical_send_exactly_once() {
    for (key, steer) in [
        ("initial-prompt-bg_refused_once", false),
        ("follow-up-refused-once", false),
        ("steer-refused-once", true),
        ("nudge-refused-once", false),
    ] {
        let rt = runtime();
        let daemon = FakeSubcDaemon::for_refused_send_tests(key);
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        executor.block_on(async {
            connect_refusal_daemon(&rt, &daemon).await;
            seed_running_broca_task(&rt, "bg_refused_once", "ses_refused_once");
            if key.starts_with("initial-prompt-") {
                let task = rt.store.get_task("bg_refused_once").unwrap().unwrap();
                rt.store
                    .update_task_state(
                        "bg_refused_once",
                        &TaskStateUpdate {
                            task_state: Some("starting".into()),
                            ..Default::default()
                        },
                        task.row_version,
                        now_ms(),
                    )
                    .unwrap();
            }
            daemon.set_send_error(Some(routing_refusal_golden(false)));
            let before = now_ms();
            assert_eq!(
                send_refusal_prompt(&rt, "bg_refused_once", key, steer).await,
                DispatchOutcome::OutcomeUnknown
            );
            let task = rt.store.get_task("bg_refused_once").unwrap().unwrap();
            let queue = slot_prompt(&task).unwrap();
            assert_eq!(queue.refused_sends.len(), 1);
            assert!(
                queue.refused_sends[0].retry_at >= before + 1260_000,
                "account availability honors routing's full retry hint"
            );
            assert!(queue.refused_sends[0].retry_at <= now_ms() + 1260_000);
            assert_eq!(
                queue.refused_sends[0].refusal["detail"]["decision_id"],
                "acd-0123"
            );
            if key.starts_with("initial-prompt-") {
                assert!(matches!(
                    rt.work
                        .transition_task(
                            rt.work_context().ports,
                            "bg_refused_once",
                            TaskTransitionEvent::SessionCreatedAndPrompted,
                            |update| update.started_at = Some(now_ms())
                        )
                        .await
                        .unwrap(),
                    TransitionResult::Applied
                ));
                assert!(
                    slot_prompt(&rt.store.get_task("bg_refused_once").unwrap().unwrap()).is_some(),
                    "the first-send queue must survive starting-to-running with a new run anchor"
                );
            }
            let intent = rt.store.get_intent(key).unwrap().unwrap();
            rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
                .await;
            assert_eq!(
                rt.work.promote_queued(rt.owned_work_ports()).await,
                0,
                "the model queue must honor the refusal hint"
            );
            assert_eq!(daemon.sends().len(), 1);
            assert!(
                rt.work
                    .run_gate_eval(
                        rt.work_context().ports,
                        "ses_refused_once",
                        BROCA_SUBSTRATE_OWNER,
                        CandidateReason::Idle
                    )
                    .await
                    .unwrap()
                    .is_none(),
                "a refused prompt cannot produce a completion or a stall nudge"
            );
            daemon.set_send_error(None);
            make_refused_send_due(&rt, "bg_refused_once");
            assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 1);
            wait_for_refused_send_admission(&rt, key).await;
            let sends = daemon.sends();
            assert_eq!(
                sends.len(),
                2,
                "one refused attempt and exactly one admitted resend"
            );
            assert_eq!(sends[0]["send_id"], key);
            assert_eq!(
                sends[0], sends[1],
                "the original model, prompt, delivery, and send_id must be replayed verbatim"
            );
            assert!(rt.store.list_slot_prompt_tasks().unwrap().is_empty());
            assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 0);
            assert!(matches!(
                send_refusal_prompt(&rt, "bg_refused_once", key, steer).await,
                DispatchOutcome::Result { .. } | DispatchOutcome::WaitingOnRun { .. }
            ));
            assert_eq!(daemon.sends().len(), 2);
        });
    }
}

#[test]
fn broca_first_send_transient_refusal_retry_records_plan_and_delivers_parent_answer() {
    use crate::fetch_plan::plan::{build_plan, PlanSpec};
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("planned-first-send-retry");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let id = "bg_planned_refusal";
        let session = "ses_planned_refusal";
        let key = format!("initial-prompt-{id}");
        let task = rt.store.record_task(&RecordTaskInput {
            background_task_id: id.into(), agent: Some("mason".into()),
            substrate: Some("broca".into()), task_state: Some("starting".into()),
            status_snapshot: "running".into(), owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
            model_json: Some(json!({"providerID":"openai","modelID":"gpt-5"}).to_string()),
            ..Default::default()
        }, now_ms()).unwrap();
        rt.store.set_task_session(id, session, task.row_version, now_ms()).unwrap();
        connect_refusal_daemon(&rt, &daemon).await;
        let plan = build_plan(&PlanSpec::default()).unwrap();
        let baseline = json!({"composition_digest":plan.composition_digest,"items":[],"tool_names":[]});
        let mut payload = json!({"target_session_id":session,"parts":[{"type":"text","text":"implement the brief"}]});
        payload[crate::llm_runner_consumer::SEND_PLAN_KEY] = json!({
            "plan":plan.value,"identity":plan.identity,"composition_digest":plan.composition_digest,
        });
        daemon.set_send_error(Some(routing_refusal_golden(false)));
        let outcome = rt.dispatch_effect(BROCA_SUBSTRATE_OWNER, EffectDispatchInput {
            effect_id:key.clone(), task_id:Some(id.into()), effect_type:"prompt_session".into(),
            target_session:Some(session.into()), owner_provider:BROCA_SUBSTRATE_OWNER.into(),
            transport:None, payload, reconcile_deadline:Some(now_ms()+1_000),
        }).await.unwrap();
        assert_eq!(outcome, DispatchOutcome::OutcomeUnknown);
        assert!(rt.store.get_task(id).unwrap().unwrap().progress_json.unwrap().contains("account_selection_refused"));
        assert!(matches!(rt.work.transition_task(rt.work_context().ports, id, TaskTransitionEvent::SessionCreatedAndPrompted,
            |update| update.started_at=Some(now_ms())).await.unwrap(), TransitionResult::Applied));
        daemon.set_send_error(None);
        daemon.set_send_reply(json!({"state":"active","run_id":"run-planned","baseline":baseline,
            "delivered":{"as":"turn","ref":"run-planned"}}));
        make_refused_send_due(&rt, id);
        assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 1);
        wait_for_refused_send_admission(&rt, &key).await;
        let task = rt.store.get_task(id).unwrap().unwrap();
        let state: crate::llm_runner_consumer::LlmRunnerRunState =
            serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
        let record = state.plan.expect("a successful retry must retain its loaded plan");
        assert_eq!(record.identity, plan.identity);
        assert_eq!(record.composition_digest, plan.composition_digest);
        assert_eq!(record.send_id, key);
        assert_eq!(record.baseline, Some(baseline));
        assert_eq!(daemon.sends()[0], daemon.sends()[1], "the retry does not recompose the plan");
        let answer = send_refusal_prompt(&rt, id, "parent-answer-planned-refusal", false).await;
        assert!(matches!(answer, DispatchOutcome::Result { ref result_json }
            if serde_json::from_str::<Value>(result_json).unwrap()["answer_delivery"] == "delivered"), "{answer:?}");
        assert_eq!(daemon.sends().len(), 3, "the parent answer reaches Broca after confirmation");
    });
}

#[test]
fn broca_retryable_refusal_survives_core_restart() {
    let scratch = prefrontal_test_support::ScratchDir::new("refused-send-restart");
    let root = scratch.path().to_path_buf();
    let db = root.join("store.db");
    let desc = dev_descriptor("refused-send-restart", db.to_string_lossy().to_string());
    let daemon = FakeSubcDaemon::for_refused_send_tests("refused-restart");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let rt = Arc::new(ManagerRuntime::new_for_tests(
            Arc::new(prefrontal_core_store::open_migrated_for_tests(&desc).unwrap()),
            root.join("conn.json"),
            db.clone(),
            root.clone(),
        ));
        seed_running_broca_task(&rt, "bg_refused_restart", "ses_refused_restart");
        connect_refusal_daemon(&rt, &daemon).await;
        daemon.set_send_error(Some(routing_refusal_golden(false)));
        send_refusal_prompt(
            &rt,
            "bg_refused_restart",
            "initial-prompt-bg_refused_restart",
            false,
        )
        .await;
        let queued_at = slot_prompt(&rt.store.get_task("bg_refused_restart").unwrap().unwrap())
            .unwrap()
            .queued_at;
        drop(rt);
        let rt = Arc::new(ManagerRuntime::new_for_tests(
            Arc::new(prefrontal_core_store::open_migrated_for_tests(&desc).unwrap()),
            root.join("conn.json"),
            db,
            root,
        ));
        connect_refusal_daemon(&rt, &daemon).await;
        rt.task_lifecycle_rehydrate_on_boot().unwrap();
        assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 0);
        assert_eq!(
            daemon.sends().len(),
            1,
            "restart must retain the absolute retry time"
        );
        assert_eq!(
            slot_prompt(&rt.store.get_task("bg_refused_restart").unwrap().unwrap())
                .unwrap()
                .queued_at,
            queued_at
        );
        daemon.set_send_error(None);
        make_refused_send_due(&rt, "bg_refused_restart");
        assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 1);
        wait_for_slot_prompt_dispatch(&rt, "initial-prompt-bg_refused_restart").await;
        assert_eq!(daemon.sends().len(), 2);
        assert_eq!(daemon.sends()[0], daemon.sends()[1]);
    });
}

#[test]
fn broca_retryable_refusal_cancel_stops_resends() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("refused-cancel");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        seed_running_broca_task(&rt, "bg_refused_cancel", "ses_refused_cancel");
        daemon.set_send_error(Some(routing_refusal_golden(false)));
        send_refusal_prompt(&rt, "bg_refused_cancel", "refused-cancel", false).await;
        make_refused_send_due(&rt, "bg_refused_cancel");
        assert_eq!(
            rt.work
                .task_lifecycle_cancel_op(
                    rt.owned_work_ports(),
                    json!({"backgroundTaskId":"bg_refused_cancel"})
                )
                .await
                .unwrap()["ok"],
            true
        );
        daemon.set_send_error(None);
        assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 0);
        rt.run_reconcile_tick().await;
        assert_eq!(
            daemon.sends().len(),
            1,
            "cancelled tasks must never receive the refused instruction"
        );
        assert!(rt.store.list_slot_prompt_tasks().unwrap().is_empty());
    });
}

#[test]
fn broca_nonretryable_refusal_never_enters_send_queue() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("refused-permanent");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        seed_running_broca_task(&rt, "bg_refused_permanent", "ses_refused_permanent");
        daemon.set_send_error(Some(crate::broca_refusal_class_samples::sample(
            "core-plan-send/model_no_catalog_row.after.json",
        )));
        send_refusal_prompt(&rt, "bg_refused_permanent", "refused-permanent", false).await;
        assert!(rt.store.list_slot_prompt_tasks().unwrap().is_empty());
        assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 0);
        assert!(matches!(
            send_refusal_prompt(&rt, "bg_refused_permanent", "refused-permanent", false).await,
            DispatchOutcome::Terminal { .. }
        ));
        let intent = rt.store.get_intent("refused-permanent").unwrap().unwrap();
        assert_eq!(intent.status, EffectStatus::Terminal);
        rt.run_reconcile_tick().await;
        assert_eq!(daemon.sends().len(), 1);
        let task = rt.store.get_task("bg_refused_permanent").unwrap().unwrap();
        assert!(parse_llm_runner_run_state(&task)
            .last_send_refusal
            .unwrap()
            .reason
            .contains("open_failed: open failed: run resolution failed"));
    });
}

/// Broca's account-selection refusal waits whatever its class says: the outer code is one
/// of core's account-wait codes, and `detail.class: permanent` cannot end the send.
#[test]
fn broca_account_selection_refusal_classed_permanent_is_kept() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("refused-admission-conflict");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        seed_running_broca_task(&rt, "bg_refused_conflict", "ses_refused_conflict");
        daemon.set_send_error(Some(routing_refusal_golden(true)));
        assert_eq!(
            send_refusal_prompt(&rt, "bg_refused_conflict", "refused-conflict", false).await,
            DispatchOutcome::OutcomeUnknown
        );
        let queue = slot_prompt(&rt.store.get_task("bg_refused_conflict").unwrap().unwrap())
            .expect("the refused send is kept");
        assert_eq!(queue.refused_sends.len(), 1);
        assert_eq!(
            queue.refused_sends[0].refusal["code"],
            "account_selection_refused"
        );
    });
}

#[test]
fn broca_delivery_unsupported_terminalizes_only_that_send_without_retry() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("delivery-unsupported");
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            connect_refusal_daemon(&rt, &daemon).await;
            seed_running_broca_task(&rt, "bg_delivery_unsupported", "ses_delivery_unsupported");
            daemon.set_send_error(Some(json!({"code":"delivery_unsupported",
            "message":"no declared delivery mode", "detail":{"delivery":["steer","idle_start"]}})));
            send_refusal_prompt(&rt, "bg_delivery_unsupported", "unsupported-send", true).await;
            assert_eq!(
                rt.store
                    .get_intent("unsupported-send")
                    .unwrap()
                    .unwrap()
                    .status,
                EffectStatus::Terminal
            );
            assert!(rt.store.list_slot_prompt_tasks().unwrap().is_empty());
            rt.run_reconcile_tick().await;
            assert_eq!(daemon.sends().len(), 1);
            let task = rt
                .store
                .get_task("bg_delivery_unsupported")
                .unwrap()
                .unwrap();
            assert!(parse_llm_runner_run_state(&task)
                .last_send_refusal
                .unwrap()
                .reason
                .contains("delivery_unsupported"));
            daemon.set_send_error(None);
            send_refusal_prompt(&rt, "bg_delivery_unsupported", "supported-send", false).await;
            assert_ne!(
                rt.store
                    .get_intent("supported-send")
                    .unwrap()
                    .unwrap()
                    .status,
                EffectStatus::Terminal
            );
        });
}

#[test]
fn broca_retryable_refusal_notifies_owner_once_after_bound_and_keeps_retrying() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("refused-notice");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        seed_running_broca_task(&rt, "bg_refused_notice", "ses_refused_notice");
        daemon.set_send_error(Some(routing_refusal_golden(false)));
        send_refusal_prompt(&rt, "bg_refused_notice", "refused-notice", false).await;
        let notice_id = "slot-prompt-retrying-refused-notice";
        let intent = rt.store.get_intent("refused-notice").unwrap().unwrap();
        rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
            .await;
        assert!(operational_notice(&rt, notice_id).unwrap().is_none());
        edit_refused_queue(&rt, "bg_refused_notice", |queue| {
            queue.refused_sends[0].first_refused_at =
                now_ms() - crate::routing_wait::MAX_ROUTING_WAIT_MS;
            queue.refused_sends[0].retry_at = now_ms() - 1;
        });
        // The refusal also held the delivery intent until the same retry time
        // (an account wait); move that clock with the queue's, as a real wait would.
        make_refused_send_due(&rt, "bg_refused_notice");
        let intent = rt.store.get_intent("refused-notice").unwrap().unwrap();
        rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
            .await;
        assert_eq!(
            daemon.sends().len(),
            2,
            "another refusal remains a wait, not a terminal failure"
        );
        let notice = operational_notice(&rt, notice_id)
            .unwrap()
            .expect("one owner notice at the bound");
        // Broca's account-routing refusal names both its routing code and its decision.
        // The inbox renderer supplies the envelope; this golden pins the producer body.
        assert_eq!(
            notice_text(&serde_json::from_str(&notice.payload_json).unwrap()),
                "The runner has refused send refused-notice for worker bg_refused_notice for 30 minutes \
                 or more (account_selection_refused: the routing module refused to choose a \
                 provider account for this send (account_pool_exhausted); retry after 1260 s). \
                 Core keeps resending the same request with backoff, and the worker has not \
                 received it yet. Routing code: account_pool_exhausted. Routing decision: acd-0123."
        );
        let task = rt.store.get_task("bg_refused_notice").unwrap().unwrap();
        let queue = slot_prompt(&task).unwrap();
        assert!(queue.refusal_notified);
        assert_eq!(queue.refused_sends[0].attempts, 1);
        assert!(queue.refused_sends[0].retry_at > now_ms());
        // Legacy effect cleanup must not reopen an obligation already owned by
        // the inbox or turn the durable one-shot flag into a nudge loop.
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
            .unwrap()
            .execute("DELETE FROM effect_intent WHERE effect_id=?1", [notice_id])
            .unwrap();
        make_refused_send_due(&rt, "bg_refused_notice");
        rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
            .await;
        assert_eq!(
            operational_notice(&rt, notice_id)
                .unwrap()
                .unwrap()
                .item
                .item_id,
            notice.item.item_id
        );
        assert_eq!(
            daemon.sends().len(),
            3,
            "the notice bound must not cap admission retries"
        );
        daemon.set_send_error(None);
        make_refused_send_due(&rt, "bg_refused_notice");
        rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
            .await;
        assert_eq!(
            rt.store
                .get_intent("refused-notice")
                .unwrap()
                .unwrap()
                .status,
            EffectStatus::Completed
        );
    });
}

/// The runner can queue a refused send and then refuse its admission run. The queue then
/// drops the slot prompt and rebuilds it with `refusal_notified` false, and the retry
/// carries a new wire send id, so the notice text changes under the same key. The owner
/// was already told: the next pass must restore the flag and post nothing.
#[test]
fn broca_rebuilt_refused_send_queue_does_not_renotify_after_its_notice_landed() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("rebuilt-notice");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        let id = "bg_rebuilt_notice";
        seed_running_broca_task(&rt, id, "ses_rebuilt_notice");
        daemon.set_send_error(Some(routing_refusal_golden(false)));
        send_refusal_prompt(&rt, id, "rebuilt-notice", false).await;
        let notice_id = "slot-prompt-retrying-rebuilt-notice";
        edit_refused_queue(&rt, id, |queue| {
            queue.refused_sends[0].first_refused_at =
                now_ms() - crate::routing_wait::MAX_ROUTING_WAIT_MS;
        });
        make_refused_send_due(&rt, id);
        let intent = rt.store.get_intent("rebuilt-notice").unwrap().unwrap();
        rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
            .await;
        let notice = operational_notice(&rt, notice_id)
            .unwrap()
            .expect("one owner notice at the bound");
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute(
            "UPDATE inbox_item SET state='landed', landing_kind='body', terminal_at_ms=?2 WHERE item_id=?1",
            rusqlite::params![notice.item.item_id, now_ms()],
        )
        .unwrap();
        let notices = || -> i64 {
            conn.query_row(
                "SELECT COUNT(*) FROM inbox_item WHERE family='launch_refusal_notice'",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        let conflicts = || -> i64 {
            conn.query_row(
                "SELECT COUNT(*) FROM inbox_alarm WHERE kind='launch_refusal_notice_refused_idempotency_conflict'",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        assert_eq!(notices(), 1);

        edit_refused_queue(&rt, id, |queue| {
            queue.refusal_notified = false;
            queue.refused_sends[0].recorded.send_id =
                "rebuilt-notice-account-after-run-rebuilt".into();
        });
        make_refused_send_due(&rt, id);
        let intent = rt.store.get_intent("rebuilt-notice").unwrap().unwrap();
        rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
            .await;

        assert_eq!(notices(), 1, "the landed notice already told the owner");
        assert_eq!(conflicts(), 0, "no second post under the same key");
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert!(slot_prompt(&task).unwrap().refusal_notified);
        assert_eq!(
            operational_notice(&rt, notice_id)
                .unwrap()
                .unwrap()
                .item
                .item_id,
            notice.item.item_id
        );
    });
}

#[test]
fn broca_retryable_refusal_default_backoff_and_multiple_sends_are_durable() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("refused-backoff");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        seed_running_broca_task(&rt, "bg_refused_backoff", "ses_refused_backoff");
        let mut refusal = routing_refusal_golden(false);
        // The contract sends `retry_after_secs` exactly when `retry_after_s` is present,
        // so a refusal without a retry hint lacks both.
        for hint in ["retry_after_s", "retry_after_secs"] {
            refusal["detail"].as_object_mut().unwrap().remove(hint);
        }
        daemon.set_send_error(Some(refusal));
        send_refusal_prompt(&rt, "bg_refused_backoff", "refused-backoff-one", false).await;
        send_refusal_prompt(&rt, "bg_refused_backoff", "refused-backoff-two", true).await;
        let queue =
            slot_prompt(&rt.store.get_task("bg_refused_backoff").unwrap().unwrap()).unwrap();
        assert_eq!(
            queue.refused_sends.len(),
            2,
            "a refused steer must not overwrite an earlier unsent prompt"
        );
        assert_eq!(
            queue.refused_sends[0].retry_at - queue.refused_sends[0].first_refused_at,
            2 * 60_000
        );
        make_refused_send_due(&rt, "bg_refused_backoff");
        let before = now_ms();
        let intent = rt.store.get_intent("refused-backoff-one").unwrap().unwrap();
        rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
            .await;
        let queue =
            slot_prompt(&rt.store.get_task("bg_refused_backoff").unwrap().unwrap()).unwrap();
        let retry = queue
            .refused_sends
            .iter()
            .find(|send| send.effect_id == "refused-backoff-one")
            .unwrap();
        assert_eq!(retry.attempts, 1);
        assert!(retry.retry_at >= before + 4 * 60_000);
        daemon.set_send_error(None);
        make_refused_send_due(&rt, "bg_refused_backoff");
        for key in ["refused-backoff-one", "refused-backoff-two"] {
            let intent = rt.store.get_intent(key).unwrap().unwrap();
            rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
                .await;
            if key == "refused-backoff-two" {
                let reply = daemon
                    .send_replies()
                    .into_iter()
                    .filter(|(send, _)| send == key)
                    .last()
                    .unwrap()
                    .1;
                assert_eq!(
                    reply,
                    json!({"result":{"state":"active","run_id":"run-refused-backoff-two"}})
                );
                eprintln!("fake Broca session.send {key} reply: {reply}");
                // Active without a delivery receipt confirms admission, not delivery.
                // An unfamiliar run ID does not prove this steer started its own turn.
            }
            let status = rt.store.get_intent(key).unwrap().unwrap().status;
            assert_eq!(
                status,
                if key == "refused-backoff-two" {
                    EffectStatus::WaitingOnRun
                } else {
                    EffectStatus::Completed
                }
            );
        }
        assert!(rt.store.list_slot_prompt_tasks().unwrap().is_empty());
    });
}

#[test]
fn broca_retryable_refusal_pause_holds_original_send_until_resumed() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("refused-pause");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        connect_refusal_daemon(&rt, &daemon).await;
        seed_running_broca_task(&rt, "bg_refused_pause", "ses_refused_pause");
        daemon.set_send_error(Some(routing_refusal_golden(false)));
        send_refusal_prompt(&rt, "bg_refused_pause", "refused-pause", false).await;
        make_refused_send_due(&rt, "bg_refused_pause");
        assert!(rt
            .store
            .record_task_pause(
                "bg_refused_pause",
                "ses_broca_parent",
                "hold",
                None,
                now_ms()
            )
            .unwrap());
        daemon.set_send_error(None);
        let intent = rt.store.get_intent("refused-pause").unwrap().unwrap();
        rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
            .await;
        assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 0);
        assert_eq!(daemon.sends().len(), 1);
        assert!(slot_prompt(&rt.store.get_task("bg_refused_pause").unwrap().unwrap()).is_some());
        rt.store
            .end_task_pause("bg_refused_pause", "resumed", now_ms())
            .unwrap();
        assert_eq!(rt.work.promote_queued(rt.owned_work_ports()).await, 1);
        wait_for_slot_prompt_dispatch(&rt, "refused-pause").await;
        assert_eq!(daemon.sends().len(), 2);
        assert_eq!(daemon.sends()[0], daemon.sends()[1]);
    });
}

#[test]
fn broca_retryable_refused_steer_completes_with_explicit_delivery_receipt() {
    for kind in ["step", "turn"] {
        let rt = runtime();
        let daemon = FakeSubcDaemon::for_refused_send_tests(&format!("refused-receipted-{kind}"));
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        executor.block_on(async {
            connect_refusal_daemon(&rt, &daemon).await;
            seed_running_broca_task(&rt, "bg_receipted_steer", "ses_receipted_steer");
            rt.store.set_task_substrate_run_json("bg_receipted_steer", Some(&json!({
                "active_run_id":"run-existing", "latest_run_id":"run-existing"
            }).to_string()), now_ms()).unwrap();
            daemon.set_prompt_status(json!({"state":"active","run_id":"run-existing"}), json!({"state":"active","run_id":"run-existing"}));
            daemon.set_send_error(Some(routing_refusal_golden(false)));
            send_refusal_prompt(&rt, "bg_receipted_steer", "refused-with-receipt", true).await;
            daemon.set_send_error(None);
            // This scripted response includes a delivered receipt; the fake's
            // default Active reply confirms admission only.
            let receipt = if kind == "step" {
                json!({"state":"active","run_id":"run-existing","delivered":{"as":"step","ref":"run-existing"}})
            } else {
                json!({"state":"finished","run_id":"run-existing","reason":"cancelled","delivered":{"as":"turn","ref":"run-rendered-later"}})
            };
            daemon.set_send_reply(receipt.clone());
            make_refused_send_due(&rt, "bg_receipted_steer");
            let intent = rt.store.get_intent("refused-with-receipt").unwrap().unwrap();
            rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default()).await;
            assert_eq!(rt.store.get_intent("refused-with-receipt").unwrap().unwrap().status, EffectStatus::Completed, "{kind} receipt proves consumption");
            assert_eq!(daemon.send_replies().last().unwrap().1, json!({"result":receipt}));
            assert!(parse_llm_runner_run_state(&rt.store.get_task("bg_receipted_steer").unwrap().unwrap()).pending_steers.is_empty());
        });
    }
}

/// SYNTHETIC fixture, not a Broca capture: no Broca wire golden for `routing_unavailable`
/// exists yet. Broca refuses a send with this code when account routing is unreachable,
/// gives no decision within Broca's 1,500 ms admission budget, or returns an invalid pick;
/// the refused send writes nothing to the session. The shape follows the runner contract's
/// error body `{code, message, detail}`, with `class`, `reason` and `budget_ms` inside
/// `detail`. Replace it byte for byte with Broca's golden once Broca pins one.
fn synthetic_routing_unavailable_refusal(reason: &str) -> Value {
    json!({
        "code": "routing_unavailable",
        "message": format!("account routing gave no usable answer within the 1500 ms admission budget ({reason})"),
        "detail": {"class": "transient", "reason": reason, "budget_ms": 1500}
    })
}

/// A refusal Broca classes transient (and whose code is not a known permanent send refusal)
/// is a wait on the same request: core keeps the frozen send, never ends the effect, and
/// resends it verbatim once due.
async fn assert_refusal_is_retained_then_resent(
    rt: &ManagerRuntime,
    daemon: &FakeSubcDaemon,
    id: &str,
    key: &str,
    steer: bool,
    refusal: Value,
) {
    let code = refusal["code"].clone();
    daemon.set_send_error(Some(refusal));
    let before = now_ms();
    assert_eq!(
        send_refusal_prompt(rt, id, key, steer).await,
        DispatchOutcome::OutcomeUnknown,
        "{key}: a transient refusal is a wait, not a failure"
    );
    let queue = slot_prompt(&rt.store.get_task(id).unwrap().unwrap())
        .unwrap_or_else(|| panic!("{key}: the refused send must be kept in slot_prompt"));
    assert_eq!(queue.refused_sends.len(), 1, "{key}");
    let kept = &queue.refused_sends[0];
    assert_eq!(kept.effect_id, key);
    assert_eq!(kept.refusal["code"], code, "{key}");
    assert_eq!(kept.attempts, 0, "{key}");
    assert!(
        kept.retry_at >= before + 1_000 && kept.retry_at <= now_ms() + 1_000,
        "{key}: without a hint the first wait is the one-second backoff floor"
    );
    // Reconcile at the last millisecond before the send falls due, not at the wall clock:
    // the backoff floor is only one second, and a loaded machine can spend that second
    // between the refusal and this call, after which the send really is due.
    let not_yet_due = kept.retry_at - 1;
    let intent = rt.store.get_intent(key).unwrap().unwrap();
    assert_ne!(intent.status, EffectStatus::Terminal, "{key}");
    // Not yet due: the reconciler holds the send rather than resending or ending it.
    rt.reconcile_substrate_intent(&intent, not_yet_due, &ReconcileBackoff::default())
        .await;
    assert_eq!(
        daemon.sends().len(),
        1,
        "{key}: the backoff must be honored"
    );
    assert_ne!(
        rt.store.get_intent(key).unwrap().unwrap().status,
        EffectStatus::Terminal,
        "{key}"
    );
    daemon.set_send_error(None);
    make_refused_send_due(rt, id);
    let intent = rt.store.get_intent(key).unwrap().unwrap();
    rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
        .await;
    let sends = daemon.sends();
    assert_eq!(sends.len(), 2, "{key}: one refused attempt and one resend");
    assert_eq!(sends[0]["send_id"], key);
    assert_eq!(
        sends[0], sends[1],
        "{key}: the resend must repeat the refused request verbatim"
    );
    assert!(
        matches!(
            rt.store.get_intent(key).unwrap().unwrap().status,
            EffectStatus::Completed | EffectStatus::WaitingOnRun
        ),
        "{key}: the admitted resend settles the effect"
    );
    assert!(
        rt.store.list_slot_prompt_tasks().unwrap().is_empty(),
        "{key}"
    );
}

#[test]
fn broca_routing_unavailable_refusal_is_retained_and_resent_on_every_send_origin() {
    let reasons = ["unreachable", "no_decision_within_budget", "invalid_pick"];
    for (index, (origin, key, steer)) in [
        (
            "launch opening send",
            "initial-prompt-bg_routing_unavailable",
            false,
        ),
        ("resume", "owner-resume-routing-unavailable", false),
        ("nudge", "nudge-routing-unavailable", false),
        ("owner steer", "steer-routing-unavailable", true),
        ("pending steer", "pending-steer-routing-unavailable", true),
    ]
    .into_iter()
    .enumerate()
    {
        let rt = runtime();
        let daemon = FakeSubcDaemon::for_refused_send_tests(key);
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                connect_refusal_daemon(&rt, &daemon).await;
                let id = "bg_routing_unavailable";
                seed_running_broca_task(&rt, id, "ses_routing_unavailable");
                if origin == "launch opening send" {
                    let task = rt.store.get_task(id).unwrap().unwrap();
                    rt.store
                        .update_task_state(
                            id,
                            &TaskStateUpdate {
                                task_state: Some("starting".into()),
                                ..Default::default()
                            },
                            task.row_version,
                            now_ms(),
                        )
                        .unwrap();
                }
                if origin == "pending steer" {
                    // A steer Broca reported undelivered waits in pending_steers and is
                    // sent again as the next turn.
                    let task = rt.store.get_task(id).unwrap().unwrap();
                    let mut state = parse_llm_runner_run_state(&task);
                    state.pending_steers.insert(
                        key.into(),
                        crate::llm_runner_consumer::PendingSteer {
                            request: json!({"send_id": key, "delivery": "queue",
                                "prompt": "implement precisely this instruction"}),
                            replaying: true,
                            ..Default::default()
                        },
                    );
                    rt.store
                        .set_task_substrate_run_json(
                            id,
                            Some(&serde_json::to_string(&state).unwrap()),
                            now_ms(),
                        )
                        .unwrap();
                }
                assert_refusal_is_retained_then_resent(
                    &rt,
                    &daemon,
                    id,
                    key,
                    steer,
                    synthetic_routing_unavailable_refusal(reasons[index % reasons.len()]),
                )
                .await;
            });
    }
}

#[test]
fn broca_permanent_send_refusals_terminalize_even_when_classed_transient() {
    for (key, refusal) in [
        // A code this build has never seen is final: the runner contract lists every code
        // core may send again, and a transient class cannot add one.
        (
            "future-transient",
            json!({"code": "admission_not_ready", "message": "try again shortly",
                "detail": {"class": "transient"}}),
        ),
        // A final code stays final whatever its class says.
        (
            "open-failed-transient",
            json!({"code": "open_failed", "message": "open failed: replay failed",
                "detail": {"class": "transient"}}),
        ),
        (
            "fork-unsupported-transient",
            json!({"code": "fork_unsupported", "message": "the session was forked",
                "detail": {"class": "transient"}}),
        ),
    ] {
        let rt = runtime();
        let daemon = FakeSubcDaemon::for_refused_send_tests(key);
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                connect_refusal_daemon(&rt, &daemon).await;
                seed_running_broca_task(&rt, "bg_permanent_refusal", "ses_permanent_refusal");
                daemon.set_send_error(Some(refusal));
                assert!(
                    matches!(
                        send_refusal_prompt(&rt, "bg_permanent_refusal", key, false).await,
                        DispatchOutcome::Terminal { .. }
                    ),
                    "{key}"
                );
                assert!(
                    rt.store.list_slot_prompt_tasks().unwrap().is_empty(),
                    "{key}"
                );
                assert_eq!(
                    rt.store.get_intent(key).unwrap().unwrap().status,
                    EffectStatus::Terminal,
                    "{key}"
                );
                daemon.set_send_error(None);
                rt.run_reconcile_tick().await;
                assert_eq!(
                    daemon.sends().len(),
                    1,
                    "{key}: a permanent refusal is never resent"
                );
            });
    }
}

/// A resume Broca admitted must settle completed, not exhaust as undelivered.
///
/// The first send's reply came back `unknown`, which flags the send id so later
/// dispatches will not resend it blindly. Broca had admitted the send into a run
/// meanwhile. Reconcile must confirm that read-only (`send.status`) and settle the
/// intent completed without sending the id again.
#[test]
fn landed_resume_flagged_unknown_settles_completed_without_resend() {
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::{
        BrocaHandler, ScriptedBroca,
    };
    use std::sync::{Arc, Mutex};
    let rt = runtime();
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let id = "bg_resume_confirm";
        let session = "ses_resume_confirm";
        seed_running_broca_task(&rt, id, session);
        let key = format!("broca-interrupt-resume-{id}-run-sid-9");
        let calls: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let handler_calls = Arc::clone(&calls);
        let handler: BrocaHandler = Arc::new(move |_session: String, request: Value| {
            let calls = Arc::clone(&handler_calls);
            Box::pin(async move {
                let method = request["method"].as_str().unwrap_or_default().to_owned();
                calls
                    .lock()
                    .unwrap()
                    .push((method.clone(), request["params"].clone()));
                match method.as_str() {
                    // The admitting reply was lost as `unknown`: the intent parks
                    // outcome_unknown and the send id is flagged against resends.
                    "session.send" => Ok(json!({"state": "unknown"})),
                    // ... but Broca did admit the send into a run.
                    "session.send_status" => Ok(json!({"state": "active", "run_id": "run-resumed"})),
                    other => Err(json!({"code": "unexpected_call", "message": format!("unexpected Broca call {other}")})),
                }
            })
        });
        let broca = ScriptedBroca::new(handler);
        *broca.description.lock().unwrap() = json!({
            "majors": [{"version": "llm-runner/v1"}],
            "capabilities": ["send_status"],
        });
        rt.work.set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
        let payload = json!({
            "target_session_id": session,
            "parts": [{"type": "text", "text": "Broca interrupted your previous run (run-sid-9). Carry on."}],
        });
        let outcome = rt
            .dispatch_effect(
                BROCA_SUBSTRATE_OWNER,
                EffectDispatchInput {
                    effect_id: key.clone(),
                    task_id: Some(id.into()),
                    effect_type: "prompt_session".into(),
                    target_session: Some(session.into()),
                    owner_provider: BROCA_SUBSTRATE_OWNER.into(),
                    transport: None,
                    payload,
                    reconcile_deadline: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(outcome, DispatchOutcome::OutcomeUnknown);
        let intent = rt.store.get_intent(&key).unwrap().unwrap();
        assert_eq!(intent.status, EffectStatus::OutcomeUnknown);
        rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
            .await;
        let settled = rt.store.get_intent(&key).unwrap().unwrap();
        assert_eq!(
            settled.status,
            EffectStatus::Completed,
            "a resume Broca admitted settles completed, not undelivered"
        );
        let wire = calls.lock().unwrap().clone();
        assert_eq!(
            wire.iter().filter(|(method, _)| method == "session.send").count(),
            1,
            "the flagged send id is confirmed read-only, never resent: {wire:?}"
        );
        assert_eq!(
            wire.iter().filter(|(method, _)| method == "session.send_status").count(),
            1,
            "reconcile asks Broca where the original send went: {wire:?}"
        );
    });
}

/// A resume Broca never saw must still end undelivered.
///
/// `send.status` keeps answering `unknown_send` for the flagged id, so there is
/// no admission to confirm. Bounded reconcile must exhaust honestly into
/// `undelivered_reconcile_exhausted` instead of settling a delivery Broca never made.
#[test]
fn never_reached_resume_still_exhausts_undelivered() {
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::{
        BrocaHandler, ScriptedBroca,
    };
    use std::sync::{Arc, Mutex};
    let rt = runtime();
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let id = "bg_resume_never_reached";
        let session = "ses_resume_never_reached";
        seed_running_broca_task(&rt, id, session);
        let key = format!("broca-interrupt-resume-{id}-run-sid-9");
        let calls: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let handler_calls = Arc::clone(&calls);
        let handler: BrocaHandler = Arc::new(move |_session: String, request: Value| {
            let calls = Arc::clone(&handler_calls);
            Box::pin(async move {
                let method = request["method"].as_str().unwrap_or_default().to_owned();
                calls
                    .lock()
                    .unwrap()
                    .push((method.clone(), request["params"].clone()));
                match method.as_str() {
                    "session.send" => Ok(json!({"state": "unknown"})),
                    // Broca holds no record of the send id: it never arrived.
                    "session.send_status" => Err(json!({"code": "unknown_send", "message": "no record of the send id"})),
                    other => Err(json!({"code": "unexpected_call", "message": format!("unexpected Broca call {other}")})),
                }
            })
        });
        let broca = ScriptedBroca::new(handler);
        *broca.description.lock().unwrap() = json!({
            "majors": [{"version": "llm-runner/v1"}],
            "capabilities": ["send_status"],
        });
        rt.work.set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
        let payload = json!({
            "target_session_id": session,
            "parts": [{"type": "text", "text": "Broca interrupted your previous run (run-sid-9). Carry on."}],
        });
        let outcome = rt
            .dispatch_effect(
                BROCA_SUBSTRATE_OWNER,
                EffectDispatchInput {
                    effect_id: key.clone(),
                    task_id: Some(id.into()),
                    effect_type: "prompt_session".into(),
                    target_session: Some(session.into()),
                    owner_provider: BROCA_SUBSTRATE_OWNER.into(),
                    transport: None,
                    payload,
                    reconcile_deadline: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(outcome, DispatchOutcome::OutcomeUnknown);
        for _ in 0..ReconcileBackoff::default().max_attempts + 2 {
            let intent = rt.store.get_intent(&key).unwrap().unwrap();
            rt.reconcile_substrate_intent(&intent, now_ms(), &ReconcileBackoff::default())
                .await;
        }
        let exhausted = rt.store.get_intent(&key).unwrap().unwrap();
        assert_eq!(exhausted.status, EffectStatus::Terminal);
        assert_eq!(
            exhausted.terminal_reason.as_deref(),
            Some("undelivered_reconcile_exhausted")
        );
        let wire = calls.lock().unwrap().clone();
        assert_eq!(
            wire.iter().filter(|(method, _)| method == "session.send").count(),
            1,
            "a send in doubt is never resent: {wire:?}"
        );
    });
}

#[test]
fn broca_routing_unavailable_notice_omits_routing_fields_it_does_not_carry() {
    let rt = runtime();
    let daemon = FakeSubcDaemon::for_refused_send_tests("routing-unavailable-notice");
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            connect_refusal_daemon(&rt, &daemon).await;
            let id = "bg_routing_unavailable_notice";
            seed_running_broca_task(&rt, id, "ses_routing_unavailable_notice");
            daemon.set_send_error(Some(synthetic_routing_unavailable_refusal(
                "no_decision_within_budget",
            )));
            send_refusal_prompt(&rt, id, "routing-unavailable-notice", false).await;
            // Reconcile at the last millisecond before the send falls due, with the first
            // refusal exactly at the notice bound before that instant. The wall clock would
            // make this depend on scheduling: the backoff floor is only one second, and a
            // loaded machine can spend it before the reconcile, making the send due.
            let mut not_yet_due = 0;
            edit_refused_queue(&rt, id, |queue| {
                let send = &mut queue.refused_sends[0];
                not_yet_due = send.retry_at - 1;
                send.first_refused_at = not_yet_due - crate::routing_wait::MAX_ROUTING_WAIT_MS;
            });
            let intent = rt
                .store
                .get_intent("routing-unavailable-notice")
                .unwrap()
                .unwrap();
            rt.reconcile_substrate_intent(&intent, not_yet_due, &ReconcileBackoff::default())
                .await;
            let notice = operational_notice(&rt, "slot-prompt-retrying-routing-unavailable-notice")
                .unwrap()
                .expect("one owner notice at the bound");
            // routing_unavailable carries no routing code or decision, so neither is printed.
            assert_eq!(
                notice_text(&serde_json::from_str(&notice.payload_json).unwrap()),
                "The runner has refused send routing-unavailable-notice for worker \
                     bg_routing_unavailable_notice for 30 minutes or more (routing_unavailable: \
                     account routing gave no usable answer within the 1500 ms admission budget \
                     (no_decision_within_budget)). Core keeps resending the same request with \
                     backoff, and the worker has not received it yet."
            );
            assert_eq!(daemon.sends().len(), 1, "the send was not yet due");
        });
}

/// A refused send for a running worker, due in 20 minutes: what an account wait leaves
/// behind for its first 30 minutes, before the worker is paused automatically.
fn hold_refused_send(rt: &ManagerRuntime, id: &str, session: &str) {
    let task = rt.store.get_task(id).unwrap().unwrap();
    let now = now_ms();
    let queue = json!({"text":"","effect_id":"held-send","queued_at":now,"run_started_at":task.started_at,
        "refused_sends":[{"effect_id":"held-send","session_id":session,
            "recorded":{"send_id":"held-send","request":{"send_id":"held-send","prompt":"x".repeat(4096)}},
            "first_refused_at":now,"retry_at":now + 20 * 60_000,"attempts":0,
            "refusal":{"code":"account_selection_refused","message":"no account","detail":null}}],
        "refusal_notified":false});
    assert!(matches!(
        rt.store
            .update_slot_prompt(id, Some(&queue.to_string()), task.row_version, now)
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    assert!(slot_prompt(&rt.store.get_task(id).unwrap().unwrap())
        .is_some_and(|queue| !queue.refused_sends.is_empty()));
}

/// Wait until every gate permit is back, so each gate evaluation a tick spawned has ended.
async fn wait_for_gate_permits(rt: &Arc<ManagerRuntime>, permits: usize) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while rt.work.gate_semaphore.available_permits() < permits {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the gate evaluation never released its permit");
}

fn set_progress(rt: &ManagerRuntime, id: &str, progress: Value) {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE manager_task SET progress_json=?2 WHERE background_task_id=?1",
            rusqlite::params![id, progress.to_string()],
        )
        .unwrap();
}

/// An idle worker that a hold keeps from completing gets the same gate answer until the
/// hold's stored inputs change. The 1 s candidacy tick evaluates it once, then leaves it
/// alone while its hold token stays put, and evaluates it again on the first tick after
/// the hold ends, as it would have without the memo.
#[tokio::test]
async fn held_idle_worker_is_not_gate_evaluated_on_every_candidacy_tick() {
    let full_reads = prefrontal_core_store::task_run_heartbeat::run_parses_on_this_thread;
    let mut measured = Vec::new();
    for hold in ["paused", "refused_send", "runner_outage", "provider_retry"] {
        let rt = runtime();
        let (id, session) = ("bg_held_gate", "ses_held_gate");
        seed_running_broca_task(&rt, id, session);
        set_latest_run(&rt, id, "run-held");
        let now = now_ms();
        match hold {
            "paused" => {
                rt.store
                    .record_task_pause(id, "ses_broca_parent", "owner hold", None, now)
                    .unwrap();
            }
            "refused_send" => hold_refused_send(&rt, id, session),
            "runner_outage" => set_progress(
                &rt,
                id,
                json!({crate::task_lifecycle::runner_wait::KEY:
                {"runner": BROCA_SUBSTRATE_OWNER, "session_id": session, "since": now}}),
            ),
            _ => set_progress(
                &rt,
                id,
                json!({crate::task_lifecycle::broca_provider_retry::BROCA_PROVIDER_RETRY_KEY:
                {"attempts": 3, "pending": {"run_id": "run-held", "error": {"code": "provider_overloaded", "message": "overloaded"},
                    "retry_at": now + 600_000, "routing_deadline": now + 2_400_000, "replay_turn": false,
                    "effect_id": "provider-retry-held"}}}),
            ),
        }
        let mut candidacy = SessionCandidacy::new(1, BROCA_SUBSTRATE_OWNER.into(), None);
        candidacy.last_status = CanonicalStatus::Idle;
        rt.work
            .candidacy
            .lock()
            .unwrap()
            .insert(session.into(), candidacy);
        let permits = rt.work.gate_semaphore.available_permits();
        let reads = full_reads();
        let mut evaluations = 0;
        for _ in 0..10 {
            evaluations += rt.run_candidacy_tick().await;
            wait_for_gate_permits(&rt, permits).await;
        }
        let held_reads = full_reads() - reads;
        let task = rt.store.get_task(id).unwrap().unwrap();
        assert_eq!(
            task.task_state.as_deref(),
            Some("running"),
            "{hold}: the hold kept the worker running"
        );
        // The hold ends: the very next tick evaluates the worker and gets past the hold.
        match hold {
            "paused" => rt.store.end_task_pause(id, "resumed", now_ms()).unwrap(),
            "refused_send" => {
                rt.store
                    .update_slot_prompt(id, None, task.row_version, now_ms())
                    .unwrap();
            }
            _ => set_progress(&rt, id, json!({})),
        }
        let after_hold = rt.run_candidacy_tick().await;
        tokio::time::timeout(Duration::from_secs(10), async {
            while rt
                .work
                .candidacy
                .lock()
                .unwrap()
                .get(session)
                .is_some_and(|candidacy| candidacy.held_gate.is_some())
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!("{hold}: the evaluation after the hold ended stopped at a hold")
        });
        measured.push((hold, evaluations, held_reads, after_hold));
    }
    // Only the first tick evaluates; its reads are the ones each hold check made before.
    let expected = [
        ("paused", 1, 0, 1),
        ("refused_send", 1, 1, 1),
        ("runner_outage", 1, 1, 1),
        ("provider_retry", 1, 1, 1),
    ];
    assert_eq!(
        measured, expected,
        "10 candidacy ticks on one idle held worker, then one tick after the hold ended \
         (hold, gate evaluations, full task reads, evaluations after the hold)"
    );
}

const AWAITED_GATE_TASK: &str = "bg_awaited_gate";
const AWAITED_GATE_SESSION: &str = "broca:awaited-gate";
const AWAITED_GATE_RESULT: &str = "awaited-gate-result";

fn awaited_work_gate_fixture() -> (Arc<ManagerRuntime>, Arc<AtomicI64>) {
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
    use crate::sidekick_test_fixtures::{finish_sidekick_item, seed_sidekick_item};

    let rt = runtime();
    seed_running_broca_task(&rt, AWAITED_GATE_TASK, AWAITED_GATE_SESSION);
    seed_sidekick_item(&rt.store, AWAITED_GATE_RESULT, AWAITED_GATE_SESSION, 2_000);
    finish_sidekick_item(&rt.store, AWAITED_GATE_RESULT, "result", 2_001);

    let mut candidate = SessionCandidacy::new(1_000, BROCA_SUBSTRATE_OWNER.into(), None);
    candidate.last_status = CanonicalStatus::Idle;
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .insert(AWAITED_GATE_SESSION.into(), candidate);

    let transcript_at = Arc::new(AtomicI64::new(4_000));
    let time = Arc::clone(&transcript_at);
    let broca = ScriptedBroca::new(Arc::new(move |_, request| {
        let at = time.load(Ordering::Relaxed);
        Box::pin(async move {
            assert_eq!(request["method"], "session.read");
            Ok(
                json!({"history_version": at, "incarnation": "awaited-gate", "messages": [{
                "ordinal": 1, "mid": format!("output-{at}"), "created_at_ms": at,
                "message": {"role": "assistant", "content": [
                    {"type": "text", "text": "Finished the work."},
                    {"type": "turn_end", "stop_reason": "stop"}
                ]}
            }], "lineage_state": {"state": "completed"}}),
            )
        })
    }));
    rt.work.set_llm_runner_consumer_for_test(broca.consumer());
    *rt.work.dispatch_outcome_override.lock().unwrap() = Some(DispatchOutcome::Result {
        result_json: "{}".into(),
    });
    (rt, transcript_at)
}

fn deliver_awaited_gate_result(rt: &ManagerRuntime, at: i64) {
    assert!(
        rt.store
            .read_sidekick_item(AWAITED_GATE_RESULT, AWAITED_GATE_SESSION, Some(at))
            .unwrap()
            .1
    );
}

fn awaited_gate_task_state(rt: &ManagerRuntime) -> Option<String> {
    rt.store
        .get_task(AWAITED_GATE_TASK)
        .unwrap()
        .unwrap()
        .task_state
}

#[tokio::test]
async fn awaited_work_completion_gate_parks_until_delivery_changes_the_token() {
    let (rt, _) = awaited_work_gate_fixture();
    let permits = rt.work.gate_semaphore.available_permits();
    assert_eq!(rt.run_candidacy_tick().await, 1);
    wait_for_gate_permits(&rt, permits).await;
    assert_eq!(awaited_gate_task_state(&rt).as_deref(), Some("running"));
    let held = rt.work.candidacy.lock().unwrap()[AWAITED_GATE_SESSION]
        .held_gate
        .clone()
        .expect("undelivered result held the claim");
    assert_eq!(
        held.due_at, None,
        "no transcript can clear an undelivered result"
    );
    assert_eq!(
        rt.run_candidacy_tick().await,
        0,
        "claim lost to an unchanged hold"
    );

    deliver_awaited_gate_result(&rt, 3_000);
    assert_eq!(
        rt.run_candidacy_tick().await,
        1,
        "delivery wakes the parked gate"
    );
    wait_for_gate_permits(&rt, permits).await;
    assert_eq!(awaited_gate_task_state(&rt).as_deref(), Some("completed"));
}

#[tokio::test]
async fn awaited_work_completion_gate_retries_when_only_the_transcript_advances() {
    let (rt, transcript_at) = awaited_work_gate_fixture();
    deliver_awaited_gate_result(&rt, 5_000);
    let permits = rt.work.gate_semaphore.available_permits();
    let before = now_ms();
    assert_eq!(rt.run_candidacy_tick().await, 1);
    wait_for_gate_permits(&rt, permits).await;
    assert_eq!(awaited_gate_task_state(&rt).as_deref(), Some("running"));

    let held = rt.work.candidacy.lock().unwrap()[AWAITED_GATE_SESSION]
        .held_gate
        .clone()
        .expect("delivered result held the claim");
    let due_at = held.due_at.expect("transcript-sensitive holds must retry");
    assert!((before + 15_000..=now_ms() + 15_000).contains(&due_at));

    // The later turn is visible to the reader but did not emit an event or write
    // anything to the store. Only the retry deadline can wake this gate.
    transcript_at.store(6_000, Ordering::Relaxed);
    let token = rt.store.task_gate_hold_token(AWAITED_GATE_SESSION).unwrap();
    assert_eq!(token, Some(held.token));
    assert!(!held.may_have_changed(token, due_at - 1));
    assert!(held.may_have_changed(token, due_at));

    // Simulate the deadline passing without making the test sleep for 15 seconds.
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .get_mut(AWAITED_GATE_SESSION)
        .unwrap()
        .held_gate
        .as_mut()
        .unwrap()
        .due_at = Some(now_ms());
    assert_eq!(rt.run_candidacy_tick().await, 1);
    wait_for_gate_permits(&rt, permits).await;
    assert_eq!(awaited_gate_task_state(&rt).as_deref(), Some("completed"));
}

#[tokio::test]
async fn awaited_work_completion_gate_is_unparked_by_an_active_status_poll() {
    let (rt, _) = awaited_work_gate_fixture();
    let permits = rt.work.gate_semaphore.available_permits();
    deliver_awaited_gate_result(&rt, 5_000);
    assert_eq!(rt.run_candidacy_tick().await, 1);
    wait_for_gate_permits(&rt, permits).await;
    assert!(rt.work.candidacy.lock().unwrap()[AWAITED_GATE_SESSION]
        .held_gate
        .is_some());

    script_broca_status(&rt, json!({"state": "active"}));
    poll_broca(&rt, AWAITED_GATE_SESSION).await;
    let candidacy = rt.work.candidacy.lock().unwrap();
    assert_eq!(
        candidacy[AWAITED_GATE_SESSION].last_status,
        CanonicalStatus::Active
    );
    assert!(candidacy[AWAITED_GATE_SESSION].held_gate.is_none());
}

/// A refused send waits in the slot-prompt queue until its retry time. The 1 s promote
/// pass reads the task once, then leaves the send queued without reading it again while
/// the task row is unchanged and the send is not due. A write to the row while the send
/// waits makes the next pass read the task again, and a send made due is promoted.
#[tokio::test]
async fn promote_reads_no_task_record_for_a_refused_send_that_is_not_due() {
    let rt = runtime();
    let (id, session) = ("bg_held_promote", "ses_held_promote");
    seed_running_broca_task(&rt, id, session);
    set_latest_run(&rt, id, "run-held");
    hold_refused_send(&rt, id, session);
    rt.work.remember_refused_slot_prompt(id);
    assert!(
        rt.work.queued.lock().unwrap().contains_key(id),
        "the refused send is queued"
    );
    let reads = std::sync::atomic::AtomicUsize::new(0);
    let passes = |count: usize| {
        let (rt, reads) = (&rt, &reads);
        async move {
            let mut promoted = 0;
            for _ in 0..count {
                promoted += rt
                    .work
                    .promote_queued_with_task_reader(rt.owned_work_ports(), |task_id| {
                        reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        rt.store.get_task(task_id)
                    })
                    .await;
            }
            (promoted, reads.load(std::sync::atomic::Ordering::Relaxed))
        }
    };
    assert_eq!(
        passes(10).await,
        (0, 1),
        "10 promote passes over a refused send due in 20 minutes: (promoted, task reads)"
    );
    assert!(
        rt.work.queued.lock().unwrap().contains_key(id),
        "it stays queued"
    );
    // The task's progress changes while the send waits: the next pass reads it again.
    set_progress(
        &rt,
        id,
        json!({"slot_prompt": slot_prompt(&rt.store.get_task(id).unwrap().unwrap()).map(|queue| serde_json::to_value(queue).unwrap()),
            "unrelated": true}),
    );
    assert_eq!(
        passes(3).await,
        (0, 2),
        "a changed row is read once more, then left alone"
    );
    // The send falls due: the row changes again, so the next pass reads and promotes it.
    edit_refused_queue(&rt, id, |queue| {
        for send in &mut queue.refused_sends {
            send.retry_at = now_ms() - 1;
        }
    });
    assert_eq!(passes(1).await, (1, 3), "a due send is promoted");
}

/// One 30 s drains pass. Six of its steps start from every non-terminal task; they share
/// one census, which only the first reads in full and each later step refreshes for the
/// rows that changed.
#[tokio::test]
async fn one_drains_pass_lists_every_live_task_in_full_at_most_once() {
    let rt = runtime();
    seed_running_broca_task(&rt, "bg_drains_census", "ses_drains_census");
    set_latest_run(&rt, "bg_drains_census", "run-drains");
    let reads = crate::worker_liveness::completion_sweep_reads::watch(&rt.core_ctx.sqlite_path);
    prefrontal_core::write_ledger::store_labelled("drains", rt.run_drains()).await;
    let labels = reads.full_read_labels();
    assert!(
        labels.len() <= 1,
        "one drains pass listed every live task in full {} times: {labels:?}",
        labels.len()
    );
}

/// A later step reads the shared census after an earlier step ended a task: it no longer
/// sees that task, and it gets exactly what a fresh read would return.
#[tokio::test]
async fn a_later_step_sees_the_task_an_earlier_step_ended() {
    let rt = runtime();
    let (id, session) = ("bg_census_ended", "ses_census_ended");
    seed_running_broca_task(&rt, id, session);
    set_latest_run(&rt, id, "run-census");
    let reads = crate::worker_liveness::completion_sweep_reads::watch(&rt.core_ctx.sqlite_path);
    let earlier = rt.work.worker_liveness_non_terminal_tasks().await.unwrap();
    assert!(earlier.iter().any(|task| task.background_task_id == id));
    let task = rt.store.get_task(id).unwrap().unwrap();
    assert!(matches!(
        rt.store
            .update_task_state(
                id,
                &TaskStateUpdate {
                    task_state: Some("cancelled".into()),
                    ..Default::default()
                },
                task.row_version,
                now_ms(),
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    let later = rt
        .work
        .non_terminal_tasks_off_runtime("test.later_step")
        .await
        .unwrap();
    assert!(
        !later.iter().any(|task| task.background_task_id == id),
        "the later step must see the task as ended"
    );
    let stored = || {
        let tasks = rt.store.list_non_terminal_tasks().unwrap();
        tasks.into_iter().map(Arc::new).collect::<Vec<_>>()
    };
    assert_eq!(later, stored());
    assert_eq!(reads.counts().0, 1, "one full census for both steps");
    rt.work.worker_liveness_non_terminal_tasks().await.unwrap();
    assert_eq!(reads.counts().0, 1, "the census survives between passes");
}

#[tokio::test]
async fn recovery_drains_and_quota_wait_share_one_census_between_passes() {
    let rt = runtime();
    seed_running_broca_task(&rt, "z-census-worker", "ses_z_census_worker");
    seed_running_broca_task(&rt, "a-census-worker", "ses_a_census_worker");
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE manager_task SET time_created=100", [])
        .unwrap();
    let reads = crate::worker_liveness::completion_sweep_reads::watch(&rt.core_ctx.sqlite_path);

    let recovery = || {
        rt.work
            .non_terminal_tasks_off_runtime("recovery.store_snapshot")
    };
    let stored = || {
        let tasks = rt.store.list_non_terminal_tasks().unwrap();
        tasks.into_iter().map(Arc::new).collect::<Vec<_>>()
    };
    let first = recovery().await.unwrap();
    let drains = rt.work.worker_liveness_non_terminal_tasks().await.unwrap();
    assert_eq!(first, stored());
    assert_eq!(drains, first);
    rt.run_user_notice_push_pass_when_due(|| 900_100).await;
    assert_eq!(recovery().await.unwrap(), first);

    conn.execute(
        "UPDATE manager_task SET progress_json='{}' WHERE background_task_id='z-census-worker'",
        [],
    )
    .unwrap();
    let moved = recovery().await.unwrap();
    assert_ne!(moved, first);
    assert_eq!(moved, stored());
    assert_eq!(reads.counts().0, 1);
    let rows = reads.census_reads();
    assert_eq!(
        rows.iter().map(|read| read.full).collect::<Vec<_>>(),
        [2, 0, 0, 0, 1],
        "recovery, drains, quota notices and the next recovery reuse rows until a task write"
    );
}

mod catalog_withdrawn {
    //! Worker prompts and stopped turns while the runner's model catalog is withdrawn, over
    //! the real executor, store, run handler and driver. The runner here keeps a record of
    //! its sends and runs and answers `session.send_status` from it.

    use super::*;
    use crate::llm_runner_consumer::catalog_policy::{
        CatalogContinuationTexts, CatalogHoldState, CatalogPolicy, CatalogTrust, CatalogTrustReader,
    };
    use crate::llm_runner_consumer::worker_catalog::{held_inputs, read_turn};
    use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
    use crate::task_lifecycle::broca_provider_retry::broca_provider_retry;
    use crate::task_lifecycle::work_prompt_items::InitialPromptOutcome;
    use prefrontal_core::manager::task_record::ManagerTaskRecord;
    use std::collections::{BTreeMap, VecDeque};
    use std::sync::Mutex;

    const TASK: &str = "bg_catalog";
    const SESSION: &str = "ses_catalog";
    const WORDS: &str = "implement precisely this instruction";
    const HALF_MINUTE: i64 = 30_000;

    /// What the next `session.send` does. With nothing scripted it starts a turn.
    enum Next {
        Refuse,
        RefuseOtherwise,
        Queue,
    }

    #[derive(Default)]
    struct Record {
        next: VecDeque<Next>,
        sends: Vec<Value>,
        statuses: BTreeMap<String, Value>,
        runs: BTreeMap<String, Value>,
        /// Sends whose status cannot be read.
        unreadable: Vec<String>,
        started: usize,
    }

    fn withdrawn_body() -> Value {
        json!({"code":"catalog_withdrawn","message":"The model list is withdrawn.","detail":{}})
    }

    /// The recorded error of a stopped run, with the given progress and cause.
    fn stopped(steps: Option<u64>, cause: Option<&str>) -> Value {
        let wire: Value = serde_json::from_str(include_str!(
            "../../../../prefrontal-runners/test-vectors/runner-catalog-withdrawn.json"
        ))
        .unwrap();
        let mut status = wire["runs"][1]["status"].clone();
        match steps {
            Some(steps) => status["usage"]["steps"] = json!(steps),
            None => {
                status.as_object_mut().unwrap().remove("usage");
            }
        }
        if let Some(cause) = cause {
            status["error"]["cause"] = json!(cause);
        }
        status
    }

    impl Record {
        fn answer(&mut self, request: &Value) -> Result<Value, Value> {
            let params = &request["params"];
            let unread = || json!({"code":"transient","message":"not readable now"});
            match request["method"].as_str().unwrap() {
                "session.send" => {
                    self.sends.push(params.clone());
                    let id = params["send_id"].as_str().unwrap().to_owned();
                    if let Some(known) = self.statuses.get(&id) {
                        return Ok(known.clone());
                    }
                    let mut reply = match self.next.pop_front() {
                        Some(Next::Refuse) => return Err(withdrawn_body()),
                        Some(Next::RefuseOtherwise) => {
                            return Err(json!({"code":"future_refusal","message":"no"}))
                        }
                        Some(Next::Queue) => {
                            json!({"state":"pending","submission_id":format!("sub-{id}")})
                        }
                        None => {
                            self.started += 1;
                            let run = format!("run-{}", self.started);
                            self.runs
                                .insert(run.clone(), json!({"state":"active","run_id":run}));
                            json!({"state":"active","run_id":run,"delivered":{"as":"turn","ref":run}})
                        }
                    };
                    self.statuses.insert(id, reply.clone());
                    if let Some(plan) = params.get("plan") {
                        reply["baseline"] = json!({"composition_digest":plan["composition_digest"],
                            "tool_names":[],"items":[]});
                    }
                    Ok(reply)
                }
                "session.send_status" => {
                    let id = params["send_id"].as_str().unwrap();
                    if self.unreadable.iter().any(|unread| unread == id) {
                        return Err(unread());
                    }
                    self.statuses.get(id).cloned().ok_or_else(
                        || json!({"code":"unknown_send","message":"no record of this send"}),
                    )
                }
                "run.status" => match params["run_id"].as_str() {
                    Some(run) => self.runs.get(run).cloned().ok_or_else(unread),
                    None => Ok(json!({"state":"idle"})),
                },
                "session.read" => Ok(json!({"history_version":1,"incarnation":"catalog",
                    "messages":[],"lineage_state":{"state":"error"}})),
                _ => Err(unread()),
            }
        }
    }

    struct Trust(Arc<Mutex<CatalogTrust>>);

    impl CatalogTrustReader for Trust {
        fn read(
            &self,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CatalogTrust> + Send + '_>>
        {
            Box::pin(async { self.0.lock().unwrap().clone() })
        }

        fn is_missing(&self) -> bool {
            *self.0.lock().unwrap() == CatalogTrust::Absent
        }
    }

    struct Rig {
        rt: Arc<ManagerRuntime>,
        record: Arc<Mutex<Record>>,
        trust: Arc<Mutex<CatalogTrust>>,
        clock: Arc<AtomicI64>,
    }

    impl Rig {
        fn new() -> Self {
            let rig = Self {
                rt: runtime(),
                record: Arc::default(),
                trust: Arc::new(Mutex::new(CatalogTrust::Verified { id: "new".into() })),
                clock: Arc::new(AtomicI64::new(now_ms())),
            };
            seed_running_broca_task(&rig.rt, TASK, SESSION);
            rig.connect(true);
            rig
        }

        fn connect(&self, policy: bool) {
            let record = Arc::clone(&self.record);
            let runner = ScriptedBroca::new(Arc::new(move |_, request| {
                let answer = record.lock().unwrap().answer(&request);
                Box::pin(async move { answer })
            }));
            *runner.description.lock().unwrap() = json!({
                "majors":[{"version":"llm-runner/v1","ops":["session.send"]}],
                "capabilities":["delivery_order","send_status"]
            });
            *self.rt.work.dispatch_outcome_override.lock().unwrap() = None;
            self.rt.work.set_llm_runner_consumer_for_test(
                runner.consumer_with_store(Arc::clone(&self.rt.store)),
            );
            if policy {
                let clock = Arc::clone(&self.clock);
                self.rt
                    .work
                    .set_catalog_policy(Arc::new(CatalogPolicy::with_clock(
                        Arc::new(Trust(Arc::clone(&self.trust))),
                        CatalogContinuationTexts::standard(),
                        move || clock.load(Ordering::Relaxed),
                    )));
            }
        }

        /// Only the store and the runner outlive the process.
        fn restart(&mut self) {
            self.restart_with(true);
        }

        fn restart_with(&mut self, policy: bool) {
            self.rt = Arc::new(ManagerRuntime::new_for_tests(
                Arc::clone(&self.rt.store),
                self.rt.core_ctx.connection_file.clone(),
                self.rt.core_ctx.sqlite_path.clone(),
                self.rt.core_ctx.project_root.clone(),
            ));
            self.connect(policy);
        }

        fn script(&self, next: impl IntoIterator<Item = Next>) {
            self.record.lock().unwrap().next.extend(next);
        }

        async fn prompt(&self, effect: &str) {
            send_refusal_prompt(&self.rt, TASK, effect, false).await;
        }

        /// A prompt that has no use from `expires_at` on, by the policy's clock.
        async fn prompt_until(&self, effect: &str, expires_at: i64) {
            self.rt
                .dispatch_effect(
                    BROCA_SUBSTRATE_OWNER,
                    EffectDispatchInput {
                        effect_id: effect.into(),
                        task_id: Some(TASK.into()),
                        effect_type: "prompt_session".into(),
                        target_session: Some(SESSION.into()),
                        owner_provider: BROCA_SUBSTRATE_OWNER.into(),
                        transport: None,
                        payload: json!({"target_session_id":SESSION,"expires_at_ms":expires_at,
                            "parts":[{"type":"text","text":WORDS}]}),
                        reconcile_deadline: None,
                    },
                )
                .await
                .unwrap();
        }

        async fn drive(&self, after: i64) {
            self.clock.fetch_add(after, Ordering::Relaxed);
            self.rt
                .work
                .drive_worker_catalog(self.rt.work_context().ports)
                .await;
        }

        /// The runner refuses a queued send when its turn is due, and names the run.
        fn refuse_queued(&self, send: &str, run: &str) {
            let mut record = self.record.lock().unwrap();
            record.statuses.insert(
                send.into(),
                json!({"state":"not_delivered","reason":"catalog_withdrawn","run_id":run,
                    "submission_id":format!("sub-{send}")}),
            );
            let mut status = stopped(None, None);
            status["run_id"] = json!(run);
            record.runs.insert(run.into(), status);
        }

        async fn follow(&self) {
            let consumer = self
                .rt
                .work
                .llm_runner_consumer_for_session(SESSION)
                .await
                .unwrap();
            self.rt
                .work
                .llm_runner_effect_executor(consumer)
                .follow_queued_sends(SESSION)
                .await
                .unwrap();
        }

        /// End `run` as given, then let core see it as a status poll does.
        async fn run_ends(&self, run: &str, mut status: Value) {
            status["run_id"] = json!(run);
            self.record
                .lock()
                .unwrap()
                .runs
                .insert(run.into(), status.clone());
            self.see(run).await;
        }

        async fn see(&self, run: &str) {
            let status = self.record.lock().unwrap().runs[run].clone();
            let snapshot = crate::llm_runner_consumer::decode_run_status_reply_for_test(status);
            assert!(
                self.rt
                    .work
                    .handle_broca_terminal_status(
                        self.rt.work_context().ports,
                        &self.task(),
                        SESSION,
                        BROCA_SUBSTRATE_OWNER,
                        &snapshot,
                        now_ms(),
                    )
                    .await,
                "the stop is handled here, never by the ordinary recovery"
            );
        }

        fn edit_state(
            &self,
            edit: impl FnOnce(&mut crate::llm_runner_consumer::LlmRunnerRunState),
        ) {
            let mut state = parse_llm_runner_run_state(&self.task());
            edit(&mut state);
            self.rt
                .store
                .set_task_substrate_run_json(
                    TASK,
                    Some(&serde_json::to_string(&state).unwrap()),
                    now_ms(),
                )
                .unwrap();
        }

        fn task(&self) -> ManagerTaskRecord {
            self.rt.store.get_task(TASK).unwrap().unwrap()
        }

        fn state(&self) -> Option<String> {
            self.task().task_state
        }

        fn sends(&self) -> Vec<Value> {
            self.record.lock().unwrap().sends.clone()
        }

        fn send_ids(&self) -> Vec<String> {
            self.sends()
                .iter()
                .map(|send| send["send_id"].as_str().unwrap().to_owned())
                .collect()
        }

        fn turn_hold(&self) -> Option<crate::llm_runner_consumer::catalog_policy::CatalogHold> {
            read_turn(&self.task())
                .and_then(|turn| turn.held)
                .map(|held| held.hold)
        }

        /// The worker's turn `run-1` starts and stops after one step.
        async fn stopped_turn(&self) {
            self.prompt("work").await;
            self.run_ends("run-1", stopped(Some(1), None)).await;
        }
    }

    fn words(send: &Value) -> String {
        send["prompt"].to_string()
    }

    fn is_continuation(send: &Value) -> bool {
        let sent = send.to_string();
        sent.contains("model list was withdrawn while you worked") && !sent.contains(WORDS)
    }

    async fn launch(rig: &Rig) -> DispatchOutcome {
        let task = rig.task();
        rig.rt
            .store
            .update_task_state(
                TASK,
                &TaskStateUpdate {
                    task_state: Some("starting".into()),
                    ..Default::default()
                },
                task.row_version,
                now_ms(),
            )
            .unwrap();
        rusqlite::Connection::open(&rig.rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE manager_task SET started_at=NULL,initial_prompt_json=?2 WHERE background_task_id=?1",
                rusqlite::params![TASK, json!({"parts":[{"type":"text","text":WORDS}]}).to_string()],
            )
            .unwrap();
        let plan = crate::fetch_plan::plan::build_plan(&mason_plan_spec()).unwrap();
        rig.rt
            .work
            .dispatch_initial_effect(
                rig.rt.work_context().ports,
                TASK,
                SESSION,
                BROCA_SUBSTRATE_OWNER,
                format!("initial-prompt-{TASK}"),
                json!({
                    "target_session_id":SESSION,
                    "parts":[{"type":"text","text":WORDS}],
                    crate::llm_runner_consumer::SESSION_SEND_FRAME_KEY:true,
                    crate::llm_runner_consumer::SEND_PLAN_KEY:{"plan":plan.value,
                        "identity":plan.identity,"composition_digest":plan.composition_digest}
                }),
            )
            .await
            .unwrap()
    }

    /// The request without the one field a successor may change.
    fn without_id(send: &Value) -> Value {
        let mut send = send.clone();
        send.as_object_mut().unwrap().remove("send_id");
        send
    }

    #[tokio::test]
    async fn a_refused_brief_stays_starting_past_its_deadline_and_a_restart() {
        let mut rig = Rig::new();
        rig.script([Next::Refuse]);
        let outcome = launch(&rig).await;
        assert!(
            matches!(outcome, DispatchOutcome::Deferred { .. }),
            "{outcome:?}"
        );
        let progress: Value = serde_json::from_str(&rig.task().progress_json.unwrap()).unwrap();
        assert_eq!(
            progress["initialPromptSendFailures"]["catalog_withdrawn"]["class"], "transient",
            "a held brief is not a failed launch"
        );
        *rig.trust.lock().unwrap() = CatalogTrust::Unavailable;
        rig.drive(HALF_MINUTE).await;
        rusqlite::Connection::open(&rig.rt.core_ctx.sqlite_path)
            .unwrap()
            .execute(
                "UPDATE effect_intent SET reconcile_deadline=1,next_reconcile_at=1",
                [],
            )
            .unwrap();
        rig.rt.run_reconcile_tick().await;
        rig.restart();
        rig.rt.run_reconcile_tick().await;
        // The task was created long ago, so a brief that couldn't be delivered for any other
        // reason would fail the launch in this recovery pass.
        let recovered = rig
            .rt
            .work
            .recover_one_settled_create(rig.rt.work_context().ports, &rig.task())
            .await;
        assert!(!recovered);
        assert_eq!(rig.state().as_deref(), Some("starting"));
        let effect = format!("initial-prompt-{TASK}");
        let intent = rig.rt.store.get_intent(&effect).unwrap().unwrap();
        assert!(
            !matches!(
                intent.status,
                EffectStatus::Terminal | EffectStatus::Superseded | EffectStatus::Completed
            ),
            "{intent:?}"
        );
        assert_eq!(rig.state().as_deref(), Some("starting"));
        let relaunch = rig
            .rt
            .work
            .dispatch_initial_prompt(
                rig.rt.work_context().ports,
                &rig.task(),
                SESSION,
                BROCA_SUBSTRATE_OWNER,
            )
            .await;
        assert!(matches!(relaunch, InitialPromptOutcome::RetryLater));
        assert_eq!(rig.sends().len(), 1);

        *rig.trust.lock().unwrap() = CatalogTrust::Verified { id: "new".into() };
        rig.drive(60_000).await;
        rig.drive(60_000).await;
        rig.drive(60_000).await;
        let sends = rig.sends();
        assert_eq!(sends.len(), 2);
        assert_eq!(
            sends[0], sends[1],
            "nothing was recorded, so the ID is free"
        );
        let intent = rig.rt.store.get_intent(&effect).unwrap().unwrap();
        assert_eq!(intent.status, EffectStatus::Completed);
        assert!(held_inputs(&rig.task()).is_empty());
    }

    #[tokio::test]
    async fn a_queued_brief_refused_twice_is_sent_whole_under_a_third_id() {
        let mut rig = Rig::new();
        rig.script([Next::Queue, Next::Queue]);
        launch(&rig).await;
        // The queued brief already let the task start running.
        let task = rig.task();
        rig.rt
            .store
            .update_task_state(
                TASK,
                &TaskStateUpdate {
                    task_state: Some("running".into()),
                    started_at: Some(now_ms()),
                    ..Default::default()
                },
                task.row_version,
                now_ms(),
            )
            .unwrap();
        let effect = format!("initial-prompt-{TASK}");
        rig.refuse_queued(&effect, "run-refused-1");
        rig.follow().await;
        assert_eq!(rig.sends().len(), 1);
        let held = held_inputs(&rig.task()).remove(0);
        let successor = held.recorded.send_id.clone();
        assert_ne!(successor, effect);
        assert_eq!(
            held.catalog.unwrap().original.unwrap().send_id,
            effect,
            "the first request is kept beside its successor"
        );

        rig.drive(HALF_MINUTE).await;
        assert_eq!(rig.send_ids(), [effect.as_str(), successor.as_str()]);
        rig.refuse_queued(&successor, "run-refused-2");
        rig.restart();
        rig.drive(60_000).await;
        rig.drive(60_000).await;
        rig.drive(60_000).await;
        let ids = rig.send_ids();
        assert_eq!(ids.len(), 3, "{ids:?}");
        assert!(ids[2] != ids[0] && ids[2] != ids[1]);
        let sends = rig.sends();
        assert!(sends[0]["plan"].is_object());
        assert_eq!(without_id(&sends[0]), without_id(&sends[1]));
        assert_eq!(without_id(&sends[0]), without_id(&sends[2]));
        assert!(!sends.iter().any(is_continuation));
        assert_eq!(rig.state().as_deref(), Some("running"));
    }

    #[tokio::test]
    async fn a_queued_prompt_waits_for_the_catalog_under_a_growing_ordinal() {
        let rig = Rig::new();
        rig.script([Next::Queue, Next::Queue]);
        rig.prompt("later").await;
        rig.refuse_queued("later", "run-refused-1");
        rig.follow().await;
        rig.follow().await;
        rig.drive(HALF_MINUTE - 1).await;
        rig.rt.run_reconcile_tick().await;
        assert_eq!(rig.sends().len(), 1, "it is not rearmed at once");
        let first = held_inputs(&rig.task()).remove(0);
        assert_eq!(first.catalog.as_ref().unwrap().ordinal, 1);
        rig.drive(1).await;
        assert_eq!(rig.send_ids(), ["later", first.recorded.send_id.as_str()]);

        rig.refuse_queued(&first.recorded.send_id, "run-refused-2");
        rig.drive(15_000).await;
        let second = held_inputs(&rig.task()).remove(0);
        let held = second.catalog.unwrap();
        assert_eq!(held.ordinal, 2);
        assert_eq!(held.hold.backoff_step(), 1);
        assert_eq!(held.original.unwrap().send_id, "later");

        // An answer about the first send again changes nothing about the later one.
        let before = rig.task().progress_json;
        rig.see("run-refused-1").await;
        assert_eq!(rig.task().progress_json, before);
        rig.drive(59_999).await;
        assert_eq!(rig.sends().len(), 2);
        rig.drive(1).await;
        assert_eq!(rig.send_ids()[2], second.recorded.send_id);
        assert!(held_inputs(&rig.task()).is_empty());
    }

    #[tokio::test]
    async fn an_answer_about_the_refused_send_does_not_end_the_hold_of_its_successor() {
        let rig = Rig::new();
        rig.script([Next::Queue, Next::Queue]);
        rig.prompt("later").await;
        rig.refuse_queued("later", "run-refused-1");
        rig.follow().await;
        rig.drive(HALF_MINUTE).await;
        let successor = rig.send_ids().pop().unwrap();
        assert_ne!(successor, "later");

        // Core's process ended after it stored the refusal of the first send and before it
        // took that send off its list of queued ones. The runner has since lost the record
        // of how the first send ended. When someone else's turn stops, core asks about every
        // send it still lists, the first one included.
        rig.record
            .lock()
            .unwrap()
            .statuses
            .insert("later".into(), json!({"state":"unknown"}));
        rig.edit_state(|state| {
            state.queued_send_ids.push("later".into());
            state.latest_run_id = Some("run-theirs".into());
            state.run_causes.insert(
                "run-theirs".into(),
                crate::llm_runner_consumer::LlmRunnerRunCause::Host,
            );
        });
        rig.run_ends("run-theirs", stopped(Some(1), None)).await;
        let held = held_inputs(&rig.task());
        assert_eq!(held.len(), 1, "the prompt is still kept");
        assert_eq!(held[0].recorded.send_id, successor);

        // The runner refuses the successor too, so the prompt waits its next, longer step.
        rig.refuse_queued(&successor, "run-refused-2");
        rig.see("run-theirs").await;
        let held = held_inputs(&rig.task()).remove(0).catalog.unwrap();
        assert_eq!(held.hold.backoff_step(), 1);
        assert_eq!(held.original.unwrap().send_id, "later");
        rig.drive(60_000).await;
        let sends = rig.sends();
        assert_eq!(sends.len(), 3, "{:?}", rig.send_ids());
        assert_eq!(without_id(&sends[0]), without_id(&sends[2]));
        assert!(held_inputs(&rig.task()).is_empty());
    }

    #[tokio::test]
    async fn a_prompt_that_expired_while_held_is_dropped_and_the_next_one_goes_out() {
        let rig = Rig::new();
        rig.script([Next::Refuse, Next::Refuse]);
        let released_at = rig.clock.load(Ordering::Relaxed) + HALF_MINUTE;
        rig.prompt_until("short-lived", released_at).await;
        rig.prompt("later").await;
        assert_eq!(held_inputs(&rig.task()).len(), 2);
        rig.drive(HALF_MINUTE).await;
        assert_eq!(rig.send_ids(), ["short-lived", "later", "later"]);
        assert!(held_inputs(&rig.task()).is_empty());
        let expired = rig.rt.store.get_intent("short-lived").unwrap().unwrap();
        assert_eq!(expired.status, EffectStatus::Terminal);
    }

    #[tokio::test]
    async fn a_stopped_turn_gets_one_continuation_and_spends_no_allowance() {
        let rig = Rig::new();
        rig.stopped_turn().await;
        let held = rig.task();
        for _ in 0..3 {
            rig.see("run-1").await;
        }
        assert_eq!(rig.task().progress_json, held.progress_json, "idempotent");
        assert_eq!(broca_provider_retry(&held).attempts, 0);
        assert_eq!(
            broca_interrupt_resume_state(held.progress_json.as_deref()).count,
            0
        );
        assert_eq!(rig.sends().len(), 1);

        // Refused in the call, from the queue and in the call again, then taken.
        rig.script([Next::Refuse, Next::Queue, Next::Refuse]);
        rig.drive(HALF_MINUTE).await;
        rig.drive(60_000).await;
        let queued = rig.send_ids().pop().unwrap();
        rig.refuse_queued(&queued, "run-refused");
        rig.drive(15_000).await;
        rig.drive(120_000).await;
        assert_eq!(rig.sends().len(), 4);
        rig.drive(240_000).await;
        rig.drive(900_000).await;
        rig.drive(900_000).await;
        let sends = rig.sends();
        assert_eq!(sends.len(), 5, "{:?}", rig.send_ids());
        assert!(sends[1..].iter().all(is_continuation), "{sends:#?}");
        let ids = rig.send_ids();
        assert_eq!(ids[1], ids[2], "a refused call leaves its ID free");
        assert_ne!(ids[2], ids[3], "a refused queue place spends it");
        assert_eq!(ids[3], ids[4]);
        assert_eq!(
            sends[4]["model"], sends[0]["model"],
            "the session's own settings"
        );
        let task = rig.task();
        assert_eq!(task.task_state.as_deref(), Some("running"));
        assert_eq!(broca_provider_retry(&task).attempts, 0);
        assert_eq!(
            broca_interrupt_resume_state(task.progress_json.as_deref()).count,
            0
        );
        assert_eq!(rig.turn_hold().unwrap().state(), CatalogHoldState::Episode);
    }

    #[tokio::test]
    async fn a_stop_with_an_unreadable_receipt_sends_nothing_until_it_is_read() {
        for delivered in [true, false] {
            let mut rig = Rig::new();
            rig.prompt("work").await;
            rig.record.lock().unwrap().unreadable.push("work".into());
            rig.run_ends("run-1", stopped(Some(0), None)).await;
            rig.restart();
            rig.see("run-1").await;
            rig.drive(HALF_MINUTE).await;
            rig.drive(900_000).await;
            assert_eq!(rig.sends().len(), 1);
            assert_eq!(rig.state().as_deref(), Some("running"));
            assert!(rig.turn_hold().is_none(), "an open receipt is not a hold");

            rig.record.lock().unwrap().unreadable.clear();
            if !delivered {
                rig.refuse_queued("work", "run-1");
            }
            rig.see("run-1").await;
            rig.drive(HALF_MINUTE).await;
            rig.drive(900_000).await;
            let sends = rig.sends();
            assert_eq!(sends.len(), 2, "delivered={delivered}");
            assert_eq!(is_continuation(&sends[1]), delivered);
            assert_eq!(words(&sends[1]).contains(WORDS), !delivered);
        }
    }

    #[tokio::test]
    async fn an_unrecorded_and_an_unknown_admission_stop_with_their_own_messages() {
        for recorded in [true, false] {
            let rig = Rig::new();
            rig.prompt("work").await;
            if recorded {
                rig.record
                    .lock()
                    .unwrap()
                    .statuses
                    .insert("work".into(), json!({"state":"unknown"}));
            } else {
                rig.edit_state(|state| {
                    state.run_sends.clear();
                    state.queued_send_ids.clear();
                });
            }
            rig.run_ends("run-1", stopped(Some(0), None)).await;
            let task = rig.task();
            assert_eq!(task.task_state.as_deref(), Some("error"));
            assert_eq!(task.terminal_reason.as_deref(), Some("session_error"));
            let detail = task.last_error.unwrap();
            assert!(detail.contains("catalog_withdrawn"), "{detail}");
            assert_eq!(
                detail.contains("the admitting turn is not recorded"),
                !recorded,
                "{detail}"
            );
            rig.drive(900_000).await;
            assert_eq!(rig.sends().len(), 1);
        }
    }

    #[tokio::test]
    async fn the_continuation_goes_first_and_alone_even_after_its_own_refusal() {
        let mut rig = Rig::new();
        rig.prompt("work").await;
        rig.script([Next::Queue]);
        rig.prompt("next").await;
        rig.record
            .lock()
            .unwrap()
            .runs
            .insert("run-1".into(), stopped(Some(1), None));
        rig.refuse_queued("next", "run-refused");
        rig.follow().await;
        rig.see("run-1").await;
        assert_eq!(rig.sends().len(), 2);

        rig.script([Next::Refuse]);
        rig.drive(HALF_MINUTE).await;
        assert_eq!(rig.sends().len(), 3, "{:?}", rig.send_ids());
        rig.restart();
        rig.drive(HALF_MINUTE).await;
        assert_eq!(rig.sends().len(), 3, "the released input still waits");
        rig.drive(60_000).await;
        rig.drive(60_000).await;
        let sends = rig.sends();
        assert_eq!(sends.len(), 5, "{:?}", rig.send_ids());
        assert!(is_continuation(&sends[2]) && is_continuation(&sends[3]));
        assert!(words(&sends[4]).contains(WORDS));
        assert!(!sends[4].to_string().contains("model list was withdrawn"));
    }

    #[tokio::test]
    async fn a_continuation_that_ends_otherwise_is_not_repeated_and_frees_the_input() {
        for unknown in [true, false] {
            let rig = Rig::new();
            rig.prompt("work").await;
            rig.script([Next::Queue]);
            rig.prompt("next").await;
            rig.refuse_queued("next", "run-refused");
            rig.follow().await;
            rig.run_ends("run-1", stopped(Some(1), None)).await;
            rig.script([if unknown {
                Next::Queue
            } else {
                Next::RefuseOtherwise
            }]);
            rig.drive(HALF_MINUTE).await;
            let continuation = rig.send_ids()[2].clone();
            if unknown {
                rig.record
                    .lock()
                    .unwrap()
                    .statuses
                    .insert(continuation.clone(), json!({"state":"unknown"}));
            }
            rig.drive(15_000).await;
            rig.drive(15_000).await;
            rig.drive(900_000).await;
            rig.see("run-1").await;
            rig.drive(900_000).await;
            let sends = rig.sends();
            assert_eq!(sends.len(), 4, "{:?}", rig.send_ids());
            assert_eq!(
                sends.iter().filter(|send| is_continuation(send)).count(),
                1,
                "unknown={unknown}"
            );
            assert!(words(&sends[3]).contains(WORDS));
            assert_eq!(rig.state().as_deref(), Some("running"));
        }
    }

    #[tokio::test]
    async fn a_zero_step_successor_waits_its_step_and_progress_starts_a_new_episode() {
        for steps in [0, 1] {
            let mut rig = Rig::new();
            rig.prompt("work").await;
            rig.run_ends("run-1", stopped(Some(1), Some("model_list_replaced")))
                .await;
            // The first replacement of an episode is checked, and continued, at once.
            rig.drive(0).await;
            assert_eq!(rig.sends().len(), 2);
            rig.restart();
            rig.run_ends("run-2", stopped(Some(steps), Some("model_list_replaced")))
                .await;
            rig.drive(0).await;
            if steps == 0 {
                assert_eq!(rig.sends().len(), 2, "the same episode waits its step");
                assert_eq!(rig.turn_hold().unwrap().backoff_step(), 1);
                rig.drive(60_000).await;
            }
            let sends = rig.sends();
            assert_eq!(sends.len(), 3, "steps={steps}");
            let mut ids = rig.send_ids();
            assert!(is_continuation(&sends[1]) && is_continuation(&sends[2]));
            ids.sort();
            ids.dedup();
            assert_eq!(ids.len(), 3, "every wire ID is distinct");
        }
    }

    #[tokio::test]
    async fn a_turn_nobody_here_started_gets_nothing_and_a_later_one_supersedes() {
        // The runner ran a turn for someone else and it stopped the same way.
        let rig = Rig::new();
        rig.script([Next::Queue]);
        rig.prompt("next").await;
        rig.edit_state(|state| {
            state.latest_run_id = Some("run-theirs".into());
            state.run_causes.insert(
                "run-theirs".into(),
                crate::llm_runner_consumer::LlmRunnerRunCause::Host,
            );
        });
        rig.refuse_queued("next", "run-refused");
        rig.follow().await;
        rig.run_ends("run-theirs", stopped(Some(1), None)).await;
        rig.drive(HALF_MINUTE).await;
        assert_eq!(rig.sends().len(), 2);
        assert!(!rig.sends().iter().any(is_continuation));

        // A later turn that is not ours ends the continuation, not the held prompt. The
        // worker's owner paused it meanwhile, which only defers.
        let mut rig = Rig::new();
        rig.prompt("work").await;
        rig.script([Next::Queue]);
        rig.prompt("next").await;
        rig.refuse_queued("next", "run-refused");
        rig.follow().await;
        rig.run_ends("run-1", stopped(Some(1), None)).await;
        assert!(rig
            .rt
            .store
            .record_task_pause(TASK, "ses_broca_parent", "hold", None, now_ms())
            .unwrap());
        rig.drive(HALF_MINUTE).await;
        rig.edit_state(|state| state.active_run_id = Some("run-theirs".into()));
        rig.restart();
        rig.drive(900_000).await;
        assert_eq!(rig.sends().len(), 2, "nothing goes out while it is paused");
        rig.rt
            .store
            .end_task_pause(TASK, "resumed", now_ms())
            .unwrap();
        rig.drive(900_000).await;
        rig.drive(900_000).await;
        let sends = rig.sends();
        assert_eq!(sends.len(), 3, "{:?}", rig.send_ids());
        assert!(!sends.iter().any(is_continuation));
    }

    #[tokio::test]
    async fn a_pause_alone_only_defers_the_continuation() {
        let rig = Rig::new();
        rig.stopped_turn().await;
        let held = rig.turn_hold();
        assert!(held.is_some());
        rig.rt
            .store
            .record_task_pause(TASK, "ses_broca_parent", "hold", None, now_ms())
            .unwrap();
        rig.drive(900_000).await;
        assert_eq!(rig.sends().len(), 1);
        assert_eq!(
            rig.turn_hold(),
            held,
            "no trust check changes a paused hold"
        );
        rig.rt
            .store
            .end_task_pause(TASK, "resumed", now_ms())
            .unwrap();
        rig.drive(900_000).await;
        rig.drive(900_000).await;
        assert_eq!(rig.sends().len(), 2);
        assert!(is_continuation(&rig.sends()[1]));
    }

    #[tokio::test]
    async fn cancelling_the_worker_retires_its_held_prompts_and_continuation() {
        let mut rig = Rig::new();
        rig.prompt("work").await;
        rig.script([Next::Queue]);
        rig.prompt("next").await;
        rig.refuse_queued("next", "run-refused");
        rig.follow().await;
        rig.run_ends("run-1", stopped(Some(1), None)).await;
        assert_eq!(
            rig.rt
                .work
                .task_lifecycle_cancel_op(
                    rig.rt.owned_work_ports(),
                    json!({"backgroundTaskId":TASK})
                )
                .await
                .unwrap()["ok"],
            true
        );
        rig.drive(900_000).await;
        rig.restart();
        rig.drive(900_000).await;
        rig.rt.run_reconcile_tick().await;
        assert_eq!(rig.sends().len(), 2);
        assert!(held_inputs(&rig.task()).is_empty());
    }

    #[tokio::test]
    async fn without_a_reader_nothing_is_classified_and_a_recorded_hold_stays() {
        let mut rig = Rig::new();
        rig.stopped_turn().await;
        rig.restart_with(false);
        rig.see("run-1").await;
        rig.drive(900_000).await;
        rig.rt.run_reconcile_tick().await;
        assert_eq!(rig.sends().len(), 1);
        assert_eq!(broca_provider_retry(&rig.task()).attempts, 0);
        assert_eq!(rig.state().as_deref(), Some("running"));
        rig.restart();
        rig.drive(900_000).await;
        rig.drive(900_000).await;
        assert_eq!(rig.sends().len(), 2);

        let mut rig = Rig::new();
        rig.restart_with(false);
        rig.script([Next::Refuse]);
        rig.prompt("work").await;
        assert!(held_inputs(&rig.task()).is_empty());
        assert!(slot_prompt(&rig.task()).is_none(), "refused as before");
    }

    #[tokio::test]
    async fn a_stop_that_waits_for_someone_else_is_not_held() {
        let rig = Rig::new();
        rig.prompt("work").await;
        let mut status = stopped(Some(1), None);
        status["awaits"]["party"] = json!("provider");
        rig.run_ends("run-1", status).await;
        assert!(rig.turn_hold().is_none());
        assert!(read_turn(&rig.task()).is_none_or(|turn| turn.unverified.is_none()));
        assert_eq!(
            broca_provider_retry(&rig.task()).attempts,
            1,
            "the ordinary recovery takes the stop over"
        );
    }

    /// Nothing would ever release a hold, so the ordinary recovery takes a stop over,
    /// also after the continuation of a turn that was held before.
    #[tokio::test]
    async fn without_a_trust_file_a_stopped_turn_gets_the_ordinary_retry() {
        for (held_before, queued) in [(false, false), (true, false), (true, true)] {
            let case = format!("held_before={held_before}, queued={queued}");
            let rig = Rig::new();
            if held_before {
                rig.stopped_turn().await;
                *rig.trust.lock().unwrap() = CatalogTrust::Absent;
                rig.script([if queued { Next::Queue } else { Next::Refuse }]);
                rig.drive(HALF_MINUTE).await;
                let sends = rig.sends();
                assert_eq!(sends.len(), 2, "{case}");
                assert!(is_continuation(&sends[1]), "{case}");
                if queued {
                    let continuation = rig.send_ids().pop().unwrap();
                    rig.refuse_queued(&continuation, "run-refused");
                    rig.drive(15_000).await;
                }
                assert!(rig.turn_hold().is_none(), "{case}");
                assert_eq!(broca_provider_retry(&rig.task()).attempts, 0, "{case}");
                rig.see("run-1").await;
            } else {
                *rig.trust.lock().unwrap() = CatalogTrust::Absent;
                rig.stopped_turn().await;
            }
            assert!(rig.turn_hold().is_none(), "{case}");
            assert_eq!(broca_provider_retry(&rig.task()).attempts, 1, "{case}");
        }
    }

    #[tokio::test]
    async fn without_a_trust_file_a_refused_prompt_is_not_held() {
        for held_before in [false, true] {
            let rig = Rig::new();
            if held_before {
                rig.script([Next::Refuse]);
                rig.prompt("work").await;
                assert_eq!(held_inputs(&rig.task()).len(), 1);
            }
            *rig.trust.lock().unwrap() = CatalogTrust::Absent;
            rig.script([Next::Refuse]);
            if held_before {
                rig.drive(HALF_MINUTE).await;
                assert_eq!(rig.sends().len(), 2, "the held prompt goes out once more");
            } else {
                rig.prompt("work").await;
            }
            assert!(held_inputs(&rig.task()).is_empty());
            assert!(slot_prompt(&rig.task()).is_none(), "refused as before");
        }
    }
}

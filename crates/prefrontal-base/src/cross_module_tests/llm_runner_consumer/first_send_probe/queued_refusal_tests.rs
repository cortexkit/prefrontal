use crate::llm_runner_consumer::first_send_probe::*;
use crate::llm_runner_consumer::*;
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::store::ManagerTaskStore;
use serde_json::json;

#[tokio::test]
async fn vault_wait_first_prompt_keeps_the_plan_and_pauses_both_retry_cycles() {
    first_prompt_keeps_its_plan(None).await;
}

#[tokio::test]
async fn spending_wait_first_prompt_keeps_the_plan_and_retries_with_a_new_send() {
    for (reason, code, duration) in [
        ("spend_check", "spend_check_unavailable", 60_000),
        ("spending_unsettled", "spending_unsettled", 30_000),
    ] {
        first_prompt_keeps_its_plan(Some((reason, code, duration))).await;
    }
}

async fn first_prompt_keeps_its_plan(spending_wait: Option<(&str, &str, i64)>) {
    use crate::llm_runner_consumer::send_terminal_0853_tests::vault_wait_v1_tests as vault;
    use prefrontal_core::effects::RecordIntentInput;
    use test_broca::{Answer, FirstSendBroca};

    let scratch = prefrontal_test_support::ScratchDir::new("vault-first-send");
    let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
    let id = "bg_scope_refusal";
    let effect = "initial-prompt-bg_scope_refusal";
    let wait_ms = spending_wait.map_or(300_000, |(_, _, duration)| duration);
    let mut task = store.get_task(id).unwrap().unwrap();
    task.agent = Some("mason".into());
    let wait = |mut answer: serde_json::Value| {
        if let Some((reason, _, duration)) = spending_wait {
            let since_ms = answer["send_awaits"]["since_ms"].as_i64().unwrap();
            answer["send_awaits"]["reason"] = json!(reason);
            answer["send_awaits"]["deadline_ms"] = json!(since_ms + duration);
        }
        answer
    };
    let [pending, status] = vault::pending().map(wait);
    let since = pending["send_awaits"]["since_ms"].as_i64().unwrap();
    let deadline = pending["send_awaits"]["deadline_ms"].as_i64().unwrap();
    task.started_at = Some(since - 10_000);
    store
        .record_routing_retry_effect(
            &RecordIntentInput {
                effect_id: effect.into(),
                task_id: Some(id.into()),
                effect_type: "prompt_session".into(),
                target_session: Some("worker".into()),
                owner_provider: prefrontal_core::manager::BROCA_SUBSTRATE_OWNER.into(),
                intent_epoch: 0,
                transport: Some("in_process".into()),
                payload_json: "{}".into(),
                reconcile_deadline: None,
            },
            "account_selection_refused",
            "{}",
            since,
            since,
        )
        .unwrap();
    let [_, mut terminal] = vault::not_delivered();
    if let Some((_, code, _)) = spending_wait {
        terminal["reason"] = json!(code);
    }
    let broca = FirstSendBroca::new(
        [],
        [Answer::Reply(status), Answer::Reply(terminal.clone())],
        None,
    );
    let executor = LlmRunnerEffectExecutor::new(
        broca.consumer(),
        store.clone(),
        scratch.path().to_owned(),
        Default::default(),
    );
    let plan = json!({"items":[]});
    let recorded = RecordedSend {
        send_id: effect.into(),
        request: json!({"send_id":effect,"prompt":"same words","plan":plan}).into(),
        project_root: Some(scratch.path().to_owned()),
        scope: None,
    };
    let mut state = LlmRunnerRunState {
        plan: Some(crate::fetch_plan::admission::PlanRecord {
            identity: "plan".into(),
            composition_digest: "plan".into(),
            send_id: effect.into(),
            baseline: None,
            granted_capabilities: vec![],
        }),
        last_send: Some(recorded.clone()),
        ..Default::default()
    };
    state.record_send_reply(
        effect,
        SendDelivery::Queue,
        serde_json::from_value(pending).unwrap(),
    );
    let mut probe = FirstSendProbe::default();
    assert_eq!(
        executor
            .settle_first_send(
                &task,
                &recorded,
                &plan,
                &mut state,
                &mut probe,
                deadline - 1
            )
            .await
            .unwrap(),
        FirstSendProbeOutcome::Waiting
    );
    assert_eq!(
        state
            .first_send_runner_wait()
            .unwrap()
            .wait
            .as_ref()
            .unwrap()
            .expires_at_ms(),
        deadline + 2_000
    );
    task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
    assert!(
        !crate::task_lifecycle::work_service::WorkService::broca_mason_plan_confirmation_expired(
            &task,
            deadline - 1
        )
    );
    assert_eq!(
        executor
            .settle_first_send(&task, &recorded, &plan, &mut state, &mut probe, deadline)
            .await
            .unwrap(),
        FirstSendProbeOutcome::Waiting
    );
    let live = store.get_task(id).unwrap().unwrap();
    let kept = refused_send::read_slot_prompt(&live)
        .unwrap()
        .refused_sends
        .remove(0);
    assert_eq!(
        kept.recorded.send_id,
        format!("{effect}-account-after-{}", vault::RUN)
    );
    let mut expected = recorded.request.as_ref().clone();
    expected["send_id"] = json!(kept.recorded.send_id);
    assert_eq!(kept.recorded.request.as_ref(), &expected);
    assert_eq!(kept.first_refused_at, deadline);
    assert_eq!(kept.attempts, 0);
    task.progress_json = live.progress_json.clone();
    task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
    assert!(
        !crate::task_lifecycle::work_service::WorkService::broca_mason_plan_confirmation_expired(
            &task,
            deadline + 300_000
        )
    );

    // The same facts may be read again before or after a restart.
    let mut state: LlmRunnerRunState =
        serde_json::from_str(task.substrate_run_json.as_ref().unwrap()).unwrap();
    let mut run = vault::run_error();
    if let Some((_, code, _)) = spending_wait {
        run["error"] = json!({"provider_code":code});
    }
    assert_eq!(
        executor
            .hold_ordered_admission(
                &live,
                "worker",
                effect,
                vault::RUN,
                &recorded,
                &mut state,
                &run["error"],
                deadline + 1
            )
            .unwrap(),
        Some(kept.retry_at)
    );
    state.record_admission_retry(&kept, kept.retry_at);
    assert_eq!(state.plan.as_ref().unwrap().send_id, kept.recorded.send_id);
    assert_eq!(
        state.first_send_runner_wait().unwrap().paused_ms,
        wait_ms + 1_000
    );

    let mut pending = wait(vault::pending()[0].clone());
    pending["send_awaits"]["since_ms"] = json!(kept.retry_at);
    pending["send_awaits"]["deadline_ms"] = json!(kept.retry_at + wait_ms);
    let wait = RunnerSendWait::from_pending(&pending).unwrap();
    state.observe_first_send_wait(&kept.recorded.send_id, Some(&wait), kept.retry_at);
    let mut terminal = terminal;
    terminal["run_id"] = json!("run-vault-2");
    let reply = serde_json::from_value(terminal).unwrap();
    let retry_at = executor
        .hold_vault_non_delivery(
            &live,
            "worker",
            effect,
            &kept.recorded,
            &mut state,
            &reply,
            wait.deadline_ms.unwrap(),
        )
        .unwrap()
        .unwrap();
    let second = refused_send::read_slot_prompt(&store.get_task(id).unwrap().unwrap())
        .unwrap()
        .refused_sends
        .remove(0);
    assert_eq!(second.attempts, 1);
    assert_eq!(second.first_refused_at, deadline);
    assert_eq!(
        second.recorded.send_id,
        format!("{effect}-account-after-run-vault-2")
    );
    assert_eq!(retry_at, wait.deadline_ms.unwrap() + 2_000);
    state.record_admission_retry(&second, retry_at);
    assert_eq!(
        state.first_send_runner_wait().unwrap().paused_ms,
        2 * wait_ms + 3_000
    );
    task.progress_json = None;
    task.substrate_run_json = Some(serde_json::to_string(&state).unwrap());
    assert!(
        !crate::task_lifecycle::work_service::WorkService::broca_mason_plan_confirmation_expired(
            &task,
            retry_at + 289_999
        )
    );
    assert!(
        crate::task_lifecycle::work_service::WorkService::broca_mason_plan_confirmation_expired(
            &task,
            retry_at + 290_000
        )
    );

    let run_id = "delivered-before-error";
    state.record_active_reply(effect, SendDelivery::Queue, run_id.into());
    state.observe_run(run_id, Some(HarnessRunObservation::Error));
    assert!(state.active_run_id.is_none());
    assert!(state.run_sends.contains_key(run_id));
    assert_eq!(
        executor
            .hold_ordered_admission(
                &live,
                "worker",
                effect,
                run_id,
                &recorded,
                &mut state,
                &run["error"],
                retry_at
            )
            .unwrap(),
        None,
        "a delivered run remains ineligible for replay after it stops being active"
    );
}

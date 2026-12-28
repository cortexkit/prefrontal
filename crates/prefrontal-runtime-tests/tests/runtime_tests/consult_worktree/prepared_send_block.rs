use super::consult::{repository_scope_broca, repository_scope_fixture, FakeRouteCooldownRecorder};
use crate::manager_runtime::ManagerRuntime;
use crate::routing_cooldown::{DecisionSurface, RouteSelectResult, SelectedRoute};
use crate::runtime_tests::spec_campaign::campaign_scaffolding::install_cancel_probe_script;
use prefrontal_core::consult::{
    ConsultKind, ConsultPhase, ConsultStore, LlmAttemptRecord, LlmAttemptState,
};
use serde_json::{json, Value};
use std::sync::Arc;

const BACKOFF_MS: [i64; 7] = [1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 64_000];

fn set_owner_online(rt: &ManagerRuntime, online: bool) {
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE agent SET residence_machine_id=?1,residence_harness=?2,
             residence_address_json=?3,residence_epoch=?4,residence_state=?5
             WHERE agent_id='repository-owner'",
            rusqlite::params![
                online.then_some("scope-machine"),
                online.then_some("opencode"),
                online.then_some(r#"{"version":1,"server":"srv","session":"parent"}"#),
                online.then_some(0),
                online.then_some("live"),
            ],
        )
        .unwrap();
}

fn reread(rt: &ManagerRuntime, attempt: &LlmAttemptRecord) -> LlmAttemptRecord {
    rt.store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap()
}

async fn drive(rt: &Arc<ManagerRuntime>, attempt: &LlmAttemptRecord) -> LlmAttemptRecord {
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), attempt, attempt.next_action_at)
        .await;
    reread(rt, attempt)
}

async fn assert_backoff(
    rt: &Arc<ManagerRuntime>,
    mut attempt: LlmAttemptRecord,
    delays: &[i64],
) -> LlmAttemptRecord {
    for &delay in delays {
        let next = drive(rt, &attempt).await;
        assert_eq!(next.state, LlmAttemptState::Prepared);
        assert_eq!(next.next_action_at - attempt.next_action_at, delay);
        attempt = next;
    }
    attempt
}

#[tokio::test]
async fn journaled_scope_block_backs_off_then_cancels_and_reroutes() {
    let (rt, attempt, _) =
        repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Merge, "delta");
    rt.store
        .record_repository_session_plan(&attempt.attempt_id, "{}")
        .unwrap();
    assert!(rt
        .store
        .record_attempt_pending_broca_request(&attempt.session_id, &attempt.send_id, "{}")
        .unwrap());
    set_owner_online(&rt, false);
    let broca = repository_scope_broca(false);
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));

    let waiting = assert_backoff(&rt, reread(&rt, &attempt), &BACKOFF_MS).await;
    let canceling = drive(&rt, &waiting).await;
    assert_eq!(canceling.state, LlmAttemptState::Canceling);
    assert!(broca.calls.lock().unwrap().is_empty());

    install_cancel_probe_script(&rt, None, None, canceling.next_action_at);
    rt.campaign
        .drive_canceling_consult_attempt(
            rt.owned_campaign_ports(),
            &canceling,
            canceling.next_action_at,
        )
        .await;
    let probing = reread(&rt, &canceling);
    rt.campaign
        .drive_canceling_consult_attempt(
            rt.owned_campaign_ports(),
            &probing,
            probing.cancel_grace_at.expect("cancel grace"),
        )
        .await;
    let failed = reread(&rt, &probing);
    assert_eq!(failed.state, LlmAttemptState::Failed);
    let snapshot = rt
        .store
        .get_consult_snapshot(&failed.consult_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        snapshot.attempts.len(),
        1,
        "cancel grace must not replay the blocked payload"
    );

    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    *recorder.select_result.lock().unwrap() = Some(Ok(RouteSelectResult {
        selected: SelectedRoute {
            model: Value::Null,
            route_key: "mock/next".into(),
            capacity_key: "mock/next".into(),
            prompt_params: json!({}),
        },
        decision_id: "scope-retry".into(),
        decision_surface: DecisionSurface::Legacy,
    }));
    let retry_rt = ManagerRuntime::new_with_cooldown_for_tests(
        rt.store.clone(),
        rt.core_ctx.project_root.join("conn.json"),
        rt.core_ctx.sqlite_path.clone(),
        rt.core_ctx.project_root.clone(),
        recorder.clone(),
    );
    let next = retry_rt
        .campaign
        .create_rerouted_sidekick_successor(retry_rt.campaign_ports(), &snapshot, &failed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.attempt_n, 2);
    assert!(recorder.select_calls.lock().unwrap()[0]
        .exclude_route_keys
        .contains(&"mock/model".to_string()));
}

#[tokio::test]
async fn prepared_send_proceeds_when_owner_scope_returns() {
    let (rt, attempt, payload) =
        repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Gather, "");
    let broca = repository_scope_broca(false);
    let consumer = broca.consumer_with_store(rt.store.clone());
    rt.repository_session_payload(
        &rt.core_ctx.project_root,
        &consumer,
        &attempt,
        &payload.to_string(),
    )
    .await
    .unwrap();
    rt.work.set_llm_runner_consumer_for_test(consumer);
    set_owner_online(&rt, false);

    let waiting = assert_backoff(&rt, reread(&rt, &attempt), &BACKOFF_MS).await;
    assert!(broca.scoped_calls.lock().unwrap().is_empty());
    set_owner_online(&rt, true);
    let sent = drive(&rt, &waiting).await;
    assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
    assert_eq!(
        broca
            .scoped_calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, request, _)| request["method"] == "session.send")
            .count(),
        1
    );
}

#[tokio::test]
async fn consult_scope_without_tools_waits_for_the_owning_head() {
    let (rt, attempt, broca) =
        super::seat_module_hooks::seat(ConsultKind::Verdict, ConsultPhase::Classify, "");
    set_owner_online(&rt, false);
    let waiting = drive(&rt, &attempt).await;
    assert_eq!(waiting.state, LlmAttemptState::Prepared);
    assert!(super::seat_module_hooks::sends(&broca).is_empty());
    assert!(prefrontal_campaign::consult::repository_session::needs_scope(&waiting));
    set_owner_online(&rt, true);
    let sent = drive(&rt, &waiting).await;
    assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
    let calls = broca.scoped_calls.lock().unwrap();
    let (_, request, _) = calls
        .iter()
        .find(|(_, request, _)| request["method"] == "session.send")
        .unwrap();
    assert!(request["params"].get("plan").is_none());
}

#[tokio::test]
async fn prepared_send_uses_receipt_written_while_registering_scope_without_reading_body() {
    let (rt, attempt, _) = repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Gather, "");
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER receipt_during_scope_setup AFTER INSERT ON session_scope
             WHEN NEW.attempt_session IS NOT NULL BEGIN
                 UPDATE llm_attempt SET registry_context_json=json_set(registry_context_json, '$.brocaSend',
                     json_object('sendId',send_id,'receipt',json_object('state','active','run_id','earlier-run')))
                 WHERE session_id=NEW.attempt_session;
             END;",
        )
        .unwrap();
    let broca = repository_scope_broca(false);
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    let body_reads = prefrontal_core_store::AlfonsoCoreStore::attempt_body_reads_for_test;
    let before = body_reads();
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), &attempt, attempt.next_action_at)
        .await;
    assert_eq!(
        body_reads() - before,
        0,
        "an already-admitted send does not load its frozen body"
    );
    assert_eq!(reread(&rt, &attempt).state, LlmAttemptState::Sent);
    assert!(broca.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn prepared_send_backs_off_until_runner_description_is_readable() {
    let (rt, attempt, payload) =
        repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Gather, "");
    let broca = repository_scope_broca(false);
    rt.repository_session_payload(
        &rt.core_ctx.project_root,
        &broca.consumer_with_store(rt.store.clone()),
        &attempt,
        &payload.to_string(),
    )
    .await
    .unwrap();
    broca
        .describe_replies
        .lock()
        .unwrap()
        .extend([b"not json".to_vec(), b"{\"result\":".to_vec()]);
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));

    let waiting = assert_backoff(&rt, reread(&rt, &attempt), &BACKOFF_MS[..2]).await;
    assert!(waiting.sent_at.is_none());
    let context: Value =
        serde_json::from_str(waiting.registry_context_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        context["preparedSendBlock"]["cause"]["code"],
        "runner_unavailable"
    );
    assert_eq!(context["preparedSendBlock"]["count"], 2);

    let sent = drive(&rt, &waiting).await;
    assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
    assert_eq!(sent.send_id, attempt.send_id);
    assert_eq!(
        broca
            .scoped_calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, request, _)| request["method"] == "session.send")
            .count(),
        1,
    );
}

#[tokio::test]
async fn missing_pinned_checkout_restarts_the_streak_and_fails_unsent_at_the_bound() {
    let (rt, attempt, _) = repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Gather, "");
    rt.store
        .record_repository_session_plan(&attempt.attempt_id, "{}")
        .unwrap();
    set_owner_online(&rt, false);
    let broca = repository_scope_broca(false);
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    let waiting = assert_backoff(&rt, reread(&rt, &attempt), &BACKOFF_MS[..3]).await;

    let missing = rt.core_ctx.project_root.join("missing-pinned-checkout");
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute(
        "UPDATE llm_attempt SET registry_context_json=json_set(registry_context_json,'$.gatherRoot',?2)
         WHERE attempt_id=?1",
        rusqlite::params![waiting.attempt_id, missing.to_str().unwrap()],
    ).unwrap();
    let waiting = assert_backoff(&rt, reread(&rt, &waiting), &BACKOFF_MS).await;
    let failed = drive(&rt, &waiting).await;
    assert_eq!(failed.state, LlmAttemptState::Failed);
    assert_eq!(failed.settled_at, Some(waiting.next_action_at));
    let error = failed
        .error_json
        .as_deref()
        .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
        .unwrap();
    assert_eq!(error["code"], "pinned_checkout_unavailable");
    assert!(broca.calls.lock().unwrap().is_empty());
}

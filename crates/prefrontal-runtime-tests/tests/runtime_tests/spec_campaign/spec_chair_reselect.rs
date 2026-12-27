// A spec merge chair whose account can't pay (no credit, no entitlement) moves to
// the same model on another account when routing chose the chair, and parks as
// before when the caller pinned it, when routing answers another model, or when
// the next account is spent too.

const CHAIR_API_KEY_ROUTE: &str = "anthropic-platform/claude-opus-5-5";
const CHAIR_SUBSCRIPTION_ROUTE: &str = "anthropic/claude-opus-5-5";
const CHAIR_RESELECT_DECISION: &str = "chair-reselect-decision";

/// A one-round spec campaign in merge whose chair is `CHAIR_API_KEY_ROUTE`:
/// frozen by round-0 seating (routing's choice) when `caller_pinned` is false,
/// or named by the caller in `effective_config_json` when it is true.
fn chair_merge_fixture(id: &str, caller_pinned: bool) -> (Arc<ManagerRuntime>, Arc<FakeRouteCooldownRecorder>) {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    // The tests drive the merge and harvest its replies directly. The refusal
    // harvest queues a consult drive that could otherwise harvest the rerun first.
    rt.campaign.consult.use_manual_drives_for_test();
    seed_spec_merge_shape(&rt, id, now_ms());
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    if caller_pinned {
        conn.execute(
            "UPDATE consult SET effective_config_json=?2 WHERE consult_id=?1",
            rusqlite::params![id, json!({"maxPanelSize": 5, "iqFloor": {"audit": 70, "designReview": 70, "diagnose": 80, "evaluate": 60, "explain": 50}, "gather": {"maxSteps": 80}, "synthesizer": {"model": CHAIR_API_KEY_ROUTE, "variant": "medium"}}).to_string()],
        )
        .unwrap();
    } else {
        conn.execute(
            "UPDATE panel_round SET selection_meta_json=?2 WHERE consult_id=?1 AND round=0",
            rusqlite::params![id, json!({"pins": {"synthesizer": {"model": CHAIR_API_KEY_ROUTE, "variant": "medium"}}}).to_string()],
        )
        .unwrap();
    }
    (rt, recorder)
}

/// Routing's answer to the chair consumer's select: `route` at medium effort.
fn chair_reselect_answer(route: &str) -> Result<crate::routing_cooldown::RouteSelectResult, String> {
    Ok(crate::routing_cooldown::RouteSelectResult {
        selected: crate::routing_cooldown::SelectedRoute {
            model: json!(route),
            route_key: route.into(),
            capacity_key: route.into(),
            prompt_params: json!({
                "runner": crate::runtime_tests::consult_worktree::consult::test_pin_runner(route),
                "variant": "medium",
            }),
        },
        decision_id: CHAIR_RESELECT_DECISION.into(),
        decision_surface: crate::routing_cooldown::DecisionSurface::V1,
    })
}

fn chair_merge_attempts(rt: &ManagerRuntime, id: &str) -> Vec<LlmAttemptRecord> {
    rt.store
        .get_consult_snapshot(id)
        .unwrap()
        .unwrap()
        .attempts
        .into_iter()
        .filter(|attempt| attempt.phase == ConsultPhase::Merge)
        .collect()
}

/// Send `attempt` and end its run with Broca's captured anthropic-platform
/// low-credit error (class permanent, `billing_exhausted`).
async fn refuse_chair_for_credit(rt: &Arc<ManagerRuntime>, attempt: &LlmAttemptRecord, at: i64) {
    rt.store
        .transition_llm_attempt(&attempt.attempt_id, prefrontal_core::consult::AttemptTrigger::SendAcknowledged, at)
        .unwrap();
    let error = crate::llm_runner_consumer::credential_refusal::low_credit_fixture_error();
    *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
        send_acknowledged: true,
        status: LlmRunnerStatusSnapshot { state: Some(LlmRunnerLineageRunState::Error), error: Some(error.clone()), ..Default::default() },
        read: empty_aggregator_read_snapshot(LlmRunnerLineageRunState::Error),
    });
    let sent = rt.store.get_llm_attempt(&attempt.attempt_id).unwrap().unwrap();
    assert!(rt.campaign.harvest_terminal_consult_attempt(rt.owned_campaign_ports(), &sent, &rt.core_ctx.project_root, None, at + 1).await);
    let failed = rt.store.get_llm_attempt(&attempt.attempt_id).unwrap().unwrap();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    let recorded: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(recorded["provider"], error, "the harvest keeps the provider's refusal");
}

async fn drive_chair_merge(rt: &Arc<ManagerRuntime>, id: &str) -> bool {
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    rt.campaign.spec_runtime_spec_drive_merge_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap()
}

#[tokio::test(start_paused = true)]
async fn review_model_wait_reselects_a_spec_merge_chair_without_repeating_the_review() {
    use cortexkit_role_routing::errors::{Refusal, RefusalCode};
    use crate::routing_wait::{RoutingWait, ACCOUNT_WAIT_RECHECK_MS};
    use std::sync::atomic::Ordering;

    let id = "ct_review_wait_spec_merge";
    let new = "anthropic/claude-sonnet-5-5";
    let (mut rt, recorder) = chair_merge_fixture(id, false);
    let (now, clock) = crate::runtime_tests::consult_worktree::consult::pause_consult_routing_clock(&mut rt);
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute("UPDATE consult SET fire_state='ready' WHERE consult_id=?1",[id]).unwrap();
    let before = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let fold = rt.store.get_campaign(id).unwrap().unwrap().spec_document_json;
    let reset = now + 6 * 86_400_000;
    recorder.timed_pin_rejections.lock().unwrap().insert(CHAIR_API_KEY_ROUTE.into(), ("quota_exhausted".into(), reset));
    *recorder.chair_select_result.lock().unwrap() = Some(Err(crate::routing_cooldown::v1_select_refusal_error(
        &Refusal::with(RefusalCode::NoRoute, "", &json!({
            "reason":"quota_or_cooldown", "reset_at_ms":now + ACCOUNT_WAIT_RECHECK_MS,
            "blockingCauses":[{"reason":"quota_exhausted","adequateRoutes":[{"routeKey":CHAIR_API_KEY_ROUTE,"resetAtMs":reset}]}],
        })),
    )));
    rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
    assert!(chair_merge_attempts(&rt, id).is_empty());
    let read = || RoutingWait::from_error_json(rt.store.consult_routing_wait(id).unwrap().as_deref()).unwrap();
    let wait = read();
    assert_eq!(wait.retry_at, now + ACCOUNT_WAIT_RECHECK_MS);
    assert_eq!(wait.deadline, i64::MAX);
    assert!(wait.review_hold.as_ref().unwrap().owner_notified);
    let key = format!("notify-spec-review-model-wait-{id}-{now}");
    let notice = crate::inbox::family_a::notice_lookup_for_tests(rt.store.as_ref(), &key).unwrap().unwrap();
    assert!(notice.payload_json.contains(&format!("Spec campaign {id} is waiting for a free model.")));
    clock.store(wait.retry_at, Ordering::SeqCst);
    rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
    assert_eq!(read().review_hold, wait.review_hold);
    assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), 2);
    assert!(chair_merge_attempts(&rt, id).is_empty());
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(new));
    clock.store(now + 2 * ACCOUNT_WAIT_RECHECK_MS, Ordering::SeqCst);
    rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
    let attempts = chair_merge_attempts(&rt, id);
    assert_eq!(attempts.len(), 1);
    assert_eq!(frozen_attempt_route_key(&attempts[0]).as_deref(), Some(new));
    assert!(rt.store.consult_routing_wait(id).unwrap().is_none());
    assert_eq!(before.member_verdicts, rt.store.get_consult_snapshot(id).unwrap().unwrap().member_verdicts);
    assert_eq!(rt.store.get_campaign(id).unwrap().unwrap().spec_document_json, fold);
}

/// The merge is parked with the text it always used for a chair that may not
/// move, naming the provider's refusal.
fn assert_chair_parked(rt: &ManagerRuntime, id: &str) {
    let ask = AskStore::get(rt.store.as_ref(), &spec_merge_exhausted_park_ask_id(id))
        .unwrap()
        .expect("the merge is parked for the owner");
    assert!(ask.question.contains("the synthesizer pin allows no other model"), "{}", ask.question);
    assert!(ask.question.contains("credit balance"), "{}", ask.question);
}

#[tokio::test]
async fn a_routing_chosen_chair_refused_for_credit_reruns_on_the_same_model_and_merges() {
    let id = "ct_chair_reselect_same_model";
    let (rt, recorder) = chair_merge_fixture(id, false);
    let now = now_ms();
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    assert_eq!(frozen_attempt_route_key(&first).as_deref(), Some(CHAIR_API_KEY_ROUTE));
    refuse_chair_for_credit(&rt, &first, now).await;
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE));

    assert!(drive_chair_merge(&rt, id).await, "the chair reruns");

    assert!(AskStore::get(rt.store.as_ref(), &spec_merge_exhausted_park_ask_id(id)).unwrap().is_none(), "no park");
    let attempts = chair_merge_attempts(&rt, id);
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    let rerun = attempts.iter().find(|attempt| attempt.attempt_id != first.attempt_id).unwrap();
    assert_eq!(rerun.attempt_n, 2);
    assert_eq!(frozen_attempt_route_key(rerun).as_deref(), Some(CHAIR_SUBSCRIPTION_ROUTE), "the same model on the subscription");
    let context = registry_context_of(rerun);
    assert_eq!(context["routeKey"], json!(CHAIR_SUBSCRIPTION_ROUTE));
    assert_eq!(context["decisionId"], json!(CHAIR_RESELECT_DECISION), "the rerun reports against the re-selection");
    let chair_selects = recorder.chair_select_calls.lock().unwrap().clone();
    assert_eq!(chair_selects.len(), 1, "routing is asked once");
    assert_eq!(chair_selects[0].pin, Some(json!({"model": "claude-opus-5-5", "variant": "medium"})));
    assert_eq!(chair_selects[0].pin_fallback, None);
    assert!(chair_selects[0].exclude_route_keys.iter().any(|route| route == CHAIR_API_KEY_ROUTE));
    let refusal = recorder
        .provider_outcome_calls
        .lock()
        .unwrap()
        .iter()
        .find(|(decision, _)| decision == &format!("pin-decision:{CHAIR_API_KEY_ROUTE}"))
        .and_then(|(_, outcome)| outcome.credential_refusal.clone())
        .expect("the refused run's credential is reported to routing");
    assert_eq!(refusal.provider_id, "anthropic-platform");
    assert_eq!(refusal.code, "billing_exhausted");

    // The rerun answers and the round folds.
    rt.store
        .transition_llm_attempt(&rerun.attempt_id, prefrontal_core::consult::AttemptTrigger::SendAcknowledged, now + 10)
        .unwrap();
    rt.campaign
        .emit_spec_section_for_tool_call(rt.campaign_ports(), &rerun.session_id, Some("tool-base"), "base", "Emitted base body.")
        .unwrap();
    let answer = continuation_assistant(&continuation_valid_reply(), now + 11);
    assert!(harvest_merge_transcript(&rt, &rerun.attempt_id, vec![answer], now + 12).await);
    assert_eq!(rt.store.get_llm_attempt(&rerun.attempt_id).unwrap().unwrap().state, LlmAttemptState::Replied);
    let folded: SpecDocument = serde_json::from_str(&rt.store.get_campaign(id).unwrap().unwrap().spec_document_json).unwrap();
    assert_eq!(folded.sections["base"], "Emitted base body.", "the round merges on the re-selected chair");
}

#[tokio::test]
async fn a_chair_the_caller_pinned_still_parks_when_its_account_is_spent() {
    let id = "ct_chair_reselect_caller_pin";
    let (rt, recorder) = chair_merge_fixture(id, true);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    assert_eq!(frozen_attempt_route_key(&first).as_deref(), Some(CHAIR_API_KEY_ROUTE));
    refuse_chair_for_credit(&rt, &first, now_ms()).await;
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE));

    assert!(!drive_chair_merge(&rt, id).await);

    assert_chair_parked(&rt, id);
    assert_eq!(chair_merge_attempts(&rt, id).len(), 1, "no rerun");
    assert!(recorder.chair_select_calls.lock().unwrap().is_empty(), "routing is not asked for another account");
}

#[tokio::test]
async fn a_chair_reselect_that_answers_another_model_still_parks() {
    let id = "ct_chair_reselect_other_model";
    let (rt, recorder) = chair_merge_fixture(id, false);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    refuse_chair_for_credit(&rt, &first, now_ms()).await;
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer("anthropic/claude-sonnet-5-5"));

    assert!(!drive_chair_merge(&rt, id).await);

    assert_chair_parked(&rt, id);
    assert_eq!(chair_merge_attempts(&rt, id).len(), 1, "never another model");
    assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn a_second_account_refusal_on_the_next_rung_parks_without_asking_again() {
    let id = "ct_chair_reselect_second_refusal";
    let (rt, recorder) = chair_merge_fixture(id, false);
    let now = now_ms();
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    refuse_chair_for_credit(&rt, &first, now).await;
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE));
    assert!(drive_chair_merge(&rt, id).await);
    let rerun = chair_merge_attempts(&rt, id).into_iter().find(|attempt| attempt.attempt_id != first.attempt_id).unwrap();

    refuse_chair_for_credit(&rt, &rerun, now + 10).await;
    for _ in 0..3 {
        assert!(!drive_chair_merge(&rt, id).await);
    }

    assert_chair_parked(&rt, id);
    assert_eq!(chair_merge_attempts(&rt, id).len(), 2, "no third attempt");
    assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), 1, "the re-select ran once");
}

/// A resumed merge (a refire of a parked campaign) re-admits the frozen chair.
/// When routing already knows that chair's account is spent, the merge runs on
/// the same model through the next rung instead of failing the campaign.
#[tokio::test]
async fn a_frozen_chair_refused_for_credit_at_admission_runs_on_the_subscription_rung() {
    let id = "ct_chair_reselect_at_admission";
    let (rt, recorder) = chair_merge_fixture(id, false);
    recorder.rejected_pins.lock().unwrap().insert(CHAIR_API_KEY_ROUTE.into(), "credential_billing_exhausted".into());
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE));

    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let attempt = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();

    assert_eq!(attempt.attempt_n, 1);
    assert_eq!(frozen_attempt_route_key(&attempt).as_deref(), Some(CHAIR_SUBSCRIPTION_ROUTE));
    assert_eq!(registry_context_of(&attempt)["decisionId"], json!(CHAIR_RESELECT_DECISION));
    assert_eq!(recorder.pin_select_calls.lock().unwrap().len(), 1, "the frozen chair was asked for first");
    assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), 1);
    assert_eq!(recorder.chair_select_calls.lock().unwrap()[0].pin, Some(json!({"model": "claude-opus-5-5", "variant": "medium"})));
    assert_eq!(rt.store.get_consult(id).unwrap().unwrap().phase, LifecyclePhase::Merge);

    // The caller's own pin is refused as before, with nothing re-selected.
    let pinned = "ct_chair_reselect_at_admission_caller_pin";
    let (rt, recorder) = chair_merge_fixture(pinned, true);
    recorder.rejected_pins.lock().unwrap().insert(CHAIR_API_KEY_ROUTE.into(), "credential_billing_exhausted".into());
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE));
    let snapshot = rt.store.get_consult_snapshot(pinned).unwrap().unwrap();
    let error = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap_err();
    assert!(error.message.contains("credential_billing_exhausted"), "{}", error.message);
    assert!(recorder.chair_select_calls.lock().unwrap().is_empty());
}

fn final_account_refusal() -> Value {
    json!({
        "code": "account_selection_final",
        "message": "the routing module refused to choose a provider account (account_unservable)",
        "detail": {
            "routing_code": "account_unservable",
            "routing_detail": {"reason": "candidates_disjoint"},
        },
    })
}

/// Refuse the first send of `attempt` because no account may serve it.
async fn refuse_chair_send(rt: &Arc<ManagerRuntime>, attempt: &LlmAttemptRecord, at: i64) {
    let refusal = final_account_refusal();
    rt.campaign
        .settle_failed_consult_send(
            rt.owned_campaign_ports(),
            attempt,
            attempt,
            crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
                method: crate::llm_runner_consumer::OP_SESSION_SEND.into(),
                code: refusal["code"].as_str().unwrap().into(),
                message: refusal["message"].as_str().unwrap().into(),
                detail: Some(refusal["detail"].clone()),
            },
            at,
        )
        .await;
}

async fn refuse_chair_reply_continuation(rt: &Arc<ManagerRuntime>, first: &LlmAttemptRecord) {
    let now = now_ms();
    rt.store
        .transition_llm_attempt(&first.attempt_id, prefrontal_core::consult::AttemptTrigger::SendAcknowledged, now)
        .unwrap();
    rt.campaign
        .emit_spec_section_for_tool_call(rt.campaign_ports(), &first.session_id, Some("tool-base"), "base", "First attempt's base.")
        .unwrap();
    let _ = take_spec_merge_reply_continuation_sends_for_test();
    let malformed = continuation_assistant(&continuation_malformed_reply(), now + 1);
    assert!(harvest_merge_transcript(rt, &first.attempt_id, vec![malformed], now + 2).await);
    let waiting = rt.store.get_llm_attempt(&first.attempt_id).unwrap().unwrap();
    assert!(spec_merge_reply_continuation_claimed(&waiting));
    let sends = take_spec_merge_reply_continuation_sends_for_test();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].1["auth"]["method"], "apikey", "the first continuation inherits the account policy");

    let error = final_account_refusal();
    *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
        send_acknowledged: true,
        status: LlmRunnerStatusSnapshot {
            run_id: Some("refused-continuation-run".into()),
            state: Some(LlmRunnerLineageRunState::Error),
            error: Some(error.clone()),
            ..Default::default()
        },
        read: empty_aggregator_read_snapshot(LlmRunnerLineageRunState::Error),
    });
    assert!(rt.campaign.harvest_terminal_consult_attempt(rt.owned_campaign_ports(), &waiting, &rt.core_ctx.project_root, None, now + 3).await);
    let failed = rt.store.get_llm_attempt(&first.attempt_id).unwrap().unwrap();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    let recorded: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(recorded["provider"], error);
}

#[tokio::test]
async fn campaign_account_refusal_on_a_continuation_reroutes_and_merges_on_the_same_model() {
    let id = "ct_account_refused_continuation";
    let (rt, recorder) = chair_merge_fixture(id, false);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    refuse_chair_reply_continuation(&rt, &first).await;
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE));

    assert!(drive_chair_merge(&rt, id).await, "the refused continuation reruns its seat");

    let attempts = chair_merge_attempts(&rt, id);
    assert_eq!(attempts.len(), 2);
    let rerun = attempts.iter().find(|attempt| attempt.attempt_id != first.attempt_id).unwrap();
    assert_eq!(rerun.subject_key, first.subject_key);
    assert_ne!(rerun.session_id, first.session_id);
    assert_eq!(frozen_attempt_route_key(rerun).as_deref(), Some(CHAIR_SUBSCRIPTION_ROUTE));
    let payload = rt.store.get_llm_attempt_payload(&rerun.attempt_id).unwrap().unwrap();
    let payload: Value = serde_json::from_str(&payload).unwrap();
    assert!(payload.get("auth").is_none());
    assert!(payload["model"]["runner"].get("auth").is_none());
    let selects = recorder.chair_select_calls.lock().unwrap().clone();
    assert_eq!(selects.len(), 1);
    assert!(selects[0].pin.is_none(), "the failed auth policy isn't sent to routing again");

    let now = now_ms();
    rt.store
        .transition_llm_attempt(&rerun.attempt_id, prefrontal_core::consult::AttemptTrigger::SendAcknowledged, now)
        .unwrap();
    rt.campaign
        .emit_spec_section_for_tool_call(rt.campaign_ports(), &rerun.session_id, Some("tool-base"), "base", "Same model, new login.")
        .unwrap();
    let answer = continuation_assistant(&continuation_valid_reply(), now + 1);
    assert!(harvest_merge_transcript(&rt, &rerun.attempt_id, vec![answer], now + 2).await);
    let folded: SpecDocument = serde_json::from_str(&rt.store.get_campaign(id).unwrap().unwrap().spec_document_json).unwrap();
    assert_eq!(folded.sections["base"], "Same model, new login.");
}

#[tokio::test]
async fn campaign_account_refusal_on_a_continuation_does_not_move_an_explicit_pin() {
    let id = "ct_account_refused_continuation_explicit";
    let (rt, recorder) = chair_merge_fixture(id, true);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    refuse_chair_reply_continuation(&rt, &first).await;
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE));

    assert!(!drive_chair_merge(&rt, id).await);

    assert_eq!(chair_merge_attempts(&rt, id).len(), 1);
    assert!(recorder.chair_select_calls.lock().unwrap().is_empty());
    assert!(AskStore::get(rt.store.as_ref(), &spec_merge_exhausted_park_ask_id(id)).unwrap().is_some());
}

#[tokio::test]
async fn campaign_account_refusal_on_a_continuation_parks_if_no_login_serves_the_model() {
    let id = "ct_account_refused_continuation_no_login";
    let (rt, recorder) = chair_merge_fixture(id, false);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    refuse_chair_reply_continuation(&rt, &first).await;
    *recorder.chair_select_result.lock().unwrap() = Some(Err("no admissible route".into()));

    assert!(!drive_chair_merge(&rt, id).await);

    assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), 1, "routing checked for another login");
    assert_eq!(chair_merge_attempts(&rt, id).len(), 1);
    assert!(AskStore::get(rt.store.as_ref(), &spec_merge_exhausted_park_ask_id(id)).unwrap().is_some());
}

#[tokio::test]
async fn spending_placement_changed_fails_the_plan_seat_without_reselecting() {
    let id = "ct_spending_placement_changed";
    let (rt, recorder) = chair_merge_fixture(id, false);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    let refusal: subc_protocol::ErrorBody = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-spending-placement-v1/placement.session.send.reply.json"
    )).unwrap();
    rt.campaign.settle_failed_consult_send(rt.owned_campaign_ports(), &first, &first,
        crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
            method: crate::llm_runner_consumer::OP_SESSION_SEND.into(),
            code: refusal.code, message: refusal.message, detail: refusal.detail,
        }, now_ms()).await;
    let failed = rt.store.get_llm_attempt(&first.attempt_id).unwrap().unwrap();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    assert_eq!(serde_json::from_str::<Value>(failed.error_json.as_deref().unwrap()).unwrap(),
        json!({"code":"spending_placement_changed"}));

    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE));
    drive_chair_merge(&rt, id).await;
    assert_eq!(chair_merge_attempts(&rt, id).len(), 1);
    assert!(recorder.chair_select_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn campaign_account_refusal_on_first_send_keeps_the_routing_cause_and_reroutes() {
    let id = "ct_account_refused_at_send";
    let (rt, recorder) = chair_merge_fixture(id, false);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    refuse_chair_send(&rt, &first, now_ms()).await;
    let failed = rt.store.get_llm_attempt(&first.attempt_id).unwrap().unwrap();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(error["provider"]["detail"]["routing_code"], "account_unservable");
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE));

    assert!(drive_chair_merge(&rt, id).await);
    let attempts = chair_merge_attempts(&rt, id);
    assert_eq!(attempts.len(), 2);
    assert_eq!(frozen_attempt_route_key(&attempts[1]).as_deref(), Some(CHAIR_SUBSCRIPTION_ROUTE));
}

fn chair_select_exclusions(recorder: &FakeRouteCooldownRecorder) -> Vec<bool> {
    recorder
        .chair_select_calls
        .lock()
        .unwrap()
        .iter()
        .map(|call| call.exclude_route_keys.iter().any(|route| route == CHAIR_API_KEY_ROUTE))
        .collect()
}

/// Until routing takes the refusal it could answer with the refused login again. The
/// seat asks for other routes only, then waits for its own report and for no other.
#[tokio::test]
async fn a_chair_waits_until_routing_takes_its_own_refusal() {
    use std::sync::atomic::Ordering;

    let id = "ct_chair_refusal_unreported";
    let (mut rt, recorder) = chair_merge_fixture(id, false);
    let (now, clock) = crate::runtime_tests::consult_worktree::consult::pause_consult_routing_clock(&mut rt);
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    crate::runtime_tests::consult_worktree::consult::create_runtime_consult(&rt, "ct_other_report", &[]);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE consult SET fire_state='ready' WHERE consult_id=?1", [id]).unwrap();
    // Another consult's report, settled later than the refusal below.
    conn.execute(
        "INSERT INTO llm_attempt
         (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,
          session_id,send_id,state,next_action_at,created_at,settled_at,registry_context_json)
         SELECT 'other-attempt',consult_id,consult_kind,'classify',-1,'',1,0,'digest','other-session',
                'other-send','replied',0,1,?1,'{\"decisionId\":\"other-decision\"}'
         FROM consult WHERE consult_id='ct_other_report'",
        [now + 1],
    )
    .unwrap();
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    refuse_chair_send(&rt, &first, now).await;
    let own = registry_context_of(&first)["decisionId"].as_str().unwrap().to_owned();
    let reported = || {
        recorder
            .outcome_calls
            .lock()
            .unwrap()
            .iter()
            .map(|(decision, _, _)| decision.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(reported(), Vec::<String>::new());
    *recorder.outcome_error.lock().unwrap() = Some("routing module unavailable".into());
    *recorder.chair_select_result.lock().unwrap() = Some(Err("no admissible route".into()));

    // The second drive finds the seat waiting and asks for nothing.
    for _ in 0..2 {
        rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
        assert_eq!(reported(), [own.clone()], "only the seat's own refusal");
        assert_eq!(chair_select_exclusions(&recorder), [true]);
    }
    assert_eq!(chair_merge_attempts(&rt, id).len(), 1);
    assert!(AskStore::get(rt.store.as_ref(), &spec_merge_exhausted_park_ask_id(id)).unwrap().is_none());
    assert_eq!(rt.campaign.consult.drive_failure_strikes(id), None);

    clock.store(now + 30_000, Ordering::SeqCst);
    *recorder.outcome_error.lock().unwrap() = None;
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE));
    assert!(drive_chair_merge(&rt, id).await, "the seat moves once routing knows");
    assert_eq!(reported(), [own.clone(), own.clone()]);
    assert_eq!(chair_select_exclusions(&recorder), [true, false], "another login may serve the same route");
    assert_eq!(chair_merge_attempts(&rt, id).len(), 2);

    assert_eq!(rt.campaign.report_consult_route_outcomes(rt.campaign_ports(), now + 30_000).await, 1);
    assert_eq!(reported().pop().unwrap(), "other-decision", "the recovery pass delivers the rest");
}

/// A refusal routing can't take doesn't stop the seat if another route serves the
/// model. If none does, the seat keeps its refusal after 15 minutes.
#[tokio::test]
async fn a_chair_with_an_unreported_refusal_moves_to_another_route_or_gives_up() {
    use std::sync::atomic::Ordering;

    for other_route in [true, false] {
        let id = "ct_chair_refusal_other_route";
        let (mut rt, recorder) = chair_merge_fixture(id, false);
        let (now, clock) = crate::runtime_tests::consult_worktree::consult::pause_consult_routing_clock(&mut rt);
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
        refuse_chair_send(&rt, &first, now).await;
        *recorder.outcome_error.lock().unwrap() = Some("routing module unavailable".into());
        *recorder.chair_select_result.lock().unwrap() = Some(if other_route {
            chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE)
        } else {
            Err("no admissible route".into())
        });
        if !other_route {
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            let held = rt
                .campaign
                .spec_runtime_spec_drive_merge_seam(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap_err();
            assert_eq!(held.code, "chair_refusal_unreported");
            clock.store(now + 15 * 60_000, Ordering::SeqCst);
        }

        assert_eq!(drive_chair_merge(&rt, id).await, other_route);

        assert!(chair_select_exclusions(&recorder).into_iter().all(|excluded| excluded));
        assert_eq!(chair_merge_attempts(&rt, id).len(), if other_route { 2 } else { 1 });
        let parked = AskStore::get(rt.store.as_ref(), &spec_merge_exhausted_park_ask_id(id)).unwrap();
        assert_eq!(parked.is_some(), !other_route);
    }
}

/// A runner that reports its own account refusals has told routing why the login
/// failed, so routing may answer with another login on the same route.
#[tokio::test]
async fn a_chair_whose_runner_reports_refusals_keeps_its_route_open() {
    let id = "ct_chair_refusal_runner_reports";
    let (rt, recorder) = chair_merge_fixture(id, false);
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let first = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    let now = now_ms();
    refuse_chair_send(&rt, &first, now).await;
    let decision = registry_context_of(&first)["decisionId"].as_str().unwrap().to_owned();
    rt.store.routing_report_register_decision(&decision, None, now).unwrap();
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE llm_attempt SET registry_context_json=json_set(registry_context_json,'$.brocaSend',json(?2)) WHERE attempt_id=?1",
            rusqlite::params![
                first.attempt_id,
                json!({"sendId": first.send_id, "admissionHolder": {"reportsAdmissions": true}}).to_string()
            ],
        )
        .unwrap();
    *recorder.chair_select_result.lock().unwrap() = Some(chair_reselect_answer(CHAIR_SUBSCRIPTION_ROUTE));

    assert!(drive_chair_merge(&rt, id).await);

    assert_eq!(chair_select_exclusions(&recorder), [false]);
    assert!(recorder.outcome_calls.lock().unwrap().is_empty(), "the report waits in the outbox");
}

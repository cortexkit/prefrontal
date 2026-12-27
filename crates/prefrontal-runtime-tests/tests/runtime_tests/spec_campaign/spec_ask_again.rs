/// The run error both seats of a two-seat review got while routing restarted.
fn routing_gap() -> Value {
    json!({
        "class": "transient",
        "provider_code": "routing_unavailable",
        "message": "the routing module gave no account decision for this send within the 1500 ms admission budget; nothing was written, retry the send",
    })
}

const ASK_AGAIN_WAITS: [i64; 5] = [5_000, 15_000, 30_000, 60_000, 60_000];

/// The attempt's send is accepted, and its run ends at `at` after `steps` model steps.
async fn end_run_in_error(
    rt: &Arc<ManagerRuntime>,
    attempt: &LlmAttemptRecord,
    error: Value,
    steps: u64,
    at: i64,
) {
    rt.store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            at,
        )
        .unwrap();
    let state = LlmRunnerLineageRunState::Error;
    *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
        send_acknowledged: true,
        status: LlmRunnerStatusSnapshot {
            state: Some(state),
            error: Some(error),
            usage: Some(json!({"steps": steps, "input_tokens": 0, "output_tokens": 0})),
            ..Default::default()
        },
        read: empty_aggregator_read_snapshot(state),
    });
    let sent = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    rt.campaign
        .harvest_terminal_consult_attempt(
            rt.owned_campaign_ports(),
            &sent,
            &rt.core_ctx.project_root,
            None,
            at,
        )
        .await;
}

/// The seat's send is accepted and its model delivers a verdict.
fn answer_review_seat(rt: &ManagerRuntime, seat: &LlmAttemptRecord) {
    rt.store
        .transition_llm_attempt(
            &seat.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            seat.next_action_at,
        )
        .unwrap();
    let verdict = json!({
        "member_id": seat.subject_key, "round": 1, "verdict_status": "need_more_context",
        "based_on": "P0", "basis_watermark": 0, "claims": [], "residual_gaps": [],
        "narrative": "The original model answered.",
        "requests": [{"type": "search", "target": "semantic: remaining risk", "priority": "useful"}],
    });
    rt.store
        .record_member_verdict(&seat.attempt_id, &seat.subject_key, &verdict.to_string(), "{}", seat.next_action_at)
        .unwrap();
}

fn quota_refusal() -> Value {
    json!({"class":"permanent","provider_code":"insufficient_quota","status":402,"message":"no credit"})
}

fn slot_deaths(rt: &ManagerRuntime, id: &str) -> usize {
    let panel = rt
        .store
        .get_consult_snapshot(id)
        .unwrap()
        .unwrap()
        .panel_round
        .unwrap();
    panel
        .shortfall_json
        .map(|raw| serde_json::from_str::<Value>(&raw).unwrap())
        .and_then(|shortfall| shortfall["causes"].as_array().cloned())
        .unwrap_or_default()
        .iter()
        .filter(|cause| cause["slot"] == "slot1" && cause["round"] == 1)
        .count()
}

#[tokio::test]
async fn consult_review_seat_keeps_its_model_through_a_short_routing_gap() {
    const ID: &str = "ct-review-routing-gap";
    let (rt, recorder, first) = pre_start_seat_fixture(ID, false);
    let other = || {
        round_fanout_attempts(&rt, ID, 1)
            .into_iter()
            .filter(|attempt| attempt.subject_key.starts_with("slot0:"))
            .collect::<Vec<_>>()
    };
    let panel = || {
        let panel = rt.store.get_consult_snapshot(ID).unwrap().unwrap().panel_round.unwrap();
        (panel.panel_json, panel.runner_up_json)
    };
    let (other_before, panel_before) = (other(), panel());
    // The clock can't reach the retry while this test runs.
    let at = now_ms() + 600_000;
    end_run_in_error(&rt, &first, routing_gap(), 0, at).await;
    let again = pre_start_fresh_seat(&rt, &first).await;
    assert_eq!(again.subject_key, first.subject_key, "the same model is asked again");
    assert_eq!(again.session_id, first.session_id);
    assert_eq!(again.attempt_n, first.attempt_n, "no counted attempt is spent");
    assert_eq!(again.next_action_at, at + ASK_AGAIN_WAITS[0]);

    // Neither a kick nor a recovery pass sends it before it is due.
    rt.campaign.drive_consult(rt.owned_campaign_ports(), ID).await;
    rt.campaign.run_consult_recovery(rt.owned_campaign_ports()).await;
    let waiting = rt.store.get_llm_attempt(&again.attempt_id).unwrap().unwrap();
    assert_eq!(waiting.state, LlmAttemptState::Prepared);
    assert_eq!(waiting.next_action_at, again.next_action_at);
    let due = |now| {
        rt.store
            .list_due_attempts(ID, now, 8)
            .unwrap()
            .into_iter()
            .map(|attempt| attempt.attempt_id)
            .collect::<Vec<_>>()
    };
    assert!(due(again.next_action_at - 1).is_empty());
    assert_eq!(due(again.next_action_at), [again.attempt_id.clone()]);
    assert_eq!(rt.store.get_consult(ID).unwrap().unwrap().phase.token(), "fanout");
    assert_eq!(slot_deaths(&rt, ID), 0, "the seat isn't reported as lost");

    answer_review_seat(&rt, &again);
    drive_pre_start_seat(&rt, ID).await;
    assert!(rt.store.get_merge_round(ID, 1).unwrap().is_some(), "the round completes");
    assert_eq!(panel(), panel_before, "with the models it was seated with");
    assert_eq!(other(), other_before);
    assert!(recorder.panel_select_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn review_seat_changes_its_model_only_after_every_wait_failed() {
    for spec in [false, true] {
        let id = format!("ct-review-gap-exhausted-{spec}");
        let (rt, _, mut seat) = pre_start_seat_fixture(&id, spec);
        let mut at = now_ms() + 600_000;
        for wait in ASK_AGAIN_WAITS {
            end_run_in_error(&rt, &seat, routing_gap(), 0, at).await;
            let again = pre_start_fresh_seat(&rt, &seat).await;
            assert_eq!(again.subject_key, seat.subject_key);
            assert_eq!(again.next_action_at, at + wait);
            at = again.next_action_at;
            seat = again;
        }
        end_run_in_error(&rt, &seat, routing_gap(), 0, at).await;
        let spare = pre_start_fresh_seat(&rt, &seat).await;
        assert_eq!(spare.subject_key, "slot1:test-provider/two");
        assert!(spare.next_action_at < at, "the replacement is sent without a wait");
        // The replacement spent one of the two re-seats, and the repeated sends none.
        refuse_review_seat_send(&rt, &spare).await;
        let second = pre_start_fresh_seat(&rt, &spare).await;
        refuse_review_seat_send(&rt, &second).await;
        drive_pre_start_seat(&rt, &id).await;
        assert!(pre_start_seat_attempts(&rt, &id)
            .iter()
            .all(|attempt| attempt.state == LlmAttemptState::Failed));
    }
}

#[tokio::test]
async fn review_seat_wait_and_count_survive_a_restart() {
    const ID: &str = "ct-review-gap-restart";
    let (rt, _, first) = pre_start_seat_fixture(ID, true);
    // Core stops after the failure is stored and before the retry is prepared.
    let at = now_ms() + 600_000;
    end_run_in_error(&rt, &first, routing_gap(), 0, at).await;
    let restart = |rt: &ManagerRuntime| {
        let (restarted, _) = restarted_spare_runtime(rt);
        restarted.campaign.consult.use_manual_drives_for_test();
        restarted
    };
    let rt = restart(&rt);
    let second = pre_start_fresh_seat(&rt, &first).await;
    assert_eq!(second.next_action_at, at + ASK_AGAIN_WAITS[0]);

    // It stops again while the retry waits.
    let rt = restart(&rt);
    *rt.campaign.consult_probe_script.lock().unwrap() = Some(completed_probe_script(
        empty_aggregator_read_snapshot(LlmRunnerLineageRunState::Completed),
    ));
    rt.campaign.run_consult_recovery(rt.owned_campaign_ports()).await;
    let waiting = rt.store.get_llm_attempt(&second.attempt_id).unwrap().unwrap();
    assert_eq!(
        (waiting.state, waiting.next_action_at),
        (LlmAttemptState::Prepared, second.next_action_at)
    );
    let at = second.next_action_at;
    end_run_in_error(&rt, &waiting, routing_gap(), 0, at).await;
    let third = pre_start_fresh_seat(&rt, &waiting).await;
    assert_eq!(third.next_action_at, at + ASK_AGAIN_WAITS[1], "the second wait follows");
}

#[tokio::test]
async fn review_seat_refusal_between_two_gaps_counts_and_starts_the_waits_again() {
    const ID: &str = "ct-review-gap-between-refusals";
    let (rt, _, mut seat) = pre_start_seat_fixture(ID, false);
    let mut at = now_ms() + 600_000;
    for _ in 0..2 {
        // A gap, then a quota refusal of the repeated send, which spends a re-seat.
        end_run_in_error(&rt, &seat, routing_gap(), 0, at).await;
        let again = pre_start_fresh_seat(&rt, &seat).await;
        assert_eq!(again.next_action_at, at + ASK_AGAIN_WAITS[0], "the waits start again");
        at = again.next_action_at;
        end_run_in_error(&rt, &again, quota_refusal(), 0, at).await;
        seat = pre_start_fresh_seat(&rt, &again).await;
        assert_eq!(seat.subject_key, again.subject_key);
        assert!(seat.next_action_at < at, "a quota refusal isn't given a wait");
    }
    end_run_in_error(&rt, &seat, quota_refusal(), 0, at).await;
    drive_pre_start_seat(&rt, ID).await;
    let attempts = pre_start_seat_attempts(&rt, ID);
    assert_eq!(attempts.len(), 5, "the third refusal ends the seat");
    assert!(attempts.iter().all(|attempt| attempt.state == LlmAttemptState::Failed));
}

#[tokio::test]
async fn spending_wait_review_seat_restarts_in_a_fresh_chat_without_using_a_try() {
    for code in ["spend_check_unavailable", "spending_unsettled"] {
    let (rt, recorder, first) = pre_start_seat_fixture("ct-review-spend-check", true);
    let at = now_ms() + 600_000;
    end_run_in_error(&rt, &first, json!({"provider_code":code}), 1, at).await;
    let next = pre_start_fresh_seat(&rt, &first).await;
    assert_ne!(next.session_id, first.session_id);
    assert_ne!(next.send_id, first.send_id);
    assert_eq!(next.attempt_n, first.attempt_n);
    assert_eq!(next.subject_key, first.subject_key);
    assert_eq!(next.next_action_at, at + ASK_AGAIN_WAITS[0]);
    let payload: Value = serde_json::from_str(&rt.store.get_llm_attempt_payload(&next.attempt_id).unwrap().unwrap()).unwrap();
    assert_eq!(payload["model"]["provider"], "test-provider");
    assert_eq!(payload["model"]["model"], "one");
    assert!(recorder.pin_select_calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn review_seat_run_that_worked_is_not_asked_again() {
    let (rt, _, first) = pre_start_seat_fixture("ct-review-gap-after-step", true);
    end_run_in_error(&rt, &first, routing_gap(), 1, now_ms()).await;
    drive_pre_start_seat(&rt, &first.consult_id).await;
    let attempts = pre_start_seat_attempts(&rt, &first.consult_id);
    assert_eq!(attempts.len(), 1);
    assert!(!attempts[0].error_json.as_deref().unwrap_or_default().contains("askAgain"));
}

/// The error is from the turn that resumed a paused run. The run before it worked.
#[tokio::test]
async fn review_seat_resumed_after_a_pause_is_not_asked_again() {
    let (rt, _, first) = pre_start_seat_fixture("ct-review-gap-after-pause", false);
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute(
            "UPDATE llm_attempt SET registry_context_json=?2 WHERE attempt_id=?1",
            rusqlite::params![
                first.attempt_id,
                json!({"pauseResume": {"attemptId": first.attempt_id, "sendId": "resume-send", "claimedAt": 1}}).to_string()
            ],
        )
        .unwrap();
    end_run_in_error(&rt, &first, routing_gap(), 0, now_ms()).await;
    let failed = rt.store.get_llm_attempt(&first.attempt_id).unwrap().unwrap();
    assert_eq!(failed.state, LlmAttemptState::Failed);
    let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(error["preStartSeatRefusal"], "replaceModel");
}

#[tokio::test]
async fn review_seat_asks_again_only_for_codes_that_allow_the_same_send() {
    // Each error with whether the same model is asked again after a wait.
    for (name, error, waits) in [
        ("transient", json!({"class":"transient","provider_code":"transient","message":"refused"}), true),
        ("vault", json!({"class":"credential_vault_unavailable","provider_code":"credential_vault_unavailable","message":"refused"}), true),
        ("scope", json!({"class":"transient","code":"scope_not_synced","message":"refused"}), true),
        ("no-route", json!({"class":"transient","provider_code":"no_route","message":"refused"}), false),
        ("account", json!({"class":"transient","provider_code":"account_selection_refused","message":"refused"}), false),
        ("nested-account", json!({"class":"transient","provider_code":"transient","message":"refused","detail":{"routing_code":"account_pool_exhausted"}}), false),
        ("capacity", json!({"class":"transient","provider_code":"concurrency_full","message":"refused"}), false),
        ("rate-limit", json!({"class":"transient","provider_code":"transient","status":429,"message":"429 Too Many Requests: rate limit exceeded"}), false),
        ("request", json!({"class":"permanent","provider_code":"invalid_params","message":"refused"}), false),
    ] {
        let (rt, _, first) = pre_start_seat_fixture(&format!("ct-review-code-{name}"), false);
        let at = now_ms() + 600_000;
        end_run_in_error(&rt, &first, error, 0, at).await;
        drive_pre_start_seat(&rt, &first.consult_id).await;
        let failed = rt.store.get_llm_attempt(&first.attempt_id).unwrap().unwrap();
        let asks_again = failed.error_json.as_deref().unwrap_or_default().contains("askAgain");
        let waiting = pre_start_seat_attempts(&rt, &first.consult_id)
            .iter()
            .any(|attempt| attempt.next_action_at == at + ASK_AGAIN_WAITS[0]);
        assert_eq!((asks_again, waiting), (waits, waits), "{name}");
    }
}

#[tokio::test]
async fn review_seat_replaced_for_another_reason_after_a_gap_keeps_both_reseats() {
    const ID: &str = "ct-review-gap-then-content";
    let (rt, _, first) = pre_start_seat_fixture(ID, false);
    end_run_in_error(&rt, &first, routing_gap(), 0, now_ms()).await;
    let again = pre_start_fresh_seat(&rt, &first).await;
    rt.store
        .fail_llm_attempt_send(&again.attempt_id, r#"{"code":"provider_refused"}"#, now_ms())
        .unwrap();
    let mut spare = pre_start_fresh_seat(&rt, &again).await;
    assert_eq!(spare.subject_key, "slot1:test-provider/two");
    for _ in 0..2 {
        refuse_review_seat_send(&rt, &spare).await;
        spare = pre_start_fresh_seat(&rt, &spare).await;
    }
}

#[tokio::test]
async fn consult_review_report_does_not_count_a_routing_gap_as_a_lost_seat() {
    const ID: &str = "ct-review-gap-report";
    let (rt, _, first) = pre_start_seat_fixture(ID, false);
    end_run_in_error(&rt, &first, routing_gap(), 0, now_ms()).await;
    let again = pre_start_fresh_seat(&rt, &first).await;
    answer_review_seat(&rt, &again);
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path)
        .unwrap()
        .execute("UPDATE consult SET phase='synthesize',round=-1 WHERE consult_id=?1", [ID])
        .unwrap();
    let snapshot = rt.store.get_consult_snapshot(ID).unwrap().unwrap();
    rt.campaign
        .drive_consult_synthesize(rt.owned_campaign_ports(), &snapshot)
        .await
        .unwrap();
    let attempts = rt.store.get_consult_snapshot(ID).unwrap().unwrap().attempts;
    let chair = attempts
        .iter()
        .find(|attempt| attempt.phase == ConsultPhase::Synthesize)
        .expect("the synthesis is prepared");
    let header = &registry_context_of(chair)["header"];
    let lost = |list: &Value| {
        list.as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["slot"] == 1 && entry["round"].as_i64().is_none_or(|round| round == 1))
            .filter(|entry| entry["attemptId"].is_null() || entry["attemptId"] == first.attempt_id)
            .count()
    };
    // Round 0 of the fixture lost this slot once.
    assert_eq!(lost(&header["deaths"]), 1, "{}", header["deaths"]);
    assert_eq!(lost(&header["executionOutcomes"]), 0, "{}", header["executionOutcomes"]);
}

/// A round merge has three counted attempts, and a gap could use up all of them.
#[tokio::test]
async fn spec_review_merge_waits_out_a_routing_gap_without_a_counted_attempt() {
    const ID: &str = "ct_review_merge_gap";
    let rt = runtime_with_cooldown_recorder(Arc::new(FakeRouteCooldownRecorder::default()));
    rt.campaign.consult.use_manual_drives_for_test();
    seed_spec_merge_shape(&rt, ID, now_ms());
    let snapshot = rt.store.get_consult_snapshot(ID).unwrap().unwrap();
    let mut merge = rt
        .campaign
        .prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot)
        .await
        .unwrap();
    let route = frozen_attempt_route_key(&merge);
    let next = |previous: LlmAttemptRecord| {
        let rt = rt.clone();
        async move {
            let snapshot = rt.store.get_consult_snapshot(ID).unwrap().unwrap();
            rt.campaign
                .spec_runtime_spec_drive_merge_seam(rt.owned_campaign_ports(), &snapshot)
                .await
                .unwrap();
            let snapshot = rt.store.get_consult_snapshot(ID).unwrap().unwrap();
            let next = snapshot.attempts.last().unwrap();
            assert_ne!(next.attempt_id, previous.attempt_id);
            assert_eq!(next.state, LlmAttemptState::Prepared);
            next.clone()
        }
    };
    let mut at = now_ms() + 600_000;
    for wait in ASK_AGAIN_WAITS {
        end_run_in_error(&rt, &merge, routing_gap(), 0, at).await;
        let again = next(merge).await;
        assert_eq!(again.attempt_n, 1);
        assert_eq!(again.next_action_at, at + wait);
        assert_eq!(frozen_attempt_route_key(&again), route);
        at = again.next_action_at;
        merge = again;
    }
    end_run_in_error(&rt, &merge, routing_gap(), 0, at).await;
    assert_eq!(next(merge).await.attempt_n, 2, "then the merge's own ladder goes on");
}

/// These legs have no reviewer to replace. Before, one gap cost the mint-only merge
/// and the ruling application their only chance, and the gather one of its two.
#[tokio::test]
async fn spec_review_support_legs_wait_out_a_routing_gap() {
    for (phase, subject) in [
        (ConsultPhase::Fanout, SPEC_RULING_APPLICATION_SUBJECT),
        (ConsultPhase::Fanout, crate::spec::SPEC_EVIDENCE_REGATHER_SUBJECT),
        (ConsultPhase::Merge, SPEC_RULING_APPLICATION_SUBJECT),
        (ConsultPhase::Merge, SPEC_MINT_ONLY_AGGREGATOR_SUBJECT),
    ] {
        let id = format!("ct-review-leg-{}-{subject}", phase.token());
        let (rt, _, _) = pre_start_seat_fixture(&id, true);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("DELETE FROM llm_attempt_body WHERE attempt_id IN (SELECT attempt_id FROM llm_attempt WHERE consult_id=?1 AND round=1)", [&id]).unwrap();
        conn.execute("DELETE FROM llm_attempt WHERE consult_id=?1 AND round=1", [&id]).unwrap();
        conn.execute("UPDATE consult SET phase=?2 WHERE consult_id=?1", [id.as_str(), phase.token()]).unwrap();
        conn.execute("UPDATE campaign SET phase=?2 WHERE campaign_id=?1", [id.as_str(), phase.token()]).unwrap();
        let attempt_id = consult_attempt_id(&id, phase, 1, subject, 1);
        let send_id = format!("send-{attempt_id}");
        let payload = json!({"prompt": "leg", "model": {"provider": "test-provider", "model": "one"}, "send_id": send_id}).to_string();
        let now = now_ms();
        conn.execute("INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at) VALUES (?1,?2,'spec',?3,1,?4,1,3,?5,?6,?7,'prepared',?8,?8)", rusqlite::params![attempt_id, id, phase.token(), subject, payload_digest(&payload).unwrap(), format!("session-{attempt_id}"), send_id, now]).unwrap();
        conn.execute("INSERT INTO llm_attempt_body VALUES (?1,?2)", rusqlite::params![attempt_id, payload]).unwrap();
        drop(conn);
        let leg = rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap();
        let at = now + 600_000;
        end_run_in_error(&rt, &leg, routing_gap(), 0, at).await;
        let snapshot = rt.store.get_consult_snapshot(&id).unwrap().unwrap();
        if phase == ConsultPhase::Fanout {
            rt.campaign.spec_runtime_spec_drive_fanout_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap();
        } else {
            rt.campaign.spec_runtime_spec_drive_merge_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap();
        }
        let attempts = rt.store.get_consult_snapshot(&id).unwrap().unwrap().attempts;
        let again = attempts.last().unwrap();
        assert_ne!(again.attempt_id, attempt_id, "{subject}");
        assert_eq!((again.subject_key.as_str(), again.attempt_n), (subject, 1));
        assert_eq!((again.state, again.next_action_at), (LlmAttemptState::Prepared, at + ASK_AGAIN_WAITS[0]), "{subject}");
    }
}

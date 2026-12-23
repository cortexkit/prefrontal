fn pre_start_seat_fixture(
    id: &str,
    spec: bool,
) -> (
    Arc<ManagerRuntime>,
    Arc<FakeRouteCooldownRecorder>,
    LlmAttemptRecord,
) {
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let rt = runtime_with_cooldown_recorder(recorder.clone());
    rt.campaign.consult.use_manual_drives_for_test();
    let now = now_ms();
    seed_round_one_reseat(&rt, id, now);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    if !spec {
        conn.execute(
            "UPDATE consult SET consult_kind='verdict' WHERE consult_id=?1",
            [id],
        )
        .unwrap();
    }
    conn.execute(
        "UPDATE consult SET classified_plan_json=?2 WHERE consult_id=?1",
        rusqlite::params![
            id,
            prefrontal_core::consult::CONSERVATIVE_REQUESTED_PLAN_JSON
        ],
    )
    .unwrap();
    conn.execute("UPDATE panel_round SET runner_up_json=?2 WHERE consult_id=?1 AND round=1", rusqlite::params![id, json!([
        {"routeKey":"test-provider/two", "promptParams":{"variant":"high"}, "family":"spare", "phase":"topK"},
        {"routeKey":"test-provider/three", "promptParams":{"variant":"high"}, "family":"another-spare", "phase":"topK"},
    ]).to_string()]).unwrap();
    let kind = if spec { "spec" } else { "verdict" };
    for (slot, model, state) in [(0, "zero", "replied"), (1, "one", "prepared")] {
        let subject = format!("slot{slot}:test-provider/{model}");
        let attempt_id = consult_attempt_id(id, ConsultPhase::Fanout, 1, &subject, 1);
        let payload = json!({"prompt":"member", "model":{"provider":"test-provider","model":model,"variant":"high"}, "send_id":format!("send-{attempt_id}")}).to_string();
        conn.execute("INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at) VALUES (?1,?2,?3,'fanout',1,?4,1,3,?5,?6,?7,?8,?9,?9)", rusqlite::params![attempt_id, id, kind, subject, payload_digest(&payload).unwrap(), format!("session-{attempt_id}"), format!("send-{attempt_id}"), state, now]).unwrap();
        conn.execute("INSERT INTO llm_attempt_body VALUES (?1,?2)", rusqlite::params![attempt_id, payload]).unwrap();
    }
    let attempt = pre_start_seat_attempts(&rt, id).pop().unwrap();
    (rt, recorder, attempt)
}

fn pre_start_seat_attempts(rt: &ManagerRuntime, id: &str) -> Vec<LlmAttemptRecord> {
    round_fanout_attempts(rt, id, 1)
        .into_iter()
        .filter(|attempt| attempt.subject_key.starts_with("slot1:"))
        .collect()
}

async fn drive_pre_start_seat(rt: &Arc<ManagerRuntime>, id: &str) {
    let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    if snapshot.consult.kind.token() == "spec" {
        rt.campaign
            .spec_runtime_spec_drive_fanout_seam(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap();
    } else {
        rt.campaign
            .consult_runtime_drive_consult_fanout(rt.owned_campaign_ports(), &snapshot)
            .await
            .unwrap();
    }
}

async fn refuse_review_seat_send(rt: &Arc<ManagerRuntime>, seat: &LlmAttemptRecord) {
    let error = crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
        method: "session.send".into(),
        code: "account_selection_refused".into(),
        message: "account pool exhausted".into(),
        detail: Some(json!({"routing_code":"account_pool_exhausted"})),
    };
    rt.campaign
        .settle_failed_consult_send(rt.owned_campaign_ports(), seat, seat, error, now_ms())
        .await;
}

async fn pre_start_fresh_seat(
    rt: &Arc<ManagerRuntime>,
    before: &LlmAttemptRecord,
) -> LlmAttemptRecord {
    drive_pre_start_seat(rt, &before.consult_id).await;
    let after = pre_start_seat_attempts(rt, &before.consult_id)
        .into_iter()
        .find(|attempt| attempt.state == LlmAttemptState::Prepared)
        .expect("the refused review seat is still outstanding in this round");
    assert_ne!(after.send_id, before.send_id);
    assert!(
        rt.store
            .get_merge_round(&before.consult_id, 1)
            .unwrap()
            .is_none(),
        "merge must await the new seat"
    );
    rt.store
        .get_llm_attempt(&after.attempt_id)
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn consult_pre_start_send_refusal_reseats_and_counts_the_answer() {
    const ID: &str = "ct-consult-pre-start-send";
    let (rt, recorder, first) = pre_start_seat_fixture(ID, false);
    refuse_review_seat_send(&rt, &first).await;
    let mut again = pre_start_fresh_seat(&rt, &first).await;
    assert_eq!(again.session_id, first.session_id);
    assert_eq!(again.subject_key, first.subject_key);
    let consult = rt.store.get_consult(ID).unwrap().unwrap();
    assert!(
        rt.campaign
            .admit_frozen_consult_attempt(rt.owned_campaign_ports(), &consult, &mut again, now_ms())
            .await
    );
    assert_eq!(
        recorder.pin_select_calls.lock().unwrap()[0]
            .pin
            .as_ref()
            .unwrap()["model"],
        "test-provider/one"
    );
    let now = now_ms();
    rt.store
        .transition_llm_attempt(
            &again.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now,
        )
        .unwrap();
    let verdict = json!({
        "member_id": again.subject_key,
        "round": 1,
        "verdict_status": "need_more_context",
        "based_on": "P0",
        "basis_watermark": 0,
        "claims": [],
        "residual_gaps": [],
        "narrative": "The reseated member answered.",
        "requests": [{"type": "search", "target": "semantic: remaining risk", "priority": "useful"}],
    });
    rt.store
        .record_member_verdict(
            &again.attempt_id,
            &again.subject_key,
            &verdict.to_string(),
            "{}",
            now,
        )
        .unwrap();
    drive_pre_start_seat(&rt, ID).await;
    assert!(
        rt.store.get_merge_round(ID, 1).unwrap().is_some(),
        "an answer from the reseated member permits the merge"
    );
    assert!(rt
        .store
        .list_verdicts_by_round(ID, 1)
        .unwrap()
        .iter()
        .any(|v| v.attempt_id == again.attempt_id));
}

#[tokio::test]
async fn consult_pre_start_model_without_an_account_takes_the_existing_spare() {
    const ID: &str = "ct-consult-pre-start-no-account";
    let (rt, recorder, first) = pre_start_seat_fixture(ID, false);
    refuse_review_seat_send(&rt, &first).await;
    let mut again = pre_start_fresh_seat(&rt, &first).await;
    recorder
        .rejected_pins
        .lock()
        .unwrap()
        .insert("test-provider/one".into(), "account_pool_exhausted".into());
    let consult = rt.store.get_consult(ID).unwrap().unwrap();
    assert!(
        !rt.campaign
            .admit_frozen_consult_attempt(rt.owned_campaign_ports(), &consult, &mut again, now_ms())
            .await
    );
    let spare = pre_start_fresh_seat(&rt, &again).await;
    assert_eq!(spare.subject_key, "slot1:test-provider/two");
    assert_ne!(spare.session_id, again.session_id);
    refuse_review_seat_send(&rt, &spare).await;
    let second = pre_start_fresh_seat(&rt, &spare).await;
    assert_eq!(
        second.session_id, spare.session_id,
        "the failed pin admission did not spend the second re-seat"
    );
}

#[tokio::test]
async fn consult_third_pre_start_seat_refusal_is_not_rescheduled() {
    let (rt, _, mut seat) = pre_start_seat_fixture("ct-consult-pre-start-cap", false);
    for _ in 0..2 {
        refuse_review_seat_send(&rt, &seat).await;
        seat = pre_start_fresh_seat(&rt, &seat).await;
    }
    refuse_review_seat_send(&rt, &seat).await;
    drive_pre_start_seat(&rt, &seat.consult_id).await;
    let attempts = pre_start_seat_attempts(&rt, &seat.consult_id);
    assert_eq!(attempts.len(), 3);
    assert!(attempts
        .iter()
        .all(|attempt| attempt.state == LlmAttemptState::Failed));
}

async fn fail_review_seat_run(rt: &Arc<ManagerRuntime>, attempt: &LlmAttemptRecord, step: bool) {
    let now = now_ms();
    rt.store
        .transition_llm_attempt(
            &attempt.attempt_id,
            prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
            now,
        )
        .unwrap();
    let state = LlmRunnerLineageRunState::Error;
    *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
        send_acknowledged: true,
        status: LlmRunnerStatusSnapshot {
            state: Some(state),
            error: Some(
                json!({"class":"permanent","provider_code":"insufficient_quota","status":402,"message":"no credit"}),
            ),
            usage: Some(json!({"steps": u64::from(step), "input_tokens": 10, "output_tokens": 0})),
            ..Default::default()
        },
        read: empty_aggregator_read_snapshot(state),
    });
    let sent = rt
        .store
        .get_llm_attempt(&attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert!(
        rt.campaign
            .harvest_terminal_consult_attempt(
                rt.owned_campaign_ports(),
                &sent,
                &rt.core_ctx.project_root,
                None,
                now
            )
            .await
    );
}

#[tokio::test]
async fn spec_seat_run_that_started_is_not_reseated_unlike_a_pre_start_error() {
    let (started, _, first) = pre_start_seat_fixture("ct-spec-seat-started", true);
    fail_review_seat_run(&started, &first, true).await;
    drive_pre_start_seat(&started, &first.consult_id).await;
    assert_eq!(
        pre_start_seat_attempts(&started, &first.consult_id).len(),
        1
    );

    let (unstarted, _, first) = pre_start_seat_fixture("ct-spec-seat-no-step", true);
    fail_review_seat_run(&unstarted, &first, false).await;
    let second = pre_start_fresh_seat(&unstarted, &first).await;
    assert_eq!(second.session_id, first.session_id);
    assert_eq!(second.subject_key, first.subject_key);
}

#[tokio::test]
async fn spec_reviewer_seat_reseat_count_survives_restart() {
    let (rt, _, first) = pre_start_seat_fixture("ct-spec-seat-restart", true);
    refuse_review_seat_send(&rt, &first).await;
    let second = pre_start_fresh_seat(&rt, &first).await;
    refuse_review_seat_send(&rt, &second).await;
    let third = pre_start_fresh_seat(&rt, &second).await;
    refuse_review_seat_send(&rt, &third).await;
    let (restarted, _) = restarted_spare_runtime(&rt);
    restarted.campaign.consult.use_manual_drives_for_test();
    drive_pre_start_seat(&restarted, &third.consult_id).await;
    let attempts = pre_start_seat_attempts(&restarted, &third.consult_id);
    assert_eq!(attempts.len(), 3);
    assert!(attempts
        .iter()
        .all(|attempt| attempt.state == LlmAttemptState::Failed));
}

fn spec_partial_fixture(id: &str) -> (Arc<ManagerRuntime>, [LlmAttemptRecord; 2]) {
    let (rt, _, _) = pre_start_seat_fixture(id, true);
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE llm_attempt SET state='prepared', registry_context_json=?2
           WHERE consult_id=?1 AND phase='fanout' AND round=1",
        rusqlite::params![id, json!({"seat_recording":"record_finding"}).to_string()],
    )
    .unwrap();
    conn.execute(
        "UPDATE panel_round SET runner_up_json='[]' WHERE consult_id=?1 AND round=1",
        [id],
    )
    .unwrap();
    let mut seats = round_fanout_attempts(&rt, id, 1);
    seats.sort_by(|a, b| a.subject_key.cmp(&b.subject_key));
    (rt, seats.try_into().unwrap())
}

fn send_spec_partial_seat(rt: &ManagerRuntime, seat: &LlmAttemptRecord) -> LlmAttemptRecord {
    assert!(matches!(
        rt.store
            .transition_llm_attempt(
                &seat.attempt_id,
                prefrontal_core::consult::AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap(),
        prefrontal_core::consult::FenceOutcome::Applied(_)
    ));
    rt.store.get_llm_attempt(&seat.attempt_id).unwrap().unwrap()
}

fn record_spec_partial_blocker(rt: &ManagerRuntime, seat: &LlmAttemptRecord) -> Value {
    let finding = json!({
        "id": "recorded-blocker",
        "category": "coherence",
        "section": "design",
        "blocking": true,
        "detail": "The two reviewer paths disagree on the design.",
    });
    rt.store
        .record_seat_item_by_session(
            &seat.session_id,
            prefrontal_core_store::SeatRecordTool::Finding,
            now_ms(),
            || {
                Ok(prefrontal_core_store::SeatRecordInput::Record {
                    item_id: "recorded-blocker".into(),
                    body_json: finding.to_string(),
                })
            },
        )
        .unwrap()
        .unwrap();
    finding
}

fn refuse_spec_partial_reply(rt: &ManagerRuntime, sent: &LlmAttemptRecord) {
    assert!(rt.campaign.harvest_spec_member(
        rt.campaign_ports(),
        sent,
        Some("not a member reply"),
        false,
        now_ms(),
    ));
}

#[tokio::test]
async fn spec_partial_pre_start_drop_waits_for_panel_and_counts_its_blocker() {
    const ID: &str = "ct-spec-partial-pre-start";
    let (rt, [waiting, seat]) = spec_partial_fixture(ID);
    let seat = send_spec_partial_seat(&rt, &seat);
    let finding = record_spec_partial_blocker(&rt, &seat);
    refuse_spec_partial_reply(&rt, &seat);
    let retry = pre_start_fresh_seat(&rt, &seat).await;
    assert_eq!(retry.attempt_n, 2);
    let refusal = r#"{"code":"provider_refused","preStartSeatRefusal":"replaceModel"}"#;
    assert!(matches!(
        rt.store.fail_llm_attempt_send(&retry.attempt_id, refusal, now_ms()).unwrap(),
        prefrontal_core::consult::FenceOutcome::Applied(_)
    ));
    drive_pre_start_seat(&rt, ID).await;
    assert!(rt.store.list_verdicts_by_round(ID, 1).unwrap().is_empty(),
        "no partial may commit while the other seat is prepared");

    let last = send_spec_partial_seat(&rt, &waiting);
    assert!(matches!(
        rt.store.reject_llm_attempt_reply(&last.attempt_id, r#"{"code":"permanent_failure"}"#, None, now_ms()).unwrap(),
        prefrontal_core::consult::FenceOutcome::Applied(_)
    ));
    drive_pre_start_seat(&rt, ID).await;
    assert_eq!(rt.store.get_consult(ID).unwrap().unwrap().phase.token(), "merge",
        "the partial is the panel's only delivery");

    let (rt, _) = restarted_spare_runtime(&rt);
    rt.campaign.consult.use_manual_drives_for_test();
    let snapshot = rt.store.get_consult_snapshot(ID).unwrap().unwrap();
    let verdicts = rt.store.list_verdicts_by_round(ID, 1).unwrap();
    assert_eq!(verdicts.len(), 1);
    assert_eq!(verdicts[0].attempt_id, retry.attempt_id);
    let body: Value = serde_json::from_str(&verdicts[0].verdict_json).unwrap();
    assert_eq!(body["schema"], SPEC_MEMBER_REPLY_SCHEMA_V1);
    assert_eq!(body["findings"], json!([finding]));
    assert_eq!(body["proposed_sections"], json!([]));
    assert!(body["summary"].as_str().unwrap().contains("provider_refused"));
    let flags: Value = serde_json::from_str(&verdicts[0].ingest_flags_json).unwrap();
    assert_eq!(flags, json!({"schema": SPEC_MEMBER_REPLY_SCHEMA_V1, "partial": true}));
    let leaf = rt.store.get_llm_attempt(&retry.attempt_id).unwrap().unwrap();
    assert_eq!(leaf.state, LlmAttemptState::Failed);
    assert_eq!(leaf.error_json.as_deref(), Some(refusal));

    use prefrontal_core_store::{InsertSpecDecisionInput, SpecDecisionKind};
    for (round, trajectory) in [(0, "[4]"), (0, "[4,2]"), (1, "[4,2,1]")] {
        rt.store.insert_spec_decision(&InsertSpecDecisionInput {
            campaign_id: ID.into(), round_index: round, kind: SpecDecisionKind::Assessment,
            verdict: None, trigger: None, trajectory_json: trajectory.into(), novelty_rate: None,
            chair_supply_ids_json: "[]".into(), section_citations_json: "[]".into(),
            payload_text: json!({"trajectory": trajectory}).to_string(), actor: "aggregator".into(), created_at_ms: now_ms(),
        }).unwrap();
    }
    let decision_count = rt.store.list_spec_decisions(ID).unwrap().len();
    let (lists, rows) = rt.store.spec_decision_read_counts_for_tests();
    let aggregator = rt.campaign.prepare_spec_merge_attempt(rt.owned_campaign_ports(), &snapshot).await.unwrap();
    assert_eq!(rt.store.spec_decision_read_counts_for_tests(), (lists + 1, rows + decision_count));
    let payload = frozen_payload(&rt, &aggregator);
    let prompt = payload["prompt"].as_str().unwrap();
    assert!(prompt.contains("ASSESSMENT TRAJECTORY\n[4,2]\n"));
    let member_replies: Value = serde_json::from_str(
        prompt.split_once("MEMBER REPLIES\n").unwrap().1
            .split_once("\n\nFINAL INSTRUCTION").unwrap().0,
    ).unwrap();
    assert_eq!(member_replies[0]["member"], leaf.subject_key);
    assert_eq!(member_replies[0]["partial"], true);
    assert_eq!(member_replies[0]["reply"]["findings"][0]["id"], "slot1#1");

    let aggregator = send_spec_partial_seat(&rt, &aggregator);
    let reply = json!({
        "schema": SPEC_AGGREGATOR_REPLY_SCHEMA_V1,
        "findings": [],
        "revised_sections": [],
        "unrevised_sections": {"design": "The owner must resolve the conflicting paths."},
        "slice_plan": null,
        "convergence_assessment": {
            "trajectory": [4,2], "novelty_rate": 0.5, "chair_supply": [],
            "verdict": "CONTINUE", "continue_rounds": 1,
            "read": "Carry the blocking finding into the next round."
        },
        "summary": "The design still has a blocking finding.",
    });
    assert!(rt.campaign.harvest_spec_aggregator(
        rt.campaign_ports(), &aggregator, Some(&reply.to_string()), None, now_ms(),
    ));
    let round = rt.store.list_spec_rounds(ID).unwrap().into_iter()
        .find(|round| round.round == 1).expect("the round was recorded");
    let counts: Value = serde_json::from_str(&round.finding_counts_json).unwrap();
    assert_eq!(counts["blocking"], 1, "the aggregator submitted no findings of its own");
}

#[tokio::test]
async fn spec_partial_decode_refusal_parks_only_for_the_reviewer_without_findings() {
    const ID: &str = "ct-spec-partial-decode-refusal";
    let (rt, [left, right]) = spec_partial_fixture(ID);
    let left = send_spec_partial_seat(&rt, &left);
    record_spec_partial_blocker(&rt, &left);
    refuse_spec_partial_reply(&rt, &left);
    let right = send_spec_partial_seat(&rt, &right);
    refuse_spec_partial_reply(&rt, &right);
    drive_pre_start_seat(&rt, ID).await;
    let mut retries = round_fanout_attempts(&rt, ID, 1)
        .into_iter()
        .filter(|attempt| attempt.attempt_n == 2)
        .collect::<Vec<_>>();
    retries.sort_by(|a, b| a.subject_key.cmp(&b.subject_key));
    let [left, right]: [_; 2] = retries.try_into().unwrap();
    let left = send_spec_partial_seat(&rt, &left);
    refuse_spec_partial_reply(&rt, &left);
    let right = send_spec_partial_seat(&rt, &right);
    refuse_spec_partial_reply(&rt, &right);
    drive_pre_start_seat(&rt, ID).await;

    let verdicts = rt.store.list_verdicts_by_round(ID, 1).unwrap();
    assert_eq!(verdicts.len(), 1, "only the reviewer with findings delivered");
    assert_eq!(verdicts[0].attempt_id, left.attempt_id);
    let ask = |attempt: &LlmAttemptRecord| {
        AskStore::get(
            rt.store.as_ref(),
            &format!("owner-loop-wall-{}-decode", attempt.attempt_id),
        )
        .unwrap()
    };
    assert!(ask(&left).is_none(), "the partial reviewer was not lost");
    let decode_ask = ask(&right).expect("the empty reviewer still parks the round");
    assert_eq!(rt.store.get_consult(ID).unwrap().unwrap().phase.token(), "fanout");

    AskStore::persist_answer(rt.store.as_ref(), &decode_ask.request_id,
        "wait for a compatible reply decoder", now_ms()).unwrap();
    drive_pre_start_seat(&rt, ID).await;
    assert_eq!(rt.store.get_consult(ID).unwrap().unwrap().phase.token(), "fanout",
        "the recorded wait must not advance while the retained reply is invalid");

    // Simulate the same decoder check after support becomes available by using
    // a retained reply shape accepted by this build.
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let accepted = json!({"schema": SPEC_MEMBER_REPLY_SCHEMA_V1,
        "findings": [], "proposed_sections": [], "summary": "No findings."});
    conn.execute("UPDATE llm_attempt SET rejected_text=?2 WHERE attempt_id=?1",
        rusqlite::params![right.attempt_id, accepted.to_string()]).unwrap();
    drive_pre_start_seat(&rt, ID).await;
    assert_eq!(rt.store.get_consult(ID).unwrap().unwrap().phase.token(), "merge");
}

#[tokio::test]
async fn spec_partial_owner_is_a_survivor_before_retry_after_reload() {
    const ID: &str = "ct-spec-partial-survivor";
    let (rt, [left, right]) = spec_partial_fixture(ID);
    let left = send_spec_partial_seat(&rt, &left);
    let finding = record_spec_partial_blocker(&rt, &left);
    refuse_spec_partial_reply(&rt, &left);
    let right = send_spec_partial_seat(&rt, &right);
    assert!(matches!(
        rt.store.reject_llm_attempt_reply(&right.attempt_id, r#"{"code":"permanent_failure"}"#, None, now_ms()).unwrap(),
        prefrontal_core::consult::FenceOutcome::Applied(_)
    ));
    let body = json!({"schema": SPEC_MEMBER_REPLY_SCHEMA_V1,
        "findings": [finding], "proposed_sections": [], "summary": "Test partial."});
    let flags = json!({"schema": SPEC_MEMBER_REPLY_SCHEMA_V1, "partial": true});
    assert_eq!(rt.store.record_partial_member_verdict(
        &left.attempt_id, &left.subject_key, &body.to_string(), &flags.to_string(), now_ms(),
    ).unwrap(), prefrontal_core_store::PartialMemberVerdictOutcome::Recorded);

    let (restarted, _) = restarted_spare_runtime(&rt);
    restarted.campaign.consult.use_manual_drives_for_test();
    // The failed first attempt's decode error would ordinarily earn a retry.
    drive_pre_start_seat(&restarted, ID).await;
    assert_eq!(round_fanout_attempts(&restarted, ID, 1).len(), 2);
    assert_eq!(restarted.store.get_consult(ID).unwrap().unwrap().phase.token(), "merge");
    let verdicts = restarted.store.list_verdicts_by_round(ID, 1).unwrap();
    assert_eq!(verdicts.len(), 1);
    assert_eq!(verdicts[0].attempt_id, left.attempt_id);
    assert_eq!(serde_json::from_str::<Value>(&verdicts[0].verdict_json).unwrap(), body);
}

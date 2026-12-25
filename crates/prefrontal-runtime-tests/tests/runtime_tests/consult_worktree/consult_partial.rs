use super::{create_runtime_consult, evidence_source_fingerprint, now_ms, runtime, ManagerRuntime};
use prefrontal_campaign::consult::runtime::{parse_stored_member_verdict, render_consult_markdown};
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::{
    payload_digest, AttemptTrigger, BasedOnToken, ConsultPhase, ConsultSnapshot, EvidenceDraft,
    FenceOutcome, LifecyclePhase, LlmAttemptRecord, LlmAttemptState, PanelRoundInput,
    PrepareLlmAttemptInput, VerdictStatus,
};
use prefrontal_core_store::{
    dev_descriptor, AlfonsoCoreStore, PartialMemberVerdictOutcome, SeatRecordInput, SeatRecordTool,
};
use serde_json::{json, Value};
use std::sync::Arc;

fn snapshot(rt: &ManagerRuntime, id: &str) -> ConsultSnapshot {
    rt.store.get_consult_snapshot(id).unwrap().unwrap()
}

fn panel(id: &str, width: usize, sighted: bool) -> Arc<ManagerRuntime> {
    let rt = runtime();
    rt.campaign.consult.use_manual_drives_for_test();
    let consult = create_runtime_consult(&rt, id, &[]);
    if sighted {
        let unit = json!({
            "kind": "include", "path": "test.rs", "sha256": "fixture", "bytes": 4,
            "text": "test", "truncated": false,
            "source": {"tool": "evidence.include", "args": {}},
            "gathered_at_git_head": "", "supersedes": [],
        });
        rt.store
            .seed_include_evidence(
                id,
                &[EvidenceDraft {
                    kind: "include".into(),
                    source_fingerprint: evidence_source_fingerprint(&unit).unwrap(),
                    unit_json: unit.to_string(),
                }],
                now_ms(),
            )
            .unwrap();
    }
    rt.store.record_executable_plan(id, consult.phase_epoch, &json!({
        "schema": 1, "class": "EVALUATE", "evidence_mode": "shared", "gather": false,
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {"size": width, "iq_floor": 60, "diversity": "family", "class": "EVALUATE"},
    }).to_string(), now_ms()).unwrap();
    let members = (0..width)
        .map(|slot| json!({"routeKey": format!("mock/member-{slot}"), "promptParams": {}}))
        .collect::<Vec<_>>();
    rt.store
        .enter_fanout(
            ConsultPhase::Classify,
            consult.phase_epoch,
            &PanelRoundInput {
                consult_id: id.into(),
                round: 0,
                panel_json: json!(members).to_string(),
                runner_up_json: "[]".into(),
                admission_snapshot_ref: "partial-fixture".into(),
                shortfall_json: None,
                selection_meta_json: Some(json!({"width": width}).to_string()),
            },
            now_ms(),
        )
        .unwrap();
    rt
}

fn prepare(
    rt: &ManagerRuntime,
    id: &str,
    slot: usize,
    strike: i64,
    replaces: Option<&str>,
) -> LlmAttemptRecord {
    let subject = replaces.map_or_else(
        || format!("slot{slot}:mock/member-{slot}"),
        |_| format!("slot{slot}:mock/reseat"),
    );
    let attempt_id = format!(
        "{id}-{slot}-{strike}-{}",
        if replaces.is_some() {
            "reseat"
        } else {
            "first"
        }
    );
    let payload =
        json!({"prompt": "Review the evidence", "model": {"provider": "mock", "model": "member"}})
            .to_string();
    let mut context = json!({"seat_recording": "record_claim", "forced_final": true});
    if let Some(replaces) = replaces {
        context["replaces_subject"] = json!(replaces);
        context["member"] = json!({"routeKey": "mock/reseat", "promptParams": {}});
    }
    rt.store
        .prepare_llm_attempt(
            &PrepareLlmAttemptInput {
                attempt_id: attempt_id.clone(),
                consult_id: id.into(),
                phase: ConsultPhase::Fanout,
                round: 0,
                subject_key: subject,
                attempt_n: strike,
                input_evidence_watermark: 0,
                payload_digest: payload_digest(&payload).unwrap(),
                send_payload_json: payload,
                registry_context_json: Some(context.to_string()),
                session_id: format!("session-{attempt_id}"),
                send_id: format!("send-{attempt_id}"),
                next_action_at: now_ms(),
            },
            now_ms(),
        )
        .unwrap();
    rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap()
}

fn sent(rt: &ManagerRuntime, attempt: &LlmAttemptRecord) {
    assert!(matches!(
        rt.store
            .transition_llm_attempt(
                &attempt.attempt_id,
                AttemptTrigger::SendAcknowledged,
                now_ms(),
            )
            .unwrap(),
        FenceOutcome::Applied(_)
    ));
}

fn claim(rt: &ManagerRuntime, attempt: &LlmAttemptRecord, claim_id: &str) -> Value {
    let body = json!({
        "id": claim_id, "stance": "support", "statement": "Recorded claim",
        "confidence": 0.8, "evidence_refs": ["ev-1"], "contra_evidence_refs": [],
    });
    rt.store
        .record_seat_item_by_session(&attempt.session_id, SeatRecordTool::Claim, now_ms(), || {
            Ok(SeatRecordInput::Record {
                item_id: claim_id.into(),
                body_json: body.to_string(),
            })
        })
        .unwrap()
        .unwrap();
    body
}

fn withdraw(rt: &ManagerRuntime, attempt: &LlmAttemptRecord, claim_id: &str) {
    let ack = rt
        .store
        .record_seat_item_by_session(&attempt.session_id, SeatRecordTool::Claim, now_ms(), || {
            Ok(SeatRecordInput::Withdraw {
                item_id: claim_id.into(),
                reason: "unchecked".into(),
            })
        })
        .unwrap()
        .unwrap();
    assert_eq!(ack.live_count, 0);
}

fn fail(rt: &ManagerRuntime, attempt: &LlmAttemptRecord) -> LlmAttemptRecord {
    match rt
        .store
        .reject_llm_attempt_reply(
            &attempt.attempt_id,
            r#"{"code":"session_error"}"#,
            None,
            now_ms(),
        )
        .unwrap()
    {
        FenceOutcome::Applied(row) => row,
        FenceOutcome::Lost => panic!("expected a sent attempt"),
    }
}

async fn drive(rt: &Arc<ManagerRuntime>, view: &ConsultSnapshot) -> bool {
    rt.campaign
        .consult_runtime_drive_consult_fanout(rt.owned_campaign_ports(), view)
        .await
        .unwrap()
}

#[tokio::test]
async fn all_partial_panel_survives_reload_and_only_sighted_claims_enter_the_matrix() {
    for sighted in [true, false] {
        let id = "ct-partial-panel";
        let rt = panel(id, 2, sighted);
        let left = prepare(&rt, id, 0, 3, None);
        let right = prepare(&rt, id, 1, 2, None);
        sent(&rt, &left);
        let expected = claim(&rt, &left, "left");
        let left = fail(&rt, &left);
        assert!(
            rt.campaign
                .create_consult_successor(rt.campaign_ports(), &snapshot(&rt, id).consult, &left)
                .unwrap()
                .is_none(),
            "the attempt cap writes a dead member marker"
        );
        let waiting = snapshot(&rt, id);
        assert_eq!(
            waiting.member_verdicts[0].verdict_json,
            r#"{"dead_member":true}"#
        );
        assert!(!drive(&rt, &waiting).await);
        assert_eq!(snapshot(&rt, id).member_verdicts, waiting.member_verdicts);

        sent(&rt, &right);
        claim(&rt, &right, "right");
        let right = fail(&rt, &right);
        let ready = snapshot(&rt, id);
        let watermark = ready.panel_round.as_ref().unwrap().evidence_watermark;
        assert_eq!(watermark > 0, sighted);
        assert!(
            drive(&rt, &ready).await,
            "both dropped seats delivered a partial"
        );

        let reader = AlfonsoCoreStore::open_read_only(&dev_descriptor(
            "partial-reload",
            rt.core_ctx.sqlite_path.to_string_lossy(),
        ))
        .unwrap();
        let reloaded = reader.get_consult_snapshot(id).unwrap().unwrap();
        assert_eq!(reloaded.consult.phase, LifecyclePhase::Synthesize);
        assert_eq!(reloaded.member_verdicts.len(), 2);
        let row = reloaded
            .member_verdicts
            .iter()
            .find(|row| row.attempt_id == left.attempt_id)
            .unwrap();
        let verdict = parse_stored_member_verdict(row).unwrap();
        assert_eq!(verdict.verdict_status, VerdictStatus::Partial);
        assert_eq!(verdict.based_on, BasedOnToken::PackageRound(0));
        assert_eq!(verdict.basis_watermark, watermark);
        assert_eq!(row.based_on, watermark);
        assert_eq!(
            serde_json::to_value(&verdict.claims).unwrap(),
            json!([expected])
        );
        assert!(verdict.narrative.is_empty());
        assert_eq!(verdict.residual_gaps.len(), 1);
        assert!(verdict.residual_gaps[0].contains("The seat stopped before it submitted"));
        assert!(verdict.residual_gaps[0].contains("session_error"));
        let expected_flags = if sighted {
            json!([])
        } else {
            json!([{"claim_id":"left", "rejected_evidence_refs":["ev-1"]}])
        };
        assert_eq!(
            serde_json::from_str::<Value>(&row.ingest_flags_json).unwrap(),
            expected_flags
        );
        for before in [&left, &right] {
            let after = reloaded
                .attempts
                .iter()
                .find(|a| a.attempt_id == before.attempt_id)
                .unwrap();
            assert_eq!(after.state, before.state);
            assert_eq!(after.error_json, before.error_json);
        }
        assert!(!drive(&rt, &ready).await);
        assert_eq!(snapshot(&rt, id).member_verdicts, reloaded.member_verdicts);

        rt.campaign
            .consult_runtime_drive_consult_synthesize(rt.owned_campaign_ports(), &reloaded)
            .await
            .unwrap();
        let chair = snapshot(&rt, id)
            .attempts
            .into_iter()
            .find(|a| a.phase == ConsultPhase::Synthesize)
            .unwrap();
        let assessment: Value =
            serde_json::from_str(chair.registry_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(assessment["header"]["surviving_members"], 2);
        assert_eq!(assessment["header"]["forced_final"], false);
        assert_eq!(assessment["verdicts"].as_array().unwrap().len(), 2);
        assert_eq!(
            assessment["matrix"]["citation_health"]
                .as_array()
                .unwrap()
                .len(),
            if sighted { 2 } else { 0 }
        );
        assert_eq!(
            assessment["sentinels"]
                .as_array()
                .unwrap()
                .contains(&json!("panel_below_breadth")),
            !sighted
        );
        let payload = rt
            .store
            .get_llm_attempt_payload(&chair.attempt_id)
            .unwrap()
            .unwrap();
        let payload: Value = serde_json::from_str(&payload).unwrap();
        assert!(payload["prompt"]
            .as_str()
            .unwrap()
            .contains("Some verdicts are partial"));
        assert!(render_consult_markdown(&assessment)
            .0
            .contains("partial: stopped before submitting"));
        let detail = rt
            .campaign
            .consult_runtime_consult_get_query_seam(rt.campaign_ports(), json!({"consultId": id}))
            .unwrap();
        let shown = crate::athena_render::render_view(
            &json!({"operation": "detail", "reply": detail, "now_ms": now_ms()}),
        )
        .unwrap();
        assert!(
            shown.contains("partial: stopped before submitting"),
            "{shown}"
        );
        let shortfall = assessment["header"]["panelSeating"]["shortfallText"]
            .as_str()
            .unwrap();
        assert!(
            shortfall.contains("these seats stopped before they submitted"),
            "{shortfall}"
        );
        assert!(!shortfall.contains("member_died"), "{shortfall}");
    }
}

#[tokio::test]
async fn partial_write_waits_for_a_successor_that_committed_after_the_snapshot() {
    let id = "ct-partial-concurrent-successor";
    let rt = panel(id, 2, false);
    let left = prepare(&rt, id, 0, 2, None);
    sent(&rt, &left);
    claim(&rt, &left, "left");
    fail(&rt, &left);
    let right = prepare(&rt, id, 1, 2, None);
    sent(&rt, &right);
    let right = fail(&rt, &right);
    let stale = snapshot(&rt, id);
    let retry = rt
        .campaign
        .create_consult_successor(rt.campaign_ports(), &stale.consult, &right)
        .unwrap()
        .unwrap();

    assert!(!drive(&rt, &stale).await);
    let waiting = snapshot(&rt, id);
    assert_eq!(waiting.consult.phase, LifecyclePhase::Fanout);
    assert!(waiting.member_verdicts.is_empty());
    sent(&rt, &retry);
    fail(&rt, &retry);
    assert!(drive(&rt, &snapshot(&rt, id)).await);
    assert_eq!(
        snapshot(&rt, id).member_verdicts[0].attempt_id,
        left.attempt_id
    );
}

#[tokio::test]
async fn seeded_successor_refused_before_send_banks_a_panel_of_one_partial() {
    let id = "ct-partial-refused-successor";
    let rt = panel(id, 1, false);
    let first = prepare(&rt, id, 0, 1, None);
    sent(&rt, &first);
    claim(&rt, &first, "carried");
    let first = fail(&rt, &first);
    let initial = snapshot(&rt, id);
    let retry = rt
        .campaign
        .create_consult_successor(rt.campaign_ports(), &initial.consult, &first)
        .unwrap()
        .unwrap();
    assert!(matches!(
        rt.store
            .fail_llm_attempt_send(
                &retry.attempt_id,
                r#"{"code":"provider_refused","preStartSeatRefusal":"replaceModel"}"#,
                now_ms()
            )
            .unwrap(),
        FenceOutcome::Applied(_)
    ));
    assert!(drive(&rt, &snapshot(&rt, id)).await);
    let settled = snapshot(&rt, id);
    assert_eq!(settled.member_verdicts.len(), 1);
    assert_eq!(settled.member_verdicts[0].attempt_id, retry.attempt_id);
    assert_eq!(
        parse_stored_member_verdict(&settled.member_verdicts[0])
            .unwrap()
            .claims[0]
            .id,
        "carried"
    );
    assert!(rt
        .campaign
        .consult_runtime_drive_consult_synthesize(rt.owned_campaign_ports(), &settled)
        .await
        .unwrap());
    let result = snapshot(&rt, id)
        .synthesis_result
        .expect("the partial passed the panel-of-one fence");
    let result: Value = serde_json::from_str(&result.result_json).unwrap();
    assert_eq!(result["verdicts"][0]["verdict_status"], "partial");
}

#[tokio::test]
async fn a_failed_leaf_with_a_partial_skips_recovery_on_the_next_pass() {
    let id = "ct-partial-already-banked";
    let rt = panel(id, 1, false);
    let first = prepare(&rt, id, 0, 1, None);
    sent(&rt, &first);
    let claim = claim(&rt, &first, "first");
    fail(&rt, &first);
    let verdict = json!({
        "member_id": first.subject_key, "round": 0, "based_on": "P0", "basis_watermark": 0,
        "verdict_status": "partial", "claims": [claim], "residual_gaps": ["stopped"], "narrative": "",
    });
    assert_eq!(
        rt.store
            .record_partial_member_verdict(
                &first.attempt_id,
                &first.subject_key,
                &verdict.to_string(),
                "[]",
                7
            )
            .unwrap(),
        PartialMemberVerdictOutcome::Recorded
    );
    let banked = snapshot(&rt, id);
    assert!(
        drive(&rt, &banked).await,
        "a persisted partial counts before considering strike two"
    );
    let after = snapshot(&rt, id);
    assert_eq!(after.attempts.len(), 1);
    assert_eq!(after.member_verdicts, banked.member_verdicts);
}

#[tokio::test]
async fn only_the_leaf_can_deliver_a_partial_after_withdrawal_or_reseat() {
    for same_route in [true, false] {
        let id = "ct-partial-empty-leaf";
        let rt = panel(id, 1, false);
        let first = prepare(&rt, id, 0, 1, None);
        sent(&rt, &first);
        claim(&rt, &first, "must-not-return");
        let first = fail(&rt, &first);
        let leaf = if same_route {
            let current = snapshot(&rt, id);
            rt.campaign
                .create_consult_successor(rt.campaign_ports(), &current.consult, &first)
                .unwrap()
                .unwrap()
        } else {
            prepare(&rt, id, 0, 1, Some(&first.subject_key))
        };
        sent(&rt, &leaf);
        if same_route {
            withdraw(&rt, &leaf, "must-not-return");
        } else {
            assert!(rt
                .store
                .list_seat_record_items(&leaf.attempt_id)
                .unwrap()
                .is_empty());
        }
        for trigger in [
            AttemptTrigger::BeginCancellation,
            AttemptTrigger::GraceExpiredWithoutProof,
        ] {
            assert!(matches!(
                rt.store
                    .transition_llm_attempt(&leaf.attempt_id, trigger, now_ms())
                    .unwrap(),
                FenceOutcome::Applied(_)
            ));
        }
        assert_eq!(
            rt.store
                .get_llm_attempt(&leaf.attempt_id)
                .unwrap()
                .unwrap()
                .state,
            LlmAttemptState::Dead
        );
        assert!(!drive(&rt, &snapshot(&rt, id)).await);
        let settled = snapshot(&rt, id);
        assert!(settled.member_verdicts.is_empty());
        assert_eq!(settled.consult.phase, LifecyclePhase::Failed);
    }
}

use prefrontal_core::campaign::spec::{SpecMemberReply, SPEC_MEMBER_REPLY_SCHEMA_V1};
use prefrontal_core::consult::assessment::MAX_CLAIMS_PER_VERDICT;
use prefrontal_core::consult::matrix::{agreement_matrix, process_verdicts};
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::consult::{LlmAttemptState, MemberVerdict, StanceEdgeValidity};

use crate::campaign::CampaignService;

use super::*;

fn submitted_claim(id: &str, statement: &str) -> Value {
    let mut item = claim(id, statement);
    let object = item.as_object_mut().unwrap();
    object.remove("withdrawn");
    object.remove("reason");
    item
}

fn verdict_reply(claims: Vec<Value>) -> String {
    json!({
        "member_id": "seat", "round": 0, "verdict_status": "final", "based_on": "P0",
        "basis_watermark": 0, "claims": claims, "residual_gaps": [],
        "requests": [], "narrative": "Review complete",
    })
    .to_string()
}

#[test]
fn empty_record_preserves_submitted_claims_including_duplicates() {
    let tool = SeatRecordTool::Claim;
    let claims = vec![
        submitted_claim("z", "first z"),
        submitted_claim("a", "one a"),
        submitted_claim("z", "second z"),
    ];
    let reply = verdict_reply(claims.clone());
    for offered in [false, true] {
        let (_scratch, store, attempt) = fixture::sent_seat(tool, offered);
        assert!(CampaignService::harvest_verdict_member_from_store(
            &store,
            &attempt,
            Some(&reply),
            false,
            NOW + 10,
        ));
        let verdicts = store
            .list_verdicts_by_round(&attempt.consult_id, 0)
            .unwrap();
        let verdict: Value = serde_json::from_str(&verdicts[0].verdict_json).unwrap();
        assert_eq!(verdict["claims"], json!(claims));
    }
}

#[test]
fn retry_after_close_harvests_the_whole_frozen_record_and_preserves_a_dangling_edge() {
    let tool = SeatRecordTool::Claim;
    let (_scratch, store, attempt) = fixture::sent_seat(tool, true);
    let record = |item: &Value, now| {
        record_seat_item(&store, &attempt.session_id, tool, item, NOW + now).unwrap()
    };
    let withdrawn = claim("A", "withdrawn target");
    record(&withdrawn, 8).unwrap();
    let mut source = claim("B", "claim with withdrawn target");
    source["target_claim_id"] = json!("A");
    record(&source, 9).unwrap();
    record(&withdrawal(withdrawn, "retracted"), 10).unwrap();
    let mut expected = vec!["B".to_owned()];
    for (offset, i) in (0..MAX_CLAIMS_PER_VERDICT).rev().enumerate() {
        let id = format!("claim-{i:02}");
        record(&claim(&id, "recorded only"), 11 + offset as i64).unwrap();
        expected.push(id);
    }

    let reply = verdict_reply(Vec::new());
    // Interrupt after the close by asking harvest for a round with no ledger row.
    let mut missing_panel = attempt.clone();
    missing_panel.round = 1;
    let frozen = store.list_seat_record_items(&attempt.attempt_id).unwrap();
    assert!(!CampaignService::harvest_verdict_member_from_store(
        &store,
        &missing_panel,
        Some(&reply),
        false,
        NOW + 100,
    ));
    let stored_attempt = store.get_llm_attempt(&attempt.attempt_id).unwrap().unwrap();
    assert_eq!(stored_attempt.state, LlmAttemptState::Sent);
    assert_eq!(
        record(&claim("late", "arrived after close"), 101)
            .unwrap_err()
            .code(),
        "attempt_settled"
    );
    assert_eq!(
        store.list_seat_record_items(&attempt.attempt_id).unwrap(),
        frozen
    );

    assert!(CampaignService::harvest_verdict_member_from_store(
        &store,
        &stored_attempt,
        Some(&reply),
        false,
        NOW + 102,
    ));
    let verdicts = store
        .list_verdicts_by_round(&attempt.consult_id, 0)
        .unwrap();
    let verdict: MemberVerdict = serde_json::from_str(&verdicts[0].verdict_json).unwrap();
    assert_eq!(verdict.claims.len(), MAX_CLAIMS_PER_VERDICT + 1);
    assert_eq!(
        verdict
            .claims
            .iter()
            .map(|item| &item.id)
            .collect::<Vec<_>>(),
        expected.iter().collect::<Vec<_>>()
    );
    let matrix = agreement_matrix(&process_verdicts(&[verdict], &[]));
    assert_eq!(matrix.stance_edges.len(), 1);
    assert_eq!(matrix.stance_edges[0].target_claim_id, "A");
    assert_eq!(
        matrix.stance_edges[0].validity,
        StanceEdgeValidity::UnknownTarget
    );
}

#[test]
fn spec_harvest_replaces_first_match_in_place_and_appends_remaining_items() {
    let tool = SeatRecordTool::Finding;
    let (_scratch, store, attempt) = fixture::sent_seat(tool, true);
    let record = |item: &Value, now| {
        record_seat_item(&store, &attempt.session_id, tool, item, NOW + now)
            .unwrap()
            .unwrap()
    };
    record(&finding(Some("replace"), "previous replace"), 8);
    record(&finding(Some("keep"), "retained"), 9);
    let revive = finding(Some("revive"), "previous revive");
    record(&revive, 10);
    let drop = finding(Some("drop"), "previous drop");
    record(&drop, 11);
    record(&withdrawal(revive, "not ready"), 12);
    record(&withdrawal(drop, "retracted"), 13);
    let submitted = |id, detail| {
        let mut item = finding(id, detail);
        item.as_object_mut().unwrap().remove("withdrawn");
        item.as_object_mut().unwrap().remove("reason");
        item
    };
    let reply = json!({
        "schema": SPEC_MEMBER_REPLY_SCHEMA_V1,
        "findings": [
            submitted(Some("Keep"), "different case"),
            submitted(Some("revive"), "back in the original slot"),
            submitted(Some("replace"), "replacement"),
            submitted(Some("replace"), "second submission with same id"),
            submitted(None, "no id"),
        ],
        "proposed_sections": [], "summary": "Review complete",
    })
    .to_string();
    assert!(CampaignService::harvest_spec_member_from_store(
        &store,
        &attempt,
        Some(&reply),
        false,
        NOW + 14,
    ));
    let verdicts = store
        .list_verdicts_by_round(&attempt.consult_id, 0)
        .unwrap();
    let reply: SpecMemberReply = serde_json::from_str(&verdicts[0].verdict_json).unwrap();
    let got: Vec<_> = reply
        .findings
        .iter()
        .map(|item| (item.id.as_deref(), item.detail.as_str()))
        .collect();
    assert_eq!(
        got,
        [
            (Some("replace"), "replacement"),
            (Some("keep"), "retained"),
            (Some("revive"), "back in the original slot"),
            (Some("Keep"), "different case"),
            (Some("replace"), "second submission with same id"),
            (None, "no id"),
        ]
    );
}

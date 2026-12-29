use super::*;
use cortexkit_role_routing::panel::PanelReplacement;
use prefrontal_base::routing_cooldown::s09_tests::{bytes, describe, input, panel, recorder, seat};
use prefrontal_base::routing_cooldown::RouteCooldownRecorder;
use prefrontal_core::consult::{ConsultPhase, LlmAttemptState};
use serde_json::json;

/// The stored attempt that seated `member`, as a later process reads it.
fn seated_by(slot: usize, member: &PanelMember) -> LlmAttemptRecord {
    let subject = format!("slot{slot}:{}", member.route_key);
    LlmAttemptRecord {
        attempt_id: format!("ct-fanout-0-{subject}-1"),
        consult_id: "ct".into(),
        phase: ConsultPhase::Fanout,
        round: 0,
        subject_key: subject,
        attempt_n: 1,
        phase_epoch: 0,
        input_evidence_watermark: 0,
        send_payload_json: String::new(),
        payload_digest: String::new(),
        registry_context_json: Some(json!({"slot":slot,"member":member}).to_string()),
        usage_json: None,
        session_id: String::new(),
        send_id: String::new(),
        state: LlmAttemptState::Prepared,
        next_action_at: 0,
        probe_attempts: 0,
        cancel_requested_at: None,
        cancel_grace_at: None,
        result_ref: None,
        rejected_text: None,
        error_json: None,
        late_recovery_status: None,
        created_at: 0,
        sent_at: None,
        settled_at: None,
    }
}

fn round(members: &[Option<PanelMember>], meta: &str) -> PanelRoundInput {
    PanelRoundInput {
        consult_id: "ct".into(),
        round: 1,
        panel_json: serde_json::to_string(members).unwrap(),
        runner_up_json: "[]".into(),
        admission_snapshot_ref: "panel".into(),
        shortfall_json: None,
        selection_meta_json: Some(meta.into()),
    }
}

/// The decisions that the record's replacements seated, in order.
fn decisions(record: &Value) -> Vec<&str> {
    record["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|step| step["seat"]["answer"]["decision_id"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn replacements_of_one_pass_and_of_stored_attempts_all_reach_routings_check() {
    let replaced = |slot, provider| {
        bytes(json!({"result":PanelReplacement::seated("panel", seat(slot, provider, "new"))}))
    };
    let (reader, _) = recorder(
        vec![
            bytes(describe()),
            bytes(panel(vec![
                seat(0, "a", "m"),
                seat(1, "b", "m"),
                seat(2, "c", "m"),
            ])),
            replaced(0, "d"),
            replaced(1, "e"),
            // The route that took the first seat can't take another one.
            replaced(2, "d"),
            replaced(2, "f"),
        ],
        vec![],
    );
    let selected = reader.select_panel(input()).await.unwrap();
    let meta = selected.policy.unwrap().to_string();
    let members = selected.members.into_iter().map(Some).collect::<Vec<_>>();
    let member = |slot: usize| members[slot].as_ref().unwrap();

    let record = current(Some(&meta), member(0), &members, &[], &[]).unwrap();
    let (first, _) = reader.replace_panel(record, 0, vec![], None).await.unwrap();
    let first = first.unwrap();
    let prepared = [first.clone()];
    let record = current(Some(&meta), member(1), &members, &[], &prepared).unwrap();
    assert_eq!(decisions(&record), ["decision-d-new"]);
    let (second, _) = reader.replace_panel(record, 1, vec![], None).await.unwrap();
    let second = second.unwrap();

    let attempts = [seated_by(0, &first), seated_by(1, &second)];
    let record = current(Some(&meta), member(2), &members, &attempts, &[]).unwrap();
    assert_eq!(decisions(&record), ["decision-d-new", "decision-e-new"]);
    let error = reader
        .replace_panel(record.clone(), 2, vec![], None)
        .await
        .unwrap_err();
    assert!(error.contains("ReusedRoute"), "{error}");
    let (third, record) = reader.replace_panel(record, 2, vec![], None).await.unwrap();
    assert_eq!(third.unwrap().route_key, "f/new");
    assert_eq!(
        decisions(&record),
        ["decision-d-new", "decision-e-new", "decision-f-new"]
    );

    // The next round starts with both stored replacements in its own record.
    let mut next = round(&[Some(first), Some(second), members[2].clone()], &meta);
    keep_in_round(&mut next, &attempts).unwrap();
    assert!(!next.panel_json.contains(PANEL_REPLACEMENT));
    let record = current(
        next.selection_meta_json.as_deref(),
        member(2),
        &[],
        &[],
        &[],
    )
    .unwrap();
    assert_eq!(decisions(&record), ["decision-d-new", "decision-e-new"]);
    let settled = next.clone();
    keep_in_round(&mut next, &attempts).unwrap();
    assert_eq!(next, settled, "a second pass finds nothing to move");
}

#[test]
fn diverging_copies_of_older_members_are_put_together_without_repeating_a_step() {
    let step =
        |decision: &str| json!({"panel_id":"panel","seat":{"answer":{"decision_id":decision}}});
    let member = |route: &str, history: Vec<Value>| PanelMember {
        route_key: route.into(),
        prompt_params: json!({
            "panel_id":"panel",
            "panel_record":{"answer":{"panel_id":"panel"},"history":history},
        }),
        family: None,
        temperature: None,
        max_output_tokens: None,
        context_window: None,
        seat_variant: None,
    };
    let members = [
        Some(member("p/a", vec![step("one"), step("two")])),
        Some(member("p/b", vec![step("one"), step("three")])),
        Some(member("p/c", vec![])),
    ];
    for meta in [
        None,
        Some(json!({"routing_v1_panel":{"answer":{"panel_id":"panel"},"history":[]}}).to_string()),
    ] {
        let last = members[2].as_ref().unwrap();
        let record = current(meta.as_deref(), last, &members, &[], &[]).unwrap();
        assert_eq!(decisions(&record), ["one", "two", "three"]);
    }
    // A member of another panel neither uses this record nor adds to it.
    let mut other = members[0].clone().unwrap();
    other.prompt_params["panel_id"] = json!("other");
    other
        .prompt_params
        .as_object_mut()
        .unwrap()
        .remove("panel_record");
    let meta = json!({"routing_v1_panel":{"answer":{"panel_id":"panel"},"history":[]}}).to_string();
    assert!(current(Some(&meta), &other, &members, &[], &[]).is_none());
}

#[tokio::test]
async fn a_round_of_five_seats_stores_its_record_once() {
    let seats = ["a", "b", "c", "d", "e"]
        .into_iter()
        .enumerate()
        .map(|(slot, provider)| seat(slot as u64, provider, "m"))
        .collect();
    let (reader, _) = recorder(vec![bytes(describe()), bytes(panel(seats))], vec![]);
    let selected = reader.select_panel(input()).await.unwrap();
    let meta = selected.policy.unwrap();
    let stored = |members: &[PanelMember]| {
        let panel = serde_json::to_string(members).unwrap().len();
        let attempts = members
            .iter()
            .enumerate()
            .map(|(slot, member)| seated_by(slot, member).registry_context_json.unwrap().len())
            .sum::<usize>();
        meta.to_string().len() + panel + attempts
    };
    let after = stored(&selected.members);
    // What the same round took while every member also carried the record.
    let mut copied = selected.members.clone();
    for member in &mut copied {
        member.prompt_params["panel_record"] = meta["routing_v1_panel"].clone();
    }
    let before = stored(&copied);
    let record = meta["routing_v1_panel"].to_string().len();
    assert!(before - after > 10 * record, "{before} -> {after}");
    assert!(after * 2 < before, "{before} -> {after}");
    assert!(selected.members.iter().all(|member| {
        member.prompt_params["panel_id"] == "panel"
            && member.prompt_params["decision_id"].is_string()
            && member.prompt_params["routing_answer"].is_object()
    }));
}

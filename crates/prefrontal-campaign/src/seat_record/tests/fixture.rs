use prefrontal_core::campaign::{
    CampaignPhase, CampaignStore, MutationOutcome, OpenSpecRoundInput,
};
use prefrontal_core::consult::{
    payload_digest, AttemptTrigger, ConsultCasOutcome, ConsultPhase, ConsultStore,
    CreateConsultInput, LlmAttemptRecord, LlmAttemptState, PanelRoundInput, PrepareLlmAttemptInput,
};
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, work_graph_fixtures::spec_test::SpecCampaignFixture,
    ProjectIdentitySnapshot,
};
use prefrontal_test_support::ScratchDir;

use super::*;

pub(super) const NOW: i64 = 1_800_000_000_000;

pub(super) fn sent_seat(
    tool: SeatRecordTool,
    offered: bool,
) -> (ScratchDir, AlfonsoCoreStore, LlmAttemptRecord) {
    let scratch = ScratchDir::new("campaign-seat-record");
    let store = open_migrated_for_tests(&dev_descriptor(
        "prefrontal",
        scratch.path().join("campaign.sqlite3").to_string_lossy(),
    ))
    .unwrap();
    let consult_id = "ct_seat_record";
    let panel = PanelRoundInput {
        consult_id: consult_id.into(),
        round: 0,
        panel_json: "[]".into(),
        runner_up_json: "[]".into(),
        admission_snapshot_ref: "fixture".into(),
        shortfall_json: None,
        selection_meta_json: None,
    };
    match tool {
        SeatRecordTool::Claim => open_verdict_round(&store, panel),
        SeatRecordTool::Finding => open_spec_round(&store, panel),
    }
    let input = PrepareLlmAttemptInput {
        attempt_id: "attempt-seat".into(),
        consult_id: consult_id.into(),
        phase: ConsultPhase::Fanout,
        round: 0,
        subject_key: "slot0:fixture/reviewer".into(),
        attempt_n: 1,
        input_evidence_watermark: 0,
        send_payload_json: "{}".into(),
        payload_digest: payload_digest("{}").unwrap(),
        registry_context_json: offered
            .then(|| json!({"seat_recording": tool.tool_name()}).to_string()),
        session_id: "session-seat".into(),
        send_id: "send-seat".into(),
        next_action_at: NOW + 20,
    };
    store.prepare_llm_attempt(&input, NOW + 6).unwrap();
    store
        .transition_llm_attempt(&input.attempt_id, AttemptTrigger::SendAcknowledged, NOW + 7)
        .unwrap();
    let attempt = store.get_llm_attempt(&input.attempt_id).unwrap().unwrap();
    assert_eq!(attempt.state, LlmAttemptState::Sent);
    (scratch, store, attempt)
}

fn open_verdict_round(store: &AlfonsoCoreStore, panel: PanelRoundInput) {
    let root = "/repo/fixture";
    store
        .create_consult_with_project_identity(
            &CreateConsultInput {
                consult_id: panel.consult_id.clone(),
                caller_kind: "primary".into(),
                caller_session: None,
                caller_directory: root.into(),
                panel_context: None,
                prompt_json: "{}".into(),
                resolved_scope_json: "{}".into(),
                roster_json: "[]".into(),
                selection_mode: "roster".into(),
                effective_config_json: None,
                available_models_json: "[]".into(),
                exclude_route_keys_json: "[]".into(),
                subscription_keys_json: "[]".into(),
                caller_provider_id: "fixture".into(),
                evidence_head_sha: String::new(),
                evidence_ref: None,
                evidence_includes_json: "[]".into(),
                spec_draft_snapshot: None,
            },
            &ProjectIdentitySnapshot::new(root, "project", false, None).unwrap(),
            NOW + 1,
        )
        .unwrap();
    assert!(matches!(
        store
            .enter_fanout(ConsultPhase::Classify, 0, &panel, NOW + 5)
            .unwrap(),
        ConsultCasOutcome::Applied { .. }
    ));
}

fn open_spec_round(store: &AlfonsoCoreStore, panel: PanelRoundInput) {
    use CampaignPhase::{Classify, Gather, SpecRoundsPending};
    let id = &panel.consult_id;
    let campaign = SpecCampaignFixture {
        campaign_id: id.clone(),
        caller_kind: "primary".into(),
        caller_session: None,
        caller_directory: "/repo/fixture".into(),
        prompt_json: "{}".into(),
        resolved_scope_json: "{}".into(),
        roster_json: "[]".into(),
        selection_mode: "roster".into(),
        effective_config_json: None,
        available_models_json: "[]".into(),
        exclude_route_keys_json: "[]".into(),
        subscription_keys_json: "[]".into(),
        caller_provider_id: "fixture".into(),
        panel_context: None,
        caller_harness: None,
        caller_identity: None,
    }
    .seed(store, NOW + 1)
    .unwrap();
    let generation = campaign.lease_generation;
    let epoch = campaign.phase_epoch;
    assert_eq!(
        store
            .transition_campaign(id, generation, Classify, epoch, Gather, -1, NOW + 2)
            .unwrap(),
        MutationOutcome::Applied
    );
    assert_eq!(
        store
            .mark_campaign_evidence_closed(id, generation, 0, NOW + 3)
            .unwrap(),
        MutationOutcome::Applied
    );
    assert_eq!(
        store
            .transition_campaign(
                id,
                generation,
                Gather,
                epoch + 1,
                SpecRoundsPending,
                -1,
                NOW + 4
            )
            .unwrap(),
        MutationOutcome::Applied
    );
    assert_eq!(
        store
            .open_spec_round(&OpenSpecRoundInput {
                campaign_id: id.clone(),
                expected_generation: generation,
                expected_phase_epoch: epoch + 2,
                expected_phase: SpecRoundsPending,
                round: 0,
                panel,
                now: NOW + 5,
            })
            .unwrap(),
        MutationOutcome::Applied
    );
}

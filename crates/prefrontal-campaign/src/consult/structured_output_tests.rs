use cortexkit_role_llm_runner::{send::SendRequest, structured_output::Mode};
use serde_json::{json, Value};

use prefrontal_base::structured_output::tests::{
    exceeds_strict_parameter_budget, schema_parameter_budget, strict_subset_violations,
    MAX_STRICT_OPTIONAL_PARAMETERS, MAX_STRICT_UNION_PARAMETERS,
};
use prefrontal_base::structured_output::*;

#[test]
fn campaign_oneshot_attribution_uses_the_confirmed_consult_project() {
    use crate::campaign::CampaignService;
    use crate::consult::{reply_contracts, runtime::consult_attempt_id};
    use prefrontal_core::consult::types::{
        ConsultKind, ConsultPhase, CreateConsultInput, LlmAttemptRecord, LlmAttemptState,
    };
    use prefrontal_core_store::{attribution::Subject, ProjectIdentitySnapshot};
    use std::path::Path;

    let scratch = prefrontal_test_support::ScratchDir::new("campaign-oneshot-attribution");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "prefrontal",
            scratch.path().join("campaign.sqlite3").to_string_lossy(),
        ))
        .unwrap();
    let root = "/repo/recorded-root";
    for (id, project, provisional, requested) in [
        ("ct_panel", "pj-panel", false, "verdict"),
        ("ct_spec", "pj-spec", false, "spec"),
        ("ct_unknown", "pj-unconfirmed", true, "verdict"),
    ] {
        let caller = "/repo/caller";
        let identity =
            ProjectIdentitySnapshot::new(caller, project, provisional, provisional.then_some(1))
                .unwrap();
        store
            .create_consult_with_project_identity(
                &CreateConsultInput {
                    consult_id: id.into(),
                    caller_kind: "athena".into(),
                    caller_session: None,
                    caller_directory: caller.into(),
                    prompt_json: json!({"prompt":"review", "requestedKind": requested}).to_string(),
                    panel_context: None,
                    resolved_scope_json: json!({"root": root}).to_string(),
                    roster_json: "[]".into(),
                    selection_mode: "roster".into(),
                    effective_config_json: None,
                    available_models_json: "[]".into(),
                    exclude_route_keys_json: "[]".into(),
                    subscription_keys_json: "[]".into(),
                    caller_provider_id: "provider".into(),
                    evidence_head_sha: String::new(),
                    evidence_ref: None,
                    evidence_includes_json: "[]".into(),
                    spec_draft_snapshot: None,
                },
                &identity,
                1,
            )
            .unwrap();
    }

    use ConsultKind::{Spec, Verdict};
    use ConsultPhase::{Classify, Fanout, Merge, Synthesize};
    for (id, kind, phase, round, subject, project) in [
        ("ct_panel", Verdict, Classify, -1, "", Some("pj-panel")),
        ("ct_spec", Spec, Fanout, 0, "slot0:route", Some("pj-spec")),
        (
            "ct_spec",
            Spec,
            Merge,
            1,
            "spec-aggregator",
            Some("pj-spec"),
        ),
        (
            "ct_panel",
            Verdict,
            Synthesize,
            0,
            "aggregator",
            Some("pj-panel"),
        ),
        ("ct_unknown", Verdict, Classify, -1, "", None),
    ] {
        let attempt_id = consult_attempt_id(id, phase, round, subject, 1);
        let session_id = format!("consult-{attempt_id}");
        let attempt = LlmAttemptRecord {
            attempt_id: attempt_id.clone(),
            consult_id: id.into(),
            phase,
            round,
            subject_key: subject.into(),
            attempt_n: 1,
            phase_epoch: 0,
            input_evidence_watermark: 0,
            send_payload_json: "{}".into(),
            payload_digest: String::new(),
            registry_context_json: None,
            usage_json: None,
            session_id: session_id.clone(),
            send_id: format!("send-{attempt_id}"),
            state: LlmAttemptState::Sent,
            next_action_at: 2,
            probe_attempts: 0,
            cancel_requested_at: None,
            cancel_grace_at: None,
            result_ref: None,
            rejected_text: None,
            error_json: None,
            late_recovery_status: None,
            created_at: 2,
            sent_at: Some(2),
            settled_at: None,
        };
        let before = store.attribution_read(0, 10).unwrap().through;
        CampaignService::record_consult_contract_run(
            &store,
            &attempt,
            Path::new(root),
            &attempt_id,
            &reply_contracts::for_attempt(kind, phase, subject).unwrap(),
            None,
            Some("{}"),
            "final_text",
            3,
        );
        let facts = store.attribution_read(before, 10).unwrap().facts;
        let [fact] = facts.as_slice() else {
            panic!("expected one fact for {session_id}: {facts:?}")
        };
        assert_eq!(fact.workload, "oneshot");
        assert!(
            matches!(&fact.subject, Subject::Session { session, .. } if session == &session_id)
        );
        assert_eq!(fact.project_id.as_deref(), project, "{session_id}");
    }
}

/// Every schema core sends to Broca must be one a strict provider enforces: an array root or
/// an open object makes OpenAI refuse the whole request, and its routes fall into failure
/// backoff. This walks every contract core sends, one-shot and consult/spec/planner alike,
/// `submit_tool` input schemas included.
#[test]
fn every_wired_contract_schema_is_inside_the_strict_subset() {
    let all: Vec<OneshotContract> = WIRED_CONTRACTS
        .into_iter()
        .chain(crate::consult::reply_contracts::ALL)
        .chain([prefrontal_base::finalization_contract::MASON_RESULT_CONTRACT])
        .collect();
    let mut counts = Vec::new();
    let mut over_budget = false;
    for contract in all {
        let schema = contract.schema();
        let violations = strict_subset_violations(&schema);
        assert!(
            violations.is_empty(),
            "{}: schema leaves the strict subset:\n{}",
            contract.id,
            violations.join("\n")
        );
        let budget = schema_parameter_budget(&schema);
        over_budget |= exceeds_strict_parameter_budget(&budget);
        counts.push(format!(
            "{}: {} union parameters (max {}), {} optional parameters (max {})",
            contract.id,
            budget.unions,
            MAX_STRICT_UNION_PARAMETERS,
            budget.optional,
            MAX_STRICT_OPTIONAL_PARAMETERS
        ));
    }
    assert!(
        !over_budget,
        "strict schema parameter budget exceeded; contract counts:\n{}",
        counts.join("\n")
    );
}

/// Replies per consult, spec and planner contract. `closed` replies are in the shape the
/// closed schema asks for: the schema and the decoder both accept them. `legacy` replies are
/// the shapes the harvest decoders accepted before the schemas were closed (omitted optional
/// members, a map of proposed sections): the decoder still accepts them, so an unenforced
/// route keeps working. `refused` replies are shape errors the schema refuses.
struct AttemptFixtures {
    closed: Vec<Value>,
    legacy: Vec<Value>,
    refused: Vec<Value>,
}

fn attempt_contract_fixtures(id: &str) -> AttemptFixtures {
    let (closed, legacy, refused) = match id {
        "athena.classify" => (
            vec![
                json!({"schema": 1, "route": "verdict", "class": "DESIGN_REVIEW",
                        "evidence_mode": "shared", "execution_mode": "full-session",
                        "panel_spec": {"size": 3, "class": null, "diversity": null,
                                       "iq_floor": null, "temperature_spread": null},
                        "gather": true, "spec": null}),
            ],
            vec![
                json!({"schema": 1, "route": "verdict", "class": "DESIGN_REVIEW",
                        "evidence_mode": "shared", "execution_mode": "full-session",
                        "panel_spec": {"size": 3}, "gather": true}),
            ],
            vec![json!({"schema": 1, "evidence_mode": "shared"})],
        ),
        "athena.synthesizer" => (
            vec![json!({"narrative": "the panel agrees", "recommendation": ["m0::c1"]})],
            Vec::new(),
            vec![json!({"narrative": "n", "recommendation": ["m0::c1"], "claims": []})],
        ),
        "campaign.proposal" => (
            vec![
                json!({"title": "t", "hypothesis": "h", "confidence": 0.5, "build_on": null,
                        "patch": "diff --git a/x b/x\n--- a/x\n+++ b/x\n", "expected_risk": "low"}),
            ],
            vec![json!({"title": "t", "hypothesis": "h", "confidence": 0.5,
                        "patch": "diff --git a/x b/x\n--- a/x\n+++ b/x\n", "expected_risk": "low"})],
            vec![
                json!({"title": "t", "hypothesis": "h", "confidence": 0.5, "expected_risk": "low"}),
            ],
        ),
        "athena.panel_member" => (
            vec![
                json!({"member_id": "m0", "round": 0, "verdict_status": "final",
                        "based_on": "P0", "basis_watermark": 1,
                        "claims": [{"id": "c1", "statement": "s", "stance": "support",
                                    "confidence": 0.8, "evidence_refs": ["e1"],
                                    "contra_evidence_refs": [], "target_claim_id": null}],
                        "residual_gaps": [], "narrative": "n", "requests": []}),
            ],
            vec![
                json!({"member_id": "m0", "round": 0, "verdict_status": "final",
                        "based_on": "P0", "basis_watermark": 1,
                        "claims": [{"id": "c1", "statement": "s", "stance": "support",
                                    "confidence": 0.8, "evidence_refs": ["e1"]}],
                        "residual_gaps": [], "narrative": "n", "requests": []}),
            ],
            vec![
                json!({"member_id": "m0", "round": 0, "verdict_status": "maybe",
                        "based_on": "P0", "basis_watermark": 1, "claims": [],
                        "residual_gaps": [], "narrative": "n"}),
            ],
        ),
        "spec.member" => (
            vec![json!({"schema": "spec-member-reply-v1",
                        "findings": [{"id": null, "category": "doneness", "detail": "d",
                                      "blocking": true, "section": "intent",
                                      "question": null, "where": null}],
                        "proposed_sections": [{"section": "intent", "body": "The new intent."}],
                        "summary": "s"})],
            vec![
                json!({"schema": "spec-member-reply-v1",
                        "findings": [{"category": "doneness", "detail": "d", "blocking": true,
                                      "section": "intent"}],
                        "summary": "s"}),
                json!({"schema": "spec-member-reply-v1", "findings": [],
                       "proposed_sections": {"intent": "The new intent."}, "summary": "s"}),
                // A seat on a route that cannot enforce the schema left out the `schema`
                // marker the decoder defaults.
                json!({"findings": [{"id": "F1", "category": "doneness", "detail": "d",
                                     "blocking": true, "section": "intent",
                                     "question": null, "where": null}],
                       "proposed_sections": [], "summary": "s"}),
            ],
            vec![json!({"schema": "spec-member-reply-v1", "summary": "no findings key"})],
        ),
        "spec.aggregator" => (
            vec![
                json!({"schema": "spec-aggregator-reply-v1", "findings": [],
                       "revised_sections": ["intent"],
                       "unrevised_sections": [{"section": "design", "reason": "already settled"}],
                       "ruling_dispositions": [{"ruling": "R1", "disposition": {"status": "superseded", "by": "R2"}},
                                               {"ruling": "R2", "disposition": "applied: intent"}],
                        "convergence_assessment": {"trajectory": [0], "novelty_rate": 0.0,
                            "chair_supply": [], "verdict": "FOLD_AND_MINT", "continue_rounds": null,
                            "read": "No blockers remain."},
                        "slice_plan": null, "summary": "s", "chair_supply": []}),
                // A chair_supply correction answers on the same contract.
                json!({"schema": null, "findings": [], "revised_sections": [],
                       "unrevised_sections": [], "ruling_dispositions": [],
                       "convergence_assessment": null, "slice_plan": null, "summary": null,
                       "chair_supply": ["slot0#1"]}),
            ],
            vec![
                json!({"schema": "spec-aggregator-reply-v1", "findings": [],
                       "revised_sections": ["intent"], "unrevised_sections": {}, "summary": "s"}),
                json!({"chair_supply": ["slot0#1"]}),
                json!({"chair_supply": null}),
            ],
            vec![json!({"findings": [{"category": "nope", "detail": "d"}]})],
        ),
        other => panic!("attempt contract {other} has no fixtures"),
    };
    AttemptFixtures {
        closed,
        legacy,
        refused,
    }
}

const SYNTHETIC_AGGREGATOR_REPLIES: [&str; 3] = [
    include_str!(
        "../../../prefrontal-core-module/tests/fixtures/spec-aggregator/ruling-application.json"
    ),
    include_str!(
        "../../../prefrontal-core-module/tests/fixtures/spec-aggregator/convergence-extra-field.json"
    ),
    include_str!(
        "../../../prefrontal-core-module/tests/fixtures/spec-aggregator/round-with-chair-supply.json"
    ),
];

fn best_effort_aggregator_report(reply: &str) -> RunReport {
    serde_json::from_value(json!({
        "enforcement": "best_effort",
        "reason": "grammar_too_large",
        "validation": "failed",
        "mode": "submit_tool",
        "value": serde_json::from_str::<Value>(reply).unwrap(),
        "errors": ["#/chair_supply: \"null\" is not of type \"array\""],
    }))
    .unwrap()
}

#[test]
fn spec_aggregator_best_effort_replies_reach_the_typed_decoder() {
    use prefrontal_core::campaign::SpecAggregatorReply;

    let contract = crate::consult::reply_contracts::SPEC_AGGREGATOR_CONTRACT;
    let schema = contract.schema();
    let validator = jsonschema::validator_for(&schema).unwrap();
    // These fixtures are shaped like Broca replies rejected by the strict schema.
    // They cover ruling application, an extra convergence field, and a chair-supply claim.
    for reply in SYNTHETIC_AGGREGATOR_REPLIES {
        let report = best_effort_aggregator_report(reply);
        assert!(!validator.is_valid(report.value.as_ref().unwrap()));
        assert!(report.submitted_reply().is_none());
        let recovered =
            crate::consult::reply_contracts::best_effort_spec_aggregator_reply(&contract, &report)
                .expect("the complete aggregate is understood by the typed decoder");
        assert_eq!(
            serde_json::from_str::<Value>(&recovered).unwrap(),
            *report.value.as_ref().unwrap()
        );
        let decoded: SpecAggregatorReply = serde_json::from_str(&recovered).unwrap();
        decoded.validate().unwrap();
        assert!(decoded.chair_supply.is_empty());
        let original = report.value.as_ref().unwrap();
        assert_eq!(
            decoded.convergence_assessment.as_ref(),
            original
                .get("convergence_assessment")
                .filter(|v| !v.is_null())
        );
        assert_eq!(report.enforcement, "best_effort");
        assert_eq!(report.validation, "failed");
    }
}

#[test]
fn spec_aggregator_best_effort_recovery_keeps_reasks_for_unsafe_submissions() {
    let contract = crate::consult::reply_contracts::SPEC_AGGREGATOR_CONTRACT;
    let original = best_effort_aggregator_report(SYNTHETIC_AGGREGATOR_REPLIES[0]);
    let recover = |report: &RunReport| {
        crate::consult::reply_contracts::best_effort_spec_aggregator_reply(&contract, report)
    };
    for (field, value) in [
        ("enforcement", json!("enforced")),
        ("validation", json!("absent")),
        ("validation", json!("passed")),
        ("mode", json!("final_text")),
        (
            "skipped_siblings",
            json!([{"tool": "emit_section", "tool_call_id": "toolu_Example00000000000000006"}]),
        ),
    ] {
        let mut report = json!({
            "enforcement": original.enforcement,
            "validation": original.validation,
            "mode": original.mode,
            "value": original.value,
        });
        report[field] = value;
        let report: RunReport = serde_json::from_value(report).unwrap();
        assert!(
            recover(&report).is_none(),
            "must re-ask when {field} changes"
        );
    }
    for (field, value) in [
        ("chair_supply", json!("slot0#1")),
        ("chair_supply", json!("[]")),
        ("chair_supply", json!(["slot0#1", 42])),
        ("schema", json!("other-reply")),
        ("summary", json!("")),
        (
            "findings",
            json!([{"category":"nope", "detail":"d", "blocking":true}]),
        ),
        (
            "findings",
            json!([{"category":"doneness", "detail":"", "blocking":true}]),
        ),
        ("convergence_assessment", json!({"verdict":"MINT"})),
        (
            "section_bodies",
            json!({"intent":"a body outside emit_section"}),
        ),
    ] {
        let mut report = original.clone();
        report.value.as_mut().unwrap()[field] = value;
        assert!(
            recover(&report).is_none(),
            "must re-ask for invalid {field}"
        );
    }
    let mut incomplete = original.clone();
    incomplete
        .value
        .as_mut()
        .unwrap()
        .as_object_mut()
        .unwrap()
        .remove("findings");
    assert!(recover(&incomplete).is_none());
    assert!(
        crate::consult::reply_contracts::best_effort_spec_aggregator_reply(
            &crate::consult::reply_contracts::SPEC_MEMBER_CONTRACT,
            &original,
        )
        .is_none()
    );
}

/// Broca's report for a value it checked against the schema only as best effort and found
/// outside it, as a route without enforced structured output reports it.
fn best_effort_failed_report(mode: Mode, value: Value) -> RunReport {
    serde_json::from_value(json!({
        "enforcement": "best_effort",
        "reason": "catalog_unknown",
        "validation": "failed",
        "mode": mode.as_str(),
        "value": value,
        "errors": ["#: \"schema\" is a required property"],
    }))
    .unwrap()
}

/// The schema sent to providers requires every member, including the ones a decoder
/// defaults. Under best-effort enforcement a `submit_tool` reply is kept when the contract's
/// own decoder accepts it; the spec aggregator, excluded here, keeps a stricter recovery
/// that takes only complete replies. A `final_text` contract is never refused for a failed
/// validation: its final text stays the reply.
#[test]
fn best_effort_submit_replies_the_decoder_accepts_are_kept() {
    use crate::consult::reply_contracts::{best_effort_decoded_reply, SPEC_AGGREGATOR_CONTRACT};
    let mut submit_tool_contracts = 0;
    for contract in crate::consult::reply_contracts::ALL {
        // The aggregator recovers only complete replies; its own tests above cover it.
        if contract.id == SPEC_AGGREGATOR_CONTRACT.id {
            continue;
        }
        let fixtures = attempt_contract_fixtures(contract.id);
        if contract.mode() == Mode::SubmitTool {
            submit_tool_contracts += 1;
        }
        for reply in fixtures.closed.iter().chain(&fixtures.legacy) {
            let report = best_effort_failed_report(contract.mode(), reply.clone());
            let recovered = best_effort_decoded_reply(&contract, &report);
            if contract.mode() == Mode::SubmitTool {
                let recovered = recovered.unwrap_or_else(|| {
                    panic!("{}: best-effort reply refused: {reply}", contract.id)
                });
                assert_eq!(serde_json::from_str::<Value>(&recovered).unwrap(), *reply);
            } else {
                assert_eq!(recovered, None, "{}", contract.id);
                assert_eq!(
                    report.invalid_submission(contract.mode()),
                    None,
                    "{}: a final-text reply is left to its decoder",
                    contract.id
                );
            }
        }
        for reply in &fixtures.refused {
            if contract.reply_parses(&reply.to_string()) {
                continue;
            }
            let report = best_effort_failed_report(contract.mode(), reply.clone());
            assert_eq!(
                best_effort_decoded_reply(&contract, &report),
                None,
                "{}: {reply}",
                contract.id
            );
        }
    }
    assert_eq!(
        submit_tool_contracts, 2,
        "the Athena panel member and the spec member"
    );
}

/// A reply in the shape a Gemini 4 Argon spec seat submitted: findings (with every finding
/// key), proposed_sections and summary, without the top-level `schema` marker. The content
/// is synthetic.
const ARGON_SHAPED_SPEC_MEMBER_REPLY: &str = include_str!(
    "../../../prefrontal-core-module/tests/fixtures/spec-member/argon-best-effort-no-schema.json"
);

/// A Gemini 4 Argon spec seat (best-effort enforcement, `catalog_unknown`) submitted a
/// reply without the top-level `schema` marker, and every such reply was refused with
/// `"schema" is a required property` although the decoder defaults the marker. The reply
/// is decoded instead; a reply without `findings`, which the decoder requires, and any
/// enforced validation failure are still refused.
#[test]
fn a_best_effort_spec_member_reply_without_its_schema_marker_is_decoded() {
    use crate::consult::reply_contracts::{best_effort_decoded_reply, SPEC_MEMBER_CONTRACT};
    use prefrontal_core::campaign::{SpecMemberReply, SPEC_MEMBER_REPLY_SCHEMA_V1};
    let contract = SPEC_MEMBER_CONTRACT;
    let argon: Value = serde_json::from_str(ARGON_SHAPED_SPEC_MEMBER_REPLY).unwrap();
    let validator = jsonschema::validator_for(&contract.schema()).unwrap();
    let errors: Vec<String> = validator
        .iter_errors(&argon)
        .map(|error| error.to_string())
        .collect();
    assert!(
        errors.len() == 1 && errors[0].contains("\"schema\" is a required property"),
        "the strict schema refuses only the missing marker: {errors:?}"
    );
    let report = best_effort_failed_report(Mode::SubmitTool, argon.clone());
    assert!(report.invalid_submission(Mode::SubmitTool).is_some());

    let recovered = best_effort_decoded_reply(&contract, &report)
        .expect("the decoder accepts a reply without the schema marker");
    let decoded: SpecMemberReply = serde_json::from_str(&recovered).unwrap();
    assert_eq!(decoded.schema, SPEC_MEMBER_REPLY_SCHEMA_V1);
    assert_eq!(decoded.findings.len(), 3);
    decoded.validate().unwrap();

    let mut no_findings = argon.clone();
    no_findings.as_object_mut().unwrap().remove("findings");
    assert_eq!(
        best_effort_decoded_reply(
            &contract,
            &best_effort_failed_report(Mode::SubmitTool, no_findings)
        ),
        None,
        "findings is required by the decoder"
    );
    for (field, value) in [
        ("enforcement", json!("enforced")),
        ("validation", json!("passed")),
        ("validation", json!("absent")),
        ("mode", json!("final_text")),
        ("value", Value::Null),
    ] {
        let mut changed = serde_json::to_value(&report).unwrap();
        changed[field] = value;
        let changed: RunReport = serde_json::from_value(changed).unwrap();
        assert_eq!(
            best_effort_decoded_reply(&contract, &changed),
            None,
            "{field}"
        );
    }
}

#[test]
fn spec_aggregator_prompt_and_schema_agree_on_empty_lists() {
    let contract = crate::consult::reply_contracts::SPEC_AGGREGATOR_CONTRACT;
    let schema = contract.schema();
    for field in [
        "chair_supply",
        "findings",
        "revised_sections",
        "unrevised_sections",
        "ruling_dispositions",
    ] {
        assert_eq!(schema["properties"][field]["type"], "array", "{field}");
    }
    let budget = schema_parameter_budget(&schema);
    assert!(
        budget.unions <= 12,
        "leave strict grammar headroom: {budget:?}"
    );
    let prompt =
        prefrontal_base::persona::role::contract::derive_contract("spec.aggregator").unwrap();
    assert!(prompt.rendered.contains("\"chair_supply\": []"));
    assert!(!prompt.rendered.contains("\"chair_supply\": null"));
}

#[test]
fn every_attempt_contract_schema_accepts_todays_replies_and_refuses_wrong_shapes() {
    for contract in crate::consult::reply_contracts::ALL {
        let schema = contract.schema();
        jsonschema::meta::validate(&schema).unwrap_or_else(|error| {
            panic!("{}: schema is not draft 2020-12: {error}", contract.id)
        });
        let validator = jsonschema::validator_for(&schema)
            .unwrap_or_else(|error| panic!("{}: schema does not compile: {error}", contract.id));
        let fixtures = attempt_contract_fixtures(contract.id);
        for reply in &fixtures.closed {
            let errors: Vec<String> = validator
                .iter_errors(reply)
                .map(|e| e.to_string())
                .collect();
            assert!(
                errors.is_empty(),
                "{}: schema refuses {reply}: {errors:?}",
                contract.id
            );
        }
        for reply in fixtures.closed.iter().chain(&fixtures.legacy) {
            assert!(
                contract.reply_parses(&reply.to_string()),
                "{}: decoder refuses {reply}",
                contract.id
            );
        }
        for reply in &fixtures.refused {
            assert!(
                !validator.is_valid(reply),
                "{}: schema accepts {reply}",
                contract.id
            );
        }
    }
}

#[test]
fn spec_member_proposed_sections_decode_from_entries_or_a_map_and_refuse_a_repeated_section() {
    use prefrontal_core::campaign::SpecMemberReply;
    let entries: SpecMemberReply = serde_json::from_value(json!({
        "schema": "spec-member-reply-v1", "findings": [], "summary": "s",
        "proposed_sections": [{"section": "intent", "body": "A"}, {"section": "design", "body": "B"}],
    }))
    .unwrap();
    let map: SpecMemberReply = serde_json::from_value(json!({
        "schema": "spec-member-reply-v1", "findings": [], "summary": "s",
        "proposed_sections": {"intent": "A", "design": "B"},
    }))
    .unwrap();
    assert_eq!(entries, map);
    assert_eq!(entries.proposed_sections["design"], "B");
    let error = serde_json::from_value::<SpecMemberReply>(json!({
        "schema": "spec-member-reply-v1", "findings": [], "summary": "s",
        "proposed_sections": [{"section": "intent", "body": "A"}, {"section": "intent", "body": "B"}],
    }))
    .unwrap_err();
    assert!(error.to_string().contains("twice"), "{error}");
}

#[test]
fn every_attempt_contract_request_passes_the_runners_own_admission_checks() {
    let mut names: std::collections::BTreeSet<&str> = WIRED_CONTRACTS
        .iter()
        .map(|contract| contract.name)
        .collect();
    for contract in crate::consult::reply_contracts::ALL {
        assert!(
            names.insert(contract.name),
            "{}: duplicate schema name",
            contract.id
        );
        let request: SendRequest = serde_json::from_value(json!({
            "prompt": "p",
            "send_id": "s1",
            "structured_output": contract.send_member(),
        }))
        .unwrap();
        let typed = request
            .structured_output()
            .unwrap_or_else(|field| panic!("{}: runner refuses {field}", contract.id))
            .unwrap();
        assert_eq!(typed.effective_name(), contract.name);
        assert_eq!(typed.mode, contract.mode());
        match contract.mode() {
            // Tool-free sends: final_text is admitted with an empty tool set only.
            Mode::FinalText => {
                typed.check::<&str>(true, &[]).unwrap();
                assert!(typed.check(true, &["read"]).is_err(), "{}", contract.id);
            }
            // Tool-loop seats keep their tools beside submit_result.
            _ => {
                typed.check::<&str>(true, &[]).unwrap();
                typed.check(true, &["emit_section", "read"]).unwrap();
            }
        }
        // Broca refuses any admitted tool named submit_result.
        assert_eq!(
            typed.check(true, &["read", SUBMIT_RESULT_TOOL]),
            Err(SEND_FIELD.to_string()),
            "{}",
            contract.id
        );
        // The digest is of the schema bytes Broca freezes on the run.
        use sha2::{Digest, Sha256};
        assert_eq!(
            contract.schema_digest(),
            format!("{:x}", Sha256::digest(typed.schema_jcs().unwrap()))
        );
        assert_eq!(
            contract.frozen_record()["schemaJcsSha256"],
            contract.schema_digest()
        );
    }
}

/// A schema change changes the provider's cached prefix and every recorded rate, so each
/// contract's request bytes are reviewed here: regenerate with PREFRONTAL_WRITE_VECTORS=1
/// and review the diff.
#[test]
fn every_attempt_contract_sends_its_pinned_request() {
    for contract in crate::consult::reply_contracts::ALL {
        let bytes = serde_json::to_vec(&contract.send_member()).unwrap();
        let file = format!("{}.structured_output.json", contract.id.replace('.', "_"));
        let directory = "../../test-vectors/core-structured-output-v1";
        let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(directory)
            .join(&file);
        if std::env::var_os("PREFRONTAL_WRITE_VECTORS").is_some() {
            std::fs::write(&path, &bytes).unwrap();
        }
        let pinned = std::fs::read(&path).unwrap_or_default();
        assert!(
            bytes == pinned,
            "{}: request differs from {file}; regenerate with PREFRONTAL_WRITE_VECTORS=1 and review. Sent: {}",
            contract.id,
            String::from_utf8_lossy(&bytes)
        );
    }
}

#[test]
fn a_send_declaring_a_tool_named_submit_result_is_refused() {
    let contract = crate::consult::reply_contracts::SPEC_AGGREGATOR_CONTRACT;
    let mut payload = json!({
        "prompt": "merge",
        "tools": [{"name": "emit_section"}, {"name": SUBMIT_RESULT_TOOL}],
    });
    let error = attach_to_send(&contract, &mut payload).unwrap_err();
    assert!(error.contains(SUBMIT_RESULT_TOOL), "{error}");
    assert!(
        payload.get(SEND_FIELD).is_none(),
        "nothing is attached to a refused send"
    );
    assert!(payload.get(FROZEN_CONTRACT_KEY).is_none());

    let mut payload = json!({"prompt": "merge", "tools": [{"name": "emit_section"}]});
    attach_to_send(&contract, &mut payload).unwrap();
    assert_eq!(payload[SEND_FIELD], contract.send_member());
    assert_eq!(frozen_contract_id(&payload), Some("spec.aggregator"));
    strip_core_members(&mut payload);
    assert!(payload.get(FROZEN_CONTRACT_KEY).is_none());
    assert!(
        payload.get(SEND_FIELD).is_some(),
        "the member itself stays for the gate"
    );
}

#[test]
fn a_submitted_value_is_the_reply_only_when_validation_passed() {
    let report = |validation: &str, value: Option<Value>| RunReport {
        enforcement: "enforced".into(),
        validation: validation.into(),
        mode: Some("submit_tool".into()),
        value,
        ..RunReport::default()
    };
    assert_eq!(
        report("passed", Some(json!({"a": 1})))
            .submitted_reply()
            .as_deref(),
        Some(r#"{"a":1}"#)
    );
    // A value Broca found outside the schema is never handed to a decoder as the reply:
    // a lenient decoder could accept it, or (a wrapped `{"input": {...}}`) refuse it with a
    // decode error that hides the validation failure. The caller refuses it as invalid.
    assert_eq!(
        report("failed", Some(json!({"a": "x"}))).submitted_reply(),
        None
    );
    assert_eq!(report("absent", None).submitted_reply(), None);
    assert_eq!(report("failed", Some(Value::Null)).submitted_reply(), None);
    // The submit golden decodes with its value and the siblings it skipped.
    let golden: Value = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/broca-structured-output-v1/run_status.structured_output_submit.json"
    ))
    .unwrap();
    let decoded = RunReport::from_status_member(golden.get("structured_output")).unwrap();
    assert_eq!(
        decoded.submitted_reply().as_deref(),
        Some(r#"{"answer":"Paris"}"#)
    );
    let detail = observation_detail(
        &crate::consult::reply_contracts::SPEC_MEMBER_CONTRACT,
        Some(&decoded),
        None,
    );
    assert_eq!(
        detail["skippedSiblings"],
        json!([{"toolCallId": "sibling-1", "tool": "work"}])
    );
    assert_eq!(
        decoded.invalid_submission(cortexkit_role_llm_runner::structured_output::Mode::SubmitTool),
        None,
        "a passed value is not an invalid submission"
    );
}

/// Broca's `failed` golden: a `submit_tool` value outside the schema is no reply to decode;
/// it is an invalid submission whose detail names the validation failure and Broca's
/// errors, recorded on the attempt error a retry reads back for its re-ask.
#[test]
fn the_failed_golden_is_an_invalid_submission_named_by_its_validation_errors() {
    use cortexkit_role_llm_runner::structured_output::Mode;
    let golden: Value = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/broca-structured-output-v1/run_status.structured_output_failed.json"
    ))
    .unwrap();
    let decoded = RunReport::from_status_member(golden.get("structured_output")).unwrap();
    assert!(decoded.validation_failed());
    assert_eq!(
        decoded.errors.as_deref(),
        Some(&["#/answer: 42 is not of type \"string\"".to_string()][..])
    );
    assert_eq!(
        decoded.submitted_reply(),
        None,
        "the failed value is not decoded"
    );

    let invalid = decoded
        .invalid_submission(Mode::SubmitTool)
        .expect("a failed submit_tool value is an invalid submission");
    assert_eq!(
        invalid.detail,
        "structured output failed validation: #/answer: 42 is not of type \"string\"; enforcement enforced"
    );
    assert_eq!(invalid.value_text.as_deref(), Some(r#"{"answer":42}"#));
    let error = invalid.attempt_error("member_reply_schema");
    assert_eq!(error["code"], "member_reply_schema");
    assert_eq!(
        recorded_invalid_submission(Some(&error.to_string())).as_deref(),
        Some(invalid.detail.as_str())
    );
    assert_eq!(
        recorded_invalid_submission(Some(
            r#"{"code":"member_reply_schema","detail":"missing field"}"#
        )),
        None,
        "a decoder refusal carries no validation failure"
    );
    let reask = invalid_submission_reask(&invalid.detail);
    assert!(reask.contains("#/answer: 42 is not of type"), "{reask}");
    assert!(reask.contains("submit_result"), "{reask}");

    // The run's mode decides; a report without one falls back to the contract's mode.
    let mut final_text = decoded.clone();
    final_text.mode = Some("final_text".into());
    assert_eq!(final_text.invalid_submission(Mode::SubmitTool), None);
    let mut unmoded = decoded.clone();
    unmoded.mode = None;
    assert!(unmoded.invalid_submission(Mode::SubmitTool).is_some());
    assert_eq!(unmoded.invalid_submission(Mode::FinalText), None);

    // The observation detail also reports that validation failed, with Broca's errors.
    let detail = observation_detail(
        &crate::consult::reply_contracts::SPEC_MEMBER_CONTRACT,
        Some(&decoded),
        None,
    );
    assert_eq!(detail["validation"], "failed");
    assert_eq!(
        detail["validationErrors"],
        json!(["#/answer: 42 is not of type \"string\""])
    );

    // An `errors` member of an unexpected shape never fails the report.
    let mut odd = golden["structured_output"].clone();
    odd["errors"] = json!([{"path": "#/answer"}, "plain"]);
    let odd = RunReport::from_status_member(Some(&odd)).unwrap();
    assert_eq!(
        odd.errors,
        Some(vec![
            r##"{"path":"#/answer"}"##.to_string(),
            "plain".to_string()
        ])
    );
    let mut not_a_list = golden["structured_output"].clone();
    not_a_list["errors"] = json!("one string");
    assert_eq!(
        RunReport::from_status_member(Some(&not_a_list))
            .unwrap()
            .errors,
        None
    );
}

/// The JSON example in a role's derived contract, with its unquoted placeholders
/// (`<int>`, `<bool>`, `<round_number>`, ...) replaced by 0 so the example parses.
fn contract_example(role: &str) -> Value {
    let rendered = prefrontal_base::persona::role::contract::derive_contract(role)
        .unwrap_or_else(|| panic!("{role} derives a contract"))
        .rendered;
    let block = rendered
        .split("```json\n")
        .nth(1)
        .and_then(|rest| rest.split("```").next())
        .unwrap_or_else(|| panic!("{role} contract has a json example: {rendered}"));
    let unquoted_placeholder = regex::Regex::new(r#":\s*<[^>"]*>"#).unwrap();
    let parseable = unquoted_placeholder.replace_all(block, ": 0");
    serde_json::from_str(&parseable).unwrap_or_else(|error| {
        panic!("{role} contract example does not parse: {error}\n{parseable}")
    })
}

/// Follow `$ref` and a nullable `anyOf` to the object schema a value sits under. Returns
/// `None` for a choice between several shapes (an evidence address), which the example
/// leaves open.
fn object_schema<'a>(schema: &'a Value, root: &'a Value) -> Option<&'a Value> {
    if let Some(reference) = schema["$ref"].as_str() {
        let name = reference.strip_prefix("#/$defs/").unwrap();
        return object_schema(&root["$defs"][name], root);
    }
    if let Some(branches) = schema["anyOf"].as_array() {
        let mut non_null = branches.iter().filter(|branch| branch["type"] != "null");
        let only = non_null.next()?;
        return if non_null.next().is_none() {
            object_schema(only, root)
        } else {
            None
        };
    }
    Some(schema)
}

/// Every object in `example` whose schema resolves to a single shape names exactly that
/// shape's required keys, at every depth. Values whose schema offers several shapes (an
/// evidence address) are not checked.
fn assert_example_names_required_keys(
    role: &str,
    path: &str,
    example: &Value,
    schema: &Value,
    root: &Value,
) {
    let Some(schema) = object_schema(schema, root) else {
        return;
    };
    match example {
        Value::Object(fields) => {
            let Some(properties) = schema["properties"].as_object() else {
                return;
            };
            let required: std::collections::BTreeSet<&str> = schema["required"]
                .as_array()
                .map(|keys| keys.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            let shown: std::collections::BTreeSet<&str> =
                fields.keys().map(String::as_str).collect();
            assert_eq!(
                shown, required,
                "{role}: the contract example at {path} must show exactly the keys the submit schema requires"
            );
            for (key, value) in fields {
                assert_example_names_required_keys(
                    role,
                    &format!("{path}/{key}"),
                    value,
                    &properties[key],
                    root,
                );
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                assert_example_names_required_keys(
                    role,
                    &format!("{path}/{index}"),
                    item,
                    &schema["items"],
                    root,
                );
            }
        }
        _ => {}
    }
}

/// A seat on a route that cannot enforce the submit schema writes what the contract text
/// shows. Gemini 4 Argon seats wrote evidence requests without `target`, `scope` and
/// `max_tokens`, and spec findings without `id`, `question` and `where`, because the
/// contract examples left those keys out while the schema requires every one; each such
/// reply was refused and the seat re-run. The examples must show every required key.
#[test]
fn seat_contract_examples_show_every_key_the_submit_schema_requires() {
    for (role, contract) in [
        (
            "athena.panel_member",
            crate::consult::reply_contracts::ATHENA_PANEL_MEMBER_CONTRACT,
        ),
        (
            "spec.member",
            crate::consult::reply_contracts::SPEC_MEMBER_CONTRACT,
        ),
    ] {
        let schema = contract.schema();
        let example = contract_example(role);
        // Every array in the example holds one sample entry, except lists the seat may
        // leave empty; a requests or findings list must carry its sample entry.
        for list in ["requests", "claims", "findings"] {
            if let Some(entries) = example.get(list) {
                assert_eq!(entries.as_array().map(Vec::len), Some(1), "{role}: {list}");
            }
        }
        assert_example_names_required_keys(role, "#", &example, &schema, &schema);
    }
}

/// The schema stays strict: the request and finding shapes those seats submitted are
/// still refused, so the fix is the contract text, not a looser schema.
#[test]
fn seat_schemas_still_refuse_the_shapes_the_argon_seats_submitted() {
    let panel = jsonschema::validator_for(
        &crate::consult::reply_contracts::ATHENA_PANEL_MEMBER_CONTRACT.schema(),
    )
    .unwrap();
    let mut verdict = json!({"member_id": "member-1", "round": 0, "verdict_status": "need_more_context",
        "based_on": "P0", "basis_watermark": 34, "claims": [], "residual_gaps": [], "narrative": "n",
        "requests": [{"type": "read", "priority": "blocking",
                      "address": {"path": "crates/broca-subc/src/subc_plane.rs", "start_line": 1400, "end_line": 1795},
                      "expected_discriminant": "send_call body"}]});
    assert!(!panel.is_valid(&verdict));
    let request = verdict["requests"][0].as_object_mut().unwrap();
    request.insert("target".into(), json!(""));
    request.insert("scope".into(), Value::Null);
    request.insert("max_tokens".into(), Value::Null);
    let errors: Vec<String> = panel
        .iter_errors(&verdict)
        .map(|error| error.to_string())
        .collect();
    assert!(errors.is_empty(), "{errors:?}");

    let spec =
        jsonschema::validator_for(&crate::consult::reply_contracts::SPEC_MEMBER_CONTRACT.schema())
            .unwrap();
    let mut reply = json!({"schema": "spec-member-reply-v1", "proposed_sections": [], "summary": "s",
        "findings": [{"blocking": true, "category": "scope_honesty", "detail": "d", "section": "constraints"}]});
    assert!(!spec.is_valid(&reply));
    let finding = reply["findings"][0].as_object_mut().unwrap();
    for key in ["id", "question", "where"] {
        finding.insert(key.into(), Value::Null);
    }
    let errors: Vec<String> = spec
        .iter_errors(&reply)
        .map(|error| error.to_string())
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
}

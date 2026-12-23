use std::path::Path;

use serde_json::{json, Value};

use prefrontal_base::routing_cooldown::declared_select_tests::{
    assert_only_harness_differs, assert_selection, assert_send, retained_member, BROCA_CASES,
};
use prefrontal_base::routing_cooldown::s09_tests::{
    bytes, describe, describe_estimates, input, panel, recorder, seat,
};
use prefrontal_base::routing_cooldown::{
    retained_panel_selection, DecisionSurface, RouteCooldownRecorder,
};

#[test]
fn declared_select_retained_panel_decoder_preserves_runner_and_budget() {
    let mut launches = Vec::new();
    for name in BROCA_CASES {
        let member = retained_member(name);
        let selected = retained_panel_selection(&member).unwrap().unwrap();
        assert_selection(name, &selected);
        let budget = crate::consult::budget::member(&member);
        assert_eq!(budget.tokens, 76_000);
        assert_eq!(budget.context_window, 200_000);
        assert!(budget.context_window_known);
        let raw = prefrontal_base::llm_runner_consumer::build_send_payload(
            "retained-seat",
            "send",
            json!({
                "model": selected.selected.prompt_params,
                "route_decision_id": selected.decision_id, "prompt":"work"
            }),
            json!([]),
        )
        .unwrap();
        let send: Value = serde_json::from_str(&raw).unwrap();
        assert_send(name, &send);
        launches.push(send);
    }
    assert_eq!(launches[0], launches[1]);
    assert_only_harness_differs(&launches[0], &launches[2]);
}

#[tokio::test]
async fn panel_request_and_each_seat_keep_decision_tier_runner_and_capacity() {
    let a = seat(0, "a", "m");
    let mut b = seat(1, "b", "m");
    b.answer.runner.module = "thalamus-harness".into();
    b.answer.runner.harness = Some("claude-code".into());
    let (reader, peer) = recorder(vec![bytes(describe()), bytes(panel(vec![a, b]))], vec![]);
    let result = reader.select_panel(input()).await.unwrap();
    assert_eq!(result.members.len(), 2);
    for (member, provider) in result.members.iter().zip(["a", "b"]) {
        let retained = retained_panel_selection(member).unwrap().unwrap();
        assert_eq!(retained.decision_id, format!("decision-{provider}-m"));
        assert_eq!(
            retained.selected.prompt_params["service_tier_chosen"],
            "fast"
        );
        assert_eq!(
            member.prompt_params["replacementDecisionID"],
            format!("decision-{provider}-m")
        );
        assert_eq!(
            DecisionSurface::of_record(&member.prompt_params),
            DecisionSurface::V1
        );
        assert_eq!(member.prompt_params["service_tier_chosen"], "fast");
        assert_eq!(member.prompt_params["runner"]["provider"], provider);
        assert_eq!(crate::consult::budget::member(member).tokens, 76_000);
    }
    assert_eq!(result.members[0].prompt_params["runner"]["module"], "broca");
    assert_eq!(
        result.members[1].prompt_params["runner"]["module"],
        "thalamus-harness"
    );
    assert_eq!(
        result.members[1].prompt_params["runner"]["harness"],
        "claude-code"
    );
    assert!(result.runner_up.is_empty());
    let sent = peer.sent.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(
        sent[1],
        json!({"method":"route.select_panel","params":{"class":"audit","consumer":prefrontal_core::module_name!(".athena"),"settings":{},"correlation_id":"send","package_tokens":1,"seed":"same","task_ref":"panel-task"}})
    );
}

#[tokio::test]
async fn panel_estimate_samples_preserve_limits_without_cancel_or_report() {
    use sha2::{Digest, Sha256};
    // Striatum's real handler captures, published with routing's estimate support.
    let sums = include_str!("../../../../test-vectors/route-select-panel-estimate-v1/SHA256SUMS");
    assert_eq!(sums, "ae2961b7ef32950c4adfab364bb685b6ce2f1d1d23943aa62cdb8303fec2ff42  shortfall.json\n4357edac80f23bc1d59e9a147df80abd50b03173146b5abb0ae9ceee8c7facc5  three-seats.json\n");
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/route-select-panel-estimate-v1");
    for (name, seats, ceiling) in [("three-seats", 3, 40_000), ("shortfall", 2, 76_000)] {
        let raw = std::fs::read(root.join(format!("{name}.json"))).unwrap();
        let expected = sums
            .lines()
            .find_map(|line| {
                let (digest, file) = line.split_once("  ")?;
                (file == format!("{name}.json")).then_some(digest)
            })
            .unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&raw)), expected, "{name}");
        let sample: Value = serde_json::from_slice(&raw).unwrap();
        let (reader, peer) = recorder(
            vec![bytes(describe_estimates()), bytes(sample["reply"].clone())],
            vec![],
        );
        let mut request = input();
        request.package_tokens = Some(
            sample["request"]["params"]["package_tokens"]
                .as_u64()
                .unwrap() as usize,
        );
        let result = reader.estimate_panel(request).await.unwrap();
        assert_eq!(result.members.len(), seats);
        assert_eq!(result.policy.as_ref().unwrap()["size"], 3);
        assert_eq!(result.policy.as_ref().unwrap()["width"], 3);
        assert_eq!(
            result.shortfall,
            sample["reply"]["result"].get("shortfall").cloned()
        );
        assert_eq!(
            result
                .members
                .iter()
                .map(|m| crate::consult::budget::member(m).tokens)
                .min(),
            Some(ceiling)
        );
        for (member, seat) in result
            .members
            .iter()
            .zip(sample["reply"]["result"]["seats"].as_array().unwrap())
        {
            assert_eq!(
                member.context_window,
                seat["answer"]["context_window"].as_u64()
            );
            assert_eq!(
                member.max_output_tokens,
                seat["answer"]["max_output_tokens"].as_u64()
            );
            assert!(member.prompt_params.as_object().unwrap().is_empty());
            assert!(retained_panel_selection(member).is_none());
        }
        assert!(result.decision_id.is_empty());
        if name == "shortfall" {
            let causes = result.shortfall.as_ref().unwrap()["detail"]["causes"]
                .as_array()
                .unwrap();
            let fit = causes
                .iter()
                .find(|cause| cause["detail"]["budget_tokens"] == 40_000)
                .unwrap();
            assert_eq!(fit["detail"]["package_tokens"], 60_000);
            assert_eq!(fit["detail"]["context_window"], 128_000);
        }
        let sent = peer.sent.lock().unwrap();
        assert_eq!(
            sent.len(),
            2,
            "only describe and estimate; no cancel, report or replacement"
        );
        assert_eq!(sent[1]["method"], "route.select_panel");
        assert_eq!(sent[1]["params"]["estimate"], true);
    }
}

#[test]
fn zero_and_placeholder_outputs_share_the_package_reserve() {
    assert_eq!(
        crate::consult::budget::seat("p/placeholder", Some(200_000), Some(200_000)).tokens,
        76_000
    );
    assert_eq!(
        crate::consult::budget::seat("p/zero", Some(200_000), Some(0)).tokens,
        76_000
    );
}

#[tokio::test]
async fn athena_and_spec_golden_seats_variants_and_budget_quotes() {
    use cortexkit_role_routing::panel::{PanelPhase, PanelPolicy, SelectPanelAnswer};
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../prefrontal-core-module/fixtures/routing-wire/replay/panels.golden.json");
    let golden: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let mut compared = 0;
    for panel_case in golden["panels"].as_array().unwrap() {
        let old_members = panel_case["reply"]["result"]["members"].as_array().unwrap();
        let mut seats = Vec::new();
        for (slot, old) in old_members.iter().enumerate() {
            let (provider, model) = old["routeKey"].as_str().unwrap().split_once('/').unwrap();
            let mut seat = seat(slot as u64, provider, model);
            let variant = old["promptParams"]["variant"].as_str().map(str::to_owned);
            seat.answer.route.variant = variant.clone();
            seat.answer.runner.model.variant = variant;
            seat.answer.max_output_tokens = old["maxOutputTokens"].as_u64().unwrap_or(0);
            seat.answer.context_window = old["contextWindow"].as_u64().unwrap_or(0);
            seat.family = old["family"].as_str().map(str::to_owned);
            if slot + 1 == old_members.len() {
                seat.phase = PanelPhase::Extra;
            }
            seats.push(seat);
        }
        let answer = SelectPanelAnswer::new(
            "golden-panel",
            PanelPolicy::new(seats.len() as u64, seats.len() as u64 - 1, 1),
            seats,
        );
        let (reader, peer) = recorder(
            vec![bytes(describe()), bytes(json!({"result":answer}))],
            vec![],
        );
        let mut request = input();
        request.panel_spec = panel_case["request"]["panelSpec"].clone();
        // Replay catalog choice through the public boundary; ranking itself is
        // routing's fixture responsibility, while core must retain every seat.
        let selected = reader.select_panel(request).await.unwrap();
        assert_eq!(selected.members.len(), old_members.len());
        for ((member, old), budget) in selected
            .members
            .iter()
            .zip(old_members)
            .zip(panel_case["budgets"].as_array().unwrap())
        {
            assert_eq!(member.route_key, old["routeKey"]);
            assert_eq!(member.family.as_deref(), old["family"].as_str());
            assert_eq!(
                member.prompt_params["variant"],
                old["promptParams"]["variant"]
            );
            assert_eq!(
                crate::consult::budget::member(member).tokens as u64,
                budget["tokens"].as_u64().unwrap()
            );
            assert_eq!(member.prompt_params["service_tier_chosen"], "fast");
        }
        assert_eq!(
            peer.sent
                .lock()
                .unwrap()
                .iter()
                .filter(|body| body["method"] == "route.select_panel")
                .count(),
            1
        );
        compared += 1;
    }
    assert_eq!(compared, 2);
}

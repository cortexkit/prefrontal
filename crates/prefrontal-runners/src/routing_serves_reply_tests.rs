//! Replay captured Striatum 0.8.0 response and error frames at the routing link.

use super::*;

fn sample(name: &str, suffix: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/route-serves-replies-v1")
        .join(format!("{name}.{suffix}.json"));
    std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn recorder_with_reply(reply: Result<Vec<u8>, RoutingCallError>) -> LazyRoutingCooldownRecorder {
    s09_tests::recorder(
        vec![
            Ok(v1_select_wire_tests::describe_reply()),
            reply,
            s09_tests::bytes(json!({"result": {
                "known": true, "supportsVision": false, "contextWindow": 200_000
            }})),
        ],
        vec![],
    )
    .0
}

pub fn recorder(name: &str) -> LazyRoutingCooldownRecorder {
    recorder_with_reply(Ok(sample(name, "reply")))
}

#[cfg(test)]
fn select_input() -> RouteSelectInput {
    let mut input = v1_select_wire_tests::broca_input();
    input.target_agent = "mason".into();
    input.consumer = Some(prefrontal_core::module_name!(".mason").into());
    input.requirements = json!({"iq": 70});
    input.required_capabilities = None;
    input.exclude_route_keys.clear();
    input
}

#[cfg(test)]
async fn select_refusal(bytes: &[u8]) -> String {
    // The transport decodes an Error frame as a module error before select_v1
    // maps its code, message and detail into a typed selection refusal.
    let error = RoutingCallError::from_call(CallError::Module(
        serde_json::from_slice(bytes).expect("routing Error-frame body"),
    ));
    recorder_with_reply(Err(error))
        .select_route(select_input())
        .await
        .expect_err("routing refusal must not produce a selection")
}

#[tokio::test]
async fn serves_reply_mason_select_decodes_runner_identity_and_optional_auth() {
    for (case, route, module, harness, provider, model, pool) in [
        (
            "mason-pick",
            "anthropic-platform/claude-sample",
            "broca",
            "broca",
            "anthropic",
            "claude-sample",
            Some("anthropic-platform"),
        ),
        (
            "mason-pick-agent-runner",
            "opencode-go/probe",
            "thalamus-harness",
            "opencode2",
            "opencode-target",
            "probe",
            Some("opencode-go"),
        ),
        (
            "keyless-pick",
            "opencode/big-pickle",
            "thalamus-harness",
            "opencode2",
            "opencode",
            "big-pickle",
            None,
        ),
    ] {
        let selected = recorder(case)
            .select_route(select_input())
            .await
            .unwrap_or_else(|error| panic!("{case}: {error}"));
        assert_eq!(selected.decision_surface, DecisionSurface::V1, "{case}");
        assert_eq!(selected.selected.route_key, route, "{case}");
        let runner = selected.selected.broca_runner().unwrap();
        assert_eq!(runner.module.as_deref(), Some(module), "{case}");
        assert_eq!(runner.harness.as_deref(), Some(harness), "{case}");
        assert_eq!(runner.placement().module, module, "{case}");
        assert_eq!(runner.placement().harness, harness, "{case}");
        assert_eq!(runner.provider, provider, "{case}");
        assert_eq!(runner.model, model, "{case}");
        assert_eq!(runner.pool.as_deref(), pool, "{case}");
        assert_eq!(
            runner.auth,
            pool.map(|_| crate::routing_wire::RunnerAuthPin {
                method: "apikey".into(),
                account: Some("sample".into()),
            }),
            "{case}"
        );
    }
}

#[tokio::test]
async fn serves_reply_broca_placement_normalizes_named_and_implicit_harnesses() {
    let mut body: Value = serde_json::from_slice(&sample("mason-pick", "reply")).unwrap();
    for harness in [
        Some("broca"),
        Some("broca-uncapped"),
        Some("another-broca-harness"),
        None,
    ] {
        let wire_runner = body["result"]["runner"].as_object_mut().unwrap();
        if let Some(harness) = harness {
            wire_runner.insert("harness".into(), json!(harness));
        } else {
            wire_runner.remove("harness");
        }
        let selected = recorder_with_reply(s09_tests::bytes(body.clone()))
            .select_route(select_input())
            .await
            .unwrap();
        let runner = selected.selected.broca_runner().unwrap();
        assert_eq!(runner.harness.as_deref(), harness);
        assert_eq!(runner.placement().module, "broca");
        assert_eq!(runner.placement().harness, "broca");
    }
}

#[tokio::test]
async fn serves_reply_panel_seating_decodes_all_three_members() {
    let mut input = s09_tests::input();
    input.seed = Some("fixed".into());
    input.package_tokens = None;
    let panel = recorder("panel-pick").select_panel(input).await.unwrap();
    assert_eq!(panel.decision_id, "dec_000000000008");
    assert!(panel.shortfall.is_none());
    let expected = [
        (
            "anthropic-platform/claude-sample",
            "claude",
            "dec_000000000004",
        ),
        ("google/gemini-sample", "gemini", "dec_000000000006"),
        ("meta/llama-sample", "llama", "dec_000000000007"),
    ];
    assert_eq!(panel.members.len(), expected.len());
    for (slot, (member, (route, family, decision))) in
        panel.members.iter().zip(expected).enumerate()
    {
        assert_eq!(member.route_key, route);
        assert_eq!(member.family.as_deref(), Some(family));
        assert_eq!(member.prompt_params["panel_slot"], slot);
        assert_eq!(member.prompt_params["decision_id"], decision);
        let runner = retained_panel_selection(member)
            .unwrap()
            .unwrap()
            .selected
            .broca_runner()
            .unwrap();
        assert_eq!(runner.module.as_deref(), Some("broca"));
        assert_eq!(runner.harness.as_deref(), Some("broca"));
        assert_eq!(runner.placement().harness, "broca");
        assert_eq!(runner.auth.is_some(), slot == 0);
    }
}

#[tokio::test]
async fn serves_reply_concurrency_full_waits_until_routings_reset() {
    use crate::routing_wait::{mason_selection_wait, RoutingWait};

    let now = 1_800_000_012_000;
    let reset = 1_800_000_060_000;
    let error = select_refusal(&sample("refusal-concurrency-full", "reply")).await;
    let refusal = v1_select_refusal(&error).unwrap();
    assert_eq!(refusal.code, RefusalCode::NoRoute);
    assert_eq!(refusal.detail["reason"], "concurrency_full");
    assert_eq!(refusal.detail["reset_at_ms"], reset);
    for wait in [
        RoutingWait::select(&error, now, now + 60_000),
        mason_selection_wait(&error, now, 0),
    ] {
        let wait = wait.expect("concurrency_full with a reset must wait");
        assert_eq!(wait.reason, "concurrency_full");
        assert_eq!(wait.retry_at, reset);
    }
}

#[tokio::test]
async fn serves_reply_harness_unavailable_stays_untimed_with_or_without_rows() {
    use crate::routing_wait::{mason_selection_wait, RoutingWait};

    let bytes = sample("refusal-harness-unavailable", "reply");
    let with_rows = select_refusal(&bytes).await;
    let mut body: Value = serde_json::from_slice(&bytes).unwrap();
    // Remove only the additive field to compare classification of the same refusal.
    let rows = body["detail"]["runners"][0]
        .as_object_mut()
        .unwrap()
        .remove("unavailable_harnesses")
        .expect("captured per-harness rows");
    assert_eq!(rows[0]["harness"], "broca-uncapped");
    assert_eq!(rows[0]["reason"], "model_not_served");
    let without_rows = select_refusal(&serde_json::to_vec(&body).unwrap()).await;
    for error in [&with_rows, &without_rows] {
        let refusal = v1_select_refusal(error).unwrap();
        assert_eq!(refusal.code, RefusalCode::NoRoute);
        assert_eq!(
            refusal.detail_as::<NoRouteDetail>().unwrap().reason,
            NoRouteReason::HarnessUnavailable
        );
        assert!(RoutingWait::select(error, 0, 60_000).is_none());
        assert!(mason_selection_wait(error, 0, 0).is_none());
    }
    assert_eq!(
        v1_select_refusal(&with_rows).unwrap().detail["runners"][0]["unavailable_harnesses"],
        rows
    );
    assert_eq!(
        broca_route_unavailable(&with_rows),
        broca_route_unavailable(&without_rows)
    );
    assert_eq!(
        readable_select_error(&with_rows),
        readable_select_error(&without_rows)
    );
}

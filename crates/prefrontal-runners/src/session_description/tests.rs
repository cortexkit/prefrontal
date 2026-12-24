use std::sync::Arc;

use serde_json::{json, Value};

use super::*;
use crate::fetch_plan::plan::{
    build_plan, worker_role_item, ComposedTool, PlanItem, PlanSpec, ToolItem,
};
use crate::test_support::runner::{store_with_broca_task, ScriptedBroca};

/// The shared contract's own vectors.
fn load(name: &str) -> Value {
    serde_json::from_str(cortexkit_session_description::vectors::file(name).unwrap()).unwrap()
}

#[test]
fn the_contracts_answers_are_read_and_written_as_they_are() {
    let file = load("answers.json");
    for case in file["answers"].as_array().unwrap() {
        let read: SessionDescription = serde_json::from_value(case["answer"].clone()).unwrap();
        assert_eq!(
            serde_json::to_value(read).unwrap(),
            case["answer"],
            "{}",
            case["name"]
        );
    }
    for case in file["read_leniently"].as_array().unwrap() {
        let read: SessionDescription = serde_json::from_value(case["answer"].clone()).unwrap();
        assert_eq!(
            serde_json::to_value(read).unwrap(),
            case["read_as"],
            "{}",
            case["name"]
        );
    }
    let full = &file["missing_members_of"];
    for member in full.as_object().unwrap().keys() {
        let mut without = full.clone();
        without.as_object_mut().unwrap().remove(member);
        assert!(
            serde_json::from_value::<SessionDescription>(without).is_err(),
            "{member}"
        );
    }
    let constancy = load("constancy.json");
    for case in constancy["later"].as_array().unwrap() {
        serde_json::from_value::<SessionDescription>(case["answer"].clone()).unwrap();
    }
}

#[test]
fn requests_are_closed_and_a_refusal_names_the_wrong_member() {
    let file = load("requests.json");
    for case in file["valid"].as_array().unwrap() {
        let read = read_request(&case["request"]).unwrap();
        assert_eq!(serde_json::to_value(read).unwrap(), case["request"]);
    }
    let fields = [
        ("no scope", "scope"),
        ("no ref", "scope.ref"),
        ("no epoch", "scope.epoch"),
        ("epoch as a string", "scope.epoch"),
        ("negative epoch", "scope.epoch"),
        ("plan_id as a number", "plan_id"),
        ("a plan instead of its id", "plan"),
        ("unknown scope member", "scope.owner"),
    ];
    let invalid = file["invalid"].as_array().unwrap();
    assert_eq!(invalid.len(), fields.len());
    for (case, (name, field)) in invalid.iter().zip(fields) {
        assert_eq!(case["name"], name);
        let refusal = read_request(&case["request"]).unwrap_err();
        assert_eq!(refusal.code, "invalid_params", "{name}");
        assert_eq!(
            refusal.detail.unwrap().field.as_deref(),
            Some(field),
            "{name}"
        );
    }
    assert_eq!(read_request(&json!([])).unwrap_err().code, "invalid_params");
}

#[test]
fn refusals_have_the_contracts_bytes() {
    let epoch = read_request(&json!({"scope":{"ref":"scope-one","epoch":"3"}}));
    let built = [
        epoch.unwrap_err(),
        Refusal::scope_unknown(),
        Refusal::scope_epoch_stale(),
        Refusal::plan_unknown(),
        Refusal::not_ready(500),
    ];
    let file = load("refusals.json");
    let wire: Vec<_> = file["refusals"]
        .as_array()
        .unwrap()
        .iter()
        .map(|case| case["refusal"].clone())
        .collect();
    assert_eq!(serde_json::to_value(&built).unwrap(), json!(wire));
    for (refusal, wire) in built.into_iter().zip(wire) {
        let body = serde_json::to_value(error_body(refusal)).unwrap();
        for member in ["code", "message", "detail"] {
            assert_eq!(body.get(member), wire.get(member), "{wire}");
        }
    }
}

#[test]
fn step_transforms_name_providers_and_subscriptions_only() {
    let plan = json!({"step_transform_items": [
        {"provider":"command-check","preset":"secret-preset","params":{"token":"secret-param"},
         "subscriptions":[
            {"hook":"pre_tool","phase":"validate","tools":["bash","write"],"on_unavailable":"refuse","budget_ms":500},
            {"hook":"post_tool","on_unavailable":"pass"}]},
        {"provider":"another","params":{},"subscriptions":[]},
    ]});
    let transforms = json!(step_transforms(&plan));
    assert_eq!(
        transforms,
        json!([
            {"provider":"command-check","subscriptions":[
                {"hook":"pre_tool","phase":"validate","tools":["bash","write"],"on_unavailable":"refuse"},
                {"hook":"post_tool","phase":null,"tools":null,"on_unavailable":"pass"}]},
            {"provider":"another","subscriptions":[]},
        ])
    );
    assert!(!transforms.to_string().contains("secret"));
    assert_eq!(json!(step_transforms(&json!({}))), json!([]));
}

fn plan_with(role: &str, tags: &[&str]) -> (PlanSpec, Value) {
    let spec = PlanSpec {
        tool_items: vec![ToolItem {
            item: PlanItem::new("example-tools", "worker", json!({})),
            tools: vec![
                ComposedTool::new("look", &["code.read/v1"]),
                ComposedTool::new("other", tags),
            ],
        }],
        system_text_items: vec![worker_role_item(role)],
        ..Default::default()
    };
    let plan = build_plan(&spec).unwrap().value;
    (spec, plan)
}

#[test]
fn a_plan_is_read_only_by_the_rule_that_judges_its_composition() {
    for (tags, acts) in [
        (&["shell.exec/v1"][..], true),
        (&["code.edit/v1"][..], true),
        (&["code.search/v1"][..], false),
        (&[][..], false),
    ] {
        let (spec, plan) = plan_with("mason", tags);
        assert_eq!(crate::fetch_plan::required::acts_on_files(&spec), acts);
        assert_eq!(
            crate::fetch_plan::required::plan_acts_on_files(&plan),
            acts,
            "{tags:?}"
        );
    }
}

#[test]
fn a_built_in_role_is_named_by_the_contract_it_implements() {
    for (role, contract) in [
        ("mason", Some("prefrontal/worker.swe@1")),
        ("sidekick.map", Some("prefrontal/reader@1")),
        ("sidekick.explore", Some("prefrontal/reader@1")),
        ("a-role-without-a-contract", None),
    ] {
        assert_eq!(role_contract(&plan_with(role, &[]).1), contract, "{role}");
    }
}

/// Non-Broca runners don't get every member of the plan that Prefrontal
/// stores. The record must have the identity of what they do get.
#[tokio::test]
async fn the_recorded_identity_is_that_of_the_plan_the_runner_receives() {
    let scratch = prefrontal_core_store::ScratchDir::new("described-send");
    let store = store_with_broca_task(&scratch, "ses-described");
    let scope = store
        .session_scope_for_task("bg_scope_refusal")
        .unwrap()
        .unwrap();
    let selector = crate::outbound_scope::core_scope_selector(
        &scope.scope_ref,
        scope.scope_epoch,
        &Default::default(),
        "thalamus-harness",
    )
    .unwrap();
    let refuse = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let wire = ScriptedBroca::new({
        let (refuse, store) = (Arc::clone(&refuse), Arc::clone(&store));
        let scope_ref = scope.scope_ref.clone();
        Arc::new(move |_, request| {
            if request["method"] != "session.send" {
                // Asked before a send whose answer could have been lost.
                return Box::pin(std::future::ready(Ok(json!({"state":"not_yet"}))));
            }
            // The record is there when the runner sees the plan, so a module
            // that the runner calls at once gets an answer.
            let plan_id = plan_identity(&request["params"]["plan"]).unwrap();
            assert!(store
                .session_description(&scope_ref, &plan_id)
                .unwrap()
                .is_some());
            let reply = if refuse.load(std::sync::atomic::Ordering::SeqCst) {
                Err(json!({"code":"plan_drift","message":"another plan"}))
            } else {
                Ok(json!({"state":"active","run_id":"run-one"}))
            };
            Box::pin(std::future::ready(reply))
        })
    });
    *wire.description.lock().unwrap() =
        json!({"majors":[{"version":"llm-runner/v1"}],"capabilities":["plans"]});
    let runner = wire.consumer_for_runner(Arc::clone(&store), "thalamus-harness");
    let (_, mut plan) = plan_with("mason", &["shell.exec/v1"]);
    plan["model"] = json!({"provider":"example","model":"one"});
    let applied = || {
        store
            .applied_session_description(&scope.scope_ref)
            .unwrap()
            .unwrap()
    };
    let send = |send_id: &'static str, plan: Value| {
        let (runner, selector) = (&runner, &selector);
        async move {
            runner
                .scoped_raw_call(
                    scratch_root(),
                    "ses-described",
                    selector,
                    "session.send",
                    json!({"send_id":send_id,"prompt":"hello","delivery":"queue",
                       "model":{"provider":"example","model":"one"},"plan":plan}),
                )
                .await
        }
    };

    refuse.store(false, std::sync::atomic::Ordering::SeqCst);
    send("one", plan.clone()).await.unwrap();
    let received = |index: usize| {
        let calls = wire.scoped_calls.lock().unwrap();
        let mut sends = calls
            .iter()
            .filter(|(_, request, _)| request["method"] == "session.send");
        let (_, request, _) = sends.nth(index).unwrap();
        assert!(request["params"]["plan"].is_object(), "{request}");
        plan_identity(&request["params"]["plan"]).unwrap()
    };
    assert_ne!(
        received(0),
        plan_identity(&plan).unwrap(),
        "the runner gets a plan without the model"
    );
    let first = applied();
    assert_eq!(first.plan_id, received(0));
    assert_eq!(
        first.role_contract.as_deref(),
        Some("prefrontal/worker.swe@1")
    );
    assert!(!first.read_only);

    // A refused plan is on record, but the session still runs under the first.
    refuse.store(true, std::sync::atomic::Ordering::SeqCst);
    let (_, other) = plan_with("mason", &["code.edit/v1"]);
    send("two", other).await.unwrap_err();
    assert_eq!(applied().plan_id, first.plan_id);
    assert!(store
        .session_description(&scope.scope_ref, &received(1))
        .unwrap()
        .is_some());
}

fn scratch_root() -> &'static std::path::Path {
    std::path::Path::new("/")
}

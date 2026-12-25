//! A computer with modules that aren't CortexKit's own and offer hooks, for
//! tests of the sessions whose plans hold them.

use serde_json::{json, Value};

use crate::catalog_follower::RawCatalog;
use crate::fetch_plan::{
    module_hooks::policy::list_for_tests,
    preflight::{PreflightError, StepDeclaration},
    step_transform::STEP_TRANSFORM_PROVIDES,
};
use crate::manager_runtime::ManagerRuntime;

pub(crate) const GUARD: &str = "key-guard";
/// Never answers what it would do.
pub(crate) const SILENT: &str = "silent-guard";
/// Declares the hooks of [`GUARD`] and needs [`NEEDED_GROUP`] for them.
pub(crate) const NEEDY: &str = "needy-guard";
pub(crate) const NEEDED_GROUP: &str = "needed_by_a_test";

/// What both manifests ask for, and what a yes covers.
fn hooks() -> Value {
    json!([{"hook":"pre_user","ops":["replace"]},{"hook":"post_tool","ops":["replace"]}])
}

/// Have the service list these modules in these states, and `others`.
pub(crate) fn list(rt: &ManagerRuntime, modules: &[(&str, &str)], others: &[Value]) {
    let entry = |(module, state): &(&str, &str)| {
        json!({"module_id":module,"state":state,"configured_enabled":*state != "disabled",
            "nonce_verified":*state == "running","hooks":hooks(),
            "capabilities":{"provides":[STEP_TRANSFORM_PROVIDES]}})
    };
    let catalog = RawCatalog {
        modules: modules
            .iter()
            .map(entry)
            .chain(others.iter().cloned())
            .collect(),
        complete: Some(true),
    };
    list_for_tests(&rt.core_ctx.connection_file, catalog);
}

/// The person allows `module` what its manifest asks for.
pub(crate) fn allow(rt: &ManagerRuntime, module: &str) {
    rt.store
        .save_module_hook_card(module, "card", &hooks().to_string())
        .unwrap();
    assert!(rt
        .store
        .answer_module_hook_card(module, "card", true, 10)
        .unwrap());
}

/// What a listed module declares: the hooks that [`allow`] permits and one more.
pub(crate) fn declare(module: &str) -> Result<StepDeclaration, PreflightError> {
    if matches!(module, GUARD | NEEDY) {
        let declaration = json!({"subscriptions":[
            {"hook":"pre_user","ops":["replace"],"on_unavailable":"refuse","budget_ms":900},
            {"hook":"post_tool","ops":["replace"],"reads_structured":true,
                "on_unavailable":"refuse","budget_ms":900},
            {"hook":"post_assistant","ops":["append"],"on_unavailable":"pass","budget_ms":900},
        ]});
        let mut declared = StepDeclaration::from(declaration);
        if module == NEEDY {
            declared.runner_groups.push(NEEDED_GROUP.into());
        }
        return Ok(declared);
    }
    Err(PreflightError::Transport {
        module: module.into(),
        stage: "transform.declare",
        code: "preflight_unavailable".into(),
        message: "route closed".into(),
    })
}

/// Let a scripted runner run every hook the modules ask for.
pub(crate) fn runs_hooks(description: &mut Value) {
    description["step_hooks"] = json!(["pre_user", "pre_tool", "post_tool", "post_assistant"]);
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .extend([json!("pre_user_replace"), json!("hook_structured")]);
}

/// The plan has the subscriptions of the yes to [`GUARD`] and no other, and
/// lets it replace the results of every tool of the plan.
pub(crate) fn assert_guarded(plan: &Value) {
    let [item] = plan["step_transform_items"].as_array().unwrap().as_slice() else {
        panic!("one module works in this session: {plan}");
    };
    assert_eq!(item["provider"], GUARD);
    assert_eq!(item["preset"], "worker");
    let kept: Vec<_> = item["subscriptions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|kept| (&kept["hook"], &kept["ops"], &kept["on_unavailable"]))
        .collect();
    let (ops, refuse) = (json!(["replace"]), json!("refuse"));
    assert_eq!(
        kept,
        [
            (&json!("pre_user"), &ops, &refuse),
            (&json!("post_tool"), &ops, &refuse)
        ]
    );
    let tools: std::collections::BTreeSet<_> = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|provider| provider["tools"].as_array().unwrap())
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        plan["user_grants"],
        json!([
            {"module":GUARD,"hook":"pre_user"},
            {"module":GUARD,"hook":"post_tool","tools":tools},
        ])
    );
}

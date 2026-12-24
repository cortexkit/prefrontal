//! Plans for sessions on a computer with modules that aren't CortexKit's own.

use std::{path::Path, sync::Mutex, time::Duration};

use prefrontal_core_store::module_hook_permission::{HookAnswer, ModuleHookPermission};
use serde_json::{json, Value};

use super::*;
use crate::catalog_follower::RawCatalog;
use crate::fetch_plan::{
    plan::{
        build_plan, ComposedTool, PlanItem, PlanSpec, RunnerCapabilities, SessionKind, StepHooks,
        ToolItem,
    },
    preflight::{ManifestCache, PreflightError, PreflightPort, Preflighter},
    production::{add_allowed_modules, ComposeError},
    required::UnservedReason,
    step_transform::STEP_TRANSFORM_PROVIDES,
};

type Reply<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>>;

/// Modules that answer `transform.declare`, and one that doesn't.
struct Declares {
    subscriptions: Vec<(&'static str, Value)>,
    asked: Mutex<Vec<String>>,
}

impl PreflightPort for Declares {
    fn catalog<'a>(&'a self, _: &'a str, _: &'a Path, _: Value) -> Reply<'a> {
        unreachable!("the tools are final already")
    }
    fn describe<'a>(&'a self, _: &'a str, _: &'a Path) -> Reply<'a> {
        unreachable!("the tools are final already")
    }
    fn transform_declare<'a>(&'a self, module: &'a str, _: &'a Path, _: &'a str) -> Reply<'a> {
        self.asked.lock().unwrap().push(module.to_owned());
        let declared = self.subscriptions.iter().find(|(id, _)| *id == module);
        Box::pin(async move {
            declared
                .map(|(_, subscriptions)| json!({"subscriptions": subscriptions}))
                .ok_or_else(|| PreflightError::Transport {
                    module: module.into(),
                    stage: "transform.declare",
                    code: "preflight_unavailable".into(),
                    message: "route closed".into(),
                })
        })
    }
}

fn entry(module: &str, hooks: Value) -> Value {
    json!({"module_id":module,"state":"running","nonce_verified":true,
        "capabilities":{"provides":[STEP_TRANSFORM_PROVIDES]},"hooks":hooks})
}

fn yes(module: &str, hooks: Value, at_ms: i64) -> ModuleHookPermission {
    ModuleHookPermission {
        module_id: module.into(),
        allowed: Some(HookAnswer {
            hooks: hooks.to_string(),
            at_ms,
            card_id: None,
        }),
        ..Default::default()
    }
}

fn declared(hook: &str, ops: &[&str], on_unavailable: &str) -> Value {
    json!({"hook":hook,"ops":ops,"on_unavailable":on_unavailable,"budget_ms":900})
}

struct Computer {
    entries: Vec<Value>,
    answers: Vec<ModuleHookPermission>,
    declares: Vec<(&'static str, Value)>,
    new_runner: bool,
}

impl Computer {
    async fn compose(&self, new_chat: bool) -> Result<(Value, Vec<String>), ComposeError> {
        crate::fetch_plan::step_transform::forget_declarations();
        let catalog = RawCatalog {
            modules: self.entries.clone(),
            complete: Some(true),
        };
        let policy = Arc::new(HookPolicy::new(self.answers.clone(), &catalog));
        let port = Declares {
            subscriptions: self.declares.clone(),
            asked: Mutex::default(),
        };
        let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "machine")
            .with_hook_policy(policy);
        let running: Vec<_> = self
            .entries
            .iter()
            .filter(|entry| entry["state"] == "running")
            .cloned()
            .chain([
                json!({"module_id":"basal","roles":[{"role":"tool_provider","tools":[
                    {"name":"codemode","modes":["codemode"]},
                    {"name":"calendar","modes":["codemode"]},
                    {"name":"other","modes":["classic"]},
                ]}]}),
            ])
            .collect();
        let mut spec = PlanSpec {
            tool_items: vec![ToolItem {
                item: PlanItem::new("aft", "worker", json!({})),
                tools: ["read", "bash", "codemode"]
                    .map(|name| ComposedTool::new(name, &[]))
                    .into(),
            }],
            runner_capabilities: RunnerCapabilities {
                step_hooks: StepHooks::ALL,
                declares_pre_user_replace: self.new_runner,
                ..Default::default()
            },
            ..Default::default()
        };
        add_allowed_modules(
            &preflighter,
            &running,
            Path::new("/project"),
            SessionKind::Worker,
            &mut spec,
            new_chat,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await?;
        let plan = build_plan(&spec).unwrap().value;
        let asked = preflighter.port_for_tests().asked.lock().unwrap().clone();
        Ok((plan, asked))
    }
}

fn providers(plan: &Value) -> Vec<&str> {
    let items = plan["step_transform_items"].as_array().unwrap();
    items
        .iter()
        .map(|item| item["provider"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn without_a_yes_a_module_is_in_no_plan_and_is_not_even_asked() {
    let hooks = json!([{"hook":"pre_user","ops":["append"]}]);
    let computer = Computer {
        entries: vec![entry("no-yes", hooks)],
        answers: vec![],
        declares: vec![(
            "no-yes",
            json!([declared("pre_user", &["append"], "refuse")]),
        )],
        new_runner: true,
    };
    let (plan, asked) = computer.compose(true).await.unwrap();
    assert_eq!(plan["step_transform_items"], json!([]));
    assert!(plan.get(USER_GRANTS).is_none());
    assert!(asked.is_empty());
}

#[tokio::test]
async fn a_plan_has_what_was_allowed_with_its_grants_and_the_oldest_yes_first() {
    let masks = json!([
        {"hook":"pre_user","ops":["replace"]},
        {"hook":"post_tool","ops":["replace","replace_structured"]},
        {"hook":"post_assistant","ops":[]},
    ]);
    let adds = json!([
        {"hook":"post_tool","ops":["replace"],"tools":["bash"],"on_unavailable":"pass"},
    ]);
    let mut results = declared("post_tool", &["replace", "replace_structured"], "refuse");
    results["reads_structured"] = json!(true);
    let computer = Computer {
        entries: vec![
            entry("a-later", adds.clone()),
            entry("z-older", masks.clone()),
        ],
        answers: vec![yes("a-later", adds, 20), yes("z-older", masks, 10)],
        declares: vec![
            (
                "z-older",
                json!([
                    declared("pre_user", &["replace"], "refuse"),
                    results,
                    declared("post_assistant", &[], "pass"),
                    // The yes doesn't name it.
                    {"hook":"pre_tool","phase":"validate","ops":[],"on_unavailable":"refuse","budget_ms":900},
                ]),
            ),
            (
                "a-later",
                json!([declared("post_tool", &["replace"], "pass")]),
            ),
        ],
        new_runner: true,
    };
    let (plan, _) = computer.compose(true).await.unwrap();
    assert_eq!(providers(&plan), ["z-older", "a-later"]);
    let hooks: Vec<_> = plan["step_transform_items"][0]["subscriptions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|subscription| subscription["hook"].as_str().unwrap())
        .collect();
    assert_eq!(hooks, ["pre_user", "post_tool", "post_assistant"]);
    assert_eq!(
        plan["step_transform_items"][1]["subscriptions"][0]["tools"],
        json!(["bash"])
    );
    // Every tool of the plan, also one that only a program can call.
    assert_eq!(
        plan[USER_GRANTS],
        json!([
            {"module":"z-older","hook":"pre_user"},
            {"module":"z-older","hook":"post_tool","tools":["bash","calendar","codemode","read"]},
            {"module":"a-later","hook":"post_tool","tools":["bash"]},
        ])
    );
    assert_eq!(
        plan["composition"]["step_transform_items"],
        plan["step_transform_items"]
    );
}

#[tokio::test]
async fn a_new_version_does_what_was_allowed_until_the_new_yes() {
    let less = json!([{"hook":"pre_user","ops":["append"]}]);
    let more = json!([{"hook":"pre_user","ops":["append","replace"]}]);
    let mut computer = Computer {
        entries: vec![entry("grows", more.clone())],
        answers: vec![yes("grows", less, 10)],
        declares: vec![(
            "grows",
            json!([declared("pre_user", &["append", "replace"], "refuse")]),
        )],
        new_runner: true,
    };
    let (plan, _) = computer.compose(true).await.unwrap();
    let ops = |plan: &Value| plan["step_transform_items"][0]["subscriptions"][0]["ops"].clone();
    assert_eq!(ops(&plan), json!(["append"]));
    assert!(plan.get(USER_GRANTS).is_none());

    computer.answers = vec![yes("grows", more, 20)];
    let (plan, _) = computer.compose(true).await.unwrap();
    assert_eq!(ops(&plan), json!(["append", "replace"]));
    assert_eq!(
        plan[USER_GRANTS],
        json!([{"module":"grows","hook":"pre_user"}])
    );
}

#[tokio::test]
async fn an_older_runner_gets_no_plan_that_it_would_refuse() {
    let masks = json!([{"hook":"pre_user","ops":["replace"]}]);
    let reads = json!([
        {"hook":"post_assistant","ops":[]},
        {"hook":"post_tool","ops":["append"],"on_unavailable":"pass"},
    ]);
    let mut computer = Computer {
        entries: vec![entry("reads", reads.clone())],
        answers: vec![yes("reads", reads, 10)],
        declares: vec![
            (
                "reads",
                json!([
                    declared("post_assistant", &[], "pass"),
                    declared("post_tool", &["append"], "pass"),
                ]),
            ),
            (
                "masks",
                json!([declared("pre_user", &["replace"], "refuse")]),
            ),
        ],
        new_runner: false,
    };
    let (plan, _) = computer.compose(true).await.unwrap();
    let kept = &plan["step_transform_items"][0]["subscriptions"];
    assert_eq!(kept.as_array().unwrap().len(), 1);
    assert_eq!(kept[0]["hook"], "post_tool");

    computer.entries.push(entry("masks", masks.clone()));
    computer.answers.push(yes("masks", masks, 20));
    let Err(ComposeError::RequiredCapabilityUnserved(unserved)) = computer.compose(true).await
    else {
        panic!("a chat must not go on unmasked");
    };
    assert_eq!(unserved.module.as_deref(), Some("masks"));
    assert_eq!(unserved.reason, Some(UnservedReason::HookNotRun));
    assert!(!unserved.retryable());

    // Its results would reach the model unchecked if the hook went without
    // their structured data.
    let results = json!([{"hook":"post_tool","ops":["replace"]}]);
    computer.answers[1] = yes("masks", results.clone(), 20);
    computer.entries[1] = entry("masks", results);
    let mut structured = declared("post_tool", &["replace"], "refuse");
    computer.declares[1].1 = json!([structured]);
    assert!(computer.compose(true).await.is_ok());
    structured["reads_structured"] = json!(true);
    computer.declares[1].1 = json!([structured]);
    assert!(computer.compose(true).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn a_chat_waits_for_an_allowed_module_that_refuses() {
    let masks = json!([{"hook":"pre_user","ops":["replace"]}]);
    let mut computer = Computer {
        entries: vec![entry("silent", masks.clone())],
        answers: vec![yes("silent", masks.clone(), 10)],
        declares: vec![],
        new_runner: true,
    };
    for new_chat in [true, false] {
        let Err(ComposeError::RequiredCapabilityUnserved(unserved)) =
            computer.compose(new_chat).await
        else {
            panic!("the plan names the module it waits for");
        };
        assert_eq!(unserved.module.as_deref(), Some("silent"));
        assert_eq!(unserved.reason, Some(UnservedReason::NotAnswering));
        assert!(unserved.retryable());
    }
    // It crashed, so the service lists it as failed.
    computer.entries[0]["state"] = json!("failed");
    assert!(computer.compose(true).await.is_err());
    // The person stopped it or uninstalled it.
    computer.entries[0]["state"] = json!("disabled");
    assert!(computer.compose(true).await.is_ok());
    computer.entries.clear();
    assert!(computer.compose(true).await.is_ok());
    // Chats can go without a module that passes.
    let reads = json!([{"hook":"pre_user","ops":["append"],"on_unavailable":"pass"}]);
    computer.entries = vec![entry("silent", reads.clone())];
    computer.answers = vec![yes("silent", reads, 10)];
    let (plan, _) = computer.compose(true).await.unwrap();
    assert!(providers(&plan).is_empty());
}

#[tokio::test]
async fn a_kept_item_of_the_accepted_plan_stays_inside_the_present_yes() {
    let more = json!([{"hook":"pre_user","ops":["append","replace"]}]);
    let computer = Computer {
        entries: vec![entry("kept", more.clone())],
        answers: vec![yes("kept", more.clone(), 10)],
        declares: vec![(
            "kept",
            json!([declared("pre_user", &["append", "replace"], "refuse")]),
        )],
        new_runner: true,
    };
    let (accepted, _) = computer.compose(true).await.unwrap();
    let under = |answers: Vec<ModuleHookPermission>| {
        let catalog = RawCatalog {
            modules: vec![entry("kept", more.clone())],
            complete: Some(true),
        };
        let hooks = PlanHooks {
            policy: Some(Arc::new(HookPolicy::new(answers, &catalog))),
            new_runner: true,
            ..Default::default()
        };
        let mut plan = accepted.clone();
        hooks.enforce(&mut plan).unwrap();
        plan
    };
    assert_eq!(under(computer.answers.clone()), accepted);

    let less = json!([{"hook":"pre_user","ops":["append"]}]);
    let narrowed = under(vec![yes("kept", less, 10)]);
    assert_eq!(
        narrowed["step_transform_items"][0]["subscriptions"][0]["ops"],
        json!(["append"])
    );
    assert!(narrowed.get(USER_GRANTS).is_none());

    let removed = under(vec![]);
    assert_eq!(removed["step_transform_items"], json!([]));
    assert_eq!(removed["composition"]["step_transform_items"], json!([]));
    assert!(removed.get(USER_GRANTS).is_none());
    let named = removed["composition"]["providers"].as_array().unwrap();
    assert!(named.iter().all(|provider| provider["provider"] != "kept"));
    assert_ne!(
        removed["composition_digest"],
        accepted["composition_digest"]
    );
}

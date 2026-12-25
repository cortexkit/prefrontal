//! Plans for sessions on a computer with modules that aren't CortexKit's own.

use std::{path::Path, sync::Mutex, time::Duration};

use prefrontal_core_store::module_hook_permission::{HookAnswer, ModuleHookPermission};
use serde_json::{json, Value};

use super::{wire::HookGroups, *};
use crate::catalog_follower::RawCatalog;
use crate::fetch_plan::{
    plan::{
        build_plan, ComposedTool, PlanItem, PlanSpec, RunnerCapabilities, SessionKind, StepHooks,
        ToolItem,
    },
    preflight::{ManifestCache, PreflightError, PreflightPort, Preflighter},
    production::{add_allowed_modules, add_catalog_worker_hooks, ComposeError},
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
    fn transform_declare<'a>(&'a self, module: &'a str, _: &'a Path, preset: &'a str) -> Reply<'a> {
        assert_eq!(preset, "worker");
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

const NEW_RUNNER: HookGroups = HookGroups {
    pre_user_replace: true,
    hook_structured: true,
};

struct Computer {
    entries: Vec<Value>,
    answers: Vec<ModuleHookPermission>,
    declares: Vec<(&'static str, Value)>,
    runner: HookGroups,
}

impl Computer {
    /// Asks this computer's modules under the person's answers.
    fn preflighter(&self) -> Preflighter<Declares> {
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
        Preflighter::new(Arc::new(ManifestCache::new()), port, "machine").with_hook_policy(policy)
    }

    fn running(&self) -> Vec<Value> {
        self.entries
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
            .collect()
    }

    fn runner(&self) -> RunnerCapabilities {
        RunnerCapabilities {
            step_hooks: StepHooks::ALL,
            declares_pre_user_replace: self.runner.pre_user_replace,
            declares_hook_structured: self.runner.hook_structured,
            ..Default::default()
        }
    }

    async fn compose(&self, new_chat: bool) -> Result<(Value, Vec<String>), ComposeError> {
        let (preflighter, running) = (self.preflighter(), self.running());
        let mut spec = PlanSpec {
            tool_items: vec![ToolItem {
                item: PlanItem::new("aft", "worker", json!({})),
                tools: ["read", "bash", "codemode"]
                    .map(|name| ComposedTool::new(name, &[]))
                    .into(),
            }],
            runner_capabilities: self.runner(),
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

    /// The plans that hold no step transforms but those of allowed modules: a
    /// sidekick's map, explore and review, and a Catalog worker's.
    async fn compose_bare(&self) -> Vec<(&'static str, Result<String, ComposeError>)> {
        use crate::sidekick::lanes::Lane;
        use crate::sidekick_lane_plan as lane_plan;

        let running = self.running();
        // Each start has its own time: a silent module uses all of it.
        let deadline = || tokio::time::Instant::now() + Duration::from_secs(5);
        let mut plans = Vec::new();
        for lane in [Lane::Map, Lane::Explore, Lane::Review] {
            let mut draft = match lane {
                Lane::Review => lane_plan::compose_review(&[], self.runner(), true).unwrap(),
                lane => lane_plan::compose(
                    lane,
                    "aft",
                    vec![ComposedTool::new("read", &["code.read/v1"])],
                    &[],
                    &[],
                    vec![],
                    None,
                    self.runner(),
                    false,
                    true,
                )
                .unwrap(),
            };
            let added = draft
                .add_allowed_modules(
                    &self.preflighter(),
                    &running,
                    Path::new("/project"),
                    deadline(),
                )
                .await;
            let plan = added.map(|()| draft.build().unwrap().plan.value.to_string());
            plans.push((lane.as_str(), plan));
        }
        let mut spec = PlanSpec {
            tool_items: vec![ToolItem {
                item: PlanItem::new("aft", "worker", json!({})),
                tools: vec![ComposedTool::new("bash", &["shell.exec/v1"])],
            }],
            runner_capabilities: self.runner(),
            ..Default::default()
        };
        let added = add_catalog_worker_hooks(
            &self.preflighter(),
            &running,
            Path::new("/project"),
            &mut spec,
            false,
            deadline(),
        )
        .await;
        let plan = added.map(|()| build_plan(&spec).unwrap().value.to_string());
        plans.push(("catalog worker", plan));
        plans
    }
}

fn key_guard(state: &str) -> Computer {
    let mut entry = entry(
        "key-guard",
        json!([{"hook":"pre_user","ops":["replace"]},{"hook":"post_tool","ops":["replace"]}]),
    );
    entry["state"] = json!(state);
    Computer {
        answers: vec![yes("key-guard", entry["hooks"].clone(), 10)],
        entries: vec![entry],
        declares: vec![(
            "key-guard",
            json!([
                declared("pre_user", &["replace"], "refuse"),
                declared("post_tool", &["replace"], "refuse"),
                // The yes doesn't name it.
                declared("post_assistant", &["append"], "pass"),
            ]),
        )],
        runner: NEW_RUNNER,
    }
}

#[tokio::test]
async fn sidekicks_and_catalog_workers_have_what_was_allowed_and_nothing_else() {
    for (kind, plan) in key_guard("running").compose_bare().await {
        let plan: Value = serde_json::from_str(&plan.unwrap()).unwrap();
        assert_eq!(providers(&plan), ["key-guard"], "{kind}");
        let kept: Vec<_> = plan["step_transform_items"][0]["subscriptions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|subscription| (&subscription["hook"], &subscription["on_unavailable"]))
            .collect();
        let refuse = json!("refuse");
        assert_eq!(
            kept,
            [
                (&json!("pre_user"), &refuse),
                (&json!("post_tool"), &refuse)
            ],
            "{kind}"
        );
        let tools: BTreeSet<_> = plan["composition"]["providers"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|provider| provider["tools"].as_array().unwrap())
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            plan[USER_GRANTS],
            json!([
                {"module":"key-guard","hook":"pre_user"},
                {"module":"key-guard","hook":"post_tool","tools":tools},
            ]),
            "{kind}"
        );
    }
}

#[tokio::test]
async fn without_a_yes_sidekicks_and_catalog_workers_keep_their_bytes() {
    let mut unasked = key_guard("running");
    unasked.answers.clear();
    let mut bare = key_guard("running");
    bare.answers.clear();
    bare.entries.clear();
    let (unasked, bare) = (unasked.compose_bare().await, bare.compose_bare().await);
    for ((kind, unasked), (_, bare)) in unasked.into_iter().zip(bare) {
        let bare = bare.unwrap();
        assert_eq!(unasked.unwrap(), bare, "{kind}");
        assert!(!bare.contains("key-guard") && !bare.contains(USER_GRANTS));
    }
}

#[tokio::test(start_paused = true)]
async fn sidekicks_and_catalog_workers_never_start_without_a_module_that_chats_wait_for() {
    for state in ["running", "failed"] {
        let mut silent = key_guard(state);
        silent.declares.clear();
        for (kind, plan) in silent.compose_bare().await {
            let Err(error) = plan else {
                panic!("{kind} must not start while the module is {state}");
            };
            assert!(error.may_start_later(), "{kind} {state}: {error:?}");
            assert!(
                error.not_started().contains("key-guard"),
                "{kind} {state}: {error:?}"
            );
        }
    }
    // The person stopped it, so everything goes on.
    let mut stopped = key_guard("disabled");
    stopped.declares.clear();
    for (kind, plan) in stopped.compose_bare().await {
        assert!(!plan.unwrap().contains("key-guard"), "{kind}");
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
        runner: NEW_RUNNER,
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
        runner: NEW_RUNNER,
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
        runner: NEW_RUNNER,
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
        runner: HookGroups::default(),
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

/// Each hook needs its own group of the runner, and one that reads structured
/// data without changing anything needs both.
#[tokio::test]
async fn a_hook_is_left_out_only_when_the_runner_lacks_its_own_group() {
    let hooks = json!([
        {"hook":"pre_user","ops":["replace"],"on_unavailable":"pass"},
        {"hook":"post_tool","ops":["replace","replace_structured"],"tools":["bash"],"on_unavailable":"pass"},
        {"hook":"post_tool","ops":[],"tools":["read"],"on_unavailable":"pass"},
        {"hook":"post_assistant","ops":[]},
        {"hook":"post_tool","ops":["append"],"tools":["codemode"],"on_unavailable":"pass"},
    ]);
    // `refuses` names the hook that the chats wait for.
    let computer = |runner, refuses: Option<&str>| {
        let on_unavailable = |hook| {
            if refuses == Some(hook) {
                "refuse"
            } else {
                "pass"
            }
        };
        let mut asked = hooks.clone();
        asked[0]["on_unavailable"] = json!(on_unavailable("pre_user"));
        asked[1]["on_unavailable"] = json!(on_unavailable("post_tool"));
        let mut declares = asked.clone();
        for subscription in declares.as_array_mut().unwrap() {
            subscription["budget_ms"] = json!(900);
        }
        declares[1]["reads_structured"] = json!(true);
        declares[2]["reads_structured"] = json!(true);
        declares[3]["on_unavailable"] = json!("pass");
        Computer {
            entries: vec![entry("both", asked.clone())],
            answers: vec![yes("both", asked, 10)],
            declares: vec![("both", declares)],
            runner,
        }
    };
    let message = json!({"module":"both","hook":"pre_user"});
    let result = json!({"module":"both","hook":"post_tool","tools":["bash"]});
    for (pre_user_replace, hook_structured, kept, grants) in [
        (
            true,
            true,
            vec!["pre_user", "bash", "read", "post_assistant", "codemode"],
            json!([message, result]),
        ),
        (
            true,
            false,
            vec!["pre_user", "post_assistant", "codemode"],
            json!([message]),
        ),
        (false, true, vec!["bash", "codemode"], json!([result])),
        (false, false, vec!["codemode"], Value::Null),
    ] {
        let runner = HookGroups {
            pre_user_replace,
            hook_structured,
        };
        let (plan, _) = computer(runner, None).compose(true).await.unwrap();
        let planned: Vec<_> = plan["step_transform_items"][0]["subscriptions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|kept| kept["tools"][0].as_str().or(kept["hook"].as_str()).unwrap())
            .collect();
        assert_eq!(planned, kept, "{runner:?}");
        assert_eq!(plan[USER_GRANTS], grants, "{runner:?}");

        for (hook, declared) in [
            ("pre_user", pre_user_replace),
            ("post_tool", hook_structured),
        ] {
            let composed = computer(runner, Some(hook)).compose(true).await;
            if declared {
                assert!(composed.is_ok(), "{hook} {runner:?}");
                continue;
            }
            let Err(ComposeError::RequiredCapabilityUnserved(unserved)) = composed else {
                panic!("a chat must not go on without {hook}: {runner:?}");
            };
            assert_eq!(unserved.reason, Some(UnservedReason::HookNotRun));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_chat_waits_for_an_allowed_module_that_refuses() {
    let masks = json!([{"hook":"pre_user","ops":["replace"]}]);
    let mut computer = Computer {
        entries: vec![entry("silent", masks.clone())],
        answers: vec![yes("silent", masks.clone(), 10)],
        declares: vec![],
        runner: NEW_RUNNER,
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
        runner: NEW_RUNNER,
    };
    let (mut accepted, _) = computer.compose(true).await.unwrap();
    accepted["tool_items"] = json!([{"provider":"programs-only","params":{"tools":[]}}]);
    let named = accepted["composition"]["providers"].as_array_mut().unwrap();
    named.push(json!({"provider":"programs-only","tools":[]}));
    refresh_composition_digest(&mut accepted).unwrap();
    let under = |answers: Vec<ModuleHookPermission>| {
        let catalog = RawCatalog {
            modules: vec![entry("kept", more.clone())],
            complete: Some(true),
        };
        let hooks = PlanHooks {
            policy: Some(Arc::new(HookPolicy::new(answers, &catalog))),
            runner: NEW_RUNNER,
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
    // A runner refuses a composition that doesn't name exactly the modules of the
    // plan's items, also one whose tools are all for programs.
    let named = removed["composition"]["providers"].as_array().unwrap();
    assert_eq!(named.len(), 1);
    assert_eq!(named[0]["provider"], "programs-only");
    assert_ne!(
        removed["composition_digest"],
        accepted["composition_digest"]
    );
}

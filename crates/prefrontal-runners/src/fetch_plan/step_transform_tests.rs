use std::path::Path;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use super::*;
use crate::fetch_plan::preflight::{ManifestCache, PreflightError};

/// A port that answers only `transform.declare`, from a queue of replies.
struct DeclarePort {
    replies: Mutex<Vec<Result<Value, PreflightError>>>,
    calls: Mutex<Vec<(String, String)>>,
}

impl DeclarePort {
    fn new(replies: Vec<Result<Value, PreflightError>>) -> Self {
        Self {
            replies: Mutex::new(replies),
            calls: Mutex::default(),
        }
    }
}

impl PreflightPort for DeclarePort {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _cwd: &'a Path,
        _request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move { Err(unavailable(module)) })
    }

    fn describe<'a>(
        &'a self,
        module: &'a str,
        _cwd: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move { Err(unavailable(module)) })
    }

    fn transform_declare<'a>(
        &'a self,
        module: &'a str,
        _cwd: &'a Path,
        preset: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        self.calls
            .lock()
            .unwrap()
            .push((module.to_owned(), preset.to_owned()));
        let reply = self.replies.lock().unwrap().remove(0);
        Box::pin(async move { reply })
    }
}

fn unavailable(module: &str) -> PreflightError {
    PreflightError::Transport {
        module: module.into(),
        stage: "subc call (send status unknown)",
        code: "preflight_unavailable".into(),
        message: "route closed".into(),
    }
}

fn catalog(module: &str) -> Vec<Value> {
    vec![
        json!({"module_id": "aft", "capabilities": {"provides": ["tool-provider/v1"]}}),
        json!({"module_id": module, "capabilities": {"provides": ["tool-provider/v1", STEP_TRANSFORM_PROVIDES]}}),
    ]
}

/// Magic Context's head declaration: a time marker prepended and memory
/// hits appended to each user message, passing when it is unavailable.
/// These are the exact bytes the Magic Context module (ck-mc, commit
/// 4ea2c295 of the magic-context repository) answered to `transform.declare`
/// for preset `head`, captured from its running build.
fn head_declaration() -> Value {
    json!({"subscriptions": [{"hook": "pre_user", "ops": ["prepend", "append"], "on_unavailable": "pass", "budget_ms": 1500}]})
}

fn pre_user() -> StepHooks {
    StepHooks {
        pre_user: true,
        ..Default::default()
    }
}

fn preflighter(port: DeclarePort) -> Preflighter<DeclarePort> {
    Preflighter::new(Arc::new(ManifestCache::new()), port, "machine")
        .with_hook_policy(HookPolicy::everyone())
}

/// The items of a session that requires nothing.
async fn compose(
    preflighter: &Preflighter<DeclarePort>,
    modules: &[Value],
    cwd: &Path,
    kind: SessionKind,
    step_hooks: StepHooks,
) -> Vec<StepItem> {
    let (needs, left_out) = (Needs::default(), LeftOut::default());
    super::compose(
        preflighter,
        modules,
        cwd,
        kind,
        step_hooks,
        wire::HookGroups {
            pre_user_replace: true,
            hook_structured: true,
        },
        &needs,
        &left_out,
    )
    .await
    .items
}

/// The composer and the runner both see the same live transform declaration.
pub struct ChangingDeclaration(Mutex<Value>);

impl ChangingDeclaration {
    pub fn new() -> Self {
        Self(Mutex::new(head_declaration()))
    }

    pub fn drop_prepend(&self) {
        self.0.lock().unwrap()["subscriptions"][0]["ops"] = json!(["append"]);
    }

    pub fn drop_hook(&self) {
        self.0.lock().unwrap()["subscriptions"] = json!([]);
    }

    pub async fn compose(&self) -> super::super::plan::FetchPlan {
        use super::super::plan::{build_plan, PlanSpec, RunnerCapabilities};
        let declaration = self.0.lock().unwrap().clone();
        let step_transform_items = compose(
            &preflighter(DeclarePort::new(vec![Ok(declaration)])),
            &catalog("changing-transform-test"),
            Path::new("/project"),
            SessionKind::Head,
            pre_user(),
        )
        .await;
        build_plan(&PlanSpec {
            step_transform_items,
            // The provider answered, so a refresh uses what it declares now.
            provider_observations: [(
                "changing-transform-test".into(),
                crate::fetch_plan::provider::ProviderObservation::Available,
            )]
            .into(),
            runner_capabilities: RunnerCapabilities {
                step_hooks: pre_user(),
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap()
    }

    pub fn check(&self, plan: &Value) -> Result<(), subc_protocol::ErrorBody> {
        use cortexkit_role_step_transform_provider::grant::plan_user_grants;
        use cortexkit_role_step_transform_provider::subscription::{check_item, Declaration};
        let declaration: Declaration =
            serde_json::from_value(self.0.lock().unwrap().clone()).unwrap();
        assert!(declaration.check().is_empty());
        let item = &plan["step_transform_items"][0];
        let subscriptions =
            serde_json::from_value::<Vec<_>>(item["subscriptions"].clone()).unwrap();
        check_item(
            0,
            item["provider"].as_str().unwrap(),
            item["preset"].as_str().unwrap(),
            Some(&declaration),
            &subscriptions,
            None,
            &plan_user_grants(plan.as_object().unwrap()).unwrap(),
        )
        .map(|_| ())
        .map_err(|error| {
            let body = error.refusal_body();
            subc_protocol::ErrorBody::new(
                body["code"].as_str().unwrap(),
                "Refused transform subscription",
            )
            .with_detail(body["detail"].clone())
        })
    }
}

#[cfg(test)]
#[tokio::test]
async fn a_declared_head_preset_becomes_one_step_item_with_frozen_subscriptions() {
    let preflighter = preflighter(DeclarePort::new(vec![Ok(head_declaration())]));
    let items = compose(
        &preflighter,
        &catalog("st-provider-a"),
        Path::new("/tmp"),
        SessionKind::Head,
        pre_user(),
    )
    .await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].item.provider, "st-provider-a");
    assert_eq!(items[0].item.preset.as_deref(), Some("head"));
    assert_eq!(
        items[0].subscriptions,
        vec![
            json!({"hook": "pre_user", "ops": ["prepend", "append"], "on_unavailable": "pass", "budget_ms": 1500})
        ]
    );
}

#[cfg(test)]
#[tokio::test]
async fn a_runner_without_hooks_gets_no_step_item_and_the_provider_is_not_asked() {
    let port = DeclarePort::new(vec![Ok(head_declaration())]);
    let preflighter = preflighter(port);
    let items = compose(
        &preflighter,
        &catalog("st-provider-b"),
        Path::new("/tmp"),
        SessionKind::Head,
        StepHooks::default(),
    )
    .await;
    assert!(items.is_empty());
    assert!(preflighter_calls(&preflighter).is_empty());
}

#[cfg(test)]
#[tokio::test]
async fn a_runner_that_does_not_run_a_subscribed_hook_gets_no_step_item() {
    let preflighter = preflighter(DeclarePort::new(vec![Ok(head_declaration())]));
    let items = compose(
        &preflighter,
        &catalog("st-provider-f"),
        Path::new("/tmp"),
        SessionKind::Head,
        StepHooks {
            post_tool: true,
            ..Default::default()
        },
    )
    .await;
    assert!(items.is_empty());
}

#[cfg(test)]
#[tokio::test]
async fn a_preset_with_no_subscriptions_adds_nothing() {
    let preflighter = preflighter(DeclarePort::new(vec![Ok(json!({"subscriptions": []}))]));
    let items = compose(
        &preflighter,
        &catalog("st-provider-c"),
        Path::new("/tmp"),
        SessionKind::Reader,
        pre_user(),
    )
    .await;
    assert!(items.is_empty());
}

#[cfg(test)]
#[tokio::test]
async fn a_transient_declare_failure_keeps_the_last_declaration_and_a_refusal_drops_it() {
    let preflighter = preflighter(DeclarePort::new(vec![
        Ok(head_declaration()),
        Err(unavailable("st-provider-d")),
        Err(PreflightError::Refused {
            module: "st-provider-d".into(),
            code: "module_warming".into(),
            message: "still starting".into(),
            temporary: None,
        }),
        Err(PreflightError::Refused {
            module: "st-provider-d".into(),
            code: "invalid_params".into(),
            message: "unknown preset".into(),
            temporary: None,
        }),
        Err(unavailable("st-provider-d")),
    ]));
    let modules = catalog("st-provider-d");
    let compose_head = || {
        compose(
            &preflighter,
            &modules,
            Path::new("/tmp"),
            SessionKind::Head,
            pre_user(),
        )
    };
    assert_eq!(compose_head().await.len(), 1);
    assert_eq!(
        compose_head().await.len(),
        1,
        "a transient failure reuses the last declaration"
    );
    assert_eq!(
        compose_head().await.len(),
        1,
        "a provider that refuses because it is still starting keeps it, too"
    );
    assert!(compose_head().await.is_empty(), "a refusal drops the item");
    assert!(
        compose_head().await.is_empty(),
        "after a refusal, a transient failure has nothing to reuse"
    );
}

#[cfg(test)]
#[test]
fn a_declaration_without_on_unavailable_plans_refuse_except_on_post_assistant() {
    let planned = planned_subscriptions(&json!({"subscriptions": [
        {"hook": "pre_user", "ops": ["prepend"], "budget_ms": 900},
        {"hook": "post_assistant", "ops": ["append"], "budget_ms": 900},
    ]}))
    .unwrap();
    assert_eq!(planned[0]["on_unavailable"], "refuse");
    assert_eq!(planned[1]["on_unavailable"], "pass");
    assert_eq!(planned[0]["budget_ms"], 900);
}

#[cfg(test)]
#[test]
fn only_modules_claiming_the_capability_are_providers() {
    assert_eq!(providers(&catalog("st-provider-e")), vec!["st-provider-e"]);
}

#[cfg(test)]
fn preflighter_calls(preflighter: &Preflighter<DeclarePort>) -> Vec<(String, String)> {
    preflighter.port_for_tests().calls.lock().unwrap().clone()
}

#[cfg(test)]
#[tokio::test]
async fn mode3_v2_items_match_the_published_declarations_and_hook_coverage() {
    use cortexkit_role_step_transform_provider::subscription::{Declaration, Subscription};
    let samples: Value = serde_json::from_str(
        cortexkit_role_step_transform_provider::vectors::file("declare.json").unwrap(),
    )
    .unwrap();
    for (index, row) in samples["declarations"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
    {
        let declaration: Declaration = serde_json::from_value(row["declaration"].clone()).unwrap();
        assert!(declaration.check().is_empty());
        for hooks in [
            StepHooks {
                pre_user: true,
                post_assistant: true,
                pre_tool: true,
                post_tool: true,
            },
            pre_user(),
        ] {
            let preflighter = preflighter(DeclarePort::new(vec![Ok(row["declaration"].clone())]));
            let module = format!("mode3-sample-{index}-{}", hooks.post_tool);
            let items = compose(
                &preflighter,
                &catalog(&module),
                Path::new("/project"),
                SessionKind::Head,
                hooks,
            )
            .await;
            use cortexkit_role_step_transform_provider::subscription::Hook;
            let advertised = if hooks.post_tool {
                vec![
                    Hook::PreUser,
                    Hook::PostAssistant,
                    Hook::PreTool,
                    Hook::PostTool,
                ]
            } else {
                vec![Hook::PreUser]
            };
            let expected = !declaration.subscriptions.is_empty()
                && declaration.covered_by_step_hooks(&advertised);
            assert_eq!(!items.is_empty(), expected, "sample {index}");
            for item in items {
                assert_eq!(item.item.preset.as_deref(), Some("head"));
                for subscription in item.subscriptions {
                    let planned: Subscription = serde_json::from_value(subscription).unwrap();
                    planned.check().unwrap();
                    declaration.bound(&planned).unwrap();
                }
            }
        }
    }
    let legacy = vec![
        json!({"module_id":"legacy", "capabilities":{"provides":["step-transform-provider/v1"]}}),
    ];
    assert!(providers(&legacy).is_empty());
}

#[cfg(test)]
#[test]
fn mode3_published_step_items_build_with_their_reduction_owner() {
    use crate::fetch_plan::plan::{build_plan, PlanSpec, RunnerCapabilities};
    let samples: Value = serde_json::from_str(
        cortexkit_role_step_transform_provider::vectors::file("declare.json").unwrap(),
    )
    .unwrap();
    for row in samples["declarations"].as_array().unwrap() {
        let subscriptions = planned_subscriptions(&row["declaration"]).unwrap();
        let spec = PlanSpec {
            compaction_item: Some(PlanItem::new("owner", "head", json!({}))),
            step_transform_items: vec![StepItem {
                item: PlanItem::new("owner", "head", json!({})),
                subscriptions: subscriptions.clone(),
            }],
            runner_capabilities: RunnerCapabilities {
                declares_compaction: true,
                step_hooks: StepHooks::ALL,
                ..Default::default()
            },
            ..Default::default()
        };
        let plan = build_plan(&spec).unwrap();
        assert_eq!(
            plan.value["step_transform_items"][0]["subscriptions"],
            json!(subscriptions)
        );
    }
}

#[cfg(test)]
#[test]
fn a_capability_is_offered_only_by_the_module_it_names() {
    let listing = |module: &str, provides: &[&str]| json!({"module_id": module, "capabilities": {"provides": provides}});
    let tag = "team-rules:command_check/v1";
    let modules = [
        listing("other", &[STEP_TRANSFORM_PROVIDES, "command-check/v1"]),
        listing("team-rules", &[STEP_TRANSFORM_PROVIDES, "command-check/v1"]),
    ];
    assert_eq!(offering(&modules, tag), Some("team-rules"));
    assert_eq!(offering(&modules[..1], tag), None);
    for provides in [
        &["command-check/v1"][..],
        &[STEP_TRANSFORM_PROVIDES],
        &[STEP_TRANSFORM_PROVIDES, "command-check/v2"],
    ] {
        assert_eq!(offering(&[listing("team-rules", provides)], tag), None);
    }
    // A manifest can't list a name with a `.`, so only a tool serves it.
    let dotted = [listing(
        "team-rules",
        &[STEP_TRANSFORM_PROVIDES, "command.check/v1"],
    )];
    assert_eq!(offering(&dotted, "team-rules:command.check/v1"), None);
    assert_eq!(offering(&modules, "command-check/v1"), None);
}

/// The manifest and the persona package each accept their own spelling.
#[cfg(test)]
#[test]
fn both_spellings_of_a_hook_capability_pass_their_grammar() {
    let (_, entry) = hook_tag("team-rules:command_check/v1").unwrap();
    assert_eq!(entry, "command-check/v1");
    assert!(subc_protocol::manifest::is_valid_capability_identifier(
        &entry
    ));
    assert!(!subc_protocol::manifest::is_valid_capability_identifier(
        "command_check/v1"
    ));
}

#[cfg(test)]
#[test]
fn a_declaration_holds_the_accepted_plan_unless_it_does_less() {
    let subscription = |phase: &str, tools: &[&str], policy: &str| {
        json!({"hook":"pre_tool","phase":phase,"tools":tools,"ops":[],
            "on_unavailable":policy,"budget_ms":900})
    };
    let accepted = subscription("validate", &["bash", "write"], "refuse");
    let every_tool = json!({"hook":"pre_tool","phase":"validate","ops":[],
        "on_unavailable":"refuse","budget_ms":900});
    for (declared, expected) in [
        (vec![accepted.clone()], true),
        (vec![every_tool.clone()], true),
        (
            vec![
                subscription("validate", &["bash"], "refuse"),
                subscription("validate", &["write"], "refuse"),
            ],
            true,
        ),
        (vec![subscription("validate", &["bash"], "refuse")], false),
        (
            vec![subscription("validate", &["bash", "write"], "pass")],
            false,
        ),
        (
            vec![subscription("mutate", &["bash", "write"], "refuse")],
            false,
        ),
        (vec![], false),
    ] {
        assert_eq!(holds(&declared, &accepted), expected, "{declared:?}");
    }
    assert!(!holds(&[accepted], &every_tool));
    let text = |ops: &[&str]| json!({"hook":"pre_user","ops":ops,"on_unavailable":"pass"});
    assert!(holds(&[text(&["prepend", "append"])], &text(&["append"])));
    assert!(!holds(&[text(&["append"])], &text(&["prepend", "append"])));
}

/// A catalog role's plan is composed without step transforms, so the hooks that
/// its Fonso needs are added to it afterwards.
#[cfg(test)]
#[tokio::test]
async fn a_catalog_role_worker_gets_the_hooks_it_inherits_or_no_plan() {
    use crate::fetch_plan::plan::{ComposedTool, PlanSpec, RunnerCapabilities, ToolItem};
    use crate::fetch_plan::production::{add_catalog_worker_hooks, ComposeError};
    use crate::fetch_plan::required::RequiredCapabilities;

    let rules = |module: &str| json!({"module_id":module,"capabilities":{"provides":[STEP_TRANSFORM_PROVIDES,"command-check/v1"]}});
    let module = "catalog-team-rules";
    let other =
        json!({"module_id":"other-hooks","capabilities":{"provides":[STEP_TRANSFORM_PROVIDES]}});
    let checks = json!({"subscriptions":[
        {"hook":"pre_tool","phase":"validate","ops":[],"budget_ms":900}
    ]});
    let spec = |tag: &str| PlanSpec {
        tool_items: vec![ToolItem {
            item: PlanItem::new("aft", "worker", json!({})),
            tools: vec![ComposedTool::new("tool", &[tag])],
        }],
        runner_capabilities: RunnerCapabilities {
            step_hooks: StepHooks {
                pre_tool: true,
                ..Default::default()
            },
            ..Default::default()
        },
        ..Default::default()
    };
    let add = |tool: &'static str, modules: Vec<Value>, tags: Vec<String>, replies| async move {
        let mut spec = spec(tool);
        let preflighter = preflighter(DeclarePort::new(replies)).with_required_capabilities(
            RequiredCapabilities {
                tags,
                ..Default::default()
            },
        );
        let deadline = crate::fetch_plan::production::launch_preflight_deadline();
        add_catalog_worker_hooks(
            &preflighter,
            &modules,
            Path::new("/tmp"),
            &mut spec,
            false,
            deadline,
        )
        .await
        .map(|()| (spec, preflighter_calls(&preflighter)))
    };
    let tags = vec![format!("{module}:command_check/v1")];
    let modules = vec![other, rules(module)];
    let shell = "shell.exec/v1";

    let (planned, calls) = add(
        shell,
        modules.clone(),
        tags.clone(),
        vec![Ok(checks.clone())],
    )
    .await
    .unwrap();
    assert_eq!(planned.step_transform_items.len(), 1);
    assert_eq!(planned.step_transform_items[0].item.provider, module);
    assert_eq!(calls, [(module.to_owned(), "worker".to_owned())]);

    let Err(ComposeError::RequiredCapabilityUnserved(unserved)) = add(
        shell,
        modules.clone(),
        tags.clone(),
        vec![Ok(json!({"subscriptions":[]}))],
    )
    .await
    else {
        panic!("a worker without the checks must not start");
    };
    assert_eq!(unserved.reason, Some(UnservedReason::NothingDeclared));
    assert!(add(shell, vec![], tags.clone(), vec![]).await.is_err());

    // A module that is still starting, or whose tools can't be read, doesn't
    // show whether it has checks.
    for silent in [
        json!({"module_id":module,"ready":false}),
        json!({"module_id":module,"ready":true,"capabilities":{"provides":["tool-provider/v1"]}}),
    ] {
        let Err(ComposeError::RequiredCapabilityUnserved(unserved)) =
            add(shell, vec![silent], tags.clone(), vec![]).await
        else {
            panic!("a worker must not start while its module is silent");
        };
        assert_eq!(unserved.reason, Some(UnservedReason::NotAnswering));
    }

    // Nothing is inherited, so the plan keeps its bytes.
    let (plain, calls) = add(shell, modules, vec![], vec![]).await.unwrap();
    assert_eq!(plain, spec(shell));
    assert!(calls.is_empty());
    let (reader, _) = add("code.read/v1", vec![], tags, vec![]).await.unwrap();
    assert!(reader.step_transform_items.is_empty());
}

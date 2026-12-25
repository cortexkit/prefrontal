use super::*;
use crate::persona_selection_test_support::catalog_fixture;
use prefrontal_base::fetch_plan::{
    app_server::ABSENCE_GRACE_MS,
    plan::{RunnerCapabilities, SessionKind, StepHooks},
    step_transform::forget_declarations,
};
use prefrontal_base::runner_head_refresh::{AcceptedHead, RefreshAction};
use prefrontal_base::task_lifecycle::worker_plan_admission::MasonPlanUnavailable;
use std::time::Duration;

const TAG: &str = "team-rules:command_check/v1";
const TOOL_TAG: &str = "missing-tools:reports/v1";
const HEAD_SESSION: &str = "ses_options";
const NOW: i64 = 1_000_000;
const UNSERVED: &str = "A capability this Fonso's persona requires isn't served by any module on this computer, so its plan can't be built.";
const PRE_TOOL: StepHooks = StepHooks {
    pre_user: false,
    pre_tool: true,
    post_tool: false,
    post_assistant: false,
};

fn check(phase: &str, policy: &str) -> Value {
    json!({"hook":"pre_tool","phase":phase,"tools":["bash","write"],"ops":[],
        "on_unavailable":policy,"budget_ms":900})
}

fn declaration(subscriptions: &[Value]) -> Value {
    json!({"subscriptions": subscriptions})
}

fn checks() -> Declares {
    Declares::Answer(declaration(&[check("validate", "refuse")]))
}

fn services(declares: Declares) -> Services {
    Services {
        rules: Some(Rules::new(declares)),
        step_hooks: PRE_TOOL,
        ..Default::default()
    }
}

/// A Fonso on the published SWE persona with `required` added as mandatory,
/// left as it was installed.
async fn untouched(required: &[&str]) -> Head {
    let head = Head::new("swe-head");
    head.set_user_settings(json!({}));
    let mut pins = published_pins(head.root());
    let mut manifest: Value = serde_json::from_slice(HEAD_MANIFEST).unwrap();
    let capabilities = manifest["body"]["capabilities"].as_array_mut().unwrap();
    for tag in required {
        capabilities.push(json!({"capability":tag,"need":"mandatory"}));
    }
    capabilities.sort_by_key(|row| row["capability"].as_str().unwrap().to_owned());
    let swe = pins.iter_mut().find(|pin| pin["name"] == HEAD).unwrap();
    *swe = package_pin_from_bytes(
        head.root(),
        manifest.to_string().as_bytes(),
        include_bytes!("../../fixtures/personas-1216-release/persona-swe-head/PROMPT.md"),
        true,
    );
    let consumer = publish_catalog(&head.runtime, head.root(), &pins).await;
    let installed = consumer.installed_packages();
    head.runtime
        .store
        .apply_agent_configuration(ApplyAgentConfiguration {
            agent_id: &head.agent,
            persona_id: HEAD,
            persona_incarnation: installed
                .persona_pin(HEAD)
                .and_then(|pin| pin.incarnation.as_deref()),
            expected_revision: 0,
            updated_at_ms: 20,
            updated_by: ConfigurationActor::System,
            request_key: "select-catalog-swe-head",
            changes: &[],
        })
        .unwrap();
    head
}

/// A Fonso on a person's own persona that nobody configured.
async fn untouched_private(tag: &str) -> Head {
    let head = Head::new("swe-head");
    head.set_user_settings(json!({}));
    let catalog = catalog_fixture(&head.runtime, head.root());
    catalog.publish(3, &published_pins(head.root())).await;
    let saved = crate::persona_authoring::dispatch(
        &head.runtime.store,
        &catalog.consumer.installed_packages(),
        &catalog.consumer.cache,
        crate::persona_authoring::SAVE,
        json!({"request_key":"create","slug":"team","title":"Team","summary":"Fixture",
            "prompt":"Follow the team's rules.\n","skills":[],"flows":[],"options":[],
            "capabilities":[{"capability":tag,"need":"mandatory"}]}),
    )
    .unwrap();
    let store = &head.runtime.store;
    let row = store
        .private_persona(saved["digest"].as_str().unwrap())
        .unwrap()
        .unwrap();
    store
        .import_local_persona_pin_for_test(&head.agent, &row.bytes)
        .unwrap();
    head
}

/// The same Fonso after a person saved a choice of their own.
async fn configured(required: &[&str]) -> Head {
    let head = untouched(required).await;
    head.save(
        "configure",
        &[super::capability("code.edit/v1", false, "aft", &[])],
    );
    head
}

impl Head {
    async fn try_plan(&self, services: Services) -> Result<FetchPlan, ErrorBody> {
        self.try_compose_with(&self.capture(), false, services)
            .await
            .map(|(_, plan, ..)| plan)
    }

    async fn refused(&self, services: Services) -> ErrorBody {
        self.try_plan(services).await.err().expect("a refused plan")
    }

    fn accepted(&self, now: i64) -> AcceptedHead {
        let store = &self.runtime.store;
        let binding = store.runner_head_binding(&self.agent).unwrap().unwrap();
        AcceptedHead::load(store, &binding, now).unwrap()
    }
}

fn assert_refused(error: &ErrorBody, detail: Value, sentence: &str) {
    assert_eq!(error.code, "persona_capability_unserved");
    assert_eq!(error.message, format!("{UNSERVED} {sentence}"));
    assert_eq!(error.detail.as_ref().unwrap(), &detail);
}

fn detail(reason: &str) -> Value {
    json!({"capability":TAG,"module":"team-rules","reason":reason})
}

fn step_items(plan: &Value) -> &Value {
    assert_eq!(
        plan["step_transform_items"],
        plan["composition"]["step_transform_items"]
    );
    &plan["step_transform_items"]
}

#[tokio::test(start_paused = true)]
async fn hooks_that_cannot_be_planned_refuse_the_plan_with_their_reason() {
    for head in [
        untouched(&[TAG]).await,
        configured(&[TAG]).await,
        untouched_private(TAG).await,
    ] {
        for starting in [true, false] {
            forget_declarations();
            let with = |declares| Services {
                starting,
                ..services(declares)
            };
            let before = tokio::time::Instant::now();
            assert_refused(
                &head
                    .refused(Services {
                        rules: None,
                        ..with(checks())
                    })
                    .await,
                detail("not_installed"),
                "It needs a module that isn't installed on this computer.",
            );
            assert_refused(
                &head
                    .refused(Services {
                        step_hooks: StepHooks::default(),
                        ..with(checks())
                    })
                    .await,
                detail("runner_has_no_hooks"),
                "It needs checks that the program running its chat can't do.",
            );
            assert_refused(
                &head.refused(with(Declares::Refuses)).await,
                detail("declaration_refused"),
                "It needs team-rules, which refused to say what it checks.",
            );
            assert_refused(
                &head.refused(with(Declares::Answer(declaration(&[])))).await,
                detail("nothing_declared"),
                "It needs team-rules, which has no checks for this kind of chat.",
            );
            for unusable in [json!({}), declaration(&[json!({"hook":"x"})])] {
                let error = head.refused(with(Declares::Answer(unusable))).await;
                assert_eq!(error.detail, Some(detail("answer_unusable")));
            }
            let mut needy = with(checks());
            needy.rules.as_mut().unwrap().needs = vec!["plans".into(), "later_group".into()];
            needy.runner_groups = Some(vec!["plans".into()]);
            let mut lacks = detail("runner_lacks_group");
            lacks["groups"] = json!(["later_group"]);
            assert_eq!(head.refused(needy).await.detail, Some(lacks));
            assert_refused(
                &head
                    .refused(Services {
                        step_hooks: StepHooks {
                            pre_user: true,
                            ..Default::default()
                        },
                        ..with(checks())
                    })
                    .await,
                detail("hook_not_run"),
                "It needs team-rules, but the program running its chat leaves out one of its checks.",
            );
            assert_eq!(
                before.elapsed(),
                Duration::ZERO,
                "only a silent module is waited for"
            );

            forget_declarations();
            for declares in [Declares::Unavailable, Declares::Hangs] {
                let mut detail = detail("not_answering");
                detail["retryable"] = json!(true);
                let before = tokio::time::Instant::now();
                assert_refused(
                    &head.refused(with(declares)).await,
                    detail,
                    "It needs team-rules, which isn't answering right now. Try again in a minute.",
                );
                if starting {
                    assert_eq!(before.elapsed(), Duration::from_secs(75));
                } else {
                    assert!(before.elapsed() < Duration::from_secs(12));
                }
            }
        }
    }
}

/// Only the whole plan shows whether a persona's capability is met, so a new
/// session asks for the answers it lacks until the finished plan holds it.
#[tokio::test(start_paused = true)]
async fn a_new_session_waits_only_for_the_silent_modules_its_persona_needs() {
    const SEARCH: &str = "web.search/v1";
    let starting = |silent| Services {
        silent,
        starting: true,
        ..Default::default()
    };
    let head = untouched(&[SEARCH]).await;
    let everything = head.plan_with(starting(vec![])).await;
    let before = tokio::time::Instant::now();
    let plan = head.plan_with(starting(vec!["cerebellum"])).await;
    assert_eq!(before.elapsed(), Duration::from_secs(30));
    let items = |plan: &FetchPlan, without: &str| {
        let items = plan.value["tool_items"].as_array().unwrap().iter();
        let items = items.filter(|item| item["provider"] != without);
        items.cloned().collect::<Vec<_>>()
    };
    assert!(!plan.value["tool_items"].to_string().contains("cerebellum"));
    assert_eq!(items(&plan, ""), items(&everything, "cerebellum"));

    let before = tokio::time::Instant::now();
    let error = head.refused(starting(vec!["cerebellum", "plexus"])).await;
    assert_eq!(before.elapsed(), Duration::from_secs(75));
    assert_eq!(error.code, prefrontal_base::runner_head::PROVIDER_LATE);
    assert_eq!(error.detail.unwrap()["provider"], "cerebellum");
}

#[tokio::test]
async fn a_plan_with_the_hooks_meets_the_capability_and_changes_no_tool() {
    let without = Services {
        step_hooks: PRE_TOOL,
        ..Default::default()
    };
    let plain = untouched(&[]).await.plan_with(without).await;
    let head = untouched(&[TAG]).await;
    let plan = head.plan_with(services(checks())).await;
    assert_eq!(
        step_items(&plan.value),
        &json!([{"provider":"team-rules","preset":"head","params":{},
            "subscriptions":[check("validate", "refuse")]}])
    );
    for part in ["tool_items", "compaction_item"] {
        assert_eq!(plan.value[part], plain.value[part], "{part}");
    }
    assert_eq!(
        HeadSelection::from_plan(&plan.value).unwrap(),
        HeadSelection::from_plan(&plain.value).unwrap()
    );
    let head = configured(&[TAG]).await;
    let plan = head.plan_with(services(checks())).await;
    assert_eq!(step_items(&plan.value)[0]["provider"], "team-rules");
    let head = untouched_private(TAG).await;
    let plan = head.plan_with(services(checks())).await;
    assert_eq!(step_items(&plan.value)[0]["provider"], "team-rules");
}

#[tokio::test]
async fn an_unmet_tool_capability_refuses_an_untouched_fonso() {
    let not_installed = "It needs a module that isn't installed on this computer.";
    for head in [
        untouched(&[TOOL_TAG]).await,
        untouched_private(TOOL_TAG).await,
    ] {
        assert_refused(
            &head.refused(Services::default()).await,
            json!({"capability":TOOL_TAG,"module":"missing-tools","reason":"not_installed"}),
            not_installed,
        );
    }
    // Its memory is mandatory in every published persona.
    let head = untouched(&[]).await;
    let absent = Services {
        absent: vec!["magic-context"],
        ..Default::default()
    };
    assert_refused(
        &head.refused(absent).await,
        json!({"capability":"magic-context:archive.search/v1","module":"magic-context",
            "reason":"not_installed"}),
        not_installed,
    );
}

#[tokio::test]
async fn an_untouched_fonso_gets_the_tool_that_a_mandatory_capability_needs() {
    let head = untouched(&["wernicke:chat.reply/v1"]).await;
    let plain = untouched(&[]).await.plan_with(Services::default()).await;
    let head = Head {
        chat_reply: true,
        ..head
    };
    let plan = head.plan_with(Services::default()).await;
    let mut names = plan.tool_names.clone();
    assert!(names.contains(&"chat_reply".to_owned()));
    names.retain(|name| name != "chat_reply");
    assert_eq!(names, plain.tool_names);
}

#[tokio::test]
async fn a_refresh_that_would_lose_the_hooks_is_refused_and_sends_nothing() {
    let head = configured(&[TAG]).await;
    let full = declaration(&[check("validate", "refuse"), check("approve", "pass")]);
    let plan = head
        .plan_with(services(Declares::Answer(full.clone())))
        .await;
    let binding = head.adopt(&plan, true);
    let refresh = |services: Services, now: i64| {
        let services = Services {
            accepted: Some(head.accepted(now)),
            ..services
        };
        async { head.try_plan(services).await }
    };
    let unchanged = async |services: Services| {
        let plan = refresh(services, NOW).await.unwrap();
        let (action, sent) = head.send(&binding, NOW, &plan).await;
        assert_eq!(action, RefreshAction::Unchanged);
        assert!(sent.is_empty());
    };
    // Down for a while: the last declaration is remembered.
    unchanged(services(Declares::Unavailable)).await;
    // A declaration that does more leaves nothing out.
    let more = declaration(&[
        check("mutate", "refuse"),
        check("validate", "refuse"),
        check("approve", "refuse"),
    ]);
    let stronger = refresh(services(Declares::Answer(more)), NOW)
        .await
        .unwrap();
    assert_eq!(
        step_items(&stronger.value)[0]["subscriptions"]
            .as_array()
            .unwrap()
            .len(),
        3
    );

    for weaker in [
        vec![check("validate", "refuse")],
        vec![check("validate", "pass"), check("approve", "pass")],
    ] {
        let error = refresh(services(Declares::Answer(declaration(&weaker))), NOW)
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, "persona_capability_unserved");
        assert_eq!(error.detail, Some(detail("declares_less")));
    }
    // After a restart nothing remembers the declaration.
    forget_declarations();
    let error = refresh(services(Declares::Unavailable), NOW)
        .await
        .err()
        .unwrap();
    assert_eq!(error.detail.unwrap()["reason"], "not_answering");
    for now in [NOW, NOW + 2 * ABSENCE_GRACE_MS] {
        let gone = Services {
            rules: None,
            ..services(checks())
        };
        let error = refresh(gone, now).await.err().unwrap();
        assert_eq!(error.detail, Some(detail("not_installed")));
    }
    let kept = head
        .runtime
        .store
        .runner_head_binding(&head.agent)
        .unwrap()
        .unwrap();
    assert_eq!(kept.plan, plan.value);
    unchanged(services(Declares::Answer(full))).await;

    let requiring = |module| crate::module_permissions::fonsos_requiring(&head.runtime, module);
    let agent = head.runtime.store.get_agent_row(&head.agent).unwrap();
    assert_eq!(requiring("team-rules"), Some(vec![agent.unwrap().name]));
    assert_eq!(requiring("key-guard"), Some(vec![]));
}

/// The person took their yes for the module away. A running chat's plan is
/// composed without it, so that the module is out; a new chat is refused.
#[tokio::test]
async fn a_persona_s_module_without_a_yes_is_left_out_and_named() {
    use crate::fetch_plan::{module_hooks::HookPolicy, required::UnservedReason};

    let removed = prefrontal_core_store::module_hook_permission::ModuleHookPermission {
        module_id: "team-rules".into(),
        declined: Some(prefrontal_core_store::module_hook_permission::HookAnswer {
            hooks: "[]".into(),
            at_ms: 1,
            card_id: None,
        }),
        ..Default::default()
    };
    let mut entry = Rules::module();
    entry["nonce_verified"] = json!(true);
    entry["hooks"] = json!([{"hook":"pre_tool","phase":"validate"}]);
    let catalog = crate::catalog_follower::RawCatalog {
        modules: vec![entry],
        complete: Some(true),
    };
    let policy = Arc::new(HookPolicy::new(vec![removed], &catalog));
    for head in [untouched(&[TAG]).await, configured(&[TAG]).await] {
        let plan = head.plan_with(services(checks())).await;
        head.adopt(&plan, true);
        let without = || Services {
            hook_policy: Some(policy.clone()),
            ..services(checks())
        };
        let error = head.refused(without()).await;
        assert_eq!(error.detail, Some(detail("not_allowed")));
        let running = Services {
            accepted: Some(head.accepted(NOW)),
            ..without()
        };
        let plan = head.try_plan(running).await.unwrap();
        assert_eq!(step_items(&plan.value), &json!([]));
        let missing = plan.module_hooks.missing.unwrap();
        assert_eq!(missing.capability, TAG);
        assert_eq!(missing.reason, Some(UnservedReason::NotAllowed));
    }
}

/// No persona requires the module, but the plan has its hooks.
#[tokio::test]
async fn a_refresh_keeps_the_hooks_of_a_module_without_tools_while_it_is_away() {
    let head = configured(&[]).await;
    let plan = head.plan_with(services(checks())).await;
    let binding = head.adopt(&plan, true);
    let gone = || Services {
        rules: None,
        ..services(checks())
    };
    forget_declarations();
    for (now, services) in [
        (NOW, services(Declares::Unavailable)),
        (NOW, gone()),
        (NOW + ABSENCE_GRACE_MS - 1, gone()),
    ] {
        let (action, sent) = head.refresh(&binding, now, services).await;
        assert_eq!(action, RefreshAction::Unchanged);
        assert!(sent.is_empty());
    }
    let (action, sent) = head.refresh(&binding, NOW + ABSENCE_GRACE_MS, gone()).await;
    assert_eq!(action, RefreshAction::Sent);
    assert_eq!(step_items(&sent[0]), &json!([]));
}

#[tokio::test(start_paused = true)]
async fn an_unrequired_hooks_provider_never_holds_up_a_new_session() {
    let head = untouched(&[]).await;
    let starting = |rules: Option<Rules>| Services {
        starting: true,
        step_hooks: PRE_TOOL,
        rules,
        ..Default::default()
    };
    let plain = head.plan_with(starting(None)).await;
    for (declares, longest) in [
        // A module that never answers costs one request.
        (Declares::Hangs, Duration::from_secs(11)),
        (Declares::Unavailable, Duration::ZERO),
        (Declares::Refuses, Duration::ZERO),
    ] {
        let rules = Rules::new(declares);
        let before = tokio::time::Instant::now();
        let plan = head.plan_with(starting(Some(rules.clone()))).await;
        assert!(before.elapsed() <= longest);
        assert_eq!(*rules.asked.lock().unwrap(), 1);
        assert_eq!(plan.value, plain.value);
        assert_eq!(plan.identity, plain.identity);
    }
    let plan = head.plan_with(starting(Some(Rules::new(checks())))).await;
    assert_eq!(step_items(&plan.value)[0]["provider"], "team-rules");
}

/// The modules and the port of a worker whose repository provider gives it
/// `tools`.
fn worker_services(rules: Option<Rules>, tools: &[(&str, &[&str])]) -> (Vec<Value>, SnapshotPort) {
    let mut aft = answer(tools);
    aft["presets"] = json!(["worker", "reader"]);
    let mut modules = vec![
        json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}}),
        // Installed, so its Fonso's plan still meets its capabilities with tools.
        json!({"module_id":"magic-context","ready":false}),
    ];
    modules.extend(rules.as_ref().map(|_| Rules::module()));
    let port = ProviderPort {
        fixture_catalogs: BTreeMap::from([("aft".into(), aft)]),
        ..Default::default()
    };
    (modules, SnapshotPort(port, Mutex::default(), rules))
}

#[tokio::test(start_paused = true)]
async fn a_worker_that_acts_on_files_needs_the_hooks_of_its_fonso() {
    const SHELL: &[(&str, &[&str])] = &[("read", &["code.read/v1"]), ("bash", &["shell.exec/v1"])];
    const EDIT: &[(&str, &[&str])] = &[("read", &["code.read/v1"]), ("write", &["code.edit/v1"])];
    const READ: &[(&str, &[&str])] = &[("read", &["code.read/v1"])];

    let head = untouched(&[TAG]).await;
    let plan = head.plan_with(services(checks())).await;
    head.adopt(&plan, true);
    let compose = |rules: Option<Rules>, tools, kind, accepted: Option<Value>, step_hooks| {
        let head = &head;
        async move {
            let (modules, port) = worker_services(rules, tools);
            let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test")
                .with_hook_policy(crate::fetch_plan::module_hooks::HookPolicy::everyone());
            head.runtime
                .work
                .compose_inheriting_worker_for_test(
                    HEAD_SESSION,
                    accepted.as_ref(),
                    preflighter,
                    &modules,
                    head.root(),
                    kind,
                    RunnerCapabilities {
                        step_hooks,
                        ..Default::default()
                    },
                )
                .await
        }
    };
    let worker = SessionKind::Worker;
    let rules = |declares| Some(Rules::new(declares));
    let refused = |result: Result<PlanSpec, MasonPlanUnavailable>| match result {
        Err(MasonPlanUnavailable::CapabilityUnserved(unserved)) => unserved.refusal(),
        other => panic!("not refused for the capability: {other:?}"),
    };
    for tools in [SHELL, EDIT] {
        let spec = compose(rules(checks()), tools, worker, None, PRE_TOOL)
            .await
            .unwrap();
        assert_eq!(spec.step_transform_items[0].item.provider, "team-rules");
        assert_refused(
            &refused(compose(None, tools, worker, None, PRE_TOOL).await),
            detail("not_installed"),
            "It needs a module that isn't installed on this computer.",
        );
        assert_refused(
            &refused(compose(rules(checks()), tools, worker, None, StepHooks::default()).await),
            detail("runner_has_no_hooks"),
            "It needs checks that the program running its chat can't do.",
        );
    }
    let nothing = || rules(Declares::Answer(declaration(&[])));
    assert_eq!(
        refused(compose(nothing(), SHELL, worker, None, PRE_TOOL).await).detail,
        Some(detail("nothing_declared"))
    );
    let unusable = rules(Declares::Answer(json!({})));
    assert_eq!(
        refused(compose(unusable, SHELL, worker, None, PRE_TOOL).await).detail,
        Some(detail("answer_unusable"))
    );
    forget_declarations();
    let before = tokio::time::Instant::now();
    let error = refused(compose(rules(Declares::Unavailable), SHELL, worker, None, PRE_TOOL).await);
    assert_eq!(error.detail.unwrap()["reason"], "not_answering");
    assert_eq!(before.elapsed(), Duration::from_secs(75));

    // The tools decide, not the kind of session: without a tool that runs
    // commands or changes files, even a worker inherits nothing.
    for kind in [worker, SessionKind::ReadOnlyWorker, SessionKind::Reader] {
        for rules in [None, nothing(), rules(Declares::Refuses)] {
            let spec = compose(rules, READ, kind, None, PRE_TOOL).await.unwrap();
            assert!(spec.step_transform_items.is_empty());
        }
    }

    // A refresh asks once, and refuses a weaker declaration too.
    let spec = compose(rules(checks()), SHELL, worker, None, PRE_TOOL)
        .await
        .unwrap();
    let accepted = build_plan(&spec).unwrap().value;
    let weaker = Declares::Answer(declaration(&[check("validate", "pass")]));
    let error = refused(
        compose(
            rules(weaker),
            SHELL,
            worker,
            Some(accepted.clone()),
            PRE_TOOL,
        )
        .await,
    );
    assert_eq!(error.detail, Some(detail("declares_less")));
    forget_declarations();
    let before = tokio::time::Instant::now();
    let down = rules(Declares::Unavailable);
    refused(compose(down, SHELL, worker, Some(accepted), PRE_TOOL).await);
    assert_eq!(before.elapsed(), Duration::ZERO);
}

/// The Fonso's memory comes from tools, which a worker doesn't inherit.
#[tokio::test]
async fn a_worker_inherits_no_capability_that_tools_meet() {
    let head = untouched(&[]).await;
    let plan = head.plan_with(Services::default()).await;
    head.adopt(&plan, true);
    let shell: &[(&str, &[&str])] = &[("read", &["code.read/v1"]), ("bash", &["shell.exec/v1"])];
    let (modules, port) = worker_services(None, shell);
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test")
        .with_hook_policy(crate::fetch_plan::module_hooks::HookPolicy::everyone());
    let spec = head
        .runtime
        .work
        .compose_inheriting_worker_for_test(
            HEAD_SESSION,
            None,
            preflighter,
            &modules,
            head.root(),
            SessionKind::Worker,
            Default::default(),
        )
        .await
        .unwrap();
    assert!(spec.step_transform_items.is_empty());

    // Once it is gone, it can't be told whether tools or hooks went with it.
    let (modules, port) = worker_services(None, shell);
    let modules: Vec<_> = modules
        .into_iter()
        .filter(|entry| entry["module_id"] != "magic-context")
        .collect();
    let refused = head
        .runtime
        .work
        .compose_inheriting_worker_for_test(
            HEAD_SESSION,
            None,
            Preflighter::new(Arc::new(ManifestCache::new()), port, "test")
                .with_hook_policy(crate::fetch_plan::module_hooks::HookPolicy::everyone()),
            &modules,
            head.root(),
            SessionKind::Worker,
            Default::default(),
        )
        .await;
    let Err(MasonPlanUnavailable::CapabilityUnserved(unserved)) = refused else {
        panic!("the Fonso itself would be refused");
    };
    assert_eq!(unserved.module.as_deref(), Some("magic-context"));
    assert_eq!(
        unserved.refusal().detail.unwrap()["reason"],
        "not_installed"
    );
}

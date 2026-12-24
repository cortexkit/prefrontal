use super::*;
use core_module::fetch_plan::plan::{
    build_plan, head_persona_item, FetchPlan, PlanModel, RunnerCapabilities, SessionKind,
    HEAD_COMPACTION_BENCHMARKED,
};
use core_module::fetch_plan::preflight::{
    ManifestCache, PreflightError, PreflightPort, Preflighter,
};
use core_module::fetch_plan::production::{compose_session_with_worker_params, HeadCompaction};
use core_module::fetch_plan::provider::ProviderObservation;
use std::path::Path;
use std::sync::Arc;

#[derive(Clone, Copy)]
pub(super) enum Probe {
    Ready,
    DescribeTimeout,
    MalformedDescribe,
    CatalogTimeout,
    Warming,
    CatalogRefused,
    /// A refusal with a code that core doesn't know. The refusal may itself say
    /// whether it is temporary.
    UnknownRefusal {
        temporary: Option<bool>,
    },
    Absent,
    MissingClaim {
        ready: bool,
        empty_provides: bool,
    },
    DropsTools,
}

// Visible to the including module so its lib-only tests can reuse this stand-in.
pub(super) struct Providers(pub(super) Probe);

fn browser_modules() -> Vec<Value> {
    vec![
        json!({"module_id":"cerebellum", "ready":true, "capabilities":{"provides":["tool-provider/v1", "call-modes/v1"]}}),
    ]
}

impl PreflightPort for Providers {
    fn describe<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if module == "magic-context" {
                if matches!(self.0, Probe::MalformedDescribe) {
                    return Ok(json!({"majors":"invalid", "implementation_version":"test"}));
                }
                if matches!(self.0, Probe::DescribeTimeout) {
                    return Err(PreflightError::Timeout {
                        module: module.into(),
                        stage: "role.describe",
                        elapsed_ms: 3_000,
                    });
                }
                return Ok(serde_json::from_slice(include_bytes!(
                    "../../prefrontal-core-module/tests/fixtures/role_describe.magic_context.8dc42c6d.json"
                ))
                .unwrap());
            }
            Ok(json!({"implementation_version":"test", "majors":[{
                "version":"tool-provider/v1", "stability":"alpha", "ops":["role.describe", "tool.catalog"]
            }]}))
        })
    }

    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if module == "magic-context" {
                // Discovery first asks for the default catalog with no preset, then
                // asks again for `head` because the default answer lists it.
                let default_request = request == json!({"params":{}});
                assert!(
                    default_request || request == json!({"preset":"head", "params":{}}),
                    "unexpected magic-context catalog request {request}"
                );
                if matches!(self.0, Probe::CatalogTimeout) {
                    return Err(PreflightError::Timeout {
                        module: module.into(),
                        stage: "tool.catalog",
                        elapsed_ms: 3_000,
                    });
                }
                if matches!(self.0, Probe::Warming) {
                    return Err(PreflightError::Refused {
                        module: module.into(),
                        code: "module_warming".into(),
                        message: "warming after restart".into(),
                        temporary: None,
                    });
                }
                if let Probe::UnknownRefusal { temporary } = self.0 {
                    return Err(PreflightError::Refused {
                        module: module.into(),
                        code: "index_rebuilding".into(),
                        message: "the index is being rebuilt".into(),
                        temporary,
                    });
                }
                if matches!(self.0, Probe::CatalogRefused) {
                    return Err(PreflightError::PlanParamRefused {
                        module: module.into(),
                        message: "head preset withdrawn".into(),
                        detail: Value::Null,
                    });
                }
                if default_request {
                    // Like ck-mc's live default catalog: no tools of its own, and the
                    // presets core may ask for.
                    return Ok(json!({"tools": [], "presets": ["head", "worker", "reader"]}));
                }
                let names = if matches!(self.0, Probe::DropsTools) {
                    vec![]
                } else {
                    vec!["ctx_search", "ctx_expand", "ctx_reduce"]
                };
                return Ok(
                    json!({"tools": names.into_iter().map(|name| json!({"name":name,"capabilities":[]})).collect::<Vec<_>>()}),
                );
            }
            Ok(json!({"tools":[{"name":"read", "capabilities":["code.read/v1"]}]}))
        })
    }
}

pub(super) async fn composed(probe: Probe) -> FetchPlan {
    composed_with_owners(probe, None).await
}

async fn composed_with_owners(probe: Probe, owners: Option<&[Value]>) -> FetchPlan {
    composed_with_owner_config(probe, owners, Value::Null).await
}

async fn composed_with_owner_config(
    probe: Probe,
    owners: Option<&[Value]>,
    config: Value,
) -> FetchPlan {
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), Providers(probe), "machine");
    let mut modules =
        vec![json!({"module_id":"aft", "capabilities":{"provides":["tool-provider/v1"]}})];
    match probe {
        Probe::Absent => {}
        Probe::MissingClaim {
            ready,
            empty_provides,
        } => {
            let mut entry = json!({"module_id":"magic-context", "ready":ready});
            if empty_provides {
                entry["capabilities"] = json!({"provides":[]});
            }
            modules.push(entry);
        }
        _ => modules.push(
            json!({"module_id":"magic-context", "capabilities":{"provides":["tool-provider/v1", "compaction-provider/v2"]}}),
        ),
    }
    let mut spec = compose_session_with_worker_params(
        "runner",
        &preflighter,
        &modules,
        Path::new("/project"),
        SessionKind::Head,
        head_persona_item(&PlanModel {
            provider: "test".into(),
            id: "model".into(),
            variant: None,
        }),
        RunnerCapabilities {
            declares_compaction: true,
            declares_delivery_order: true,
            declares_app_readers: true,
            ..Default::default()
        },
        false,
        None,
        false,
        Some(HeadCompaction {
            runner_module: "runner",
            benchmarked: HEAD_COMPACTION_BENCHMARKED,
        }),
    )
    .await
    .unwrap();
    if let Some(owners) = owners {
        core_module::runner_head_tools::use_runner_head_tools(
            &mut spec,
            &modules,
            &core_module::forwarding_provider::ServedTools::from_catalog_modules(&modules)
                .with_runner_head_config(config.clone()),
            true,
        )
        .unwrap();
        let preflighter = Preflighter::new(
            Arc::new(ManifestCache::new()),
            OwnerCatalog(owners),
            "machine",
        );
        let browser =
            core_module::runner_head_tools::admitted_cerebellum_head_tools(&[], Ok::<_, ()>(false));
        core_module::fetch_plan::production::add_cerebellum_head_tools(
            &preflighter,
            &mut spec,
            owners,
            Path::new("/project"),
            &browser,
        )
        .await;
        let admitted = core_module::runner_head_tools::admitted_plexus_head_search(&[]);
        core_module::fetch_plan::production::add_plexus_head_tools(
            &preflighter,
            &mut spec,
            owners,
            Path::new("/project"),
            &admitted,
        )
        .await;
    }
    let plan = build_plan(&spec).unwrap();
    assert!(plan.value.get("compaction_item").is_none());
    assert!(plan.value["composition"].get("compaction").is_none());
    plan
}

async fn setup_head() -> (AlfonsoCoreStore, RunnerHeadBinding, FetchPlan) {
    let (store, mut binding) = setup();
    let plan = composed(Probe::Ready).await;
    assert!(plan.value["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["provider"] == "magic-context" && item["preset"] == "head"));
    binding.plan = plan.value.clone();
    binding.plan_identity = plan.identity.clone();
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head", &plan.identity, 1)
        .unwrap();
    (store, binding, plan)
}

fn with_context_hooks(mut plan: FetchPlan) -> FetchPlan {
    use core_module::fetch_plan::plan::{PlanItem, PlanSpec, StepHooks, StepItem};
    let hooks = build_plan(&PlanSpec {
        compaction_item: Some(PlanItem::new("magic-context", "head", json!({}))),
        step_transform_items: vec![StepItem {
            item: PlanItem::new("magic-context", "head", json!({})),
            subscriptions: vec![json!({"hook":"pre_user", "ops":["prepend","append"], "on_unavailable":"pass", "budget_ms":1500})],
        }],
        runner_capabilities: RunnerCapabilities {
            declares_compaction: true,
            step_hooks: StepHooks::ALL,
            ..Default::default()
        },
        ..Default::default()
    }).unwrap();
    for member in ["compaction_item", "step_transform_items"] {
        plan.value[member] = hooks.value[member].clone();
    }
    for member in ["compaction", "step_transform_items"] {
        plan.value["composition"][member] = hooks.value["composition"][member].clone();
    }
    plan.composition_digest =
        core_module::fetch_plan::plan::jcs_digest(&plan.value["composition"]).unwrap();
    plan.value["composition_digest"] = json!(plan.composition_digest);
    plan.identity = core_module::fetch_plan::plan::plan_identity(&plan.value).unwrap();
    plan
}

#[tokio::test]
async fn discovery_timeout_keeps_magic_context_items_without_refresh() {
    let (store, binding, _) = setup_head().await;
    let candidate = composed(Probe::DescribeTimeout).await;
    let runner = runner(vec![]);
    refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
        .await
        .unwrap();
    assert!(runner.calls.lock().unwrap().is_empty());
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        binding.plan
    );
}

#[tokio::test]
async fn definite_catalog_refusal_removes_magic_context_on_prefix_rebuild() {
    for probe in [
        Probe::CatalogRefused,
        Probe::UnknownRefusal { temporary: None },
        Probe::UnknownRefusal {
            temporary: Some(false),
        },
    ] {
        refused_catalog_removes_magic_context(probe).await;
    }
}

async fn refused_catalog_removes_magic_context(probe: Probe) {
    let (store, binding, _) = setup_head().await;
    let candidate = composed(probe).await;
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
        .await
        .unwrap();
    let calls = runner.calls.lock().unwrap();
    assert_eq!(calls[0].1["plan"], candidate.value);
    assert_eq!(calls[0].1["policy"], "on_prefix_rebuild");
    assert!(!calls[0].1["plan"]["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["provider"] == "magic-context"));
    assert!(!calls[0].1["plan"]["senders"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|sender| sender["module"] == "magic-context"));
    assert!(!calls[0].1["plan"]["readers"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|reader| reader == "magic-context"));
}

#[tokio::test]
async fn ready_catalog_withdrawal_removes_head_tools_but_unready_catalog_retains_them() {
    for (ready, empty_provides) in [(true, false), (true, true), (false, false), (false, true)] {
        let (store, binding, _) = setup_head().await;
        let candidate = composed(Probe::MissingClaim {
            ready,
            empty_provides,
        })
        .await;
        let observation = candidate.provider_observations.get("magic-context");
        if ready {
            assert!(
                matches!(observation, Some(ProviderObservation::Refused { .. })),
                "empty_provides={empty_provides}: {observation:?}"
            );
            let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
            let outcome = refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
                .await
                .unwrap();
            assert_eq!(outcome.action, RefreshAction::Sent);
            let calls = runner.calls.lock().unwrap();
            for list in ["tool_items", "system_text_items"] {
                assert!(!calls[0].1["plan"][list]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|item| item["provider"] == "magic-context"));
            }
        } else {
            assert!(
                matches!(observation, Some(ProviderObservation::Unavailable { .. })),
                "empty_provides={empty_provides}: {observation:?}"
            );
            let runner = runner(vec![]);
            let outcome = refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
                .await
                .unwrap();
            assert_eq!(outcome.action, RefreshAction::Unchanged);
            assert!(runner.calls.lock().unwrap().is_empty());
            assert_eq!(
                store.runner_head_binding("head").unwrap().unwrap().plan,
                binding.plan
            );
        }
    }
}

#[tokio::test]
async fn daemon_absence_keeps_magic_context_tools_in_aft_facts_without_refresh() {
    use core_module::fetch_plan::system_text_facts::{Context, RUNNER_READS_FACTS};
    use cortexkit_role_tool_provider::SYSTEM_TEXT_FACTS_V1;

    let mut context = Context::from_modules(&[json!({"module_id":"aft",
        "capabilities":{"provides":[SYSTEM_TEXT_FACTS_V1]}})]);
    context
        .set_harness(
            "broca",
            "broca",
            &json!({"capabilities":[RUNNER_READS_FACTS]}),
        )
        .unwrap();
    let decorate = |mut plan: FetchPlan| {
        context
            .decorate(
                &mut plan,
                Some(&PlanModel {
                    provider: "test".into(),
                    id: "model".into(),
                    variant: None,
                }),
            )
            .unwrap();
        plan
    };
    let (store, mut binding, original) = setup_head().await;
    let original = decorate(original);
    let candidate = decorate(composed(Probe::Absent).await);
    let aft_tools = |plan: &FetchPlan| {
        plan.value["system_text_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "aft")
            .unwrap()["facts"]["tools"]
            .clone()
    };
    assert!(aft_tools(&original)
        .as_array()
        .unwrap()
        .contains(&json!("ctx_search")));
    assert!(!aft_tools(&candidate)
        .as_array()
        .unwrap()
        .contains(&json!("ctx_search")));
    binding.plan = original.value;
    binding.plan_identity = original.identity;
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head", &binding.plan_identity, 1)
        .unwrap();

    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    let outcome = refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
        .await
        .unwrap();
    assert_eq!(outcome.action, RefreshAction::Unchanged);
    assert!(runner.calls.lock().unwrap().is_empty());
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        binding.plan
    );
}

#[tokio::test]
async fn daemon_absence_keeps_full_magic_context_identity_and_recovery_needs_no_generation() {
    let (store, mut binding, original) = setup_head().await;
    let original = with_context_hooks(original);
    binding.plan = original.value.clone();
    binding.plan_identity = original.identity.clone();
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    assert_eq!(
        original.value["compaction_item"]["provider"],
        "magic-context"
    );
    assert_eq!(
        original.value["step_transform_items"][0]["provider"],
        "magic-context"
    );
    assert!(original.value["senders"]
        .as_array()
        .unwrap()
        .iter()
        .any(|sender| sender["module"] == "magic-context"
            && sender["templates"]
                .as_array()
                .is_some_and(|templates| !templates.is_empty())));
    assert!(original.value["readers"]
        .as_array()
        .unwrap()
        .iter()
        .any(|reader| reader == "magic-context"));
    let quiet = runner(vec![]);
    for (probe, now) in [
        (Probe::Absent, 2),
        (Probe::Absent, 120_001),
        (Probe::Ready, 120_002),
    ] {
        let candidate = composed(probe).await;
        let candidate = if matches!(probe, Probe::Ready) {
            with_context_hooks(candidate)
        } else {
            candidate
        };
        let outcome = refresh_composed(&store, &binding, &quiet, &candidate, None, false, now)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Unchanged);
        let retained = store.runner_head_binding("head").unwrap().unwrap().plan;
        assert_eq!(
            core_module::fetch_plan::plan::plan_identity(&retained).unwrap(),
            original.identity
        );
        assert_eq!(retained, original.value);
    }
    assert!(quiet.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn retention_does_not_resurrect_ended_or_expired_operator_readers() {
    for ended in [false, true] {
        let scratch = prefrontal_core_store::ScratchDir::new("retained-reader-lease");
        let path = scratch.path().join("core.sqlite");
        let (store, mut binding) = setup_with_scratch(scratch);
        let previous = composed(Probe::Ready).await;
        binding.plan = previous.value;
        binding.plan_identity = previous.identity;
        store
            .record_typed_runner_head_plan_mode(&binding, false, 1)
            .unwrap();
        let sql = rusqlite::Connection::open(path).unwrap();
        sql.execute("INSERT INTO head_reader_lease(agent_id,reader_module,app_route,granted_at,expires_at,ended_at,end_reason,runner_module,native_session,residence_epoch) VALUES('head','magic-context','desktop',1,?1,?2,?3,'runner','session',0)",
            rusqlite::params![if ended { 1000 } else { 2 }, if ended { Some(2) } else { None }, if ended { Some("ended") } else { None }]).unwrap();
        let runner = runner(vec![accepted(1, Policy::Immediately)]);
        let outcome = refresh_composed(
            &store,
            &binding,
            &runner,
            &composed(Probe::Absent).await,
            None,
            false,
            3,
        )
        .await
        .unwrap();
        assert_eq!(outcome.action, RefreshAction::Sent);
        let refreshed = &runner.calls.lock().unwrap()[0].1["plan"];
        assert!(!refreshed["readers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|reader| reader == "magic-context"));
        assert_eq!(refreshed["senders"], binding.plan["senders"]);
        assert_eq!(refreshed["tool_items"], binding.plan["tool_items"]);
    }
}

#[tokio::test]
async fn restoring_just_removed_magic_context_is_immediate() {
    let (store, binding, restored) = setup_head().await;
    let removed = composed(Probe::CatalogRefused).await;
    refresh_composed(
        &store,
        &binding,
        &runner(vec![accepted(1, Policy::OnPrefixRebuild)]),
        &removed,
        None,
        false,
        2,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let runner = runner(vec![
        Ok(json!({"state":"ready", "baseline":{
            "accepted_generation":1, "applied_generation":1, "pending":null
        }})),
        accepted(2, Policy::Immediately),
    ]);
    refresh_composed(&store, &binding, &runner, &restored, None, false, 3)
        .await
        .unwrap();
    let calls = runner.calls.lock().unwrap();
    assert_eq!(calls[1].1["policy"], "immediately");
    assert_eq!(
        store
            .typed_runner_head_journal("head", 2)
            .unwrap()
            .unwrap()
            .request
            .unwrap()
            .urgency_cause
            .as_deref(),
        Some("restored_tools")
    );
    assert_eq!(calls[1].1["plan"], restored.value);
}

#[tokio::test]
async fn daemon_absence_keeps_items_until_grace_expires() {
    let (store, binding, _) = setup_head().await;
    let candidate = composed(Probe::Absent).await;
    let quiet = runner(vec![]);
    let active = refresh_composed(&store, &binding, &quiet, &candidate, None, false, 2)
        .await
        .unwrap();
    assert_eq!(
        active.status["provider_absent_since_ms"]["magic-context"],
        2
    );
    let status_for_head = |now| {
        core_module::runner_head_refresh::status(&store, json!({"agent_id":"head"}), now).unwrap()
    };
    assert_eq!(
        status_for_head(2)["provider_issues"],
        json!([
            {"provider":"magic-context","absent_since_ms":2}
        ])
    );
    refresh_composed(&store, &binding, &quiet, &candidate, None, false, 120_001)
        .await
        .unwrap();
    assert!(quiet.calls.lock().unwrap().is_empty());
    let expired = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    let removal = refresh_composed(&store, &binding, &expired, &candidate, None, false, 120_002)
        .await
        .unwrap();
    assert_eq!(expired.calls.lock().unwrap()[0].1["plan"], candidate.value);
    assert_eq!(removal.status["provider_absent_since_ms"], json!({}));
    assert_eq!(
        removal.status["provider_refresh_diagnostics"]["magic-context"]["action"],
        "allow_removal"
    );
    let detail = status_for_head(120_002);
    assert_eq!(detail["provider_issues"], json!([]));
    assert_eq!(
        detail["provider_removals"],
        json!([
            {"provider":"magic-context","stage":"discovery","reason":"rule=daemon_absence_grace"}
        ])
    );
    assert_eq!(
        store.typed_runner_head_provider_absence("head").unwrap()["magic-context"].absent_since_ms,
        Some(2)
    );

    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let applied = runner(vec![Ok(json!({"state":"ready","baseline":{
        "accepted_generation":1,"applied_generation":1,"pending":null
    }}))]);
    let refreshed = refresh_composed(&store, &binding, &applied, &candidate, None, false, 120_003)
        .await
        .unwrap();
    assert_eq!(refreshed.action, RefreshAction::Unchanged);
    assert_eq!(refreshed.status["provider_refresh_diagnostics"], json!({}));
    assert!(store
        .typed_runner_head_provider_absence("head")
        .unwrap()
        .is_empty());
    let detail = status_for_head(120_003);
    assert_eq!(detail["provider_issues"], json!([]));
    assert_eq!(detail["provider_removals"], json!([]));
}

/// The session was started without the module. Its row waits for an answer,
/// however long that takes, and the answer brings the tools.
#[tokio::test]
async fn a_module_the_session_was_started_without_joins_the_plan_when_it_answers() {
    use prefrontal_core_store::runner_head_typed::ProviderAbsence;

    for later in [
        Probe::DescribeTimeout,
        Probe::CatalogTimeout,
        Probe::Warming,
        Probe::CatalogRefused,
    ] {
        let (store, mut binding) = setup();
        let started = composed(Probe::DescribeTimeout).await;
        assert!(!started.value.to_string().contains("ctx_search"));
        binding.plan = started.value.clone();
        binding.plan_identity = started.identity.clone();
        let row = ProviderAbsence::left_out(1, "role.describe", "no answer");
        store
            .record_started_runner_head_plan(
                &binding,
                false,
                1,
                None,
                None,
                Some([("magic-context".to_owned(), row.clone())].into()),
            )
            .unwrap();
        store
            .mark_runner_head_adopted("head", &binding.plan_identity, 1)
            .unwrap();
        let rows = || store.typed_runner_head_provider_absence("head").unwrap();
        assert_eq!(rows()["magic-context"], row);

        // A refresh that gets no answer either changes nothing.
        let candidate = composed(later).await;
        let quiet = runner(vec![]);
        refresh_composed(&store, &binding, &quiet, &candidate, None, false, 9_000_000)
            .await
            .unwrap();
        assert!(quiet.calls.lock().unwrap().is_empty());
        assert_eq!(rows()["magic-context"], row);

        let answered = composed(Probe::Ready).await;
        let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
        refresh_composed(&store, &binding, &runner, &answered, None, false, 9_000_001)
            .await
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert_eq!(calls[0].1["plan"], answered.value);
        assert_eq!(calls[0].1["policy"], "on_prefix_rebuild");
        assert!(rows().is_empty());
    }
}

#[tokio::test]
async fn successful_catalog_tool_drop_is_not_retained() {
    let (store, binding, _) = setup_head().await;
    let candidate = composed(Probe::DropsTools).await;
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
        .await
        .unwrap();
    assert_eq!(runner.calls.lock().unwrap()[0].1["plan"], candidate.value);
}

#[tokio::test]
async fn inconclusive_catalog_and_malformed_describe_keep_applied_items() {
    for probe in [
        Probe::CatalogTimeout,
        Probe::Warming,
        Probe::MalformedDescribe,
        Probe::UnknownRefusal {
            temporary: Some(true),
        },
    ] {
        let (store, binding, _) = setup_head().await;
        let candidate = composed(probe).await;
        assert!(!candidate.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["provider"] == "magic-context"));
        let runner = runner(vec![]);
        refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
            .await
            .unwrap();
        assert!(runner.calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn transient_provider_failure_does_not_block_other_item_updates() {
    let (store, binding, _) = setup_head().await;
    let mut candidate = composed(Probe::DescribeTimeout).await;
    candidate.value["system_text_items"][0]["params"]["model"]["id"] = json!("new-model");
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
        .await
        .unwrap();
    let calls = runner.calls.lock().unwrap();
    let refreshed = &calls[0].1["plan"];
    assert_eq!(
        refreshed["system_text_items"][0]["params"]["model"]["id"],
        "new-model"
    );
    for list in ["tool_items", "system_text_items"] {
        let mc = |plan: &Value| {
            plan[list]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["provider"] == "magic-context")
                .unwrap()
                .clone()
        };
        assert_eq!(mc(refreshed), mc(&binding.plan));
    }
    assert_eq!(refreshed["composition"], binding.plan["composition"]);
    assert_eq!(
        refreshed["composition_digest"],
        binding.plan["composition_digest"]
    );
}

#[tokio::test]
async fn inconclusive_probe_keeps_pending_accepted_items_without_refresh() {
    let (store, binding, mut addition) = setup_head().await;
    let index = addition.value["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .position(|provider| provider["provider"] == "magic-context")
        .unwrap();
    addition.value["composition"]["providers"][index]["tools"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"ctx_pending", "capabilities":[]}));
    addition.value["composition_digest"] =
        json!(core_module::fetch_plan::plan::jcs_digest(&addition.value["composition"]).unwrap());
    refresh_composed(
        &store,
        &binding,
        &runner(vec![accepted(1, Policy::OnPrefixRebuild)]),
        &addition,
        None,
        false,
        2,
    )
    .await
    .unwrap();
    let accepted_binding = store.runner_head_binding("head").unwrap().unwrap();
    let quiet = runner(vec![pending(1), accepted(2, Policy::OnPrefixRebuild)]);
    let outcome = refresh_composed(
        &store,
        &accepted_binding,
        &quiet,
        &composed(Probe::DescribeTimeout).await,
        None,
        false,
        3,
    )
    .await
    .unwrap();
    assert_eq!(outcome.action, RefreshAction::Unchanged);
    assert_eq!(
        quiet.calls.lock().unwrap().as_slice(),
        &[("session.baseline".into(), json!({}))]
    );
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        addition.value
    );
}

#[tokio::test]
async fn basal_restart_does_not_resend_a_pending_tool_item_change() {
    basal_restart_keeps_pending_plan(|plan| {
        plan["tool_items"][0]["params"] = json!({});
        plan["tool_items"][0]
            .as_object_mut()
            .unwrap()
            .remove("optional");
    })
    .await;
}

#[tokio::test]
async fn basal_restart_does_not_resend_a_pending_composed_catalog_change() {
    basal_restart_keeps_pending_plan(|plan| {
        plan["composition"]["providers"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|provider| provider["provider"] == "basal")
            .unwrap()["tools"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":"flow","capabilities":["basal:flow.manage/v1"]}));
    })
    .await;
}

async fn basal_restart_keeps_pending_plan(change: impl FnOnce(&mut Value)) {
    use core_module::fetch_plan::provider::refresh_composition_digest;

    let (store, mut binding) = setup();
    let mut gap = composed(Probe::Ready).await;
    gap.provider_observations
        .insert("basal".into(), ProviderObservation::Absent);
    let mut applied = gap.value.clone();
    applied["tool_items"].as_array_mut().unwrap().insert(
        0,
        json!({
            "provider":"basal", "preset":"head", "optional":true,
            "params":{"capabilities":["basal:codemode/v1"]}
        }),
    );
    applied["system_text_items"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "provider":"basal", "params":{}
        }));
    let providers = applied["composition"]["providers"].as_array_mut().unwrap();
    providers.push(json!({"provider":"basal", "tools":[
        {"name":"codemode", "capabilities":["basal:codemode/v1"]}
    ]}));
    providers.sort_by(|a, b| a["provider"].as_str().cmp(&b["provider"].as_str()));
    refresh_composition_digest(&mut applied).unwrap();
    binding.plan_identity = core_module::fetch_plan::plan::plan_identity(&applied).unwrap();
    binding.plan = applied;
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head", &binding.plan_identity, 1)
        .unwrap();

    let mut ready = gap.clone();
    ready.value = binding.plan.clone();
    change(&mut ready.value);
    refresh_composition_digest(&mut ready.value).unwrap();
    ready.composition_digest = ready.value["composition_digest"].as_str().unwrap().into();
    ready.identity = core_module::fetch_plan::plan::plan_identity(&ready.value).unwrap();
    ready
        .provider_observations
        .insert("basal".into(), ProviderObservation::Available);
    let initial_runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    let first = refresh_composed(&store, &binding, &initial_runner, &ready, None, false, 2)
        .await
        .unwrap();
    assert_eq!(first.action, RefreshAction::Sent);
    let pending_binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(pending_binding.plan, ready.value);
    assert_ne!(pending_binding.plan, binding.plan);

    let watcher_runner = runner(vec![pending(1), accepted(2, Policy::OnPrefixRebuild)]);
    let outcome = refresh_composed(
        &store,
        &pending_binding,
        &watcher_runner,
        &gap,
        None,
        false,
        3,
    )
    .await
    .unwrap();
    assert_eq!(outcome.action, RefreshAction::Unchanged);
    assert_eq!(
        watcher_runner.calls.lock().unwrap().as_slice(),
        &[("session.baseline".into(), json!({}))]
    );
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        pending_binding.plan
    );
}

#[tokio::test]
async fn applied_cerebellum_item_survives_gap_and_matches_recovered_catalog() {
    let owners = browser_modules();
    let (store, mut binding) = setup();
    let previous = composed_with_owners(Probe::Ready, Some(&owners)).await;
    binding.plan = previous.value.clone();
    binding.plan_identity = previous.identity;
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head", &binding.plan_identity, 1)
        .unwrap();
    let gap = composed_with_owners(Probe::Ready, Some(&[])).await;
    for name in ["browser_use", "computer_use"] {
        assert!(tools(&binding.plan).contains(&("cerebellum".into(), name.into())));
        assert!(!tools(&gap.value).iter().any(|(_, tool)| tool == name));
    }
    let recovered = composed_with_owners(Probe::Ready, Some(&owners)).await;
    let runner = runner(vec![]);
    for (now, candidate) in [(2, &gap), (3, &recovered)] {
        let outcome = refresh_composed(&store, &binding, &runner, candidate, None, false, now)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Unchanged);
        assert_eq!(
            store.runner_head_binding("head").unwrap().unwrap().plan,
            binding.plan
        );
    }
    assert!(runner.calls.lock().unwrap().is_empty());
}

struct OwnerCatalog<'a>(&'a [Value]);

impl PreflightPort for OwnerCatalog<'_> {
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        panic!("the known owner catalogs need no discovery call");
    }

    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            let entry = self
                .0
                .iter()
                .find(|entry| entry["module_id"] == module)
                .unwrap();
            if entry["catalog_timeout"] == true {
                return Err(PreflightError::Timeout {
                    module: module.into(),
                    stage: "tool.catalog",
                    elapsed_ms: 3_000,
                });
            }
            let mut answer: Value = match module {
                "cerebellum" => {
                    let capture: Value = serde_json::from_str(include_str!(
                        "../../../test-vectors/cerebellum-tool-catalog-v1/browser-and-computer-direct.json"
                    )).unwrap();
                    let expected: Value =
                        serde_json::from_str(capture["request"]["body_utf8"].as_str().unwrap())
                            .unwrap();
                    assert_eq!(request, expected["arguments"]);
                    serde_json::from_str(capture["reply"]["body_utf8"].as_str().unwrap()).unwrap()
                }
                "plexus" => {
                    assert_eq!(request["preset"], "head");
                    serde_json::from_str(include_str!(
                        "../../../test-vectors/plexus-tool-catalog-v1/composed-head-third-party.reply.json"
                    )).unwrap()
                }
                _ => panic!("unexpected owner {module}"),
            };
            if entry["catalog_withdrawn"] == true {
                answer["tools"] = json!([]);
            } else if module == "plexus" {
                let requested = request["params"]["capabilities"].as_array().unwrap();
                answer["tools"].as_array_mut().unwrap().retain(|tool| {
                    tool["capabilities"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|tag| requested.contains(tag))
                });
            }
            Ok(answer)
        })
    }
}

fn plexus_module() -> Value {
    json!({"module_id":"plexus", "ready":true, "capabilities":{"provides":["tool-provider/v1", "call-modes/v1"]}})
}

#[tokio::test]
async fn plexus_gap_keeps_its_validated_item_and_recovery_needs_no_generation() {
    let mut modules = browser_modules();
    modules.push(plexus_module());
    let (store, mut binding) = setup();
    let previous = composed_with_owners(Probe::Ready, Some(&modules)).await;
    binding.plan = previous.value;
    binding.plan_identity = previous.identity;
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    let quiet = runner(vec![]);
    let mut warming = plexus_module();
    warming["ready"] = json!(false);
    let mut inconclusive = plexus_module();
    inconclusive["catalog_timeout"] = json!(true);
    for (plexus, now) in [
        (None, 2),
        (Some(warming), 3),
        (Some(inconclusive), 4),
        (Some(plexus_module()), 5),
    ] {
        let mut candidate_modules = browser_modules();
        candidate_modules.extend(plexus);
        let candidate = composed_with_owners(Probe::Ready, Some(&candidate_modules)).await;
        let outcome = refresh_composed(&store, &binding, &quiet, &candidate, None, false, now)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Unchanged);
        assert_eq!(
            store.runner_head_binding("head").unwrap().unwrap().plan,
            binding.plan
        );
    }
    assert!(quiet.calls.lock().unwrap().is_empty());

    // Cerebellum's confirmed withdrawal must not be hidden by Plexus's gap.
    assert!(tools(&binding.plan).contains(&("cerebellum".into(), "browser_use".into())));
    let mut withdrawn = browser_modules();
    withdrawn[0]["catalog_withdrawn"] = json!(true);
    let candidate = composed_with_owners(Probe::Ready, Some(&withdrawn)).await;
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    refresh_composed(&store, &binding, &runner, &candidate, None, false, 6)
        .await
        .unwrap();
    let calls = runner.calls.lock().unwrap();
    let names = tools(&calls[0].1["plan"]);
    assert!(names.contains(&("plexus".into(), "code_search".into())));
    assert!(names.contains(&("plexus".into(), "web_search".into())));
    assert!(!names.iter().any(|(_, name)| name == "browser_use"));
}

#[tokio::test]
async fn plexus_withdrawal_and_expired_grace_remove_code_search() {
    for mode in ["withdrawn", "expired"] {
        let mut modules = browser_modules();
        modules.push(plexus_module());
        let (store, mut binding) = setup();
        let previous = composed_with_owners(Probe::Ready, Some(&modules)).await;
        binding.plan = previous.value;
        binding.plan_identity = previous.identity;
        store
            .record_typed_runner_head_plan_mode(&binding, false, 1)
            .unwrap();
        let mut candidate_modules = browser_modules();
        if mode == "withdrawn" {
            let mut plexus = plexus_module();
            plexus["catalog_withdrawn"] = json!(true);
            candidate_modules.push(plexus);
        }
        let candidate =
            composed_with_owner_config(Probe::Ready, Some(&candidate_modules), Value::Null).await;
        if mode == "expired" {
            refresh_composed(
                &store,
                &binding,
                &runner(vec![]),
                &candidate,
                None,
                false,
                2,
            )
            .await
            .unwrap();
        }
        let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
        refresh_composed(
            &store,
            &binding,
            &runner,
            &candidate,
            None,
            false,
            if mode == "expired" { 120_002 } else { 3 },
        )
        .await
        .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert_eq!(calls[0].1["plan"], candidate.value, "{mode}");
        assert!(!tools(&calls[0].1["plan"])
            .iter()
            .any(|(_, name)| name == "code_search"));
        drop(calls);
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        let gap = composed_with_owners(Probe::Ready, Some(&browser_modules())).await;
        let quiet = super::runner(vec![pending(1)]);
        let outcome = refresh_composed(
            &store,
            &binding,
            &quiet,
            &gap,
            None,
            false,
            if mode == "expired" { 120_003 } else { 4 },
        )
        .await
        .unwrap();
        assert_eq!(outcome.action, RefreshAction::Unchanged, "{mode}");
        assert_eq!(quiet.calls.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn plexus_and_cerebellum_have_independent_absence_clocks() {
    let mut modules = browser_modules();
    modules.push(plexus_module());
    let previous = composed_with_owners(Probe::Ready, Some(&modules)).await;
    let gap = composed_with_owners(Probe::Ready, Some(&[plexus_module()])).await;
    let both_absent = composed_with_owners(Probe::Ready, Some(&[])).await;
    let (store, mut binding) = setup();
    binding.plan = previous.value;
    binding.plan_identity = previous.identity;
    assert!(tools(&binding.plan).contains(&("cerebellum".into(), "browser_use".into())));
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    refresh_composed(&store, &binding, &runner(vec![]), &gap, None, false, 2)
        .await
        .unwrap();
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    refresh_composed(
        &store,
        &binding,
        &runner,
        &both_absent,
        None,
        false,
        120_002,
    )
    .await
    .unwrap();
    let calls = runner.calls.lock().unwrap();
    let names = tools(&calls[0].1["plan"]);
    assert!(!names.iter().any(|(_, name)| name == "browser_use"));
    assert!(names.contains(&("plexus".into(), "code_search".into())));
}

#[tokio::test]
async fn cerebellum_warming_keeps_the_item_but_definite_withdrawal_removes_it() {
    let (store, mut binding) = setup();
    let previous = composed_with_owners(Probe::Ready, Some(&browser_modules())).await;
    binding.plan = previous.value;
    binding.plan_identity = previous.identity;
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head", &binding.plan_identity, 1)
        .unwrap();
    assert!(tools(&binding.plan).contains(&("cerebellum".into(), "browser_use".into())));
    let mut changed = browser_modules();
    changed[0]["catalog_withdrawn"] = json!(true);
    changed[0]["ready"] = json!(false);
    let warming = composed_with_owners(Probe::Ready, Some(&changed)).await;
    let quiet = runner(vec![]);
    refresh_composed(&store, &binding, &quiet, &warming, None, false, 2)
        .await
        .unwrap();
    assert!(quiet.calls.lock().unwrap().is_empty());
    changed[0]["ready"] = json!(true);
    let withdrawn = composed_with_owners(Probe::Ready, Some(&changed)).await;
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    refresh_composed(&store, &binding, &runner, &withdrawn, None, false, 3)
        .await
        .unwrap();
    assert_eq!(runner.calls.lock().unwrap()[0].1["plan"], withdrawn.value);
    assert!(!tools(&withdrawn.value)
        .iter()
        .any(|(_, name)| name == "browser_use"));
}

#[tokio::test]
async fn legacy_relay_plan_refreshes_without_waiting_for_retired_descriptors() {
    let (store, mut binding) = setup();
    let gap = composed_with_owners(Probe::Ready, Some(&[])).await;
    // Older plans could list a relay without storing its provider descriptor.
    binding.plan = gap.value.clone();
    let core_item = binding.plan["tool_items"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|item| item["provider"] == prefrontal_core::MODULE_ID)
        .unwrap();
    core_item["params"]
        .as_object_mut()
        .unwrap()
        .remove("relayed_tools");
    let core_catalog = binding.plan["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|provider| provider["provider"] == prefrontal_core::MODULE_ID)
        .unwrap();
    core_catalog["tools"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"browser_use","capabilities":[]}));
    core_module::fetch_plan::provider::refresh_composition_digest(&mut binding.plan).unwrap();
    binding.plan_identity = core_module::fetch_plan::plan::plan_identity(&binding.plan).unwrap();
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head", &binding.plan_identity, 1)
        .unwrap();
    let runner = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    let outcome = refresh_composed(&store, &binding, &runner, &gap, None, false, 2)
        .await
        .unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    let calls = runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "session.refresh");
    assert_eq!(calls[0].1["plan"], gap.value);
    assert!(!tools(&calls[0].1["plan"])
        .iter()
        .any(|(_, name)| name == "browser_use"));
}

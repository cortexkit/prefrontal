//! Tests for the fetch plan: the vectors in `test-vectors/fetch-plan-v1`
//! reproduced byte for byte, the composition rules, the manifest cache, the
//! persona check, the runner gate and the head send rules.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Map, Value};

use crate::fetch_plan::admission::*;
use crate::fetch_plan::head::*;
use crate::fetch_plan::persona_check::{self, Strictness};
use crate::fetch_plan::plan::*;
use crate::fetch_plan::preflight::*;
use crate::persona::manifest::PersonaRequirement;

pub(crate) const MAGIC_CONTEXT_PROVIDER: &str = "magic-context";

#[test]
fn send_promote_plan_composition_and_model_selection_are_unchanged() {
    use crate::llm_runner_consumer::send_promote_describe_tests as samples;
    let manifests = Manifests {
        core: vec![ComposedTool::new("notify", &["core.notify"])],
        aft: Some(vec![ComposedTool::new("read", &["file.read"])]),
        ..Default::default()
    };
    let model = crate::runner_head::ModelRef {
        provider: "provider".into(),
        model: "model".into(),
        variant: None,
        service_tier: None,
    };
    for kind in [
        SessionKind::Head,
        SessionKind::Worker,
        SessionKind::ReadOnlyWorker,
        SessionKind::Reader,
    ] {
        samples::unchanged(|description| {
            let caps = crate::runner_head_runtime::runner_capabilities(description);
            let spec = session_spec(
                kind,
                PlanItem::new("core", "head", json!({})),
                &manifests,
                caps,
            );
            let mut plan = build_plan(&spec).unwrap();
            crate::runner_head::select_plan_model(&mut plan, description, &model).unwrap();
            assert_eq!(plan.value["model"], model.selection());
            assert!(!plan.value["tool_items"].as_array().unwrap().is_empty());
            (plan.value, plan.identity)
        });
    }
}

pub(crate) fn context_manifest(tools: Vec<ComposedTool>) -> ContextProviderManifest {
    ContextProviderManifest {
        module: MAGIC_CONTEXT_PROVIDER.into(),
        tools,
    }
}

#[test]
fn head_notice_yield_grants_core_by_default_without_changing_composition() {
    let samples: Value =
        serde_json::from_str(cortexkit_role_llm_runner::vectors::NOTICE_YIELD_JSON).unwrap();
    let owner = samples["plans"]
        .as_array()
        .unwrap()
        .iter()
        .find(|sample| sample["name"] == "owner")
        .unwrap();
    let mut owner_sender = owner["plan"]["senders"][0].clone();
    owner_sender["module"] = json!(CORE_PROVIDER);
    let manifests = Manifests {
        context_provider: Some(context_manifest(vec![])),
        ..Default::default()
    };
    let mut previous = None;
    for kind in [
        SessionKind::Head,
        SessionKind::Worker,
        SessionKind::ReadOnlyWorker,
    ] {
        for delivery_order in [false, true] {
            for call_yield in [false, true] {
                for notice_yield in [false, true] {
                    let mut groups = vec![];
                    for (enabled, group) in [
                        (delivery_order, "delivery_order"),
                        (call_yield, "call_yield"),
                        (notice_yield, "notice_yield"),
                    ] {
                        if enabled {
                            groups.push(group);
                        }
                    }
                    let mut spec = session_spec(
                        kind,
                        PlanItem::new(CORE_PROVIDER, "head", json!({})),
                        &manifests,
                        crate::runner_head_runtime::runner_capabilities(
                            &json!({"capabilities":groups}),
                        ),
                    );
                    let baseline = build_plan(&spec).unwrap();
                    let enabled =
                        kind == SessionKind::Head && delivery_order && call_yield && notice_yield;
                    let core = baseline.value["senders"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|sender| sender["module"] == CORE_PROVIDER);
                    if enabled {
                        assert_eq!(core, Some(&owner_sender));
                    } else {
                        assert!(core.is_none());
                    }
                    if kind == SessionKind::Head {
                        if let Some(previous) = &previous {
                            assert_eq!(&baseline.composition_digest, previous);
                        }
                        previous = Some(baseline.composition_digest.clone());
                    }
                    spec.add_session_notice_senders(
                        &[CORE_PROVIDER.to_owned(), MAGIC_CONTEXT_PROVIDER.to_owned()].into(),
                    );
                    let plan = build_plan(&spec).unwrap();
                    assert_eq!(plan.composition_digest, baseline.composition_digest);
                    assert_eq!(plan.value["tool_items"], baseline.value["tool_items"]);
                    assert_eq!(
                        plan.value["system_text_items"],
                        baseline.value["system_text_items"]
                    );
                    for sender in plan.value["senders"].as_array().into_iter().flatten() {
                        if enabled && sender["module"] == CORE_PROVIDER {
                            assert_eq!(sender["yields"], true);
                            assert_eq!(sender["idle_start"], true);
                        } else {
                            assert!(sender.get("yields").is_none(), "{sender}");
                        }
                    }
                    cortexkit_role_llm_runner::call_yield::check_plan_for_owner(
                        plan.value.as_object().unwrap(),
                        &groups,
                        Some(CORE_PROVIDER),
                    )
                    .unwrap();
                    if enabled {
                        let mut explicit = spec.clone();
                        explicit.senders.push(
                            cortexkit_role_llm_runner::delivery_order::PlanSender::new("peer")
                                .with_yields(),
                        );
                        let delegated = build_plan(&explicit).unwrap();
                        assert_eq!(
                            delegated.value["senders"].as_array().unwrap().last(),
                            Some(&json!({"module":"peer","yields":true})),
                        );
                        explicit.runner_capabilities.declares_notice_yield = false;
                        assert_eq!(
                            build_plan(&explicit).unwrap_err(),
                            PlanError::Mode3Field("senders.yields"),
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn published_notice_yield_plan_grants_still_require_delivery_order() {
    let plan = json!({"senders":[{"module":CORE_PROVIDER,"yields":true}]});
    let groups = ["call_yield", "notice_yield"];
    cortexkit_role_llm_runner::call_yield::check_plan_for_owner(
        plan.as_object().unwrap(),
        &groups,
        Some(CORE_PROVIDER),
    )
    .unwrap();
    assert_eq!(
        cortexkit_role_llm_runner::delivery_order::check_plan(plan.as_object().unwrap(), &groups),
        Err("plan.senders"),
    );
}

#[test]
fn managed_worker_admitting_plans_keep_core_ask_for_both_worker_kinds() {
    use crate::llm_runner_consumer::{
        fixture_contracts::declared_tool, prepare_task_worker_send, LlmRunnerRunState,
        SendDelivery, SEND_PLAN_KEY, SEND_SCOPED_KEY,
    };
    use prefrontal_core::manager::task_record::ManagerTaskRecord;
    for (kind, role, agent) in [
        (SessionKind::Worker, "mason", "mason"),
        (SessionKind::ReadOnlyWorker, "sidekick.explore", "explore"),
    ] {
        let manifests = Manifests {
            core: crate::fetch_plan::production::core_manifest(&[], kind).unwrap(),
            aft: Some(vec![ComposedTool::new("read", &["code.read/v1"])]),
            ..Default::default()
        };
        let spec = session_spec(
            kind,
            worker_role_item(role),
            &manifests,
            RunnerCapabilities::default(),
        );
        let plan = build_plan(&spec).unwrap();
        let task = ManagerTaskRecord {
            background_task_id: "worker".into(),
            agent: Some(agent.into()),
            substrate: Some("broca".into()),
            model_json: Some(json!({"providerID":"mock", "modelID":"m-test"}).to_string()),
            initial_prompt_json: Some(json!({"workload":role}).to_string()),
            ..Default::default()
        };
        let payload = json!({"parts":[{"type":"text","text":"work"}], "workload":role,
            SEND_SCOPED_KEY:true, SEND_PLAN_KEY:{"plan":plan.value,"identity":plan.identity,"composition_digest":plan.composition_digest}});
        let mut state = LlmRunnerRunState::default();
        let send = prepare_task_worker_send(
            &task,
            "worker",
            "initial",
            payload,
            SendDelivery::Queue,
            &mut state,
        )
        .unwrap();
        assert!(state.scoped_sends);
        assert!(
            send.get("tools").is_none(),
            "a plan replaces inline tools: {send}"
        );
        let core = send["plan"]["composition"]["providers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|provider| provider["provider"] == CORE_PROVIDER)
            .unwrap();
        assert_eq!(
            core["tools"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|tool| tool["name"] == "ask")
                .count(),
            1,
            "{kind:?} lost the core ask grant: {send}"
        );
        assert!(
            declared_tool(&send, CORE_PROVIDER, "ask").is_some(),
            "planned declaration lookup must find the actual ask grant for {kind:?}: {send}"
        );
    }
}

pub(crate) fn vectors() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/fetch-plan-v1")
}

pub(crate) fn read(path: &Path) -> Vec<u8> {
    std::fs::read(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
}

fn item_of(value: &Value) -> PlanItem {
    let mut item = PlanItem {
        provider: value["provider"].as_str().unwrap().to_owned(),
        preset: value
            .get("preset")
            .map(|preset| preset.as_str().unwrap().to_owned()),
        params: value["params"].as_object().unwrap().clone(),
        optional: false,
    };
    if value.get("optional") == Some(&json!(true)) {
        item = item.optional();
    }
    item
}

/// The spec a vector plan was built from: its items, with each tool item's
/// manifest read from the composition and handed over in reverse order, so
/// the builder's sorting is what puts them back.
pub(crate) fn spec_of(plan: &Value) -> PlanSpec {
    let tools_of = |provider: &str| -> Vec<ComposedTool> {
        let mut tools: Vec<ComposedTool> = plan["composition"]["providers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["provider"] == json!(provider))
            .map(|entry| {
                entry["tools"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|tool| {
                        let mut capabilities: Vec<String> = tool["capabilities"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|tag| tag.as_str().unwrap().to_owned())
                            .collect();
                        capabilities.reverse();
                        ComposedTool {
                            name: tool["name"].as_str().unwrap().to_owned(),
                            capabilities,
                        }
                    })
                    .collect()
            })
            .unwrap_or_default();
        tools.reverse();
        tools
    };
    PlanSpec {
        app_server_state: Default::default(),
        system_text_facts: Default::default(),
        non_person: false,
        tool_upfront: Default::default(),
        tool_routes: Default::default(),
        tool_items: plan["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| {
                let item = item_of(value);
                let tools = tools_of(&item.provider);
                ToolItem { item, tools }
            })
            .collect(),
        system_text_items: plan["system_text_items"]
            .as_array()
            .unwrap()
            .iter()
            .map(item_of)
            .collect(),
        step_transform_omissions: Default::default(),
        module_hooks: Default::default(),
        step_transform_items: plan["step_transform_items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| StepItem {
                item: item_of(value),
                subscriptions: value["subscriptions"].as_array().unwrap().clone(),
            })
            .collect(),
        senders: vec![],
        readers: vec![],
        closed_to_readers: false,
        fork_callers: vec![],
        compaction_item: None,
        runner_capabilities: RunnerCapabilities {
            declares_system_text_default: false,
            declares_user_commands: false,
            declares_compaction: false,
            step_hooks: if plan["step_transform_items"]
                .as_array()
                .is_some_and(|items| !items.is_empty())
            {
                crate::fetch_plan::plan::StepHooks::ALL
            } else {
                crate::fetch_plan::plan::StepHooks::default()
            },
            declares_delivery_order: false,
            declares_template_datetime: false,
            declares_optional_tools: plan["tool_items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["optional"] == true),
            declares_rich_ui_stamp: false,
            declares_call_yield: false,
            declares_notice_yield: false,
            declares_tool_upfront: false,
            declares_tool_routes: false,
            declares_app_readers: false,
            declares_fork_answer: false,
            declares_sender_succession: false,
            declares_turn_end_word: plan["turn_end_word"].is_string(),
            declares_reply_method: plan["reply_method"].is_string(),
            declares_answer_check: plan["answer_check"].is_object(),
            declares_pre_user_replace: false,
            declares_hook_structured: false,
        },
        // Not part of the plan: it comes from the preflight catalog's schemas.
        shell_takes_runon: false,
        provider_observations: Default::default(),
        retained_providers: Default::default(),
        unavailable_system_text: Default::default(),
        provider_fingerprints: Default::default(),
        tool_definitions: Default::default(),
        turn_end_word: plan["turn_end_word"].as_str().map(str::to_owned),
        reply_method: serde_json::from_value(plan["reply_method"].clone()).ok(),
        answer_check: serde_json::from_value(plan["answer_check"].clone()).ok(),
    }
}

/// Plans whose vector pins a defect Broca refuses, and which core's builder
/// therefore refuses before sending.
const REFUSED_BY_BUILDER: &[(&str, &str)] = &[("broca-head-plexus-no-exclude", "web_search")];

#[test]
fn every_plan_vector_is_reproduced_byte_for_byte() {
    let mut checked = 0;
    for entry in std::fs::read_dir(vectors().join("plans")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
            continue;
        }
        let stem = path.file_stem().unwrap().to_str().unwrap().to_owned();
        // This consumer fixture carries opaque extensions that core's typed
        // producer does not emit; admission tests pin their preservation.
        if stem == "optional-tool-two-phase" {
            continue;
        }
        let pretty: Value = serde_json::from_slice(&read(&path)).unwrap();
        // Synchronous compaction vectors remain historical consumer fixtures, not
        // producer contracts for the mode-3 plan builder.
        if pretty.get("compaction_item").is_some() {
            continue;
        }
        let built = build_plan(&spec_of(&pretty));
        if let Some((_, tool)) = REFUSED_BY_BUILDER.iter().find(|(name, _)| *name == stem) {
            assert!(
                matches!(&built, Err(PlanError::ToolNameCollision { name, .. }) if name == tool),
                "{stem}: {built:?}"
            );
            continue;
        }
        let built = built.unwrap_or_else(|error| panic!("{stem}: {error}"));
        let jcs = prefrontal_core::rfc8785::canonical_json(&built.value).unwrap();
        assert_eq!(
            jcs.as_bytes(),
            read(&path.with_extension("jcs")),
            "{stem}: the built plan's bytes"
        );
        assert_eq!(
            built.identity.as_bytes(),
            read(&path.with_extension("sha256")),
            "{stem}: the plan identity"
        );
        assert_eq!(
            built.composition_digest, pretty["composition_digest"],
            "{stem}"
        );
        checked += 1;
    }
    assert!(checked >= 10, "only {checked} plan vectors were checked");
}

#[test]
fn the_first_send_vectors_carry_the_built_plan() {
    for name in ["broca-head-first-send", "broca-worker-first-send"] {
        let send: Value =
            serde_json::from_slice(&read(&vectors().join(format!("sends/{name}.json")))).unwrap();
        let built = build_plan(&spec_of(&send["plan"])).unwrap();
        assert_eq!(built.value, send["plan"], "{name}");
        let mut request = json!({
            "prompt": send["prompt"],
            "send_id": send["send_id"],
            "model": send["model"],
            "tools": [],
            "system": "replaced by the plan",
        });
        attach_plan(&mut request, &built.value).unwrap();
        // A head's real send also asks Broca to resume its run across a Broca
        // restart (set where the head send is built); workers' first sends here don't.
        if name == "broca-head-first-send" {
            request["on_restart"] = json!("resume");
        }
        assert_eq!(request, send, "{name}: the first send body");
    }
}

#[test]
fn worker_policy_present_absent_and_disabled_have_pinned_distinct_plan_bytes() {
    let mut identities = std::collections::BTreeSet::new();
    let mut compositions = std::collections::BTreeSet::new();
    for (name, enabled) in [
        ("broca-worker", Some(true)),
        ("broca-worker-policy-absent", None),
        ("broca-worker-policy-disabled", Some(false)),
    ] {
        let expected: Value =
            serde_json::from_slice(&read(&vectors().join(format!("plans/{name}.json")))).unwrap();
        let mut spec = spec_of(&expected);
        let mut base = expected["tool_items"][0]["params"].clone();
        base.as_object_mut().unwrap().remove("remote_exec");
        base.as_object_mut().unwrap().remove("siblings");
        let params = match enabled {
            Some(enabled) => crate::remote_workspaces::worker_params(
                base,
                &crate::remote_exec_policy::RemoteExecPolicy {
                    enabled: Some(enabled),
                    default_demand: Some("linux".into()),
                },
                &[
                    "/Users/example/projects/commons".into(),
                    "/Users/example/projects/claustrum".into(),
                ],
            ),
            None => base,
        };
        spec.tool_items[0].item.params = params.as_object().unwrap().clone();
        let built = build_plan(&spec).unwrap();
        assert_eq!(built.value, expected, "{name}");
        assert_eq!(
            built.identity.as_bytes(),
            read(&vectors().join(format!("plans/{name}.sha256"))),
            "{name}"
        );
        identities.insert(built.identity);
        compositions.insert(built.composition_digest);
        // A policy edit changes future compositions only, never this frozen plan.
        spec.tool_items[0]
            .item
            .params
            .insert("remote_exec".into(), json!({"enabled":false}));
        assert_eq!(built.value, expected);
    }
    assert_eq!(identities.len(), 3);
    assert_eq!(compositions.len(), 1);
}

#[test]
fn an_empty_step_list_is_serialized_as_an_empty_array_in_plan_and_composition() {
    let spec = PlanSpec {
        tool_items: vec![ToolItem {
            item: PlanItem::new("aft", "worker", json!({})),
            tools: vec![ComposedTool::new("read", &["code.read/v1"])],
        }],
        system_text_items: vec![worker_role_item("mason")],
        ..PlanSpec::default()
    };
    let built = build_plan(&spec).unwrap();
    assert_eq!(built.value["step_transform_items"], json!([]));
    assert_eq!(
        built.value["composition"]["step_transform_items"],
        json!([])
    );
    assert!(built.value.get("compaction_item").is_none());
}

#[test]
fn reordering_text_items_keeps_the_composition_digest_and_changes_the_identity() {
    let pretty: Value =
        serde_json::from_slice(&read(&vectors().join("plans/broca-head.json"))).unwrap();
    let spec = spec_of(&pretty);
    let mut reordered = spec.clone();
    reordered.system_text_items.swap(1, 2);
    let (one, two) = (build_plan(&spec).unwrap(), build_plan(&reordered).unwrap());
    assert_eq!(one.composition_digest, two.composition_digest);
    assert_ne!(one.identity, two.identity);
}

#[test]
fn renaming_a_tool_changes_the_composition_digest() {
    let pretty: Value =
        serde_json::from_slice(&read(&vectors().join("plans/broca-head.json"))).unwrap();
    let spec = spec_of(&pretty);
    let mut renamed = spec.clone();
    renamed.tool_items[0].tools[0].name = "renamed".into();
    assert_ne!(
        build_plan(&spec).unwrap().composition_digest,
        build_plan(&renamed).unwrap().composition_digest
    );
}

#[test]
fn browser_and_computer_come_only_from_core_and_core_never_serves_web_search() {
    let spec = |provider: &str, tool: &str| PlanSpec {
        tool_items: vec![ToolItem {
            item: PlanItem::new(provider, "p", json!({})),
            tools: vec![ComposedTool::new(tool, &[])],
        }],
        ..PlanSpec::default()
    };
    assert_eq!(
        check_broca_forwarding(&spec("cerebellum", "browser_use")),
        Err(PlanError::ForwardingRule {
            provider: "cerebellum".into(),
            tool: "browser_use".into()
        })
    );
    assert!(check_broca_forwarding(&spec("aft", "computer_use")).is_err());
    assert_eq!(
        check_broca_forwarding(&spec(CORE_PROVIDER, "web_search")),
        Err(PlanError::ForwardingRule {
            provider: CORE_PROVIDER.into(),
            tool: "web_search".into()
        })
    );
    assert!(check_broca_forwarding(&spec(CORE_PROVIDER, "browser_use")).is_ok());
    assert!(check_broca_forwarding(&spec("plexus", "web_search")).is_ok());
}

#[test]
fn a_head_persona_is_required_but_tool_and_text_items_may_be_optional() {
    let model = PlanModel {
        provider: "anthropic".into(),
        id: "claude-opus-5".into(),
        variant: None,
    };
    let persona = PlanSpec {
        system_text_items: vec![head_persona_item(&model).optional()],
        ..PlanSpec::default()
    };
    assert!(matches!(
        build_plan(&persona),
        Err(PlanError::OptionalNotAllowed {
            list: "system_text_items",
            ..
        })
    ));
    let mut tool = PlanSpec {
        tool_items: vec![ToolItem {
            item: PlanItem::new("aft", "worker", json!({})).optional(),
            tools: Vec::new(),
        }],
        ..PlanSpec::default()
    };
    assert_eq!(
        build_plan(&tool),
        Err(PlanError::RunnerDoesNotDeclareOptionalTools)
    );
    tool.runner_capabilities.declares_optional_tools = true;
    assert_eq!(
        build_plan(&tool).unwrap().value["tool_items"][0]["optional"],
        true
    );
    for spec in [PlanSpec {
        step_transform_items: vec![StepItem {
            item: PlanItem::new("hooks", "worker", json!({})).optional(),
            subscriptions: vec![],
        }],
        runner_capabilities: RunnerCapabilities {
            step_hooks: crate::fetch_plan::plan::StepHooks::ALL,
            ..RunnerCapabilities::default()
        },
        ..PlanSpec::default()
    }] {
        assert!(matches!(
            build_plan(&spec),
            Err(PlanError::OptionalNotAllowed { .. })
        ));
    }
    let optional_text = PlanSpec {
        system_text_items: vec![
            head_persona_item(&model),
            PlanItem::new("magic-context", "head", json!({})).optional(),
        ],
        ..PlanSpec::default()
    };
    let built = build_plan(&optional_text).unwrap();
    assert_eq!(built.value["system_text_items"][1]["optional"], json!(true));
    assert!(built.value["system_text_items"][0]
        .get("optional")
        .is_none());
}

#[test]
fn session_presets_follow_the_agreed_table() {
    assert_eq!(SessionKind::Head.aft_preset(), "head");
    assert_eq!(SessionKind::Worker.aft_preset(), "worker");
    assert_eq!(SessionKind::Reader.aft_preset(), "reader");
    for (kind, role) in [
        (SessionKind::Head, "head"),
        (SessionKind::Worker, "worker"),
        (SessionKind::Reader, "reader"),
    ] {
        assert_eq!(kind.context_provider_preset(), role);
        assert_eq!(kind.core_tool_item().preset.as_deref(), Some(role));
        assert_eq!(
            kind.core_tool_item().params["exclude"],
            json!(["web_search"])
        );
    }

    let spec = session_spec(
        SessionKind::Worker,
        worker_role_item("mason"),
        &Manifests {
            core: vec![ComposedTool::new(
                "ask",
                &[crate::forwarding_provider::ASK_CAPABILITY],
            )],
            aft: Some(vec![ComposedTool::new("read", &["code.read/v1"])]),
            context_provider: Some(context_manifest(vec![ComposedTool::new("ctx_search", &[])])),
            context_provider_compacting: false,
        },
        RunnerCapabilities::default(),
    );
    let built = build_plan(&spec).unwrap();
    let presets = |list: &str| -> Vec<(String, String)> {
        built.value[list]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| {
                (
                    item["provider"].as_str().unwrap().to_owned(),
                    item["preset"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };
    let pair = |provider: &str, preset: &str| (provider.to_owned(), preset.to_owned());
    assert_eq!(
        presets("tool_items"),
        vec![pair("aft", "worker"), pair(CORE_PROVIDER, "worker"),]
    );
    assert_eq!(
        presets("system_text_items"),
        vec![pair(CORE_PROVIDER, "worker"), pair("aft", "worker"),]
    );
    assert_eq!(
        built.value["system_text_items"][0]["params"],
        json!({"role": "mason"})
    );
    assert!(built.value.get("compaction_item").is_none());
    assert!(built.value["composition"].get("compaction").is_none());
}

#[test]
fn mode3_plan_members_require_their_runner_capabilities() {
    let mut spec = PlanSpec::default();
    spec.senders
        .push(cortexkit_role_llm_runner::delivery_order::PlanSender::new(
            "magic-context",
        ));
    assert_eq!(
        build_plan(&spec),
        Err(PlanError::Mode3Field("plan.senders"))
    );
    spec.runner_capabilities.declares_delivery_order = true;
    let plan = build_plan(&spec).unwrap().value;
    assert!(plan.get("render_tags").is_none());
    assert_eq!(plan["senders"][0]["module"], "magic-context");
    assert!(plan.get("compaction_item").is_none());
}

#[test]
fn compacting_worker_plans_allow_magic_context_only_as_a_plain_sender() {
    // App sends use Occipital's identity, not the worker's hosting runner.
    let spec = session_spec(
        SessionKind::Worker,
        worker_role_item("mason"),
        &Manifests {
            context_provider: Some(context_manifest(vec![ComposedTool::new("ctx_reduce", &[])])),
            context_provider_compacting: true,
            ..Manifests::default()
        },
        RunnerCapabilities {
            declares_compaction: true,
            declares_delivery_order: true,
            ..RunnerCapabilities::default()
        },
    );
    let plan = build_plan(&spec).unwrap().value;
    assert!(plan["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| item["provider"] == MAGIC_CONTEXT_PROVIDER));
    assert_eq!(plan["senders"], json!([{"module": "magic-context"}]));
}

#[test]
fn head_session_spec_grants_only_the_context_provider_before_app_discovery() {
    for compacting in [false, true] {
        let spec = session_spec(
            SessionKind::Head,
            head_persona_item(&opus()),
            &Manifests {
                context_provider: Some(context_manifest(vec![ComposedTool::new(
                    "ctx_reduce",
                    &[],
                )])),
                context_provider_compacting: compacting,
                ..Manifests::default()
            },
            RunnerCapabilities {
                declares_compaction: true,
                declares_delivery_order: true,
                ..RunnerCapabilities::default()
            },
        );
        let plan = build_plan(&spec).unwrap().value;
        let senders = plan["senders"].as_array().unwrap();
        assert_eq!(senders, &[json!({"module": "magic-context"})]);
        assert!(!spec.senders[0].idle_start);
        assert!(!spec.senders[0].interrupt);
    }
}

#[test]
fn worker_plans_without_magic_context_tools_have_no_senders() {
    // The apps send and read as Occipital, not as a hosting runner, even on Broca.
    for manifests in [
        Manifests {
            context_provider: Some(context_manifest(vec![ComposedTool::new("ctx_reduce", &[])])),
            ..Manifests::default()
        },
        Manifests {
            context_provider_compacting: true,
            ..Manifests::default()
        },
    ] {
        let spec = session_spec(
            SessionKind::Worker,
            worker_role_item("mason"),
            &manifests,
            RunnerCapabilities {
                declares_compaction: true,
                declares_delivery_order: true,
                ..RunnerCapabilities::default()
            },
        );
        let plan = build_plan(&spec).unwrap().value;
        assert!(spec.senders.is_empty());
        assert!(plan.get("senders").is_none());
    }
}

#[test]
fn runners_without_delivery_order_get_no_senders_even_with_magic_context() {
    for kind in [SessionKind::Head, SessionKind::Worker] {
        let spec = session_spec(
            kind,
            worker_role_item("mason"),
            &Manifests {
                context_provider: Some(context_manifest(vec![ComposedTool::new(
                    "ctx_reduce",
                    &[],
                )])),
                context_provider_compacting: true,
                ..Manifests::default()
            },
            RunnerCapabilities {
                declares_compaction: true,
                ..RunnerCapabilities::default()
            },
        );
        assert!(spec.senders.is_empty());
        let plan = build_plan(&spec).unwrap().value;
        assert!(plan.get("senders").is_none());
    }
}

#[test]
fn plan_builder_requires_runner_hooks_for_steps() {
    let mut spec = PlanSpec {
        step_transform_items: vec![StepItem {
            item: PlanItem::new("hooks", "worker", json!({})),
            subscriptions: vec![],
        }],
        ..PlanSpec::default()
    };
    assert_eq!(build_plan(&spec), Err(PlanError::RunnerDoesNotDeclareHooks));
    spec.runner_capabilities.step_hooks = crate::fetch_plan::plan::StepHooks::ALL;
    assert!(build_plan(&spec).is_ok());
    // A runner must list every hook a step item subscribes to.
    spec.step_transform_items[0].subscriptions = vec![
        json!({"hook": "pre_user", "ops": ["prepend"], "on_unavailable": "pass", "budget_ms": 100}),
    ];
    spec.runner_capabilities.step_hooks = crate::fetch_plan::plan::StepHooks {
        post_tool: true,
        ..Default::default()
    };
    assert_eq!(build_plan(&spec), Err(PlanError::RunnerDoesNotDeclareHooks));
    spec.runner_capabilities.step_hooks.pre_user = true;
    assert!(build_plan(&spec).is_ok());
}

#[test]
fn session_specs_keep_magic_context_head_only_without_compaction_when_gate_closed() {
    let manifests = Manifests {
        context_provider: Some(context_manifest(vec![ComposedTool::new("ctx_memory", &[])])),
        ..Manifests::default()
    };
    for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
        let plan = build_plan(&session_spec(
            kind,
            worker_role_item("mason"),
            &manifests,
            RunnerCapabilities::default(),
        ))
        .unwrap()
        .value;
        assert!(plan.get("compaction_item").is_none());
        assert!(plan["composition"].get("compaction").is_none());
        let included = plan["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["provider"] == MAGIC_CONTEXT_PROVIDER);
        assert_eq!(included, kind == SessionKind::Head);
    }
}

#[test]
fn session_builders_never_emit_aliases_or_compaction_when_gate_closed() {
    let manifests = Manifests {
        aft: Some(vec![ComposedTool::new("read", &[])]),
        context_provider: Some(context_manifest(vec![ComposedTool::new("ctx_search", &[])])),
        ..Manifests::default()
    };
    let model = opus();
    assert_eq!(head_persona_item(&model).preset.as_deref(), Some("head"));
    assert_eq!(worker_role_item("mason").preset.as_deref(), Some("worker"));
    for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
        let text = if kind == SessionKind::Head {
            head_persona_item(&model)
        } else {
            worker_role_item("mason")
        };
        let plan = build_plan(&session_spec(
            kind,
            text,
            &manifests,
            RunnerCapabilities::default(),
        ))
        .unwrap()
        .value;
        for list in ["tool_items", "system_text_items"] {
            for item in plan[list].as_array().unwrap() {
                assert_eq!(item["preset"], kind.role_preset(), "{kind:?}: {list}");
            }
        }
        assert!(plan.get("compaction_item").is_none());
        assert!(plan["composition"].get("compaction").is_none());
        assert_eq!(plan["step_transform_items"], json!([]));
        let has_magic_context = ["tool_items", "system_text_items"].into_iter().any(|list| {
            plan[list]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["provider"] == MAGIC_CONTEXT_PROVIDER)
        });
        assert_eq!(has_magic_context, kind == SessionKind::Head, "{kind:?}");
    }
}

#[test]
fn core_worker_manifest_serves_ask_and_no_web_search() {
    let tools = crate::fetch_plan::production::core_manifest(&[], SessionKind::Worker).unwrap();
    let names: Vec<&str> = tools.iter().map(|tool| tool.name.as_str()).collect();
    assert_eq!(
        names,
        vec!["ask", "notify", "knowhow", "sidekick"],
        "core worker helpers do not require Cerebellum"
    );
    let head = crate::fetch_plan::production::core_manifest(&[], SessionKind::Head).unwrap();
    let head: Vec<&str> = head.iter().map(|tool| tool.name.as_str()).collect();
    assert_eq!(
        head,
        vec!["sidekick"],
        "a head's core item excludes web_search and keeps core's sidekick"
    );
    cortexkit_role_tool_provider::check_capability_tag(crate::forwarding_provider::ASK_CAPABILITY)
        .expect("ask's capability tag is a valid namespaced tag");
}

// ----- the manifest cache -----

#[derive(Default)]
pub(crate) struct FakeProviders {
    /// module -> the tools its catalog answers with now.
    tools: Mutex<std::collections::HashMap<String, Vec<&'static str>>>,
    calls: Mutex<Vec<(String, Value)>>,
    /// Modules that never answer.
    silent: Mutex<Vec<String>>,
    describe_error: Mutex<Option<PreflightError>>,
    describe_silent: Mutex<bool>,
    /// Whether a served `bash` tool's input schema declares `runon`.
    bash_runon: Mutex<bool>,
}

#[tokio::test]
async fn worker_plan_refresh_production_carries_fingerprints_outside_wire_identity() {
    let scratch = prefrontal_test_support::ScratchDir::new("worker-refresh-fingerprint");
    let fake = Arc::new(FakeProviders::default());
    fake.serve("aft", vec!["bash", "read"]);
    let spec = crate::fetch_plan::production::compose_session_with_worker_params(
        "broca",
        &preflighter(&fake),
        &[json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}})],
        scratch.path(),
        SessionKind::Worker,
        worker_role_item("mason"),
        RunnerCapabilities::default(),
        false,
        None,
        false,
        None,
    )
    .await
    .unwrap();
    let plan = build_plan(&spec).unwrap();
    assert_eq!(
        plan.provider_fingerprints["aft"].catalog_digest,
        "d-bash,read"
    );
    assert_eq!(
        plan.provider_fingerprints["aft"].generation,
        Some(json!("g"))
    );
    assert!(plan.provider_fingerprints.contains_key(CORE_PROVIDER));
    let mut without_fingerprints = spec.clone();
    without_fingerprints.provider_fingerprints.clear();
    assert_eq!(
        plan.identity,
        build_plan(&without_fingerprints).unwrap().identity
    );
}

impl FakeProviders {
    pub(crate) fn serve(&self, module: &str, tools: Vec<&'static str>) {
        self.tools.lock().unwrap().insert(module.into(), tools);
    }
    fn calls(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

impl PreflightPort for FakeProviders {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        _cwd: &'a Path,
        request: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push((module.into(), request.clone()));
            if self
                .silent
                .lock()
                .unwrap()
                .iter()
                .any(|silent| silent == module)
            {
                std::future::pending::<()>().await;
            }
            let tools = self
                .tools
                .lock()
                .unwrap()
                .get(module)
                .cloned()
                .unwrap_or_default();
            let bash_runon = *self.bash_runon.lock().unwrap();
            Ok(crate::fetch_plan::synthetic_role_catalog(
                json!({
                    "generation": "g",
                    "catalog_digest": format!("d-{}", tools.join(",")),
                    "tools": tools.iter().map(|name| fake_catalog_tool(name, bash_runon)).collect::<Vec<_>>(),
                }),
                &request,
            ))
        })
    }

    fn describe<'a>(
        &'a self,
        _module: &'a str,
        _cwd: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if *self.describe_silent.lock().unwrap() {
                std::future::pending::<()>().await;
            }
            if let Some(error) = self.describe_error.lock().unwrap().clone() {
                return Err(error);
            }
            Ok(
                json!({"majors": [{"version": "tool-provider/v1", "ops": ["role.describe", "tool.catalog"], "stability": "alpha"}], "implementation_version":"test", "capabilities": []}),
            )
        })
    }
}

pub(crate) fn preflighter(fake: &Arc<FakeProviders>) -> Preflighter<Arc<FakeProviders>> {
    Preflighter::new(
        Arc::new(ManifestCache::new()),
        Arc::clone(fake),
        "machine-1",
    )
    .with_deadline(Duration::from_millis(200))
}

/// One served catalog entry. `bash` is a shell tool whose schema declares `runon`
/// only when `bash_runon` is set; names starting with `ctx_` carry
/// `magic-context:notes/v1`, and every other name `code.read/v1`.
fn fake_catalog_tool(name: &str, bash_runon: bool) -> Value {
    if name == "bash" {
        let mut properties = json!({"command": {"type": "string"}});
        if bash_runon {
            properties["runon"] = json!({"type": "string"});
        }
        return json!({
            "name": name,
            "capabilities": [crate::fetch_plan::preflight::SHELL_EXEC_CAPABILITY],
            "input_schema": {"type": "object", "properties": properties},
        });
    }
    json!({"name": name, "capabilities": [if name.starts_with("ctx_") { "magic-context:notes/v1" } else { "code.read/v1" }]})
}

/// Remote runs follow the shell schema the provider actually serves, never core's
/// remote-execution setting: the setting can be on while the served `bash` lacks
/// `runon`, and only a served `runon` turns the flag on.
#[tokio::test]
async fn shell_runon_is_read_from_the_served_schema_not_the_remote_exec_setting() {
    let policy = crate::remote_exec_policy::RemoteExecPolicy {
        enabled: Some(true),
        default_demand: Some("linux".into()),
    };
    let params =
        crate::remote_workspaces::worker_params(SessionKind::Worker.aft_params(), &policy, &[]);
    for served_runon in [false, true] {
        let scratch = prefrontal_test_support::ScratchDir::new("shell-runon-plan");
        let fake = Arc::new(FakeProviders::default());
        fake.serve("aft", vec!["bash", "read"]);
        *fake.bash_runon.lock().unwrap() = served_runon;
        let spec = crate::fetch_plan::production::compose_session_with_worker_params(
            "broca",
            &preflighter(&fake),
            &[json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}})],
            scratch.path(),
            SessionKind::Worker,
            worker_role_item("mason"),
            RunnerCapabilities::default(),
            false,
            Some(params.clone()),
            false,
            None,
        )
        .await
        .unwrap();
        let built = build_plan(&spec).unwrap();
        let aft = built.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "aft")
            .unwrap();
        assert_eq!(aft["params"]["remote_exec"]["enabled"], json!(true));
        assert_eq!(
            spec.shell_takes_runon, served_runon,
            "served runon: {served_runon}"
        );
        // The plan itself carries no schema, so both plans have the same bytes.
        assert!(!serde_json::to_string(&built.value)
            .unwrap()
            .contains("runon"));
    }
}

#[test]
fn only_a_shell_tool_schema_with_runon_counts() {
    let manifest = |tools: Value| {
        crate::fetch_plan::preflight::manifest_from_answer("aft", &json!({"tools": tools})).unwrap()
    };
    let runon = json!({"type": "object", "properties": {"runon": {"type": "string"}}});
    let plain = json!({"type": "object", "properties": {"command": {"type": "string"}}});
    assert!(manifest(json!([
        {"name": "read", "capabilities": ["code.read/v1"], "input_schema": plain},
        {"name": "bash", "capabilities": ["shell.exec/v1"], "input_schema": runon},
    ]))
    .shell_takes_runon());
    assert!(manifest(json!([
        {"name": "bash", "capabilities": ["shell.exec/v1"], "schema": runon},
    ]))
    .shell_takes_runon());
    assert!(!manifest(json!([
        {"name": "bash", "capabilities": ["shell.exec/v1"], "input_schema": plain},
        {"name": "other", "capabilities": ["code.read/v1"], "input_schema": runon},
    ]))
    .shell_takes_runon());
    assert!(
        !manifest(json!([{"name": "bash", "capabilities": ["shell.exec/v1"]}])).shell_takes_runon()
    );
}

#[test]
fn shell_runon_pairs_capabilities_and_catalog_schemas_by_name() {
    let runon = json!({"type": "object", "properties": {"runon": {"type": "string"}}});
    let plain = json!({"type": "object", "properties": {"command": {"type": "string"}}});
    let mut manifest = crate::fetch_plan::preflight::manifest_from_answer(
        "aft",
        &json!({"tools": [
            {"name": "read", "capabilities": ["code.read/v1"], "input_schema": plain},
            {"name": "bash", "capabilities": ["shell.exec/v1"], "input_schema": runon},
        ]}),
    )
    .unwrap();
    manifest.tools.reverse();
    assert!(
        manifest.shell_takes_runon(),
        "reordered tools keep bash's schema"
    );
    manifest.tools.retain(|tool| tool.name == "bash");
    assert!(
        manifest.shell_takes_runon(),
        "filtered tools keep bash's schema"
    );
    manifest.catalog_tools[0]["input_schema"] = runon;
    manifest.catalog_tools[1]["input_schema"] = plain;
    assert!(
        !manifest.shell_takes_runon(),
        "read's runon is not bash's capability"
    );
    manifest.catalog_tools.retain(|tool| tool["name"] != "bash");
    assert!(
        !manifest.shell_takes_runon(),
        "missing shell schemas cannot borrow another tool's"
    );
}

#[derive(Default)]
struct LoadedProviders {
    active: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
    calls: std::sync::atomic::AtomicUsize,
}

impl LoadedProviders {
    async fn answer(&self, answer: Value) -> Result<Value, PreflightError> {
        use std::sync::atomic::Ordering::SeqCst;
        self.calls.fetch_add(1, SeqCst);
        let active = self.active.fetch_add(1, SeqCst) + 1;
        self.peak.fetch_max(active, SeqCst);
        tokio::time::sleep(Duration::from_millis(2500)).await;
        self.active.fetch_sub(1, SeqCst);
        Ok(answer)
    }
}

impl PreflightPort for LoadedProviders {
    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(self.answer(json!({"tools": [{"name": "read"}]})))
    }
    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(
            self.answer(
                json!({"majors": [{"version": "tool-provider/v1", "ops": ["role.describe", "tool.catalog"], "stability": "alpha"}], "implementation_version":"test"}),
            ),
        )
    }
}

#[tokio::test(start_paused = true)]
async fn burst_preflights_queue_before_starting_the_call_deadline() {
    use std::sync::atomic::Ordering::SeqCst;
    let fake = Arc::new(LoadedProviders::default());
    let preflighter = Arc::new(Preflighter::new(
        Arc::new(ManifestCache::new()),
        Arc::clone(&fake),
        "machine",
    ));
    let started = tokio::time::Instant::now();
    let mut launches = tokio::task::JoinSet::new();
    for launch in 0..22 {
        let preflighter = Arc::clone(&preflighter);
        launches.spawn(async move {
            let cwd = std::path::PathBuf::from(format!("/project-{launch}"));
            preflighter
                .manifest("aft", &cwd, "worker", &Map::new(), false)
                .await
        });
    }
    while let Some(result) = launches.join_next().await {
        assert_eq!(result.unwrap().unwrap().tools[0].name, "read");
    }
    assert_eq!(fake.calls.load(SeqCst), 22);
    assert_eq!(fake.peak.load(SeqCst), 4);
    assert_eq!(started.elapsed(), Duration::from_secs(15));
    eprintln!(
        "burst: 22 calls, peak=4, 6 waves, 15000 ms virtual elapsed, last wave queued 12500 ms"
    );
}

#[tokio::test(start_paused = true)]
async fn burst_describe_discovery_uses_the_same_preflight_gate() {
    use std::sync::atomic::Ordering::SeqCst;
    let fake = Arc::new(LoadedProviders::default());
    let preflighter = Arc::new(Preflighter::new(
        Arc::new(ManifestCache::new()),
        Arc::clone(&fake),
        "machine",
    ));
    let mut launches = tokio::task::JoinSet::new();
    for launch in 0..22 {
        let preflighter = Arc::clone(&preflighter);
        launches.spawn(async move {
            let module = format!("provider-{launch}");
            let modules = vec![
                json!({"module_id": module, "capabilities": {"provides": ["tool-provider/v1"]}}),
            ];
            preflighter
                .discover(&modules, &module, Path::new("/project"))
                .await
        });
    }
    while let Some(result) = launches.join_next().await {
        assert!(result.unwrap().unwrap());
    }
    assert_eq!(fake.calls.load(SeqCst), 22);
    assert_eq!(fake.peak.load(SeqCst), 4);
}

#[tokio::test]
async fn resolved_remote_config_layers_reach_frozen_plan_unchanged() {
    // Hosts exercise these same layer vectors through their file loaders. Core
    // receives only the resolved flat policy, not the user/project provenance.
    let cases: Value = serde_json::from_slice(&read(
        &vectors()
            .parent()
            .unwrap()
            .join("remote-exec-config-v1.json"),
    ))
    .unwrap();
    let scratch = prefrontal_test_support::ScratchDir::new("resolved-remote-plan");
    let fake = Arc::new(FakeProviders::default());
    fake.serve("aft", vec!["read"]);
    let preflighter = preflighter(&fake);
    for case in cases["cases"].as_array().unwrap() {
        let expected = &case["resolved"];
        let supplied = if expected.is_null() {
            json!({})
        } else {
            json!({"remote_exec": expected})
        };
        let config = crate::module_config::ModuleConfig::from_value(Some(&supplied)).unwrap();
        let params = config.remote_exec.as_ref().map(|policy| {
            crate::remote_workspaces::worker_params(SessionKind::Worker.aft_params(), policy, &[])
        });
        let spec = crate::fetch_plan::production::compose_session_with_worker_params(
            "broca",
            &preflighter,
            &[json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}})],
            scratch.path(),
            SessionKind::Worker,
            worker_role_item("mason"),
            RunnerCapabilities::default(),
            false,
            params,
            false,
            None,
        )
        .await
        .unwrap();
        let built = build_plan(&spec).unwrap();
        let aft = built.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["provider"] == "aft")
            .unwrap();
        assert_eq!(
            aft["params"].get("remote_exec"),
            (!expected.is_null()).then_some(expected),
            "{}",
            case["name"]
        );
        assert_eq!(build_plan(&spec).unwrap().identity, built.identity);
    }
}

#[tokio::test]
async fn production_worker_preflight_and_frozen_plan_keep_policy_after_config_edit() {
    let scratch = prefrontal_test_support::ScratchDir::new("worker-policy-plan");
    let fake = Arc::new(FakeProviders::default());
    fake.serve("aft", vec!["read"]);
    let preflighter = preflighter(&fake);
    let policy = crate::remote_exec_policy::RemoteExecPolicy {
        enabled: Some(true),
        default_demand: Some("linux".into()),
    };
    let params = crate::remote_workspaces::worker_params(
        SessionKind::Worker.aft_params(),
        &policy,
        &["/sibling".into()],
    );
    let spec = crate::fetch_plan::production::compose_session_with_worker_params(
        "broca",
        &preflighter,
        &[json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}})],
        scratch.path(),
        SessionKind::Worker,
        worker_role_item("mason"),
        RunnerCapabilities::default(),
        false,
        Some(params.clone()),
        false,
        None,
    )
    .await
    .unwrap();
    let calls = fake.calls.lock().unwrap();
    // Discovery first asks for the default catalog; the repository provider
    // is then preflighted with the worker policy the frozen plan carries.
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].1, json!({"params":{}}));
    assert_eq!(calls[1].1, json!({"preset":"worker", "params":params}));
    drop(calls);
    let built = build_plan(&spec).unwrap();
    let aft = built.value["tool_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == "aft")
        .unwrap();
    assert_eq!(aft["params"], params);
    assert_eq!(
        aft["params"]["remote_exec"],
        json!({"enabled":true,"default_demand":"linux"})
    );
    std::fs::create_dir_all(scratch.path().join(".cortexkit")).unwrap();
    std::fs::write(
        scratch.path().join(".cortexkit/prefrontal.jsonc"),
        r#"{"remote_exec":{"enabled":false}}"#,
    )
    .unwrap();
    assert_eq!(build_plan(&spec).unwrap().identity, built.identity);
    assert_eq!(aft["params"]["remote_exec"]["enabled"], true);
}

#[tokio::test]
async fn production_specs_only_include_magic_context_for_heads_without_compaction() {
    let fake = Arc::new(FakeProviders::default());
    fake.serve("aft", vec!["read"]);
    fake.serve(
        "magic-context",
        vec!["ctx_memory", "ctx_note", "ctx_search"],
    );
    let modules = [
        json!({"module_id": "aft", "capabilities": {"provides": ["tool-provider/v1"]}}),
        json!({"module_id": "magic-context", "capabilities": {"provides": ["tool-provider/v1", "compaction-provider/v2"]}}),
    ];
    let preflighter = preflighter(&fake);
    for kind in [SessionKind::Head, SessionKind::Worker, SessionKind::Reader] {
        let text = if kind == SessionKind::Head {
            head_persona_item(&opus())
        } else {
            worker_role_item("mason")
        };
        let spec = crate::fetch_plan::production::compose_session(
            "broca",
            &preflighter,
            &modules,
            Path::new("/project"),
            kind,
            text,
            RunnerCapabilities::default(),
            false,
        )
        .await
        .unwrap();
        // The worker compaction opt-in never compacts a head: only the
        // runner-hosted adopt path passes a compaction gate, and this path
        // passes none.
        if kind == SessionKind::Head {
            let hosted = crate::fetch_plan::production::compose_session_with_worker_params(
                "broca",
                &preflighter,
                &modules,
                Path::new("/project"),
                kind,
                head_persona_item(&opus()),
                RunnerCapabilities::default(),
                false,
                None,
                true,
                None,
            )
            .await
            .unwrap();
            let built = build_plan(&hosted).unwrap();
            assert!(built.value.get("compaction_item").is_none());
            assert!(built.value["composition"].get("compaction").is_none());
        }
        let mc = spec
            .tool_items
            .iter()
            .find(|item| item.item.provider == MAGIC_CONTEXT_PROVIDER);
        let built = build_plan(&spec).unwrap();
        assert!(built.value.get("compaction_item").is_none());
        assert!(built.value["composition"].get("compaction").is_none());
        for list in ["tool_items", "system_text_items"] {
            for item in built.value[list].as_array().unwrap() {
                assert!(item.get("optional").is_none(), "essential provider: {item}");
            }
        }
        if kind == SessionKind::Head {
            let mc = mc.expect("head spec includes Magic Context");
            assert_eq!(mc.item.preset.as_deref(), Some(kind.role_preset()));
            assert_eq!(
                mc.tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect::<Vec<_>>(),
                ["ctx_memory", "ctx_note", "ctx_search"]
            );
        } else {
            assert!(mc.is_none(), "{kind:?} spec has no Magic Context tool item");
            assert!(spec
                .system_text_items
                .iter()
                .all(|item| item.provider != MAGIC_CONTEXT_PROVIDER));
        }
    }
    let calls = fake.calls.lock().unwrap();
    let presets: Vec<&str> = calls
        .iter()
        .filter(|(module, _)| module == MAGIC_CONTEXT_PROVIDER)
        .filter_map(|(_, request)| request["preset"].as_str())
        .collect();
    assert_eq!(presets, ["head", "worker", "reader"]);
}

pub(crate) fn names(manifest: &Manifest) -> Vec<&str> {
    manifest
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect()
}

pub(crate) fn position(seq: u64) -> SpawnPosition {
    SpawnPosition {
        daemon_incarnation: "inc-1".into(),
        seq,
    }
}

#[tokio::test]
async fn a_cached_manifest_is_served_without_another_preflight() {
    let fake = Arc::new(FakeProviders::default());
    fake.serve("aft", vec!["read"]);
    let preflighter = preflighter(&fake);
    let cwd = Path::new("/p");
    let params = Map::new();
    preflighter
        .manifest("aft", cwd, "worker", &params, false)
        .await
        .unwrap();
    preflighter
        .manifest("aft", cwd, "worker", &params, false)
        .await
        .unwrap();
    assert_eq!(fake.calls(), 1);
    // Another preset, cwd or params is another key.
    preflighter
        .manifest("aft", Path::new("/q"), "worker", &params, false)
        .await
        .unwrap();
    assert_eq!(fake.calls(), 2);
    // A preflight carries no composition.
    assert!(fake.calls.lock().unwrap()[0].1.get("composition").is_none());
}

#[tokio::test]
async fn a_respawned_provider_with_a_changed_catalog_is_preflighted_again() {
    let fake = Arc::new(FakeProviders::default());
    fake.serve("aft", vec!["read"]);
    let preflighter = preflighter(&fake);
    let cwd = Path::new("/p");
    let params = Map::new();
    preflighter.cache.resume_from(Some(position(10)));
    let first = preflighter
        .manifest("aft", cwd, "worker", &params, false)
        .await
        .unwrap();
    assert_eq!(names(&first), vec!["read"]);

    // AFT restarts with another catalog; the spawn stream reports it.
    fake.serve("aft", vec!["read", "write"]);
    preflighter
        .cache
        .observe_spawn_event(position(11), "aft", true);
    let second = preflighter
        .manifest("aft", cwd, "worker", &params, false)
        .await
        .unwrap();
    assert_eq!(
        names(&second),
        vec!["read", "write"],
        "a fresh preflight after the respawn"
    );
    assert_eq!(fake.calls(), 2);

    // Another module's spawn leaves AFT's manifest current.
    preflighter
        .cache
        .observe_spawn_event(position(12), "plexus", true);
    preflighter
        .manifest("aft", cwd, "worker", &params, false)
        .await
        .unwrap();
    assert_eq!(fake.calls(), 2);
}

#[tokio::test]
async fn a_gap_in_the_spawn_cursor_drops_every_manifest() {
    let fake = Arc::new(FakeProviders::default());
    fake.serve("aft", vec!["read"]);
    fake.serve("magic-context", vec!["ctx_search"]);
    let preflighter = preflighter(&fake);
    let cwd = Path::new("/p");
    let params = Map::new();
    preflighter.cache.resume_from(Some(position(1)));
    preflighter
        .manifest("aft", cwd, "w", &params, false)
        .await
        .unwrap();
    preflighter
        .manifest("magic-context", cwd, "w", &params, false)
        .await
        .unwrap();
    assert_eq!(fake.calls(), 2);
    // Seq 2 never arrived: spawns may have been missed.
    preflighter
        .cache
        .observe_spawn_event(position(3), "plexus", false);
    preflighter
        .manifest("aft", cwd, "w", &params, false)
        .await
        .unwrap();
    preflighter
        .manifest("magic-context", cwd, "w", &params, false)
        .await
        .unwrap();
    assert_eq!(fake.calls(), 4);
    // Another daemon incarnation is a gap too.
    preflighter.cache.observe_spawn_event(
        SpawnPosition {
            daemon_incarnation: "inc-2".into(),
            seq: 4,
        },
        "plexus",
        false,
    );
    preflighter
        .manifest("aft", cwd, "w", &params, false)
        .await
        .unwrap();
    assert_eq!(fake.calls(), 5);
}

#[tokio::test]
async fn a_preflight_timeout_keeps_the_last_manifest_and_never_waits_past_the_deadline() {
    let fake = Arc::new(FakeProviders::default());
    fake.serve("aft", vec!["read"]);
    let preflighter = preflighter(&fake);
    let cwd = Path::new("/p");
    let params = Map::new();
    preflighter.cache.resume_from(Some(position(1)));
    preflighter
        .manifest("aft", cwd, "w", &params, false)
        .await
        .unwrap();
    preflighter
        .cache
        .observe_spawn_event(position(2), "aft", true);
    fake.silent.lock().unwrap().push("aft".into());
    let started = std::time::Instant::now();
    let kept = preflighter
        .manifest("aft", cwd, "w", &params, false)
        .await
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "bounded by the deadline"
    );
    assert_eq!(names(&kept), vec!["read"], "the last manifest");

    // With nothing cached, a timeout is a named error.
    let error = preflighter
        .manifest("aft", Path::new("/never"), "w", &params, false)
        .await
        .unwrap_err();
    assert_eq!(error.code(), "preflight_timeout");
}

#[tokio::test]
async fn runner_head_required_fetches_keep_complete_cached_tools_and_text_after_a_timeout() {
    for system_text in [false, true] {
        let fake = Arc::new(FakeProviders::default());
        fake.serve("aft", vec!["read"]);
        let preflighter = preflighter(&fake).with_required_fetches(true);
        let cwd = Path::new("/p");
        let fetch = || async {
            if system_text {
                preflighter.text_manifest("aft", cwd, "head", false).await
            } else {
                preflighter
                    .manifest("aft", cwd, "head", &Map::new(), false)
                    .await
            }
        };
        preflighter.cache.resume_from(Some(position(1)));
        fetch().await.unwrap();
        preflighter
            .cache
            .observe_spawn_event(position(2), "aft", true);
        fake.silent.lock().unwrap().push("aft".into());
        assert_eq!(names(&fetch().await.unwrap()), vec!["read"]);
        assert_eq!(preflighter.unavailable_provider(), None);
    }
}

#[tokio::test]
async fn discovery_needs_the_catalog_claim() {
    let fake = Arc::new(FakeProviders::default());
    let preflighter = preflighter(&fake);
    let claiming =
        [json!({"module_id": "aft", "capabilities": {"provides": ["tool-provider/v1"]}})];
    let silent = [json!({"module_id": "aft", "capabilities": {"provides": []}})];
    assert!(preflighter
        .discover(&claiming, "aft", Path::new("/p"))
        .await
        .unwrap());
    assert!(!preflighter
        .discover(&silent, "aft", Path::new("/p"))
        .await
        .unwrap());
    assert!(!preflighter
        .discover(&claiming, "magic-context", Path::new("/p"))
        .await
        .unwrap());
}

#[tokio::test]
async fn preflight_discovery_refused_describe_returns_the_logged_reason() {
    let fake = Arc::new(FakeProviders::default());
    *fake.describe_error.lock().unwrap() = Some(PreflightError::Refused {
        module: "aft".into(),
        code: "invalid_request".into(),
        message: "unsupported harness namespace".into(),
        temporary: None,
    });
    let preflighter = preflighter(&fake);
    let claiming = [json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}})];
    let reason = preflighter
        .discover(&claiming, "aft", Path::new("/p"))
        .await
        .unwrap_err();
    assert_eq!(reason.code(), "invalid_request");
    assert_eq!(
        reason.to_string(),
        "aft refused its preflight: invalid_request: unsupported harness namespace"
    );
    assert!(!preflighter.cache.is_verified("aft"));
}

#[tokio::test(start_paused = true)]
async fn preflight_discovery_deadline_is_a_timeout_not_a_missing_provider() {
    let fake = Arc::new(FakeProviders::default());
    *fake.describe_silent.lock().unwrap() = true;
    let preflighter = preflighter(&fake).with_deadline(Duration::from_millis(1));
    let claiming = [json!({"module_id":"aft","capabilities":{"provides":["tool-provider/v1"]}})];
    let error = crate::fetch_plan::production::compose_session(
        "broca",
        &preflighter,
        &claiming,
        Path::new("/p"),
        SessionKind::Worker,
        worker_role_item("mason"),
        RunnerCapabilities::default(),
        false,
    )
    .await
    .unwrap_err();
    // Launch composition now retries unavailable discovery. Exhaustion must
    // retain the timeout cause rather than claim the provider was absent.
    let crate::fetch_plan::production::ComposeError::Preflight(PreflightError::RetryExhausted {
        last_cause,
        elapsed_ms,
        ..
    }) = error
    else {
        panic!("expected bounded discovery retries")
    };
    assert_eq!(elapsed_ms, 75000);
    assert_eq!(
        *last_cause,
        PreflightError::Timeout {
            module: "aft".into(),
            stage: "role.describe",
            elapsed_ms: 1
        }
    );
}

#[tokio::test]
async fn preflight_compose_uses_worktree_scope_for_catalog_and_describe_not_data_home() {
    const WORKTREE: &str = prefrontal_test_support::test_absolute_path!("/project/worktrees/mason");
    const DATA_HOME: &str = prefrontal_test_support::test_absolute_path!("/ck-data");
    let calls = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&calls);
    let stamp = subc_protocol::scope::ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        "0123456789abcdef0123456789abcdef",
        7,
        subc_protocol::scope::ScopeKind::Worker,
    )
    .with_workdir(Some(WORKTREE.into()))
    .with_project_id(Some("pj-worker".into()));
    let mut port = crate::fetch_plan::production::SubcPreflightPort::new(
        prefrontal_test_support::test_absolute_path!("/ck-data/run/connection.json"),
    )
    .with_head_scope(crate::flow_relay::HeadScope {
        agent_id: "worker-agent".into(),
        session_id: "alfonso:worker-mason".into(),
        harness: "broca".into(),
        scope_ref: stamp.scope_ref.clone(),
        scope_epoch: stamp.scope_epoch,
        attributes: stamp.attributes.clone(),
    });
    port.test_scoped_call = Some(Box::new(move |identity, selector, name, arguments| {
        captured.lock().unwrap().push((
            name.to_string(),
            serde_json::to_value(identity).unwrap(),
            selector.cloned(),
        ));
        match name {
            "role.describe" => {
                json!({"majors": [{"version": "tool-provider/v1", "ops": ["role.describe", "tool.catalog"], "stability": "alpha"}], "implementation_version":"test"})
            }
            "tool.catalog" => crate::fetch_plan::synthetic_role_catalog(
                json!({"tools": [{"name": "read", "capabilities": ["code.read/v1"]}]}),
                arguments,
            ),
            _ => panic!("unexpected preflight: {name}"),
        }
    }));
    let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "machine");
    let cwd = Path::new(WORKTREE);
    crate::fetch_plan::production::compose_session_with_worker_params(
        "broca",
        &preflighter,
        &[json!({"module_id": "aft", "capabilities": {"provides": ["tool-provider/v1"]}})],
        cwd,
        SessionKind::Worker,
        worker_role_item("mason"),
        RunnerCapabilities::default(),
        false,
        None,
        false,
        None,
    )
    .await
    .unwrap();
    let calls = calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(name, _, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["role.describe", "tool.catalog", "tool.catalog"]
    );
    // Both catalog probes and plan requests select the worker's scope. Its
    // folder is the worktree, never the daemon's data folder.
    for (_, identity, selector) in calls.iter() {
        assert_eq!(identity["harness"], "runner");
        assert!(identity.get("project_root").is_none());
        assert_eq!(identity["session"], "alfonso:worker-mason");
        let selector = selector
            .as_ref()
            .expect("preflight must not lose its owning worktree scope");
        assert_eq!(selector.scope_ref, stamp.scope_ref);
        assert_eq!(selector.scope_epoch, Some(stamp.scope_epoch));
        assert_eq!(selector.owner, stamp.owner);
        assert_eq!(stamp.workdir.as_deref(), Some(WORKTREE));
        assert_ne!(stamp.workdir.as_deref(), Some(DATA_HOME));
    }
}

#[tokio::test]
async fn preflight_catalog_cache_is_project_local_and_respawns_invalidate_all_roots() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let cache = Arc::new(ManifestCache::new());
    let one = prefrontal_test_support::test_absolute_path!("/project/one");
    let two = prefrontal_test_support::test_absolute_path!("/project/two");
    let projects = [
        (one, "11111111111111111111111111111111", "edit"),
        (two, "22222222222222222222222222222222", "read"),
    ];
    let preflighters: Vec<_> = projects
        .iter()
        .map(|&(root, scope_ref, tool)| {
            let captured = Arc::clone(&calls);
            let mut port = crate::fetch_plan::production::SubcPreflightPort::new(
                "/ck-data/run/connection.json",
            )
            .with_head_scope(crate::flow_relay::HeadScope {
                agent_id: root.into(),
                session_id: format!("alfonso:{scope_ref}"),
                harness: "broca".into(),
                scope_ref: scope_ref.into(),
                scope_epoch: 7,
                attributes: subc_protocol::scope::ScopeAttributes::default(),
            });
            port.test_scoped_call = Some(Box::new(move |_, selector, _, _| {
                assert_eq!(
                    selector.expect("project catalog must be scoped").scope_ref,
                    scope_ref
                );
                captured.lock().unwrap().push(root.to_string());
                json!({"tools": [{"name":tool}]})
            }));
            Preflighter::new(Arc::clone(&cache), port, "machine")
        })
        .collect();
    cache.resume_from(Some(position(1)));
    for _ in 0..2 {
        for ((root, _, expected), preflighter) in projects.iter().zip(&preflighters) {
            let manifest = preflighter
                .manifest("aft", Path::new(root), "worker", &Map::new(), false)
                .await
                .unwrap();
            assert_eq!(names(&manifest), [*expected]);
        }
    }
    assert_eq!(
        calls.lock().unwrap().len(),
        2,
        "different project policies never share a catalog entry"
    );
    cache.observe_spawn_event(position(2), "aft", true);
    for ((root, _, _), preflighter) in projects.iter().zip(&preflighters) {
        preflighter
            .manifest("aft", Path::new(root), "worker", &Map::new(), false)
            .await
            .unwrap();
    }
    assert_eq!(*calls.lock().unwrap(), [one, two, one, two]);
}

#[test]
fn preflight_diagnostics_bound_multibyte_replies() {
    let message = "é".repeat(500);
    let bounded = crate::fetch_plan::preflight::bounded_diagnostic(&message);
    assert_eq!(bounded.chars().count(), 401);
    assert!(bounded.ends_with('…'));
    assert_eq!(
        crate::fetch_plan::preflight::bounded_diagnostic("short"),
        "short"
    );
}

// ----- the persona check -----

fn spec_with(tools: &[(&str, &str, &[&str])]) -> PlanSpec {
    let mut spec = PlanSpec::default();
    for (provider, name, tags) in tools {
        match spec
            .tool_items
            .iter_mut()
            .find(|item| item.item.provider == *provider)
        {
            Some(item) => item.tools.push(ComposedTool::new(*name, tags)),
            None => spec.tool_items.push(ToolItem {
                item: PlanItem::new(*provider, "p", json!({})),
                tools: vec![ComposedTool::new(*name, tags)],
            }),
        }
    }
    spec
}

fn capability(name: &str) -> PersonaRequirement {
    PersonaRequirement::HarnessCapability {
        name: name.into(),
        install: None,
    }
}

#[test]
fn a_strict_persona_missing_a_capability_is_refused_naming_it() {
    let spec = spec_with(&[("aft", "read", &["code.read/v1"])]);
    let refusal = persona_check::check(
        &[capability("code.read/v1"), capability("code.outline/v1")],
        &spec,
        Strictness::Strict,
    )
    .unwrap_err();
    assert_eq!(refusal.missing, vec!["code.outline/v1".to_string()]);
    assert_eq!(refusal.code(), "persona_requirement_missing");
    assert!(refusal.to_string().contains("code.outline/v1"));
    persona_check::check(&[capability("code.outline/v1")], &spec, Strictness::Lenient)
        .expect("a lenient persona runs without it");
}

#[test]
fn capabilities_match_unpinned_pinned_and_by_tool_name() {
    let spec = spec_with(&[
        ("aft", "outline", &["code.outline/v1"]),
        ("plexus", "web_search", &["plexus:web.search/v1"]),
    ]);
    let ok =
        |name: &str| persona_check::check(&[capability(name)], &spec, Strictness::Strict).is_ok();
    assert!(ok("code.outline/v1"), "unpinned, bare tag");
    assert!(ok("web.search/v1"), "unpinned matches a namespaced tag");
    assert!(ok("aft:code.outline/v1"), "pinned to the serving module");
    assert!(
        !ok("cerebellum:code.outline/v1"),
        "pinned to another module"
    );
    assert!(ok("plexus:web.search/v1"), "pinned and namespaced");
    assert!(ok("web_search"), "a bare tool name");
    assert!(!ok("bash"));
    // Host requirements are not composition facts.
    let host = PersonaRequirement::Binary {
        name: "git".into(),
        range: ">=2".into(),
        install: None,
    };
    assert!(persona_check::check(&[host], &spec, Strictness::Strict).is_ok());
}

// ----- the runner gate and the first send -----

#[test]
fn plans_are_sent_only_to_a_runner_declaring_the_plans_group() {
    let describe = |ops: Value, capabilities: Value| json!({"majors": [{"version": "llm-runner/v1", "ops": ops, "stability": "alpha"}], "capabilities": capabilities});
    assert!(describe_advertises_plans(&describe(
        json!(["session.send", "session.baseline"]),
        json!(["steer", "plans"])
    )));
    assert!(!describe_advertises_plans(&describe(
        json!(["session.send", "session.baseline"]),
        json!(["steer"])
    )));
    assert!(!describe_advertises_plans(&describe(
        json!(["session.send"]),
        json!(["plans"])
    )));
    assert!(!describe_advertises_plans(
        &json!({"capabilities": ["plans"]})
    ));
    // `role_describe.llm_runner.5262544.json` includes compaction and `session.baseline`, but
    // not `plans`, so this test checks that Core does not infer plan support from those
    // capabilities alone. The Broca 5093619 golden explicitly advertises plans and cannot
    // cover that negative case.
    let fixture: Value = serde_json::from_slice(include_bytes!(
        "../../../../prefrontal-core-module/tests/fixtures/role_describe.llm_runner.5262544.json"
    ))
    .unwrap();
    assert!(!describe_advertises_plans(
        &fixture["accepted"][0]["answer"]
    ));
    assert!(!catalog_advertises_compaction(&[], "broca"));
}

#[test]
fn broca_5093619_role_describe_advertises_plans_and_optional_tools() {
    let reply: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-role-describe-v1/role_describe.json"
    ))
    .unwrap();
    assert!(describe_advertises_plans(&reply));
    assert!(describe_advertises_optional_tools(&reply));
}

#[test]
fn a_send_whose_model_differs_from_the_plan_is_refused_before_anything_leaves() {
    let model = PlanModel {
        provider: "anthropic".into(),
        id: "claude-opus-5".into(),
        variant: Some("max".into()),
    };
    let plan = build_plan(&PlanSpec {
        system_text_items: vec![head_persona_item(&model)],
        ..PlanSpec::default()
    })
    .unwrap();
    let mut matching =
        json!({"prompt": "p", "send_id": "s", "model": model.send_value(), "tools": []});
    attach_plan(&mut matching, &plan.value).unwrap();
    assert!(matching.get("tools").is_none());
    assert_eq!(matching["plan"], plan.value);
    check_send(&matching).unwrap();

    let mut other = json!({"prompt": "p", "send_id": "s", "model": {"provider": "anthropic", "model": "claude-sonnet-5"}});
    let mismatch = attach_plan(&mut other, &plan.value).unwrap_err();
    assert_eq!(mismatch.provider, CORE_PROVIDER);
    assert!(other.get("plan").is_none(), "nothing attached");
}

#[test]
fn baselines_decode_from_the_admission_reply_and_session_baseline() {
    let baseline = json!({"items": [], "composition_digest": "c", "tool_names": ["read"], "accepted_generation": 0, "applied_generation": 0});
    assert_eq!(
        baseline_from_send_reply(&json!({"state": "active", "run_id": "r", "baseline": baseline})),
        Some(baseline.clone())
    );
    assert_eq!(
        baseline_from_send_reply(&json!({"state": "active", "run_id": "r"})),
        None
    );
    assert_eq!(
        baseline_from_baseline_reply(&json!({"state": "ready", "baseline": baseline})),
        Ok(BaselineAnswer::Ready(baseline))
    );
    assert_eq!(
        baseline_from_baseline_reply(&json!({"state": "not_yet"})),
        Ok(BaselineAnswer::NotYet)
    );
    assert!(baseline_from_baseline_reply(&json!({"state": "odd"})).is_err());
}

#[test]
fn optional_tools_need_an_explicit_plan_runner_capability() {
    let mut description = json!({"majors": [{"version": "llm-runner/v1", "ops": ["session.baseline"]}], "capabilities": ["plans", "future-feature/v1"]});
    assert!(!describe_advertises_optional_tools(&description));
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!(OPTIONAL_TOOLS_CAPABILITY));
    assert!(describe_advertises_optional_tools(&description));
    let mut wrong_major = description.clone();
    wrong_major["majors"][0]["version"] = json!("llm-runner/v2");
    assert!(!describe_advertises_optional_tools(&wrong_major));
    let mut no_plans = description.clone();
    no_plans["capabilities"] = json!([OPTIONAL_TOOLS_CAPABILITY]);
    assert!(!describe_advertises_optional_tools(&no_plans));
    let mut wrong_location = description.clone();
    wrong_location["capabilities"] = json!(["plans"]);
    wrong_location["majors"][0]["capabilities"] = json!([OPTIONAL_TOOLS_CAPABILITY]);
    assert!(!describe_advertises_optional_tools(&wrong_location));
}

#[test]
fn optional_tool_admission_matches_pinned_bytes_and_phase_two_request() {
    for name in [
        "admit-optional-tool-refused",
        "admit-optional-tool-timeout",
        "admit-optional-tool-unknown-module",
        "admit-optional-tool-plan-stale",
        "admit-optional-tool-with-text-item",
        "admit-optional-tool-two-phase",
        "admit-optional-tool-two-phase-broca",
    ] {
        let outcome: Value =
            serde_json::from_slice(&read(&vectors().join(format!("admission/{name}.json"))))
                .unwrap();
        let plan: Value =
            serde_json::from_slice(&read(&vectors().join(outcome["plan"].as_str().unwrap())))
                .unwrap();
        let baseline = &outcome["expected"]["baseline"];
        let admitted = admitted_composition(&plan, baseline).unwrap();
        let path = vectors().join(outcome["admitted_composition"].as_str().unwrap());
        let bytes = prefrontal_core::rfc8785::canonical_json(&admitted).unwrap();
        assert_eq!(
            bytes.as_bytes(),
            read(&path.with_extension("jcs")),
            "{name}"
        );
        assert_eq!(
            baseline["composition_digest"].as_str().unwrap().as_bytes(),
            read(&path.with_extension("sha256")),
            "{name}"
        );
        assert_ne!(baseline["composition_digest"], plan["composition_digest"]);
        assert!(!admitted["providers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["provider"] == "plexus"));
        if name == "admit-optional-tool-two-phase" || name == "admit-optional-tool-two-phase-broca"
        {
            let fetch = &outcome["fetches"][1];
            let request: Value = serde_json::from_slice(&read(
                &vectors().join(fetch["request_file"].as_str().unwrap()),
            ))
            .unwrap();
            assert_eq!(fetch["phase"], "text");
            assert_eq!(fetch["request"], request);
            assert_eq!(request["composition"], admitted);
            // The text has to describe the tools the first request fetched, so the
            // second one repeats that item's params and preset.
            let tool_item = plan["tool_items"]
                .as_array()
                .unwrap()
                .iter()
                .find(|item| item["provider"] == fetch["provider"])
                .unwrap();
            assert_eq!(request["params"], tool_item["params"]);
            assert_eq!(request["preset"], tool_item["preset"]);
            assert_eq!(
                request["system_text"],
                json!({"preset": "worker", "params": {}})
            );
            if name == "admit-optional-tool-two-phase" {
                assert_eq!(admitted["extension"], plan["composition"]["extension"]);
                assert_eq!(
                    admitted["step_transform_items"],
                    plan["composition"]["step_transform_items"]
                );
            } else {
                assert_eq!(plan["composition"].get("compaction"), None);
                assert!(plan["step_transform_items"].as_array().unwrap().is_empty());
                assert_eq!(
                    outcome["runner_declaration"],
                    json!({"hooks": false, "compaction": false, "capabilities": ["fetch-plan-optional-tools/v1"]})
                );
            }
        }
    }
}

#[test]
fn admission_refuses_unexplained_digests_and_required_tool_absences() {
    let mut plan = build_plan(&PlanSpec {
        tool_items: vec![ToolItem {
            item: PlanItem::new("repository", "worker", json!({})),
            tools: vec![ComposedTool::new("read", &["code.read/v1"])],
        }],
        system_text_items: vec![PlanItem::new("notes", "worker", json!({})).optional()],
        ..PlanSpec::default()
    })
    .unwrap()
    .value;
    let unchanged = json!({"composition_digest": plan["composition_digest"]});
    assert_eq!(
        admitted_composition(&plan, &unchanged).unwrap(),
        plan["composition"]
    );
    let wrong = json!({"composition_digest": "0".repeat(64)});
    assert!(admitted_composition(&plan, &wrong).is_err());
    let mut text_only = wrong.clone();
    text_only["absent_items"] =
        json!([{"provider": "notes", "kind": "system_text", "reason": "timeout"}]);
    assert!(admitted_composition(&plan, &text_only).is_err());
    assert!(admitted_composition(&plan, &json!({"composition_digest": plan["composition_digest"], "absent_items": text_only["absent_items"]})).is_ok());
    let required = json!({"composition_digest": jcs_digest(&json!({"providers": [{"provider": "notes", "tools": []}], "step_transform_items": []})).unwrap(),
        "absent_items": [{"provider": "repository", "kind": "tool", "reason": "refused"}]});
    assert!(admitted_composition(&plan, &required).is_err());
    plan["tool_items"][0]["optional"] = json!(false);
    assert!(admitted_composition(&plan, &required).is_err());
    plan["tool_items"][0]["optional"] = json!(true);
    assert!(admitted_composition(&plan, &required).is_ok());
    assert!(admitted_composition(&plan, &json!({"composition_digest": plan["composition_digest"], "absent_items": required["absent_items"]})).is_err(), "an omitted provider cannot retain the planned digest");
    let mut unknown = required;
    unknown["absent_items"][0]["provider"] = json!("unknown");
    unknown["composition_digest"] = plan["composition_digest"].clone();
    assert!(admitted_composition(&plan, &unknown).is_err());
}

// ----- the head send rules -----

#[derive(Default)]
struct FakeHead {
    sends: Mutex<Vec<(u64, Value)>>,
    replies: Mutex<VecDeque<Result<Value, SendFailure>>>,
    plans_built: Mutex<Vec<(PlanModel, bool)>>,
    /// Build every plan for this model instead of the asked one (a bug).
    wrong_model: Mutex<Option<PlanModel>>,
    scope_refusal: Mutex<Option<SendFailure>>,
    baseline_reads: Mutex<usize>,
    baseline_reply: Option<Value>,
}

fn baseline() -> Value {
    json!({"items": [{"provider": prefrontal_core::MODULE_ID, "item_digest": "x"}], "composition_digest": "c", "tool_names": [], "accepted_generation": 0, "applied_generation": 0})
}

#[async_trait]
impl HeadSendPort for FakeHead {
    async fn scope_ready(&self) -> Result<(), SendFailure> {
        match self.scope_refusal.lock().unwrap().clone() {
            Some(refusal) => Err(refusal),
            None => Ok(()),
        }
    }
    async fn build_plan(&self, model: &PlanModel, refresh: bool) -> Result<FetchPlan, SendFailure> {
        self.plans_built
            .lock()
            .unwrap()
            .push((model.clone(), refresh));
        let planned = self
            .wrong_model
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| model.clone());
        Ok(build_plan(&PlanSpec {
            tool_items: vec![ToolItem {
                item: SessionKind::Head.core_tool_item(),
                tools: Vec::new(),
            }],
            system_text_items: vec![head_persona_item(&planned)],
            ..PlanSpec::default()
        })
        .unwrap())
    }
    async fn send(&self, episode: u64, request: Value) -> Result<Value, SendFailure> {
        self.sends.lock().unwrap().push((episode, request));
        self.replies.lock().unwrap().pop_front().unwrap_or_else(|| {
            Ok(json!({"state": "active", "run_id": "r", "baseline": baseline()}))
        })
    }
    async fn baseline(&self, _episode: u64) -> Result<Value, SendFailure> {
        *self.baseline_reads.lock().unwrap() += 1;
        Ok(self
            .baseline_reply
            .clone()
            .unwrap_or_else(|| json!({"state": "ready", "baseline": baseline()})))
    }
}

pub(crate) fn opus() -> PlanModel {
    PlanModel {
        provider: "anthropic".into(),
        id: "claude-opus-5".into(),
        variant: Some("max".into()),
    }
}

pub(crate) fn stale() -> Result<Value, SendFailure> {
    Err(SendFailure {
        code: PLAN_STALE.into(),
        message: "tools differ".into(),
    })
}

#[tokio::test]
async fn the_plan_rides_only_on_the_first_send_of_an_episode() {
    let fake = Arc::new(FakeHead::default());
    let sender = HeadSender::new(Arc::clone(&fake));
    sender.send("s1", "hello", &opus()).await.unwrap();
    sender.send("s2", "again", &opus()).await.unwrap();
    sender.send("s3", "more", &opus()).await.unwrap();
    let sends = fake.sends.lock().unwrap().clone();
    assert_eq!(sends.len(), 3);
    assert!(
        sends[0].1.get("plan").is_some(),
        "the first send carries the plan"
    );
    assert!(sends[1].1.get("plan").is_none(), "plan only on first send");
    assert!(sends[2].1.get("plan").is_none(), "plan only on first send");
    assert!(sends.iter().all(|(episode, _)| *episode == 1));
    assert_eq!(fake.plans_built.lock().unwrap().len(), 1);
    assert_eq!(sender.episode().unwrap().baseline, Some(baseline()));
}

#[tokio::test]
async fn a_model_change_starts_a_new_episode_with_a_new_plan() {
    let fake = Arc::new(FakeHead::default());
    let sender = HeadSender::new(Arc::clone(&fake));
    sender.send("s1", "hello", &opus()).await.unwrap();
    let sonnet = PlanModel {
        provider: "anthropic".into(),
        id: "claude-sonnet-5".into(),
        variant: None,
    };
    sender.send("s2", "switch", &sonnet).await.unwrap();
    let sends = fake.sends.lock().unwrap().clone();
    assert_eq!(sends[1].0, 2, "a new episode");
    let plan = &sends[1].1["plan"];
    assert_eq!(
        plan["system_text_items"][0]["params"]["model"]["id"],
        json!("claude-sonnet-5")
    );
    assert_eq!(sends[1].1["model"]["model"], json!("claude-sonnet-5"));
}

#[tokio::test]
async fn a_plan_naming_another_model_is_never_sent() {
    let fake = Arc::new(FakeHead::default());
    *fake.wrong_model.lock().unwrap() = Some(PlanModel {
        provider: "anthropic".into(),
        id: "claude-haiku-5".into(),
        variant: None,
    });
    let sender = HeadSender::new(Arc::clone(&fake));
    let error = sender.send("s1", "hello", &opus()).await.unwrap_err();
    assert_eq!(error.code(), PLAN_MODEL_MISMATCH);
    assert!(fake.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn plan_stale_re_preflights_once_then_fails_by_name_and_never_loops() {
    let fake = Arc::new(FakeHead::default());
    fake.replies.lock().unwrap().extend([stale()]);
    let sender = HeadSender::new(Arc::clone(&fake));
    sender.send("s1", "hello", &opus()).await.unwrap();
    assert_eq!(
        fake.plans_built
            .lock()
            .unwrap()
            .iter()
            .map(|(_, refresh)| *refresh)
            .collect::<Vec<_>>(),
        vec![false, true],
        "one re-preflight"
    );

    let fake = Arc::new(FakeHead::default());
    fake.replies
        .lock()
        .unwrap()
        .extend([stale(), stale(), stale()]);
    let sender = HeadSender::new(Arc::clone(&fake));
    let error = sender.send("s1", "hello", &opus()).await.unwrap_err();
    assert_eq!(error.code(), PLAN_STALE_AFTER_RETRY);
    assert_eq!(
        fake.sends.lock().unwrap().len(),
        2,
        "two attempts, never more"
    );
}

#[tokio::test]
async fn a_reply_without_a_baseline_reads_session_baseline() {
    let fake = Arc::new(FakeHead::default());
    fake.replies
        .lock()
        .unwrap()
        .push_back(Ok(json!({"state": "active", "run_id": "r"})));
    let sender = HeadSender::new(Arc::clone(&fake));
    sender.send("s1", "hello", &opus()).await.unwrap();
    assert_eq!(*fake.baseline_reads.lock().unwrap(), 1);
    assert_eq!(sender.episode().unwrap().baseline, Some(baseline()));
}

#[tokio::test]
async fn broca_plan_notes_head_sender_keeps_its_episode_after_reading_baseline() {
    use prefrontal_base::broca_plan_notes_samples as notes;

    for (name, bytes) in notes::BASELINES {
        let reply = notes::result(bytes);
        let sender = HeadSender::new(FakeHead {
            replies: Mutex::new([Ok(json!({"state":"active","run_id":"r"}))].into()),
            baseline_reply: Some(reply.clone()),
            ..Default::default()
        });
        for id in ["first", "next"] {
            sender.send(id, "continue", &opus()).await.unwrap();
        }
        assert_eq!(
            sender.episode().unwrap().baseline,
            Some(reply["baseline"].clone()),
            "{name}"
        );
        let fake = sender.port();
        assert_eq!(*fake.baseline_reads.lock().unwrap(), 1, "{name}");
        assert_eq!(fake.plans_built.lock().unwrap().len(), 1, "{name}");
        let sends = fake.sends.lock().unwrap();
        assert_eq!(sends.len(), 2, "{name}");
        assert!(sends.iter().all(|(episode, _)| *episode == 1), "{name}");
        assert!(sends[1].1.get("plan").is_none(), "{name}");
    }
}

#[tokio::test]
async fn the_resend_after_an_auth_pause_repeats_the_first_send_byte_for_byte() {
    let fake = Arc::new(FakeHead::default());
    let sender = HeadSender::new(Arc::clone(&fake));
    sender.send("s1", "hello", &opus()).await.unwrap();
    sender.resend_first().await.unwrap();
    let sends = fake.sends.lock().unwrap().clone();
    assert_eq!(sends[0], sends[1]);
}

#[tokio::test]
async fn an_unsynced_scope_sends_nothing() {
    let fake = Arc::new(FakeHead::default());
    *fake.scope_refusal.lock().unwrap() = Some(SendFailure {
        code: crate::scope_owner::SEND_SCOPE_NOT_SYNCED.into(),
        message: "timeout".into(),
    });
    let sender = HeadSender::new(Arc::clone(&fake));
    let error = sender.send("s1", "hello", &opus()).await.unwrap_err();
    assert_eq!(error.code(), crate::scope_owner::SEND_SCOPE_NOT_SYNCED);
    assert!(fake.sends.lock().unwrap().is_empty());
}

use crate::fetch_plan::plan::build_plan;
use crate::fetch_plan::plan::plan_identity;
use crate::fetch_plan::plan::session_spec;
use crate::fetch_plan::plan::worker_role_item;
use crate::fetch_plan::plan::ComposedTool;
use crate::fetch_plan::plan::FetchPlan;
use crate::fetch_plan::plan::Manifests;
use crate::fetch_plan::plan::PlanModel;
use crate::fetch_plan::plan::PlanSpec;
use crate::fetch_plan::plan::RunnerCapabilities;
use crate::fetch_plan::plan::SessionKind;
use crate::fetch_plan::plan::CORE_PROVIDER;
use crate::fetch_plan::preflight::PreflightError;
use crate::fetch_plan::preflight::PreflightPort;
use crate::fetch_plan::system_text_facts::{selected_model, worker_model, Context};
use crate::runtime_tests::others::fetch_plan::read;
use crate::runtime_tests::others::fetch_plan::spec_of;
use crate::runtime_tests::others::fetch_plan::vectors;
use async_trait::async_trait;
use cortexkit_role_tool_provider::{
    SystemTextFacts, SystemTextHarness, SystemTextModel, SYSTEM_TEXT_FACTS_V1,
};
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::sync::Mutex;

fn model() -> PlanModel {
    PlanModel {
        provider: "anthropic".into(),
        id: "claude-opus-5".into(),
        variant: Some("max".into()),
    }
}

fn recorded_head() -> PlanSpec {
    spec_of(
        &serde_json::from_slice(&read(
            &vectors().join("plans/broca-head-no-compaction.json"),
        ))
        .unwrap(),
    )
}

fn modules(tokens: &[&str]) -> Vec<Value> {
    vec![json!({"module_id":"aft", "capabilities":{"provides":tokens}})]
}

/// A runner that declares it reads plan-item facts, plus whatever `describe` lists.
fn reading_runner(describe: &Value) -> Value {
    let mut describe = describe.clone();
    let groups = describe
        .as_object_mut()
        .unwrap()
        .entry("capabilities")
        .or_insert_with(|| json!([]));
    groups.as_array_mut().unwrap().push(json!(
        crate::fetch_plan::system_text_facts::RUNNER_READS_FACTS
    ));
    describe
}

fn context(tokens: &[&str], describe: &Value) -> Context {
    let mut context = Context::from_modules(&modules(tokens));
    context
        .set_harness("broca", "broca", &reading_runner(describe))
        .unwrap();
    context
}

#[test]
fn runner_without_the_facts_group_keeps_recorded_head_plan_bytes() {
    // Agent Runner refuses a whole plan whose items carry an unknown member, so a
    // declaring provider must not put `facts` on plans for a runner that doesn't
    // list the group.
    let spec = recorded_head();
    let mut context = Context::from_modules(&modules(&[SYSTEM_TEXT_FACTS_V1]));
    context
        .set_harness("broca", "broca", &json!({"capabilities":["plans"]}))
        .unwrap();
    let plan = plan(&spec, &context, Some(&model()));
    assert_eq!(plan.value, build_plan(&spec).unwrap().value);
    assert!(plan.value["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|item| item.get("facts").is_none()));
}

#[test]
fn send_promote_host_facts_discovery_preserves_undecorated_plan() {
    use crate::llm_runner_consumer::send_promote_describe_tests as samples;
    for (name, [before, after]) in samples::pairs() {
        let harness = if name.contains("opencode2") {
            "opencode"
        } else if name.contains("-pi.") {
            "pi"
        } else {
            "claude-code"
        };
        let spec = recorded_head();
        let inspect = |description: &Value| {
            let mut context = Context::from_modules(&modules(&[SYSTEM_TEXT_FACTS_V1]));
            context
                .set_harness("thalamus-harness", harness, description)
                .unwrap();
            let composed = plan(&spec, &context, Some(&model()));
            assert_eq!(composed.value, build_plan(&spec).unwrap().value, "{name}");
            assert!(composed.value["system_text_items"]
                .as_array()
                .unwrap()
                .iter()
                .all(|item| item.get("facts").is_none()));
            (context, composed.value, composed.identity)
        };
        assert_eq!(inspect(&before), inspect(&after), "{name}");
    }
}

fn plan(spec: &PlanSpec, context: &Context, model: Option<&PlanModel>) -> FetchPlan {
    let mut plan = build_plan(spec).unwrap();
    context.decorate(&mut plan, model).unwrap();
    assert_eq!(plan.identity, plan_identity(&plan.value).unwrap());
    plan
}

fn aft_facts(plan: &FetchPlan) -> Value {
    plan.value["system_text_items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["provider"] == "aft")
        .unwrap()["facts"]
        .clone()
}

#[test]
fn nondeclaring_provider_keeps_recorded_head_plan_bytes() {
    let spec = recorded_head();
    for tokens in [
        vec![],
        vec!["tool-provider/v1"],
        vec!["system-text-facts/v2"],
    ] {
        let context = context(&tokens, &json!({"capabilities":[SYSTEM_TEXT_FACTS_V1]}));
        let plan = plan(&spec, &context, Some(&model()));
        assert_eq!(
            prefrontal_core::rfc8785::canonical_json(&plan.value)
                .unwrap()
                .as_bytes(),
            read(&vectors().join("plans/broca-head-no-compaction.jcs")),
        );
    }
}

#[test]
fn declaring_provider_gets_canonical_facts_without_changing_other_items() {
    let spec = recorded_head();
    let context = context(
        &[SYSTEM_TEXT_FACTS_V1],
        &json!({
            "harnesses":{"broca":{"host_facts":["files","shell"]}}
        }),
    );
    let legacy = build_plan(&spec).unwrap();
    let plan = plan(&spec, &context, Some(&model()));
    let expected = br#"{"harness":{"facts":["files","shell"],"id":"broca"},"idle_start":[],"model":{"id":"claude-opus-5","provider":"anthropic"},"tools":["bash","bash_status","browser_use","computer_use","ctx_memory","ctx_note","ctx_search","edit","read"]}"#;
    assert_eq!(serde_json::to_vec(&aft_facts(&plan)).unwrap(), expected);
    for index in [0, 2] {
        assert_eq!(
            plan.value["system_text_items"][index],
            legacy.value["system_text_items"][index]
        );
    }
    for member in [
        "tool_items",
        "composition",
        "composition_digest",
        "step_transform_items",
    ] {
        assert_eq!(plan.value[member], legacy.value[member]);
    }
    assert_ne!(plan.identity, legacy.identity);
}

#[test]
fn facts_depend_only_on_selected_model_harness_tools_and_idle_senders() {
    let spec = recorded_head();
    let describe = json!({"harnesses":{"broca":{"host_facts":["files"]}}});
    let ctx = context(&[SYSTEM_TEXT_FACTS_V1], &describe);
    let original = aft_facts(&plan(&spec, &ctx, Some(&model())));
    let mut variant = model();
    variant.variant = Some("low".into());
    assert_eq!(original, aft_facts(&plan(&spec, &ctx, Some(&variant))));
    let mut irrelevant = spec.clone();
    irrelevant.readers.push("reader".into());
    irrelevant.runner_capabilities.declares_app_readers = true;
    irrelevant.tool_items[0].tools.reverse();
    irrelevant.tool_items[0].tools[0]
        .capabilities
        .push("new-tag/v1".into());
    irrelevant.system_text_items[1]
        .params
        .insert("switch".into(), json!(true));
    assert_eq!(
        original,
        aft_facts(&plan(&irrelevant, &ctx, Some(&variant)))
    );
    let mut tools = spec.clone();
    tools.tool_items[2]
        .tools
        .push(ComposedTool::new("new_tool", &[]));
    assert_ne!(original, aft_facts(&plan(&tools, &ctx, Some(&model()))));
    let mut senders = spec.clone();
    senders.runner_capabilities.declares_delivery_order = true;
    senders.senders.push(
        cortexkit_role_llm_runner::delivery_order::PlanSender::new("sender.b").with_idle_start(),
    );
    senders.senders.push(
        cortexkit_role_llm_runner::delivery_order::PlanSender::new("sender.a").with_idle_start(),
    );
    let senders = aft_facts(&plan(&senders, &ctx, Some(&model())));
    assert_eq!(senders["idle_start"], json!(["sender.a", "sender.b"]));
    assert_ne!(original, senders);
    for changed in [
        PlanModel {
            provider: "other".into(),
            ..model()
        },
        PlanModel {
            id: "other".into(),
            ..model()
        },
    ] {
        assert_ne!(original, aft_facts(&plan(&spec, &ctx, Some(&changed))));
    }
    let host = context(
        &[SYSTEM_TEXT_FACTS_V1],
        &json!({"harnesses":{"broca":{"host_facts":["files","shell"]}}}),
    );
    assert_ne!(original, aft_facts(&plan(&spec, &host, Some(&model()))));
    // Other runner capabilities, even matching names, do not imply host facts.
    let no_host = context(
        &[SYSTEM_TEXT_FACTS_V1],
        &json!({"capabilities":["files","shell"]}),
    );
    for describe in [
        json!({}),
        json!({"harnesses":{}}),
        json!({"harnesses":{"broca":{}}}),
        json!({"harnesses":{"other":{"host_facts":["files"]}}}),
    ] {
        assert_eq!(
            aft_facts(&plan(&spec, &no_host, Some(&model()))),
            aft_facts(&plan(
                &spec,
                &context(&[SYSTEM_TEXT_FACTS_V1], &describe),
                Some(&model())
            ))
        );
    }
    assert_eq!(
        aft_facts(&plan(&spec, &no_host, Some(&model())))["harness"]["facts"],
        json!([])
    );
}

#[test]
fn broca_uncapped_uses_canonical_harness_host_facts() {
    let mut context = Context::from_modules(&modules(&[SYSTEM_TEXT_FACTS_V1]));
    context
        .set_harness(
            "broca",
            "broca-uncapped",
            &reading_runner(&json!({"harnesses":{"broca":{"host_facts":["files"]}}})),
        )
        .unwrap();
    let plan = plan(&recorded_head(), &context, Some(&model()));
    assert_eq!(
        aft_facts(&plan)["harness"],
        json!({"facts":["files"],"id":"broca"})
    );
}

#[test]
fn worker_and_reader_facts_wait_for_a_selected_model() {
    let ctx = context(&[SYSTEM_TEXT_FACTS_V1], &json!({}));
    for kind in [
        SessionKind::Worker,
        SessionKind::ReadOnlyWorker,
        SessionKind::Reader,
    ] {
        let spec = session_spec(
            kind,
            worker_role_item("mason"),
            &Manifests {
                aft: Some(vec![ComposedTool::new("read", &["code.read/v1"])]),
                ..Default::default()
            },
            RunnerCapabilities::default(),
        );
        let legacy = build_plan(&spec).unwrap();
        assert_eq!(plan(&spec, &ctx, None), legacy);
        for value in [
            json!(null),
            json!({"provider":"","model":"model"}),
            json!({"providerID":"vendor"}),
        ] {
            assert_eq!(plan(&spec, &ctx, selected_model(&value).as_ref()), legacy);
        }
        for value in [
            json!({"provider":"vendor","model":"model"}),
            json!({"providerID":"vendor","modelID":"model","variant":"high"}),
        ] {
            let selected = selected_model(&value).unwrap();
            assert_eq!(
                aft_facts(&plan(&spec, &ctx, Some(&selected)))["model"],
                json!({"provider":"vendor","id":"model"})
            );
        }
    }
}

#[test]
fn published_contract_canonical_sample_is_pinned() {
    // Published in tool-provider 0.15.7's tests/system_text_facts.rs.
    let facts = SystemTextFacts::new(
        SystemTextModel::new("vendor", "model"),
        SystemTextHarness::new("host", vec!["shell".into(), "files".into(), "files".into()])
            .unwrap(),
        vec!["write".into(), "read".into(), "write".into()],
        vec!["sender.b".into(), "sender.a".into()],
    )
    .unwrap();
    assert_eq!(facts.canonical_json().unwrap(), br#"{"harness":{"facts":["files","shell"],"id":"host"},"idle_start":["sender.a","sender.b"],"model":{"id":"model","provider":"vendor"},"tools":["read","write"]}"#);
}

#[test]
fn worker_task_model_overrides_payload_for_launch_and_refresh() {
    let task_model = r#"{"providerID":"task-vendor","modelID":"task-model","variant":"high"}"#;
    let payload = json!({"provider":"payload-vendor","model":"payload-model"});
    let launch = worker_model(Some(task_model), &payload).unwrap();
    let refresh = worker_model(Some(task_model), &Value::Null).unwrap();
    assert_eq!(launch, refresh);
    assert_eq!(launch.provider, "task-vendor");
    assert_eq!(launch.id, "task-model");
    assert_eq!(worker_model(None, &payload).unwrap().id, "payload-model");
    assert!(worker_model(None, &Value::Null).is_none());
}

#[derive(Default)]
struct TextPort(Mutex<Vec<(String, Value)>>);

impl PreflightPort for TextPort {
    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async { panic!("system text must use the session scope") })
    }

    fn describe<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        Box::pin(async { panic!("frozen facts must not be rediscovered") })
    }

    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        _: &'a Path,
        request: Value,
        _: &'a crate::flow_relay::HeadScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Value, PreflightError>> + Send + 'a>,
    > {
        self.0
            .lock()
            .unwrap()
            .push((module.into(), request.clone()));
        Box::pin(async move { Ok(text_answer(&request)) })
    }
}

fn text_answer(request: &Value) -> Value {
    if request["digest_only"] == true {
        json!({"catalog_digest":"text-v1"})
    } else {
        json!({"catalog_digest":"text-v1", "system_text":{"text":"unchanged provider text"}})
    }
}

fn scope() -> crate::flow_relay::HeadScope {
    crate::flow_relay::HeadScope {
        agent_id: "agent".into(),
        session_id: "session".into(),
        harness: "broca".into(),
        scope_ref: "scope".into(),
        scope_epoch: 1,
        attributes: Default::default(),
    }
}

#[async_trait]
impl crate::runner_head::RunnerHeadPort for TextPort {
    async fn call(&self, _: &str, _: Value) -> Result<Value, subc_protocol::ErrorBody> {
        panic!("preparing notes must not call the runner")
    }

    async fn fetch_system_text(
        &self,
        item: &Value,
        plan: &Value,
        digest_only: bool,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        crate::runner_head_runtime::fetch_system_text_from(
            self,
            Path::new("/project"),
            &scope(),
            item,
            plan,
            digest_only,
            |request| {
                self.0
                    .lock()
                    .unwrap()
                    .push((CORE_PROVIDER.into(), request.clone()));
                std::future::ready(Ok(text_answer(&request)))
            },
        )
        .await
    }
}

#[tokio::test]
async fn core_fetches_frozen_facts_beside_system_text_like_runner_forwarding() {
    let ctx = context(
        &[SYSTEM_TEXT_FACTS_V1],
        &json!({"harnesses":{"broca":{"host_facts":["files"]}}}),
    );
    let plan = plan(&recorded_head(), &ctx, Some(&model()));
    let port = TextPort::default();
    for item in plan.value["system_text_items"].as_array().unwrap() {
        for digest_only in [true, false] {
            crate::runner_head::RunnerHeadPort::fetch_system_text(
                &port,
                item,
                &plan.value,
                digest_only,
            )
            .await
            .unwrap();
        }
    }
    let requests = port.0.lock().unwrap();
    assert_eq!(requests.len(), 6, "one digest and full fetch per text item");
    for (provider, request) in requests.iter() {
        let item = plan.value["system_text_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| {
                item["provider"]
                    .as_str()
                    .is_some_and(|id| prefrontal_core::identity::same_module(id, provider))
            })
            .unwrap();
        let tool = plan.value["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| {
                item["provider"]
                    .as_str()
                    .is_some_and(|id| prefrontal_core::identity::same_module(id, provider))
            })
            .unwrap();
        let mut expected = json!({
            "params":tool["params"], "preset":tool["preset"],
            "system_text":{"params":item["params"], "preset":item["preset"]},
            "composition":plan.value["composition"],
        });
        if request["digest_only"] == true {
            expected["digest_only"] = json!(true);
        }
        let provides = if provider == "aft" {
            vec![SYSTEM_TEXT_FACTS_V1.into()]
        } else {
            vec![]
        };
        let forwarded =
            cortexkit_role_llm_runner::system_text_facts::for_provider(item, &provides).unwrap();
        if provider == "aft" {
            assert_eq!(forwarded, Some(&item["facts"]));
            expected["facts"] = forwarded.unwrap().clone();
            assert_eq!(
                serde_json::to_vec(&request["facts"]).unwrap(),
                serde_json::to_vec(&aft_facts(&plan)).unwrap()
            );
        } else {
            assert!(forwarded.is_none());
            assert!(request.get("facts").is_none());
        }
        assert_eq!(request, &expected);
        assert!(request["params"].get("facts").is_none());
        assert!(request["system_text"].get("facts").is_none());
    }
}

#[test]
fn invalid_runner_host_facts_are_refused_instead_of_normalized() {
    for host_facts in [
        json!(null),
        json!(["shell", "files"]),
        json!(["files", "files"]),
        json!(["Files"]),
    ] {
        let mut context = Context::from_modules(&modules(&[SYSTEM_TEXT_FACTS_V1]));
        assert!(context
            .set_harness(
                "broca",
                "broca",
                &reading_runner(&json!({"harnesses":{"broca":{"host_facts":host_facts}}}))
            )
            .is_err());
    }
}

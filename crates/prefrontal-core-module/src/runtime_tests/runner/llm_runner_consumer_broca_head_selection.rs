//! Compatibility checks against raw replies captured from Broca's serve path.
//! Keep the served envelopes intact: the consumer, not the fixture loader, unwraps them.

use crate::llm_runner_consumer::{
    advertised_groups_of, decode_head_reply, inbox_runner_capabilities_of, parse_envelope,
    parse_subscription_event, LlmRunnerConsumer, RawCallTransport,
};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const BEFORE_DESCRIBE: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/broca-head-selection-v1/before/role.describe.json"
));
const AFTER_DESCRIBE: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/broca-head-selection-v1/after/role.describe.json"
));

macro_rules! v2_sample {
    ($name:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-head-selection-v2/",
            $name
        ))
    };
}

// Each flag is an independently pinned expectation, not derived from the reply.
const DESCRIPTIONS: &[(&[u8], bool, bool)] = &[
    (BEFORE_DESCRIBE, false, false),
    (AFTER_DESCRIBE, true, false),
    (v2_sample!("before/role.describe.json"), false, false),
    (v2_sample!("before-routed/role.describe.json"), true, false),
    (v2_sample!("after/role.describe.json"), true, true),
];

struct HeadSample {
    name: &'static str,
    bytes: &'static [u8],
    actual_model: Option<&'static str>,
    service_tier: Option<&'static str>,
}

const HEADS: &[HeadSample] = &[
    HeadSample {
        name: "before/session.head.json",
        bytes: include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-head-selection-v1/before/session.head.json"
        )),
        actual_model: Some("test-ultrafast"),
        service_tier: None,
    },
    HeadSample {
        name: "after/session.head.json",
        bytes: include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-head-selection-v1/after/session.head.json"
        )),
        actual_model: Some("test-ultrafast"),
        service_tier: None,
    },
    HeadSample {
        name: "after/session.head-refreshed.json",
        bytes: include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-head-selection-v1/after/session.head-refreshed.json"
        )),
        actual_model: Some("test-standard-only"),
        service_tier: Some("fast"),
    },
    HeadSample {
        name: "before/session.head-unwritten.json",
        bytes: include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-head-selection-v1/before/session.head-unwritten.json"
        )),
        actual_model: None,
        service_tier: None,
    },
    HeadSample {
        name: "after/session.head-unwritten.json",
        bytes: include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-head-selection-v1/after/session.head-unwritten.json"
        )),
        actual_model: None,
        service_tier: None,
    },
    HeadSample {
        name: "v2/before/session.head.json",
        bytes: v2_sample!("before/session.head.json"),
        actual_model: Some("test-ultrafast"),
        service_tier: None,
    },
    HeadSample {
        name: "v2/after/session.head.json",
        bytes: v2_sample!("after/session.head.json"),
        actual_model: Some("test-ultrafast"),
        service_tier: None,
    },
    HeadSample {
        name: "v2/after/session.head-refreshed.json",
        bytes: v2_sample!("after/session.head-refreshed.json"),
        actual_model: Some("test-standard-only"),
        service_tier: Some("fast"),
    },
    HeadSample {
        name: "v2/before/session.head-unwritten.json",
        bytes: v2_sample!("before/session.head-unwritten.json"),
        actual_model: None,
        service_tier: None,
    },
    HeadSample {
        name: "v2/after/session.head-unwritten.json",
        bytes: v2_sample!("after/session.head-unwritten.json"),
        actual_model: None,
        service_tier: None,
    },
];

struct ServedReplies {
    describe: &'static [u8],
    head: &'static [u8],
    methods: std::sync::Mutex<Vec<String>>,
}

impl RawCallTransport for ServedReplies {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = request["method"].as_str().unwrap();
            self.methods.lock().unwrap().push(method.to_owned());
            assert_eq!(request["params"], json!({}));
            Ok(match method {
                "role.describe" => self.describe.to_vec(),
                "session.head" => self.head.to_vec(),
                other => panic!("unexpected request in served-reply test: {other}"),
            })
        })
    }
}

fn consumer(
    describe: &'static [u8],
    head: &'static [u8],
) -> (LlmRunnerConsumer, Arc<ServedReplies>) {
    let transport = Arc::new(ServedReplies {
        describe,
        head,
        methods: Default::default(),
    });
    (
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
            transport.clone(),
        ),
        transport,
    )
}

fn describe(bytes: &[u8]) -> Value {
    parse_envelope("role.describe", bytes).expect("served role.describe envelope")
}

fn assert_bundle_checksums(bundle: &str, manifest_sha256: &str, count: usize) {
    use sha2::{Digest, Sha256};

    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(bundle);
    let manifest = std::fs::read(root.join("SHA256SUMS")).unwrap();
    assert_eq!(format!("{:x}", Sha256::digest(&manifest)), manifest_sha256);
    let lines = std::str::from_utf8(&manifest)
        .unwrap()
        .lines()
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), count);
    for line in lines {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
    }
}

#[test]
fn served_bytes_match_all_eight_checksums() {
    assert_bundle_checksums(
        "broca-head-selection-v1",
        "5231b76316e9b10549f07d20e7ef492b7cebd9c849ed3703d252977803a6bb5a",
        8,
    );
}

#[test]
fn v2_served_bytes_match_all_twelve_checksums() {
    assert_bundle_checksums(
        "broca-head-selection-v2",
        "630a104b7e0de1941afad55b3e2d7cc0d577701eb4a8a09e8584e1b85e18791f",
        12,
    );
}

#[test]
fn v2_role_describe_adds_head_selection_and_routed_accounts() {
    let before = describe(v2_sample!("before/role.describe.json"));
    let before_routed = describe(v2_sample!("before-routed/role.describe.json"));
    let after = describe(v2_sample!("after/role.describe.json"));
    for (mut description, head_selection, routed_accounts) in
        [(before_routed, true, false), (after, true, true)]
    {
        let mut differences = Vec::new();
        crate::llm_runner_consumer::broca_role_describe_0_3_261::compare_pair(
            &mut differences,
            "served v2 role.describe",
            &before,
            &description,
            if routed_accounts {
                &["head_selection", "routed_accounts"]
            } else {
                &["head_selection"]
            },
        );
        assert!(differences.is_empty(), "{}", differences.join("\n"));
        let capabilities = description["capabilities"].as_array_mut().unwrap();
        assert_eq!(
            capabilities
                .iter()
                .filter(|v| *v == "head_selection")
                .count(),
            usize::from(head_selection)
        );
        assert_eq!(
            capabilities
                .iter()
                .filter(|v| *v == "routed_accounts")
                .count(),
            usize::from(routed_accounts)
        );
        capabilities.retain(|v| v != "head_selection" && v != "routed_accounts");
        assert_eq!(
            description
                .as_object_mut()
                .unwrap()
                .remove("routed_accounts"),
            routed_accounts.then(|| json!(["oauth", "chatgpt"]))
        );
        assert_eq!(description, before);
    }
}

#[test]
fn role_describe_status_line_typed_decoder_keeps_tool_result_delivery() {
    use cortexkit_role_llm_runner::delivery_order::Mode;

    for &(bytes, _, _) in DESCRIPTIONS {
        let description = describe(bytes);
        let typed = cortexkit_role_llm_runner::describe::check_describe(&description)
            .expect("runner-head status-line role.describe decoder");
        assert!(Mode::ToolResult.is_declared_by(&typed));
    }
}

#[test]
fn role_describe_only_adds_head_selection() {
    let before = describe(BEFORE_DESCRIBE);
    let mut after = describe(AFTER_DESCRIBE);
    let groups = after["capabilities"].as_array_mut().unwrap();
    assert_eq!(
        groups
            .iter()
            .filter(|group| *group == "head_selection")
            .count(),
        1
    );
    groups.retain(|group| group != "head_selection");
    assert_eq!(before, after);

    let mut differences = Vec::new();
    // Reuse the complete descriptor-reader matrix, including send projections,
    // confinement, inbox claims, retention and interruption-cause membership.
    crate::llm_runner_consumer::broca_role_describe_0_3_261::compare_pair(
        &mut differences,
        "served head-selection replies",
        &before,
        &describe(AFTER_DESCRIBE),
        &["head_selection"],
    );
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

#[tokio::test]
async fn role_describe_consumer_cache_admission_and_plan_features() {
    use crate::fetch_plan::plan::StepHooks;

    for &(bytes, head_selection, routed_accounts) in DESCRIPTIONS {
        let (core, transport) = consumer(bytes, HEADS[0].bytes);
        let expected = describe(bytes);
        core.prepare_inbox_capabilities().await.unwrap();
        assert_eq!(core.cached_role_description().as_deref(), Some(&expected));
        assert_eq!(
            *core
                .role_description_fresh(core.connection_epoch())
                .await
                .unwrap(),
            expected
        );
        core.require_plans_admission().await.unwrap();
        assert!(core.plans_advertised().await);
        assert!(core.optional_tools_advertised().await);
        assert!(core.system_text_default_advertised().await);
        assert!(!core.tool_upfront_advertised().await);
        assert!(core.submit_tool_advertised().await);
        assert_eq!(core.step_hooks_advertised().await, StepHooks::default());
        assert_eq!(
            core.mode3_feature_advertised("head_selection").await,
            head_selection
        );
        assert_eq!(
            core.mode3_feature_advertised("routed_accounts").await,
            routed_accounts
        );
        assert_eq!(
            core.cached_role_description()
                .unwrap()
                .get("routed_accounts"),
            routed_accounts
                .then(|| json!(["oauth", "chatgpt"]))
                .as_ref()
        );
        assert_eq!(
            core.advertised_groups().await,
            advertised_groups_of(&expected)
        );
        assert_eq!(
            inbox_runner_capabilities_of(core.cached_role_description().as_deref()),
            json!({"steer": true, "delivery_order": true})
        );
        assert!(transport
            .methods
            .lock()
            .unwrap()
            .iter()
            .all(|method| method == "role.describe"));
    }
}

#[test]
fn plan_admission_and_composer_describe_decisions() {
    use crate::fetch_plan::{admission, plan::StepHooks};

    for &(bytes, _, _) in DESCRIPTIONS {
        let description = describe(bytes);
        assert!(admission::describe_advertises_plans(&description));
        assert!(admission::describe_advertises_optional_tools(&description));
        assert!(admission::describe_advertises_system_text_default(
            &description
        ));
        assert!(admission::describe_advertises_sender_succession(
            &description
        ));
        assert!(!admission::describe_advertises_tool_upfront(&description));
        assert!(!admission::describe_advertises_app_readers(&description));
        assert_eq!(StepHooks::from_describe(&description), StepHooks::default());
        crate::runner_head_runtime::check_contract_0085_describe(
            &describe(BEFORE_DESCRIBE),
            &description,
        );
    }
}

#[test]
fn head_selection_group_controls_plan_model_and_send_projection() {
    use crate::fetch_plan::plan::{build_plan, plan_identity, PlanSpec};
    use crate::runner_head::{core_send_request, declares_group, select_plan_model, ModelRef};

    for &(bytes, advertised, _) in DESCRIPTIONS {
        let description = describe(bytes);
        assert_eq!(declares_group(&description, "head_selection"), advertised);
        assert!(declares_group(&description, "plans"));
        assert!(declares_group(&description, "session_change"));
        assert!(!declares_group(&description, "refresh_relaunch"));
        for service_tier in [None, Some("fast")] {
            let model: ModelRef = serde_json::from_value(match service_tier {
                Some(tier) => {
                    json!({"provider": "openai", "model": "test-ultrafast", "service_tier": tier})
                }
                None => json!({"provider": "openai", "model": "test-ultrafast"}),
            })
            .unwrap();
            let mut plan = build_plan(&PlanSpec::default()).unwrap();
            let original = plan.clone();
            select_plan_model(&mut plan, &description, &model).unwrap();
            if advertised {
                assert_eq!(plan.value["model"]["provider"], "openai");
                assert_eq!(plan.value["model"]["model"], "test-ultrafast");
                assert_eq!(
                    plan.value["model"]
                        .get("service_tier")
                        .and_then(Value::as_str),
                    Some(service_tier.unwrap_or("standard"))
                );
                assert_ne!(plan.identity, original.identity);
                assert_eq!(plan.identity, plan_identity(&plan.value).unwrap());
            } else {
                assert_eq!(plan.value, original.value);
                assert_eq!(plan.identity, original.identity);
                assert!(plan.value.get("model").is_none());
            }
            let request =
                json!({"prompt": "hello", "model": model.selection(), "plan": plan.value});
            let mut projected = core_send_request(request.clone(), &description);
            // The alternate projection is journal metadata, not part of the runner wire.
            projected
                .as_object_mut()
                .unwrap()
                .remove(crate::message_marks::ALTERNATE);
            if advertised {
                assert!(projected.get("model").is_none());
                assert_eq!(projected["plan"], request["plan"]);
                assert_eq!(projected["prompt"], "hello");
            } else {
                assert_eq!(projected, request);
            }
        }
    }
}

#[tokio::test]
async fn session_head_consumer_preserves_selection_tier_and_actual_usage() {
    for sample in HEADS {
        let (core, transport) = consumer(AFTER_DESCRIBE, sample.bytes);
        let head = core
            .session_head(Path::new("/synthetic"), "sample")
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", sample.name));
        let expected: Value = cortexkit_role_llm_runner::wire::read_reply(sample.bytes).unwrap();
        assert_eq!(head, expected, "{}", sample.name);
        assert_eq!(
            head.get("service_tier").and_then(Value::as_str),
            sample.service_tier,
            "{}",
            sample.name
        );
        if let Some(actual_model) = sample.actual_model {
            assert_eq!(
                head["model"],
                json!({"provider": "openai", "model": "test-ultrafast"}),
                "{}",
                sample.name
            );
            assert_eq!(
                head["usage"]["by_model"],
                json!([{
                    "provider": "openai", "model": actual_model, "steps": 1,
                    "unreported_steps": 0, "input_tokens": 1, "output_tokens": 1
                }]),
                "{}",
                sample.name
            );
            assert_eq!(head["last_run_state"]["state"], "completed");
            assert_eq!(
                head["last_run_state"]["run_id"],
                "run-sid-Example0000000000003e8"
            );
            assert_eq!(head["head"], json!({"wal_seq": 5, "sub_index": 0}));
        } else {
            assert_eq!(
                head,
                json!({"history_version": 0, "incarnation": "unwritten"})
            );
            assert!(head.get("model").is_none());
            assert!(head.get("usage").is_none());
        }
        assert_eq!(*transport.methods.lock().unwrap(), ["session.head"]);
    }
}

#[test]
fn session_head_entorhinal_finished_and_release_readers() {
    use crate::entorhinal_sessions::{broca_head_finished, session_released, BrocaSessionEndState};

    for sample in HEADS {
        let head = decode_head_reply(parse_envelope("session.head", sample.bytes).unwrap())
            .unwrap_or_else(|error| panic!("{}: {error}", sample.name));
        let expected = if sample.actual_model.is_some() {
            BrocaSessionEndState::Finished
        } else {
            BrocaSessionEndState::NoRun
        };
        assert_eq!(
            broca_head_finished(&head).unwrap(),
            expected,
            "{}",
            sample.name
        );
        assert_eq!(session_released(&head), None, "{}", sample.name);
    }
}

#[tokio::test]
async fn session_head_runner_diagnostics_preserves_history_cursor() {
    use crate::runner_head::RunnerHeadPort;
    use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
    use subc_protocol::ErrorBody;

    struct HeadPort(&'static [u8]);

    #[async_trait::async_trait]
    impl RunnerHeadPort for HeadPort {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            assert_eq!(method, "session.head");
            assert_eq!(params, json!({}));
            cortexkit_role_llm_runner::wire::read_reply(self.0)
                .map_err(|error| ErrorBody::new("runner_head_reply_invalid", error.to_string()))
        }
    }

    for sample in HEADS {
        let port = HeadPort(sample.bytes);
        let source = RunnerSource {
            session_id: "sample".into(),
            source_key: "runner:sample".into(),
            port: &port,
            max_bytes: 64 * 1024,
        };
        let scan = source
            .scan(Value::Null, 1)
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", sample.name));
        let head: Value = parse_envelope("session.head", sample.bytes).unwrap();
        assert_eq!(
            scan.cursor,
            json!({
                "next_ordinal": if sample.actual_model.is_some() { 3 } else { 0 },
                "history_version": head["history_version"],
                "incarnation": head["incarnation"]
            }),
            "{}",
            sample.name
        );
        assert!(scan.rows.is_empty());
        assert!(!scan.reset);
    }
}

#[test]
fn usage_by_model_remains_served_identity_not_plan_selection() {
    use crate::llm_runner_consumer::routing_usage::broca_run_generation_facts;

    // Production generation accounting reads run.result, not session.head. The
    // captured heads have no timing samples, so unmodified usage must not invent
    // speed facts. A synthetic generation row supplies model, token and timing
    // metadata below; accounting still resolves its provider from captured
    // usage.by_model, not task configuration or the head's selected model.
    let task = ManagerTaskRecord {
        background_task_id: "bg_head_selection".into(),
        model_json: Some(r#"{"providerID":"not-served","modelID":"test-ultrafast"}"#.into()),
        ..Default::default()
    };
    for sample in HEADS {
        let head: Value = parse_envelope("session.head", sample.bytes).unwrap();
        assert!(broca_run_generation_facts(&task, "sample", &head["usage"], 5_000).is_empty());
        let Some(actual_model) = sample.actual_model else {
            continue;
        };
        let mut usage = head["usage"].clone();
        usage["generation"] = json!([{
            "model": actual_model, "output_tokens": 1, "sent_to_last_content_ms": 100
        }]);
        let facts = broca_run_generation_facts(&task, "sample", &usage, 5_000);
        assert_eq!(facts.len(), 1, "{}", sample.name);
        assert_eq!(facts[0].provider_id, "openai", "{}", sample.name);
        assert_eq!(facts[0].model_id, actual_model, "{}", sample.name);
        assert_eq!(facts[0].service_tier.as_deref(), Some("standard"));
        assert_eq!(facts[0].output_tokens, 1.0);
        if sample.service_tier.is_some() {
            assert_ne!(facts[0].model_id, head["model"]["model"].as_str().unwrap());
            assert_eq!(head["service_tier"], "fast");
        }
    }
}

#[test]
fn v2_refresh_accepted_unit_passes_the_session_subscription_reader() {
    let unit: Value =
        serde_json::from_slice(v2_sample!("after/session_refresh_accepted.json")).unwrap();
    assert_eq!(unit["type"], "session_refresh_accepted");
    assert_eq!(unit["policy"], "on_prefix_rebuild");
    assert_eq!(unit["generation"], 1);
    let plan: Value = serde_json::from_str(unit["manifest"]["plan"].as_str().unwrap()).unwrap();
    assert_eq!(
        plan["model"],
        json!({"provider": "openai", "model": "test-ultrafast", "service_tier": "fast"})
    );

    // The capture is a write-ahead-log unit, not a subscription frame. Supply
    // only the session.subscribe envelope; leave the captured unit unchanged.
    let frame = serde_json::to_vec(&json!({"kind": "control", "unit": unit})).unwrap();
    let event = parse_subscription_event("sample", &frame, true).unwrap();
    assert!(!event.step_started);
    assert!(!event.status_changed);
    assert!(event.events.is_empty());
    assert!(event.run_observation.is_none());
    assert!(event.run_outcome.is_none());
    assert!(event.run_usage.is_none());
    assert!(event.run_id.is_none());
    assert!(event.run_started.is_none());
    assert!(event.session_refresh_failed.is_none());
}

#[test]
fn v2_step_finished_samples_pin_optional_decision_and_content_timings() {
    // Core's bus reader ignores step.finished.v1 bodies. These assertions pin
    // fixture integrity, not a substitute decoder or a source of usage attribution.
    for (bytes, seq, step_id, finish_reason, decision, content_timings) in [
        (
            v2_sample!("before-step-fields/step.finished.v1.json").as_slice(),
            5,
            "1",
            "tool_calls",
            None,
            false,
        ),
        (
            v2_sample!("after/step.finished.v1.json").as_slice(),
            13,
            "2",
            "stop",
            Some("caller-decision"),
            true,
        ),
        (
            v2_sample!("after/step.finished-without-decision.v1.json").as_slice(),
            19,
            "1",
            "stop",
            None,
            true,
        ),
    ] {
        let event: Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(event["runner"], "broca");
        assert_eq!(event["seq"], seq);
        assert_eq!(event["step_id"], step_id);
        assert_eq!(event["terminal_status"], "completed");
        assert_eq!(event["provider"], "openai");
        assert_eq!(event["model"], "test-ultrafast");
        assert_eq!(event["input_tokens"], 2);
        assert_eq!(event["output_tokens"], 1);
        assert_eq!(event["finish_reason"], finish_reason);
        assert_eq!(
            event.get("route_decision_id").and_then(Value::as_str),
            decision
        );
        assert_eq!(
            event.get("sent_to_last_content_ms").and_then(Value::as_u64),
            content_timings.then_some(1)
        );
        assert_eq!(
            event
                .get("first_to_last_content_ms")
                .and_then(Value::as_u64),
            content_timings.then_some(0)
        );
    }
}

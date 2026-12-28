use crate::llm_runner_consumer::{
    apply_comment_review_cache, apply_keep_warm_for_purpose, broca_mason_stop_when,
    build_send_payload, parse_subscription_event, prepare_task_worker_send, send_policy,
    LlmRunnerRunState, RecordedSend, SendDelivery, WorkerNeeds, CORE_MODULE_ID, MODULE_ID,
    OP_SESSION_SEND, SEND_PLAN_KEY, SESSION_SEND_FRAME_KEY, THALAMUS_MODULE_ID,
};
use crate::runtime_tests::runner::llm_runner_consumer as tests;
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca;
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::canonical::{CanonicalEvent, StopReason};
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use subc_protocol::RouteTarget;

fn captured_description() -> Value {
    let captured: Value = serde_json::from_slice(include_bytes!(
        "../../../../prefrontal-core-module/src/llm_runner_consumer/fixtures/thalamus-role-describe.json"
    ))
    .unwrap();
    captured["result"].clone()
}

#[tokio::test]
async fn cache_policy_worker_send_negotiation_does_not_infer_head_from_plan_model() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    crate::core_config::applied::fixtures::publish_process_project(
        scratch.path(),
        json!({"cache":{"keep_warm":"always"}}),
    );
    for declared in [false, true] {
        for provider in ["anthropic", "openai"] {
            let runner = ScriptedBroca::new(Arc::new(|_, _| {
                Box::pin(async move { Ok(json!({"state":"active","run_id":"run-1"})) })
            }));
            let mut description = all_send_groups();
            if declared {
                description["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!("cache_policy"));
            }
            *runner.description.lock().unwrap() = description;
            let mut consumer = tests::consumer_with_raw_call_transport(runner);
            consumer.target = RouteTarget::ManagementSurface {
                module_id: if declared {
                    THALAMUS_MODULE_ID
                } else {
                    MODULE_ID
                }
                .into(),
            };
            let mut request = json!({"send_id":"worker-first", "prompt":"Hello", "plan":{
                "interactive":false,
                "model":{"provider":provider, "model":"model", "service_tier":"standard"}
            }});
            if declared {
                request["plan"]["cache"] = json!({"keep_warm":"always"});
            }
            let plan = request["plan"].clone();
            let identity = crate::fetch_plan::plan::plan_identity(&plan).unwrap();
            consumer
                .apply_session_send_capabilities(
                    scratch.path(),
                    "worker-cache-session",
                    &mut request,
                    true,
                )
                .await
                .unwrap();
            assert!(request.get("cache").is_none());
            assert_eq!(request["plan"], plan);
            assert_eq!(
                crate::fetch_plan::plan::plan_identity(&request["plan"]).unwrap(),
                identity
            );
        }
    }
}

fn anthropic_worker_cache_request() -> Value {
    json!({"send_id":"worker-first", "prompt":"Hello", "plan":{
        "interactive":false,
        "model":{"provider":"anthropic", "model":"claude-opus-5-5", "service_tier":"standard"}
    }})
}

async fn project_legacy_worker_cache(mut request: Value) -> Value {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let runner = ScriptedBroca::new(Arc::new(|_, _| {
        Box::pin(async move { Ok(json!({"state":"active","run_id":"run-1"})) })
    }));
    *runner.description.lock().unwrap() = all_send_groups();
    let consumer = tests::consumer_with_raw_call_transport(runner.clone());
    consumer
        .apply_session_send_capabilities(scratch.path(), "worker-cache-session", &mut request, true)
        .await
        .unwrap();
    consumer
        .send_call(
            scratch.path(),
            "worker-cache-session",
            None,
            OP_SESSION_SEND,
            request,
        )
        .await
        .unwrap();
    let sent = runner.calls.lock().unwrap().last().unwrap().2["params"].clone();
    sent
}

#[tokio::test]
async fn cache_policy_anthropic_consult_seat_keeps_its_exact_keyed_five_minute_cache() {
    let mut request = anthropic_worker_cache_request();
    request["cache"] = json!({"key":"consult-seat-prefix", "role":"primary", "ttl":"5m"});
    let sent = project_legacy_worker_cache(request).await;
    assert_eq!(
        sent["cache"],
        json!({"key":"consult-seat-prefix", "role":"primary", "ttl":"5m"})
    );
}

#[tokio::test]
async fn cache_policy_anthropic_comment_review_keeps_its_shared_prefix_key() {
    let mut request = anthropic_worker_cache_request();
    apply_comment_review_cache(&mut request, "hello", "review this diff");
    let sent = project_legacy_worker_cache(request).await;
    assert_eq!(
        sent["cache"],
        json!({"key":"comment-review-2cf24dba5fb0a30e"})
    );
}

#[tokio::test]
async fn cache_policy_anthropic_one_shot_sidekick_does_not_get_a_cache() {
    let mut request = anthropic_worker_cache_request();
    request["one_shot"] = json!(true);
    let sent = project_legacy_worker_cache(request).await;
    assert!(sent.get("cache").is_none());
}

#[tokio::test]
async fn cache_policy_wire_negotiation_preserves_exact_contract_and_legacy_sends() {
    use cortexkit_role_llm_runner::{cache, send::SendRequest};
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    crate::core_config::applied::fixtures::publish_process_project(
        scratch.path(),
        json!({"cache":{"keep_warm":"always"}}),
    );
    for module in [MODULE_ID, THALAMUS_MODULE_ID] {
        for declared in [false, true] {
            for planned in [false, true] {
                for one_shot in [false, true] {
                    let runner = ScriptedBroca::new(Arc::new(|_, _| {
                        Box::pin(async move { Ok(json!({"state":"active","run_id":"run-1"})) })
                    }));
                    let mut description = all_send_groups();
                    if declared {
                        description["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!("cache_policy"));
                    }
                    *runner.description.lock().unwrap() = description;
                    let mut consumer = tests::consumer_with_raw_call_transport(runner.clone());
                    consumer.target = RouteTarget::ManagementSurface {
                        module_id: module.into(),
                    };
                    let mut request: Value = serde_json::from_str(&build_send_payload("cache-session", "first", json!({
                        "prompt":"hello", "model":{"provider":"anthropic","model":"m"},
                        "cache":{"role":"primary","ttl":"5m"}, "keep_warm":"auto", "one_shot":one_shot,
                    }), json!([])).unwrap()).unwrap();
                    if planned {
                        request["plan"] = json!({"tool_items":[],"system_text_items":[]});
                    }
                    consumer
                        .apply_session_send_capabilities(
                            scratch.path(),
                            "cache-session",
                            &mut request,
                            true,
                        )
                        .await
                        .unwrap();
                    consumer
                        .send_call(
                            scratch.path(),
                            "cache-session",
                            None,
                            OP_SESSION_SEND,
                            request,
                        )
                        .await
                        .unwrap();
                    let sent = runner.calls.lock().unwrap().last().unwrap().2["params"].clone();
                    if declared {
                        let expected = if one_shot {
                            json!({"ttl":"none","keep_warm":"off"})
                        } else {
                            json!({"ttl":"short","keep_warm":"always"})
                        };
                        if planned {
                            assert!(sent.get("cache").is_none(), "{sent}");
                            assert_eq!(sent["plan"]["cache"], expected);
                            cache::check_plan(sent["plan"].as_object().unwrap()).unwrap();
                        } else {
                            assert_eq!(sent["cache"], expected);
                            cache::check_send(
                                &serde_json::from_value(sent["cache"].clone()).unwrap(),
                            )
                            .unwrap();
                        }
                        assert!(sent.get("keep_warm").is_none(), "{sent}");
                        serde_json::from_value::<SendRequest>(sent)
                            .unwrap()
                            .check_cache(true)
                            .unwrap();
                    } else if module == THALAMUS_MODULE_ID {
                        assert!(sent.get("cache").is_none(), "{sent}");
                        assert!(sent["plan"].get("cache").is_none(), "{sent}");
                    } else {
                        assert_eq!(
                            sent["cache"],
                            if one_shot {
                                json!({"mode":"none"})
                            } else {
                                json!({"role":"primary","ttl":"5m"})
                            }
                        );
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn frozen_legacy_cache_is_restored_before_strict_runner_send() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    for snapshot in [false, true] {
        let runner = ScriptedBroca::new(Arc::new(|_, request| {
            Box::pin(async move {
                Ok(match request["method"].as_str().unwrap() {
                    "session.baseline" => json!({"state":"not_yet"}),
                    "session.send" => json!({"state":"active","run_id":"restored-run"}),
                    method => panic!("unexpected call: {method}"),
                })
            })
        }));
        let mut description = all_send_groups();
        description["capabilities"]
            .as_array_mut()
            .unwrap()
            .push(json!("cache_policy"));
        *runner.description.lock().unwrap() = description.clone();
        let mut consumer = tests::consumer_with_raw_call_transport(runner.clone());
        consumer.target = RouteTarget::ManagementSurface {
            module_id: THALAMUS_MODULE_ID.into(),
        };
        assert_eq!(
            consumer
                .role_description(consumer.connection_epoch())
                .await
                .as_deref(),
            Some(&description)
        );
        let mut request = json!({"send_id":"stored-send","prompt":"work","model":{"provider":"anthropic","model":"m"},"conversation_key":"stored-conversation","cache":{"key":"prefix","ttl":"1h"}});
        if snapshot {
            request["core_non_broca_send_policy"] = json!({"admitting":true,"description":description,"parameters":{"model":request["model"],"cache":request["cache"]}});
        }
        let stored: RecordedSend =
            serde_json::from_str(&json!({"send_id":"stored-send","request":request}).to_string())
                .unwrap();
        consumer
            .send_recorded(scratch.path(), "stored-session", &stored)
            .await
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        let sent = &calls
            .iter()
            .find(|(_, _, call)| call["method"] == "session.send")
            .unwrap()
            .2["params"];
        assert_eq!(sent["cache"], json!({"ttl":"long"}));
        assert_eq!(sent["send_id"], "stored-send");
        assert_eq!(stored.request["cache"], json!({"key":"prefix","ttl":"1h"}));
        serde_json::from_value::<cortexkit_role_llm_runner::send::SendRequest>(sent.clone())
            .unwrap();
    }
}

#[tokio::test]
async fn undeclared_broca_mason_consult_and_oneshot_cache_bytes_match_main() {
    use prefrontal_core::consult::{ConsultKind, ConsultPhase};
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let runner = ScriptedBroca::new(Arc::new(|_, _| {
        Box::pin(async { Ok(json!({"state":"active","run_id":"run-1"})) })
    }));
    *runner.description.lock().unwrap() = all_send_groups();
    let consumer = tests::consumer_with_raw_call_transport(runner.clone());
    let task = ManagerTaskRecord {
        model_json: Some(json!({"providerID":"anthropic","modelID":"model"}).to_string()),
        ..Default::default()
    };
    let mason = prepare_task_worker_send(
        &task,
        "mason",
        "mason-send",
        json!({"prompt":"work","work_class":"mason","cache":{"role":"primary","ttl":"1h"}}),
        SendDelivery::Queue,
        &mut LlmRunnerRunState::default(),
    )
    .unwrap();
    let mut seat: Value = serde_json::from_str(&build_send_payload("seat", "seat-send",
        json!({"prompt":"review","model":{"provider":"anthropic","model":"model"},
            "cache":prefrontal_campaign::consult::runtime::get_consult_cache_value_for_kind(ConsultKind::Verdict, ConsultPhase::Fanout, "anthropic/model", Some("anthropic"))}), json!([])).unwrap()).unwrap();
    apply_keep_warm_for_purpose(
        &mut seat,
        prefrontal_campaign::consult::runtime::consult_send_purpose(
            ConsultKind::Verdict,
            ConsultPhase::Fanout,
            "seat",
        ),
    );
    let oneshot: Value = serde_json::from_str(&build_send_payload("oneshot", "oneshot-send",
        json!({"prompt":"classify","model":{"provider":"anthropic","model":"model"},"one_shot":true,"keep_warm":"auto"}), json!([])).unwrap()).unwrap();
    for (family, mut request, expected) in [
        (
            "mason",
            mason,
            r#"{"cache":{"role":"primary","ttl":"1h"},"keep_warm":"auto"}"#,
        ),
        ("seat", seat, r#"{"cache":{"ttl":"1h"}}"#),
        ("oneshot", oneshot, r#"{"cache":{"mode":"none"}}"#),
    ] {
        consumer
            .apply_session_send_capabilities(scratch.path(), family, &mut request, true)
            .await
            .unwrap();
        consumer
            .send_call(scratch.path(), family, None, OP_SESSION_SEND, request)
            .await
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        let sent = &calls
            .iter()
            .rev()
            .find(|(_, _, call)| call["method"] == "session.send")
            .unwrap()
            .2["params"];
        let fields: serde_json::Map<String, Value> = ["cache", "keep_warm"]
            .into_iter()
            .filter_map(|key| sent.get(key).map(|value| (key.to_owned(), value.clone())))
            .collect();
        assert_eq!(
            serde_json::to_vec(&fields).unwrap(),
            expected.as_bytes(),
            "{family}"
        );
    }
}

#[tokio::test]
async fn declared_non_broca_cache_rejects_unknown_shape_before_projection() {
    let runner = ScriptedBroca::new(Arc::new(|_, _| Box::pin(async { panic!("must not send") })));
    let mut description = all_send_groups();
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("cache_policy"));
    *runner.description.lock().unwrap() = description;
    let mut consumer = tests::consumer_with_raw_call_transport(runner);
    consumer.target = RouteTarget::ManagementSurface {
        module_id: THALAMUS_MODULE_ID.into(),
    };
    let mut request = json!({"send_id":"bad","prompt":"work","cache":{"key":"prefix","ttl":"1h","tail":"unknown"}});
    assert!(consumer
        .apply_session_send_capabilities(Path::new("."), "bad", &mut request, true)
        .await
        .is_err());
}

#[test]
fn non_broca_internal_cache_projection_requires_the_declaration() {
    use prefrontal_core::manager::WorkerSubstrate;
    for declared in [false, true] {
        let description = json!({"majors":[{"version":"llm-runner/v1"}], "capabilities":if declared { vec!["cache_policy"] } else { vec![] }});
        let internal = json!({"send_id":"send","prompt":"work","cache":{"role":"primary","ttl":"5m"},"keep_warm":"auto"});
        let mut broca = internal.clone();
        send_policy::apply_substrate_send_policy(
            &mut broca,
            WorkerSubstrate::Broca,
            Some(&description),
            true,
        )
        .unwrap();
        assert_eq!(broca, internal);
        let mut non_broca = internal;
        send_policy::apply_substrate_send_policy(
            &mut non_broca,
            WorkerSubstrate::ThalamusOpencode,
            Some(&description),
            true,
        )
        .unwrap();
        assert_eq!(
            non_broca.get("cache"),
            declared.then_some(&json!({"ttl":"short"}))
        );
        assert!(non_broca.get("keep_warm").is_none());
    }
}

#[tokio::test]
async fn cache_policy_short_planless_send_negotiates_before_journaling() {
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let config = crate::core_config::paths::project_config_path(scratch.path());
    std::fs::create_dir_all(config.parent().unwrap()).unwrap();
    std::fs::write(&config, r#"{"cache":{"keep_warm":"always"}}"#).unwrap();
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            Ok(match request["method"].as_str().unwrap() {
                "session.baseline" => json!({"state":"not_yet"}),
                "session.send" => json!({"state":"active","run_id":"run-1"}),
                method => panic!("unexpected call: {method}"),
            })
        })
    }));
    let mut description = all_send_groups();
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("cache_policy"));
    *runner.description.lock().unwrap() = description;
    let consumer = tests::consumer_with_raw_call_transport(runner.clone());
    consumer
        .send_short_without_tools(
            scratch.path(),
            "oneshot-cache",
            "first",
            json!({
                "prompt":"hello", "model":{"provider":"anthropic","model":"m"},
                "one_shot":true,
            }),
            crate::short_model_calls::ATHENA_CLASSIFY,
        )
        .await
        .unwrap();
    let calls = runner.calls.lock().unwrap();
    let sent = &calls
        .iter()
        .find(|(_, _, call)| call["method"] == "session.send")
        .unwrap()
        .2["params"];
    assert_eq!(sent["cache"], json!({"ttl":"none","keep_warm":"off"}));
    assert!(sent.get("plan").is_none());
    serde_json::from_value::<cortexkit_role_llm_runner::send::SendRequest>(sent.clone())
        .unwrap()
        .check_cache(true)
        .unwrap();
}

#[test]
fn contract_run_finished_without_a_broca_unit_is_terminal() {
    let frame = json!({
        "kind": "control", "cursor": {"wal_seq": 20, "sub_index": 0},
        "event": {"type": "run_finished", "run_id": "run-contract", "reason": "completed"},
        "runner_event": "run_ended",
    });
    let event =
        parse_subscription_event("bg-contract", &serde_json::to_vec(&frame).unwrap(), false)
            .unwrap();
    assert_eq!(event.run_id.as_deref(), Some("run-contract"));
    assert_eq!(
        event.run_observation,
        Some(HarnessRunObservation::Completed)
    );
    assert_eq!(event.cursor.unwrap().wal_seq, 20);
    assert!(event.display_flush);
    assert!(matches!(
        event.events.as_slice(),
        [
            CanonicalEvent::TurnEnded {
                stop_reason: StopReason::Stop,
                ..
            },
            CanonicalEvent::SessionStatus {
                status: CanonicalStatus::Idle,
                ..
            }
        ]
    ));

    let mut broca_frame = frame;
    broca_frame["unit"] = json!({"type": "run_started", "run_id": "run-broca"});
    let event = parse_subscription_event(
        "bg-contract",
        &serde_json::to_vec(&broca_frame).unwrap(),
        false,
    )
    .unwrap();
    assert_eq!(event.run_id.as_deref(), Some("run-broca"));
    assert_eq!(event.run_observation, Some(HarnessRunObservation::Active));
    assert!(!event.display_flush);
}

#[tokio::test]
async fn contract_read_pages_need_no_broca_lineage_state_on_either_route() {
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            assert_eq!(request["method"], "session.read");
            let from = request["params"]["from_ordinal"].as_u64().unwrap();
            assert_eq!(
                request["params"],
                json!({"from_ordinal":from,"limit":500,"max_bytes":2097152})
            );
            let entry = cortexkit_role_llm_runner::read::ReadMessage::new(
                from,
                format!("mid-{from}"),
                json!({"runner_owned":"opaque"}),
            )
            .with_role("assistant")
            .with_written_at(2000 + from);
            let page =
                cortexkit_role_llm_runner::read::ReadPage::new(1, "lineage-contract", vec![entry]);
            Ok(serde_json::to_value(if from == 0 {
                page.with_next_from_ordinal(1)
            } else {
                page
            })
            .unwrap())
        })
    }));
    let mut consumer = tests::consumer_with_raw_call_transport(runner);
    consumer.target = RouteTarget::ManagementSurface {
        module_id: THALAMUS_MODULE_ID.into(),
    };
    let messages = consumer
        .read(Path::new("/worker"), "bg-contract-read")
        .await
        .unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].role, "assistant");
    assert_eq!(messages[0].created_at, 2000);
    assert_eq!(messages[1].created_at, 2001);
    assert_eq!(messages[1].completed_at, None);
    let scope = subc_client_rs::ScopeSelector::new(
        subc_protocol::Principal::Reserved {
            module_id: CORE_MODULE_ID.into(),
        },
        "worker-scope",
        Some(1),
    );
    let page = consumer
        .read_page_in(
            Path::new("/worker"),
            "bg-contract-read",
            Some(1),
            500,
            Some(&scope),
        )
        .await
        .unwrap();
    assert_eq!(page.messages.len(), 1);
    assert_eq!(page.incarnation.as_deref(), Some("lineage-contract"));
}

fn mason_task_for_substrate(substrate: &str) -> ManagerTaskRecord {
    ManagerTaskRecord {
        agent: Some("mason".into()),
        substrate: Some(substrate.into()),
        model_json: Some(json!({"providerID": "anthropic", "modelID": "claude-test"}).to_string()),
        ..Default::default()
    }
}

/// Drive one mason initial send and one follow-up through the real wire path and
/// return the exact `session.send` params each call carried. When
/// `project_capabilities` is set, the send also passes through capability
/// negotiation against the runner's role.describe, as dispatch does.
async fn mason_wire_sends(
    runner: &Arc<ScriptedBroca>,
    module: &str,
    task: &ManagerTaskRecord,
    project_capabilities: bool,
    description: Value,
    scoped: bool,
) -> Vec<Value> {
    use crate::fetch_plan::plan::{
        build_plan, worker_role_item, ComposedTool, PlanItem, PlanSpec, ToolItem,
    };
    let mut plan = build_plan(&PlanSpec {
        tool_items: vec![ToolItem {
            item: PlanItem::new("aft", "worker", json!({})),
            tools: vec![ComposedTool::new("read", &["code.read/v1"])],
        }],
        system_text_items: vec![worker_role_item("mason")],
        ..PlanSpec::default()
    })
    .unwrap();
    plan.value["project_root"] = json!("/worker");
    plan.value["future_broca_plan_field"] = json!(true);
    plan.identity = crate::fetch_plan::plan::plan_identity(&plan.value).unwrap();
    let mut consumer = tests::consumer_with_raw_call_transport(runner.clone());
    consumer.target = RouteTarget::ManagementSurface {
        module_id: module.into(),
    };
    *runner.description.lock().unwrap() = description;
    let scope = scoped.then(|| {
        subc_client_rs::ScopeSelector::new(
            subc_protocol::Principal::Reserved {
                module_id: CORE_MODULE_ID.into(),
            },
            "worker-scope",
            Some(1),
        )
    });
    let mut state = LlmRunnerRunState::default();
    let mut sends = Vec::new();
    for (send_id, payload) in [
        (
            "initial",
            json!({
                "prompt": "do the work",
                "model": {"provider": "anthropic", "model": "claude-test"},
                "title": "mason task",
                "work_class": "mason",
                "generation": {"max_output_tokens": 1000, "temperature": 0.5},
                "stop_when": broca_mason_stop_when(),
                SEND_PLAN_KEY: {"plan": plan.value, "identity": plan.identity, "composition_digest": plan.composition_digest},
                "cache": {"mode": "auto"},
                "tool_choice": {"type": "auto"},
                "budget": {"max_tool_calls": 50},
                "auth": {"method": "apikey", "account": "test-account"},
                "context_management": {},
                "disabled_builtins": ["shell"],
                "one_shot": false,
                SESSION_SEND_FRAME_KEY: true,
            }),
        ),
        (
            "follow-up",
            json!({"prompt": "continue", "generation": {"max_output_tokens": 2000},
            "stop_when": [{"type": "step_count", "max_steps": 120}],
            "cache": {"mode": "off"}, "tool_choice": {"type": "required"}, "budget": {"max_tool_calls": 99}}),
        ),
    ] {
        let mut request = prepare_task_worker_send(
            task,
            "bg_worker",
            send_id,
            payload,
            SendDelivery::Queue,
            &mut state,
        )
        .unwrap();
        if project_capabilities {
            consumer
                .apply_session_send_capabilities(
                    Path::new("."),
                    "bg_worker",
                    &mut request,
                    send_id == "initial",
                )
                .await
                .unwrap();
        }
        consumer
            .send_call(
                Path::new("/worker"),
                "bg_worker",
                scope.as_ref(),
                OP_SESSION_SEND,
                request,
            )
            .await
            .unwrap();
        sends.push(runner.calls.lock().unwrap().last().unwrap().2["params"].clone());
    }
    sends
}

#[tokio::test]
async fn thalamus_opencode_requires_plans_and_structured_output_without_legacy_fallback() {
    for missing in ["plans", "structured_output"] {
        let runner = ScriptedBroca::new(Arc::new(|_, request| {
            Box::pin(async move { panic!("capability refusal must send nothing: {request}") })
        }));
        let mut describe = captured_description();
        if missing == "plans" {
            describe["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|group| group != "plans");
            describe["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!("structured_output"));
        }
        *runner.description.lock().unwrap() = describe;
        let placement = prefrontal_core::manager::substrate::WorkerPlacement::new(
            THALAMUS_MODULE_ID,
            Some("opencode"),
        );
        let consumer = tests::consumer_with_raw_call_transport(runner.clone())
            .with_worker_placement_for_test(placement.clone());
        let error = consumer
            .require_worker_fit(
                &placement,
                Path::new("/worker"),
                "bg_worker",
                WorkerNeeds::Mason,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(missing), "{error}");
        assert!(error.contains(THALAMUS_MODULE_ID), "{error}");
        let calls = runner.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1.harness, "opencode");
        assert_eq!(calls[0].2["method"], "role.describe");
    }
}

#[test]
fn thalamus_opencode_captured_contract_supports_the_shared_runner_ops() {
    let describe = captured_description();
    assert!(crate::fetch_plan::admission::describe_advertises_plans(
        &describe
    ));
    assert!(
        !crate::structured_output::advertised(&describe),
        "the captured live runner must fail the submit_result gate"
    );
    let ops = describe["majors"][0]["ops"].as_array().unwrap();
    for operation in [
        "session.send",
        "session.baseline",
        "session.read",
        "session.subscribe",
        "send.status",
        "run.status",
        "run.result",
        "run.cancel",
    ] {
        assert!(ops.iter().any(|op| op == operation), "missing {operation}");
    }
}

fn all_send_groups() -> Value {
    let mut description = captured_description();
    description["capabilities"] = json!([
        "plans",
        "structured_output",
        "no_tools",
        "max_output_tokens",
        "max_steps",
        "turn_directives"
    ]);
    description
}

#[tokio::test]
async fn thalamus_worker_first_send_carries_thirty_day_legacy_retention() {
    let runner = ScriptedBroca::new(Arc::new(|_, _| {
        Box::pin(async move { Ok(json!({"state": "active", "run_id": "run-1"})) })
    }));
    // Retention follows the runner receiving the send, not the task's lifecycle adapter.
    let task = mason_task_for_substrate("broca");
    let legacy = captured_description();
    let mut modern = legacy.clone();
    modern["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("session_retention"));
    for (module, description, seconds, policy) in [
        (
            THALAMUS_MODULE_ID,
            legacy.clone(),
            json!(2_592_000),
            Value::Null,
        ),
        (
            THALAMUS_MODULE_ID,
            all_send_groups(),
            Value::Null,
            Value::Null,
        ),
        (MODULE_ID, legacy, Value::Null, Value::Null),
        (
            THALAMUS_MODULE_ID,
            modern,
            Value::Null,
            json!({"keep":{"days":30}, "archive_after_days":0, "backup":false, "request_dumps":false}),
        ),
    ] {
        let sends = mason_wire_sends(&runner, module, &task, true, description, true).await;
        assert_eq!(sends[0]["retention"], seconds, "{module} first send");
        assert_eq!(sends[0]["retention_policy"], policy, "{module} first send");
        assert!(sends[1].get("retention").is_none(), "{module} follow-up");
        assert!(
            sends[1].get("retention_policy").is_none(),
            "{module} follow-up"
        );
    }
}

#[tokio::test]
async fn thalamus_session_retention_worker_wire_matches_both_advertised_policies() {
    let runner = ScriptedBroca::new(Arc::new(|_, _| {
        Box::pin(async move { Ok(json!({"state":"pending", "run_id":"run-1"})) })
    }));
    let sample: Value = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/thalamus-session-retention-v1/first-send-request.json"
    ))
    .unwrap();
    let mut expected = sample["retention_policy"].clone();
    assert_eq!(expected["keep"], json!({"days":7}));
    expected["keep"]["days"] = json!(30);
    let task = mason_task_for_substrate("broca");
    for bytes in [
        include_bytes!(
            "../../../../../test-vectors/thalamus-session-retention-v1/role-describe-opencode2.json"
        )
        .as_slice(),
        include_bytes!(
            "../../../../../test-vectors/thalamus-session-retention-v1/role-describe-claude-code.json"
        )
        .as_slice(),
    ] {
        let sends = mason_wire_sends(
            &runner,
            THALAMUS_MODULE_ID,
            &task,
            true,
            serde_json::from_slice(bytes).unwrap(),
            true,
        )
        .await;
        assert_eq!(sends[0]["retention_policy"], expected);
        assert!(sends.iter().all(|send| send.get("retention").is_none()));
        assert!(sends[1].get("retention_policy").is_none());
    }
}

#[tokio::test]
async fn live_session_retention_settings_apply_to_new_sessions_only() {
    use crate::core_config::applied::fixtures::publish_process_project;
    use crate::llm_runner_consumer::mark_raw_session_opening;

    let scratch = prefrontal_test_support::ScratchDir::new("session-retention-live");
    let root = scratch.path();
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            assert_eq!(request["method"], OP_SESSION_SEND);
            Ok(json!({"state":"active", "run_id":"run-1"}))
        })
    }));
    *runner.description.lock().unwrap() = json!({
        "majors":[{"version":"llm-runner/v1", "ops":["session.send"]}],
        "capabilities":["session_retention"],
        "session_retention":{"max_days":20}
    });
    let consumer = tests::consumer_with_raw_call_transport(runner.clone());

    publish_process_project(
        root,
        json!({"session_retention":{"masons":12,"athena":28,"sidekicks":7}}),
    );
    for (session, keep) in [
        ("bg_retention_test", json!({"days":12})),
        ("consult-retention-test", json!({"days":20})),
        ("gather-retention-test", json!({"days":20})),
        ("sidekick-original", json!({"days":7})),
    ] {
        let mut request = json!({"send_id":session,"prompt":"opening"});
        mark_raw_session_opening(&mut request);
        consumer
            .raw_call(root, session, OP_SESSION_SEND, request)
            .await
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert_eq!(
            calls.last().unwrap().2["params"]["retention_policy"]["keep"],
            keep
        );
    }

    publish_process_project(
        root,
        json!({"session_retention":{"masons":0,"athena":0,"sidekicks":0}}),
    );
    consumer
        .raw_call(
            root,
            "sidekick-original",
            OP_SESSION_SEND,
            json!({"send_id":"followup","prompt":"follow-up"}),
        )
        .await
        .unwrap();
    assert!(runner.calls.lock().unwrap().last().unwrap().2["params"]
        .get("retention_policy")
        .is_none());
    for session in [
        "bg_no_retention",
        "consult-no-retention",
        "gather-no-retention",
        "sidekick-no-retention",
    ] {
        let mut request = json!({"send_id":session,"prompt":"opening"});
        mark_raw_session_opening(&mut request);
        consumer
            .raw_call(root, session, OP_SESSION_SEND, request)
            .await
            .unwrap();
        assert_eq!(
            runner.calls.lock().unwrap().last().unwrap().2["params"]["retention_policy"]["keep"],
            "none"
        );
    }
}

/// Exercise both wire choke points with actual Mason builders, not just the pure
/// policy. Follow-ups deliberately request different admission-frozen values.
#[tokio::test]
async fn mason_sends_narrow_broca_only_fields_on_thalamus_only() {
    let runner = ScriptedBroca::new(Arc::new(|_, _| {
        Box::pin(async move { Ok(json!({"state": "active", "run_id": "run-1"})) })
    }));
    let thalamus_task = mason_task_for_substrate("thalamus-opencode");
    for scoped in [false, true] {
        let thalamus_sends = mason_wire_sends(
            &runner,
            THALAMUS_MODULE_ID,
            &thalamus_task,
            true,
            all_send_groups(),
            scoped,
        )
        .await;
        assert_eq!(thalamus_sends.len(), 2);
        let initial = &thalamus_sends[0];
        let keys: Vec<_> = initial
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            ["model", "plan", "prompt", "send_id", "structured_output",]
        );
        assert!(initial.get("generation").is_none(), "{initial}");
        assert_eq!(
            initial["model"],
            json!({"provider": "anthropic", "model": "claude-test"})
        );
        assert!(initial["plan"].is_object());
        assert!(initial["plan"].get("project_root").is_none());
        assert!(initial["plan"].get("future_broca_plan_field").is_none());
        assert!(initial["plan"]["tool_items"].is_array());
        assert!(initial["plan"]["system_text_items"].is_array());
        assert!(initial["plan"]["composition_digest"].is_string());
        assert_eq!(
            initial["structured_output"],
            crate::finalization_contract::MASON_RESULT_CONTRACT.send_member()
        );
        assert!(initial["prompt"]
            .as_str()
            .is_some_and(|prompt| !prompt.is_empty()));
        assert_eq!(
            thalamus_sends[1],
            json!({"send_id": "follow-up", "prompt": "continue"})
        );
        let describe_calls = runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, request)| request["method"] == "role.describe")
            .count();
        assert!(
            describe_calls <= 2,
            "wire filtering must reuse the cached descriptor"
        );
    }

    let broca_task = mason_task_for_substrate("broca");
    let broca_sends = mason_wire_sends(
        &runner,
        MODULE_ID,
        &broca_task,
        false,
        all_send_groups(),
        false,
    )
    .await;
    assert_eq!(broca_sends.len(), 2);
    assert_eq!(broca_sends[0]["plan"]["project_root"], "/worker");
    assert_eq!(broca_sends[0]["plan"]["future_broca_plan_field"], true);
    for (send_id, sent) in ["initial", "follow-up"].into_iter().zip(&broca_sends) {
        assert_eq!(sent["keep_warm"], json!("auto"), "{send_id}: {sent}");
        assert_eq!(sent["on_restart"], json!("resume"), "{send_id}: {sent}");
        assert!(
            sent["conversation_key"]
                .as_str()
                .is_some_and(|key| !key.is_empty()),
            "{send_id}: {sent}"
        );
        assert_eq!(sent["work_class"], json!("mason"), "{send_id}: {sent}");
        assert!(sent.get("cache").is_some());
        assert!(sent.get("tool_choice").is_some());
        assert!(sent.get("budget").is_none());
        assert!(
            sent["generation"].get("max_output_tokens").is_none(),
            "{send_id}: {sent}"
        );
        assert_eq!(sent["stop_when"], json!([{"type": "loop_finished"}]));
    }
}

#[tokio::test]
async fn non_broca_wire_drops_each_undeclared_parameter_group() {
    for (group, field) in [
        ("all", ""),
        ("no_tools", "tools"),
        ("structured_output", "structured_output"),
        ("turn_directives", "directives"),
    ] {
        let runner = ScriptedBroca::new(Arc::new(|_, _| {
            Box::pin(async move { Ok(json!({"state": "active", "run_id": "run-1"})) })
        }));
        let mut description = all_send_groups();
        description["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|value| value != group);
        *runner.description.lock().unwrap() = description;
        let mut consumer = tests::consumer_with_raw_call_transport(runner.clone());
        consumer.target = RouteTarget::ManagementSurface {
            module_id: THALAMUS_MODULE_ID.into(),
        };
        // Native Mason stop rules are Broca arrays. Use contract-form optional
        // parameters here to make each group's omission observable on the wire.
        let mut request = json!({"send_id": "initial", "prompt": "work", "tools": [],
            "generation": {"max_output_tokens": 100}, "stop_when": {"max_steps": 20},
            "structured_output": {"mode": "submit_tool", "schema": {}}, "directives": ["wake"],
            "cache": {"mode": "auto"}, "tool_choice": {"type": "auto"}, "budget": {"max_tool_calls": 10}});
        consumer
            .apply_session_send_capabilities(Path::new("."), "session", &mut request, true)
            .await
            .unwrap();
        consumer
            .send_call(
                Path::new("/worker"),
                "session",
                None,
                OP_SESSION_SEND,
                request,
            )
            .await
            .unwrap();
        let sent = runner.calls.lock().unwrap().last().unwrap().2["params"].clone();
        assert!(sent.get("stop_when").is_none(), "{sent}");
        assert!(sent.get(field).is_none(), "{group}: {sent}");
        for supported in ["tools", "structured_output", "directives"] {
            assert_eq!(
                sent.get(supported).is_some(),
                supported != field,
                "{group}: {sent}"
            );
        }
        let mut expected = vec![
            "directives",
            "prompt",
            "send_id",
            "structured_output",
            "tools",
        ];
        expected.retain(|key| *key != field);
        assert_eq!(
            sent.as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            expected,
            "{group}"
        );
    }
}

#[tokio::test]
async fn thalamus_replay_keeps_admission_snapshot_after_consumer_restart() {
    let runner = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            match request["method"].as_str().unwrap() {
                "session.baseline" => Ok(json!({"state": "ready", "baseline": {}})),
                OP_SESSION_SEND => Ok(json!({"state": "active", "run_id": "run-1"})),
                method => panic!("unexpected call {method}"),
            }
        })
    }));
    *runner.description.lock().unwrap() = all_send_groups();
    let mut consumer = tests::consumer_with_raw_call_transport(runner.clone());
    consumer.target = RouteTarget::ManagementSurface {
        module_id: THALAMUS_MODULE_ID.into(),
    };
    let mut request = json!({"send_id": "initial", "prompt": "work", "model": {"provider": "p", "model": "m"},
        "plan": {"composition_digest": "initial"}, "generation": {"max_output_tokens": 100}, "stop_when": {"max_steps": 20},
        "structured_output": {"mode": "submit_tool", "schema": {}}, "tools": [], "cache": true});
    consumer
        .apply_session_send_capabilities(Path::new("."), "session", &mut request, true)
        .await
        .unwrap();
    consumer
        .send_call(
            Path::new("/worker"),
            "session",
            None,
            OP_SESSION_SEND,
            request.clone(),
        )
        .await
        .unwrap();
    let initial = runner.calls.lock().unwrap().last().unwrap().2["params"].clone();
    assert!(initial.get("stop_when").is_none());
    drop(consumer);

    let mut restarted = tests::consumer_with_raw_call_transport(runner.clone());
    restarted.target = RouteTarget::ManagementSurface {
        module_id: THALAMUS_MODULE_ID.into(),
    };
    *runner.description.lock().unwrap() = json!({});
    // A journal round-trip keeps the snapshot even if the live request is
    // repaired with a new model, plan, or submission contract on recovery.
    let mut replay: Value = serde_json::from_slice(&serde_json::to_vec(&request).unwrap()).unwrap();
    replay["model"]["model"] = json!("changed");
    replay["plan"] = json!({"composition_digest": "changed"});
    replay["generation"] = json!({"max_output_tokens": 999});
    replay["stop_when"] = json!({"max_steps": 999});
    replay["core_non_broca_send_policy"]["parameters"]["stop_when"] = json!({"max_steps": 20});
    replay["structured_output"] = json!({"mode": "final_text", "schema": {}});
    restarted
        .send_call(
            Path::new("/worker"),
            "session",
            None,
            OP_SESSION_SEND,
            replay,
        )
        .await
        .unwrap();
    assert_eq!(
        runner.calls.lock().unwrap().last().unwrap().2["params"],
        initial
    );

    // A legacy journal lacks the snapshot. A ready baseline must suppress all
    // admission-frozen parameters rather than adopt a resumed caller's values.
    restarted.send_call(Path::new("/worker"), "session", None, OP_SESSION_SEND,
        json!({"send_id": "resume", "prompt": "continue", "model": {"provider": "p", "model": "changed"},
            "plan": {"composition_digest": "changed"}, "generation": {"max_output_tokens": 999}, "stop_when": {"max_steps": 999},
            "structured_output": {"mode": "submit_tool", "schema": {}}, "tools": []})).await.unwrap();
    assert_eq!(
        runner.calls.lock().unwrap().last().unwrap().2["params"],
        json!({"send_id": "resume", "prompt": "continue"})
    );
    // One description per consumer: the message-mark step
    // (`message_marks::project`) reads it on each connection to learn whether
    // the runner accepts the `notice`/`speaks_for` marks. The replays above
    // still match the admission snapshot, not the restarted runner's description.
    assert_eq!(
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, request)| request["method"] == "role.describe")
            .count(),
        2
    );
}

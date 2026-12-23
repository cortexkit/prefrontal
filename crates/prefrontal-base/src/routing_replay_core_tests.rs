// The pre-cutover corpus is immutable. Compare the public selection adapter's
// launch identity against its recorded answers, not against its obsolete wire
// spelling. Routing's own replay tests verify candidate choice and effects.

#[cfg(test)]
fn fresh_replay_consumer(consumer: &str) -> &str {
    match consumer {
        "mason" => prefrontal_core::module_name!(".mason"),
        "sidekick" => prefrontal_core::module_name!(".sidekick"),
        "athena" => prefrontal_core::module_name!(".athena"),
        "athena.gather" => prefrontal_core::module_name!(".athena.gather"),
        "lab" => prefrontal_core::module_name!(".lab"),
        "core" => prefrontal_core::module_name!(".wake"),
        _ => consumer,
    }
}

#[tokio::test]
async fn core_replay_requests_match_recording() {
    use cortexkit_role_routing::select::{PinOutcome, RunnerAuth};
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../prefrontal-core-module/fixtures/routing-wire/replay/core.golden.json");
    let corpus: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let mut compared = 0;
    let empty_runner = Value::Null;
    for case in corpus["cases"].as_array().unwrap() {
        for step in case["steps"].as_array().unwrap() {
            if step["method"] != "route.select" {
                continue;
            }
            let old = &step["params"];
            let Some(expected) = step["reply"].get("result") else {
                continue;
            };
            let route = if let Some(route) = expected.get("route") {
                serde_json::from_value::<RouteRef>(route.clone()).unwrap()
            } else {
                let model = &expected["selected"]["model"];
                let Some(provider) = model["providerID"].as_str() else {
                    continue;
                };
                let mut route = RouteRef::new(provider, model["modelID"].as_str().unwrap());
                route.variant = expected["selected"]["promptParams"]["variant"]
                    .as_str()
                    .or_else(|| expected["policy"]["reasoningVariant"].as_str())
                    .map(str::to_owned);
                route
            };
            let mut input = broca_input();
            input.consumer = old["consumer"].as_str().map(fresh_replay_consumer).map(str::to_owned);
            if input.consumer.is_none() {
                continue;
            }
            input.task_ref = old["task_ref"].as_str().map(str::to_owned);
            input.concurrency_slots = None;
            input.exclude_route_keys.clear();
            input.required_capabilities = None;
            input.requirements = json!({"iq":50,"eq":0});
            input.pin = old.get("pin").cloned().filter(|v| !v.is_null());
            if let Some(model) = old["modelPin"].as_str() {
                input.pin = Some(json!(model));
            }
            input.pin_fallback = old["pin_fallback"].as_str().map(str::to_owned);
            let request = v1_select_request(&input, true).unwrap();
            let body = serde_json::to_value(&request).unwrap();
            parse_select_request_serving(&body, cortexkit_role_routing::capabilities::KNOWN)
                .unwrap();
            assert!(body.get("targetAgent").is_none());
            assert!(body.get("available_routes").is_none());
            assert!(body["settings"].is_object());
            assert!(body.get("runners").is_none());
            let old_runner = expected
                .get("runner")
                .or_else(|| expected["selected"]["promptParams"].get("runner"))
                .unwrap_or(&empty_runner);
            let runner_route = if old_runner["model"].is_object() {
                serde_json::from_value(old_runner["model"].clone()).unwrap()
            } else {
                let mut runner = RouteRef::new(
                    old_runner["provider"].as_str().unwrap_or(&route.provider),
                    old_runner["model"].as_str().unwrap_or(&route.model),
                );
                runner.variant = old_runner["variant"].as_str().map(str::to_owned);
                runner
            };
            let mut runner = RunnerRef::new(BROCA_RUNNER_MODULE, runner_route);
            if let Some(auth) = old_runner.get("auth") {
                if let Some(method) = auth["method"].as_str() {
                    let provider = old_runner["provider"].as_str().unwrap_or(&route.provider);
                    let credential = match auth["account"].as_str() {
                        Some(account) => format!("{method}:{provider}:{account}"),
                        None => format!("{method}:{provider}"),
                    };
                    runner = runner.with_auth(RunnerAuth {
                        credential_id: Some(credential),
                        pool: old_runner["pool"].as_str().map(str::to_owned),
                    });
                }
            }
            let mut answer = SelectAnswer::new(
                "replayed",
                route.clone(),
                runner,
                128_000,
                16_000,
                1,
                "recorded",
            );
            if input.pin.is_some() {
                answer = answer.with_pin_outcome(if expected["pin_rejected"].is_string() {
                    PinOutcome::FellBack
                } else {
                    PinOutcome::Pinned
                });
                if let Some(reason) = expected["pin_rejected"].as_str() {
                    answer = answer.with_detail(json!({"pin_reason":reason}));
                }
            }
            answer.service_tier_chosen =
                expected["service_tier_chosen"].as_str().map(str::to_owned);
            let selected = route_select_from_v1(&request, answer)
                .unwrap_or_else(|error| panic!("{}: {error}", case["name"]));
            assert_eq!(
                selected.selected.route_key,
                route.route_key(),
                "{}",
                case["name"]
            );
            assert_eq!(selected.selected.model["providerID"], route.provider);
            assert_eq!(selected.selected.model["modelID"], route.model);
            assert_eq!(selected.selected.model["variant"], json!(route.variant));
            if let Some(old_key) = expected["selected"]["routeKey"].as_str() {
                assert_eq!(selected.selected.route_key, old_key, "{}", case["name"]);
            }
            let native = selected.selected.broca_runner().unwrap();
            if let Some(provider) = old_runner["provider"].as_str() {
                assert_eq!(native.provider, provider);
            }
            if let Some(model) = old_runner["model"].as_str() {
                assert_eq!(native.model, model);
            }
            if let Ok(legacy) = serde_json::from_value::<RouteSelectResult>(expected.clone()) {
                if let Ok(mut recorded_runner) = legacy.selected.broca_runner() {
                    recorded_runner.module = native.module.clone();
                    recorded_runner.harness = native.harness.clone();
                    assert_eq!(native, recorded_runner, "{}", case["name"]);
                }
                assert_eq!(
                    selected.selected.prompt_params.get("variant"),
                    legacy.selected.prompt_params.get("variant"),
                    "{}",
                    case["name"]
                );
            }
            assert_eq!(selected.decision_surface, DecisionSurface::V1);
            compared += 1;
        }
    }
    assert!(
        compared >= 10,
        "selection corpus unexpectedly empty: {compared}"
    );
}

#[tokio::test]
async fn every_select_member_group_is_required_before_sending() {
    use cortexkit_role_routing::capabilities::*;
    for group in [
        SELECT_SETTINGS,
        SERVICE_TIER,
        SELECT_TASK_REF,
        SELECT_EXCLUDE_PROVIDERS,
        SELECT_PREFER,
        SELECT_PREFER_PROMPT_CACHE,
        SELECT_PIN_SLOT,
    ] {
        let mut description: Value = serde_json::from_slice(&describe_reply()).unwrap();
        description["result"]["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|value| value != group);
        let (recorder, routing) =
            routing(Ok(serde_json::to_vec(&description).unwrap()), Vec::new());
        let mut input = broca_input();
        input.service_tier = Some(cortexkit_role_routing::service_tier::ServiceTier::Fast);
        input.exclude_route_keys.push("excluded".into());
        input.prefer_prompt_cache = true;
        input.pin = Some(json!({"slot":"custom_tier"}));
        let error = recorder
            .select_route_preferred(input, "provider/model")
            .await
            .unwrap_err();
        assert!(v1_select_refusal(&error).is_some(), "{group}: {error}");
        assert!(bodies(&routing, ROUTE_SELECT_OP).is_empty(), "{group}");
    }
}

#[test]
fn pin_fallback_values_and_tier_consumer_precedence_are_exact() {
    for fallback in [None, Some("none"), Some("route"), Some("other")] {
        let mut input = broca_input();
        input.pin = Some(json!({"slot":"slot"}));
        input.pin_fallback = fallback.map(str::to_owned);
        let body = serde_json::to_value(v1_select_request(&input, true).unwrap()).unwrap();
        assert_eq!(
            body.get("pin_fallback").cloned(),
            fallback
                .filter(|value| *value == "route")
                .map(|_| json!("route"))
        );
        assert_eq!(body["settings"]["tier_consumer"], "slot");
        input.tier_consumer = Some("explicit".into());
        assert_eq!(
            serde_json::to_value(v1_select_request(&input, true).unwrap()).unwrap()["settings"]
                ["tier_consumer"],
            "explicit"
        );
    }
}

#[tokio::test]
async fn isolated_probe_has_no_affinity_hold_or_usage_and_is_cancelled() {
    use cortexkit_role_routing::select::PinOutcome;
    let admitted = answer("provider", "model", None).with_pin_outcome(PinOutcome::Pinned);
    let (recorder, routing) = routing(Ok(describe_reply()), vec![Ok(answer_reply(&admitted))]);
    assert!(!recorder
        .route_is_cooled("provider/model", "ignored", 0)
        .await
        .unwrap());
    let sent = bodies(&routing, ROUTE_SELECT_OP);
    assert_eq!(sent.len(), 1);
    let request = &sent[0]["params"];
    assert_eq!(request["pin"], "provider/model");
    assert_eq!(request["hold_ok"], false);
    assert_eq!(request["hold_wait_max_s"], 0);
    for member in ["affinity", "concurrency_slots", "pin_fallback"] {
        assert!(request.get(member).is_none());
    }
    let reports = bodies(&routing, "route.report");
    assert_eq!(reports.len(), 1);
    assert_eq!(
        reports[0]["params"],
        json!({"decision_id":"dec_v1","outcome":"cancelled"})
    );
    assert!(bodies(&routing, ROUTE_RECORD_USAGE_OP).is_empty());
}

#[tokio::test]
async fn refused_and_lost_probes_never_retry_selection_or_report_usage() {
    for reply in [
        Err(RoutingCallError::Module {
            code: "pin_unavailable".into(),
            message: "held".into(),
            detail: Some(
                json!({"pin":"provider/model","reason":"quota_exhausted","reset_at_ms":4_000_000_000_000_u64}),
            ),
        }),
        Err(RoutingCallError::Transport("reply lost".into())),
    ] {
        let timed = matches!(reply, Err(RoutingCallError::Module { .. }));
        let (recorder, routing) = routing(Ok(describe_reply()), vec![reply]);
        let result = recorder
            .route_is_cooled("provider/model", "ignored", 0)
            .await;
        if timed {
            assert_eq!(result, Ok(true));
        } else {
            assert!(result.is_err());
        }
        assert_eq!(bodies(&routing, ROUTE_SELECT_OP).len(), 1);
        assert!(bodies(&routing, "route.report").is_empty());
        assert!(bodies(&routing, ROUTE_RECORD_COOLDOWN_OP).is_empty());
    }
}

#[tokio::test]
async fn public_account_revalidation_reads_limits_without_reselection() {
    for (state, reset, limited) in [
        ("available", None, false),
        ("unknown", None, false),
        ("limited", Some(4_000_000_000_000_u64), true),
    ] {
        let mut result = json!({"provider":"vendor","account_id":"work","limit_state":state});
        if let Some(reset) = reset {
            result["reset_at_ms"] = json!(reset);
        }
        let (recorder, routing) = routing(
            Ok(describe_reply()),
            vec![Ok(serde_json::to_vec(&json!({"result":result})).unwrap())],
        );
        let result = recorder
            .revalidate_worker_account(broca_input(), "vendor/model:high", "apikey:vendor:work")
            .await;
        if limited {
            assert!(
                matches!(result,Err(PoolCallError::Refused{ref code,..}) if code=="account_pool_exhausted")
            );
        } else {
            assert_eq!(result, Ok(None));
        }
        assert!(bodies(&routing, ROUTE_SELECT_OP).is_empty());
        assert_eq!(
            bodies(&routing, "route.account_status")[0]["params"],
            json!({"provider":"vendor","account_id":"work"})
        );
    }
}


#[tokio::test]
async fn invalid_checked_describe_is_a_typed_no_request_failure() {
    for invalid in ["role", "ops", "requirements"] {
        let mut description: Value = serde_json::from_slice(&describe_reply()).unwrap();
        match invalid {
            "role" => description["result"]["role"] = json!("other"),
            "ops" => description["result"]["ops"] = json!([]),
            _ => description["result"]["requirement_fields"] = json!([]),
        }
        let (recorder, routing) =
            routing(Ok(serde_json::to_vec(&description).unwrap()), Vec::new());
        let error = recorder.select_route(broca_input()).await.unwrap_err();
        assert_eq!(
            v1_select_refusal(&error).unwrap().code,
            RefusalCode::RoutingUnavailable
        );
        assert!(bodies(&routing, ROUTE_SELECT_OP).is_empty());
    }
}

#[tokio::test]
async fn probes_require_hold_and_report_groups_before_selection() {
    for group in ["select_hold_control", "report_outcomes"] {
        let mut description: Value = serde_json::from_slice(&describe_reply()).unwrap();
        description["result"]["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|value| value != group);
        let (recorder, routing) =
            routing(Ok(serde_json::to_vec(&description).unwrap()), Vec::new());
        assert!(recorder
            .route_is_cooled("provider/model", "provider/model", 0)
            .await
            .is_err());
        assert!(bodies(&routing, ROUTE_SELECT_OP).is_empty());
        assert!(bodies(&routing, "route.report").is_empty());
    }
}

#[tokio::test]
async fn account_status_requires_its_group_before_any_read() {
    let mut description: Value = serde_json::from_slice(&describe_reply()).unwrap();
    description["result"]["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|value| value != "account_status");
    description["result"]["ops"]
        .as_array_mut()
        .unwrap()
        .retain(|value| value != "route.account_status");
    let (recorder, routing) = routing(Ok(serde_json::to_vec(&description).unwrap()), Vec::new());
    assert!(recorder
        .revalidate_worker_account(broca_input(), "vendor/model", "apikey:vendor:work")
        .await
        .is_err());
    assert!(bodies(&routing, "route.account_status").is_empty());
    assert!(bodies(&routing, ROUTE_SELECT_OP).is_empty());
}

#[test]
fn key_pool_pin_preserves_recorded_route_runner_tier_and_launch() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../prefrontal-core-module/fixtures/routing-wire/replay/key-pool-public.golden.json");
    let bytes = std::fs::read(&path).unwrap_or_else(|error| {
        panic!(
            "waiting_for_key_pool_public_replay: provider fixture {} is not available: {error}",
            path.display(),
        )
    });
    let corpus: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(corpus["cases"].as_array().unwrap().len(), 6);
    let mut compared = 0;
    let mut pinned = 0;
    let mut delegated = 0;
    for case in corpus["cases"].as_array().unwrap() {
        let launches = case["launches"].as_array().unwrap();
        for launch in launches.iter().filter(|launch| {
            launch["kind"]
                .as_str()
                .unwrap()
                .ends_with("routing-v1-select")
        }) {
            assert_eq!(launch["frame_type"], "Response");
            let answer: SelectAnswer =
                serde_json::from_value(launch["reply"]["result"].clone()).unwrap();
            let legacy = launches
                .iter()
                .find(|legacy| {
                    legacy["kind"].as_str().unwrap().ends_with("legacy-select")
                        && legacy["reply"]["result"]["route"] == launch["reply"]["result"]["route"]
                })
                .expect("each public selection has an independently recorded legacy selection");
            let recorded = &legacy["reply"]["result"];
            let mut input = broca_input();
            input.consumer = launch["params"]["consumer"].as_str().map(str::to_owned);
            input.requirements = launch["params"]["requirements"].clone();
            input.required_capabilities = None;
            input.exclude_route_keys.clear();
            input.concurrency_slots = None;
            input.task_ref = None;
            input.send_id = None;
            input.task_id = None;
            input.pin = launch["params"].get("pin").cloned();
            input.pin_fallback = None;
            let core_request = v1_select_request(&input, true).unwrap();
            let body = serde_json::to_value(&core_request).unwrap();
            let mut recorded_request = launch["params"].clone();
            recorded_request.as_object_mut().unwrap().remove("runners");
            recorded_request["settings"] = json!({});
            assert_eq!(body, recorded_request, "{}", case["name"]);
            check_answer(&core_request, &answer).unwrap();
            let selection = route_select_from_v1(&core_request, answer.clone()).unwrap();
            assert_eq!(
                selection.selected.route_key,
                recorded["selected"]["routeKey"].as_str().unwrap()
            );
            let native = selection.selected.broca_runner().unwrap();
            assert_eq!(native.module.as_deref(), Some(answer.runner.module.as_str()));
            assert_eq!(native.harness, answer.runner.harness);
            assert_eq!(
                native.provider,
                recorded["runner"]["provider"].as_str().unwrap()
            );
            assert_eq!(native.model, recorded["runner"]["model"].as_str().unwrap());
            assert_eq!(
                native.variant,
                recorded["runner"]["variant"].as_str().map(str::to_owned)
            );
            assert_eq!(
                selection.selected.prompt_params["service_tier_chosen"],
                recorded["service_tier_chosen"]
            );
            assert_eq!(
                selection.selected.model["variant"],
                recorded["route"]["variant"]
            );
            assert_eq!(
                native.pool,
                recorded["runner"]["pool"].as_str().map(str::to_owned)
            );
            let raw = crate::llm_runner_consumer::build_send_payload("pool-parity", "send", json!({
                "model":selection.selected.prompt_params,"route_decision_id":answer.decision_id,"prompt":"work"
            }), json!([])).unwrap();
            let mut send: Value = serde_json::from_str(&raw).unwrap();
            let runner_owned = answer
                .runner
                .auth
                .as_ref()
                .is_some_and(|auth| auth.pool.is_some() && auth.credential_id.is_none());
            let description = if runner_owned {
                json!({"capabilities":["routed_accounts","account_route"],"routed_accounts":["oauth","chatgpt","apikey"]})
            } else {
                json!({"capabilities":["routed_accounts","account_route"],"routed_accounts":["oauth","chatgpt"]})
            };
            crate::llm_runner_consumer::LlmRunnerConsumer::project_send_capabilities(
                "pool-parity",
                &mut send,
                Some(description),
                false,
            )
            .unwrap();
            let typed: cortexkit_role_llm_runner::send::SendRequest =
                serde_json::from_value(send.clone()).unwrap();
            assert_eq!(
                typed.route_decision_id.as_deref(),
                Some(answer.decision_id.as_str())
            );
            if runner_owned {
                let route = typed.account_route.as_ref().unwrap();
                assert_eq!(route.provider, answer.route.provider);
                assert_eq!(route.model, answer.route.model);
                assert_ne!(route.provider, answer.runner.model.provider);
                assert!(send["auth"].get("account").is_none());
            } else {
                assert!(typed.account_route.is_none());
                assert_eq!(send["auth"], recorded["runner"]["auth"]);
            }
            if let Some(auth) = &answer.runner.auth {
                if auth.credential_id.is_some() {
                    assert_eq!(
                        serde_json::to_value(native.auth.as_ref().unwrap()).unwrap(),
                        recorded["runner"]["auth"],
                        "{}",
                        case["name"]
                    );
                } else {
                    assert_eq!(native.auth.as_ref().unwrap().method, "apikey");
                    assert!(native.auth.as_ref().unwrap().account.is_none());
                    let lease = launches
                        .iter()
                        .find(|lease| {
                            lease["kind"]
                                .as_str()
                                .unwrap()
                                .ends_with("routing-v1-account-for")
                                && lease["params"]["decision_id"] == answer.decision_id
                        })
                        .unwrap();
                    assert_eq!(lease["params"]["provider"], answer.route.provider);
                    assert_eq!(lease["params"]["model"], answer.route.model);
                    let credential = lease["reply"]["result"]["account"]["credential_id"]
                        .as_str()
                        .unwrap();
                    let expected = crate::routing_wire::RunnerModel::pinned(
                        credential,
                        &native.model,
                        native.variant.as_deref(),
                    )
                    .unwrap();
                    assert_eq!(
                        serde_json::to_value(expected.auth).unwrap(),
                        recorded["runner"]["auth"]
                    );
                    delegated += 1;
                }
            } else {
                assert!(native.auth.is_none());
            }
            if input.pin.is_some() {
                assert!(answer.pin_outcome.is_some());
                assert!(body.get("pin_fallback").is_none());
                pinned += 1;
            }
            compared += 1;
        }
    }
    assert_eq!((compared, pinned, delegated), (7, 4, 2));
}

#[cfg(test)]
struct StampedLink {
    project: String,
    transport: Arc<V1Routing>,
    decisions: Arc<Mutex<std::collections::HashMap<String, String>>>,
}
#[cfg(test)]
impl RoutingLink for StampedLink {
    fn call(&self, bytes: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        Box::pin(async move {
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            let method = body["method"].as_str().unwrap();
            let decision = body["params"]
                .get("decisionID")
                .or_else(|| body["params"].get("decision_id"))
                .and_then(Value::as_str);
            if let Some(decision) = decision {
                if self.decisions.lock().unwrap().get(decision) != Some(&self.project) {
                    self.transport.bodies.lock().unwrap().push(body);
                    return Err(RoutingCallError::Module {
                        code: "unknown_decision".into(),
                        message: "wrong project connection".into(),
                        detail: None,
                    });
                }
            }
            if method == ROUTE_SELECT_OP {
                assert_eq!(body["params"]["settings"]["project_id"], self.project);
            }
            let reply = self.transport.call(bytes).await?;
            if method == ROUTE_SELECT_OP {
                let answer: SelectAnswer =
                    cortexkit_role_routing::wire::read_reply(&reply).unwrap();
                self.decisions
                    .lock()
                    .unwrap()
                    .insert(answer.decision_id, self.project.clone());
            }
            Ok(reply)
        })
    }
    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        self.transport.catalog_list()
    }
}
#[cfg(test)]
struct ProjectDialer {
    default: Arc<StampedLink>,
    links: std::collections::HashMap<PathBuf, Arc<StampedLink>>,
    roots: Mutex<Vec<PathBuf>>,
}
#[cfg(test)]
impl RoutingDialer for ProjectDialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        let link = self.default.clone() as Arc<dyn RoutingLink>;
        Box::pin(async move { Ok(link) })
    }
    fn dial_project(&self, root: PathBuf) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        self.roots.lock().unwrap().push(root.clone());
        let link = self
            .links
            .get(&root)
            .expect("bind at the authority root")
            .clone() as Arc<dyn RoutingLink>;
        Box::pin(async move { Ok(link) })
    }
}

#[tokio::test]
async fn project_connections_and_followups_survive_record_restart_without_root_inference() {
    use cortexkit_role_routing::select::ProjectSettings;
    let scratch = prefrontal_core_store::ScratchDir::new("routing-project-connections");
    let root_a = scratch.path().join("A");
    let root_b = scratch.path().join("B");
    crate::persona::workspace_prompt::observe_project_directory("select-project-A", &root_a);
    crate::persona::workspace_prompt::observe_project_directory("select-project-B", &root_b);
    let decisions = Arc::new(Mutex::new(std::collections::HashMap::new()));
    let link = |project: &str, decision: &str| {
        let mut answer = answer(
            "provider",
            if project.ends_with('B') {
                "model-b"
            } else {
                "model-a"
            },
            None,
        )
        .with_project_settings(ProjectSettings::None);
        answer.decision_id = decision.into();
        Arc::new(StampedLink {
            project: project.into(),
            decisions: decisions.clone(),
            transport: Arc::new(V1Routing {
                describe: Ok(describe_reply()),
                select: Mutex::new(vec![Ok(answer_reply(&answer))]),
                bodies: Mutex::new(Vec::new()),
            }),
        })
    };
    let a = link("select-project-A", "decision-A");
    let b = link("select-project-B", "decision-B");
    let dialer = Arc::new(ProjectDialer {
        default: a.clone(),
        links: std::collections::HashMap::from([
            (root_a.clone(), a.clone()),
            (root_b.clone(), b.clone()),
        ]),
        roots: Mutex::new(Vec::new()),
    });
    let mut recorder = LazyRoutingCooldownRecorder::with_dialer(dialer.clone());
    recorder.project_root = Some(root_a.clone());
    let mut input = broca_input();
    input.project_root = Some(root_b.to_string_lossy().into_owned());
    let selected = recorder.select_route(input).await.unwrap();
    assert_eq!(selected.selected.route_key, "provider/model-b");
    recorder.select_route(broca_input()).await.unwrap();
    let mut record = json!({"decisionID":"decision-B","project_root":root_b});
    persist_selection_project(&mut record, &selected);
    assert_eq!(record["project_id"], "select-project-B");
    let encoded = record.to_string();
    drop(recorder);
    let recorder = LazyRoutingCooldownRecorder::with_dialer(dialer.clone());
    let mut restored: Value = serde_json::from_str(&encoded).unwrap();
    restored["project_root"] = json!(root_a);
    let task = prefrontal_core::manager::task_record::ManagerTaskRecord {
        background_task_id: "project-task".into(),
        routing_json: Some(restored.to_string()),
        ..Default::default()
    };
    restore_task_project(&recorder, &task);
    recorder
        .set_decision_outcome("decision-B", RouteOutcome::Completed, None)
        .await
        .unwrap();
    assert_eq!(bodies(&b.transport, ROUTE_SET_DECISION_OUTCOME_OP).len(), 1);
    assert!(bodies(&a.transport, ROUTE_SET_DECISION_OUTCOME_OP).is_empty());
    let wrong = recorder.for_project("select-project-A").unwrap();
    assert!(wrong
        .set_decision_outcome("decision-B", RouteOutcome::Completed, None)
        .await
        .unwrap_err()
        .contains("unknown_decision"));
    let scoped = task_recorder(
        &(Arc::new(recorder) as Arc<dyn RouteCooldownRecorder>),
        &task,
    );
    scoped
        .record_cooldown(RouteCooldownUpdate {
            route_key: "provider/model-b".into(),
            capacity_key: "provider/model-b".into(),
            credential_id: None,
            cooldown_until: Some(42.0),
            quota_exhausted_until: None,
            wall_class: None,
            provider_wide: false,
            increment_quota_error: false,
            increment_failure: false,
            last_error: None,
        })
        .await
        .unwrap();
    assert_eq!(bodies(&b.transport, ROUTE_RECORD_COOLDOWN_OP).len(), 1);
    assert!(bodies(&a.transport, ROUTE_RECORD_COOLDOWN_OP).is_empty());
    scoped
        .select_legacy_panel(RouteSelectPanelInput {
            consumer: prefrontal_core::module_name!(".athena").to_string(),
            project_root: Some(root_a.to_string_lossy().into_owned()),
            package_tokens: None,
            task_id: "stored-panel-replacement".into(),
            seed: None,
            panel_spec: json!({"class":"AUDIT"}),
            substrate: WorkerSubstrate::Broca,
            exclude_route_keys: vec!["provider/old-seat".into()],
            required_capabilities: None,
            available_models: Vec::new(),
            subscription_keys: Vec::new(),
            send_id: None,
        })
        .await
        .unwrap();
    let replacements = bodies(&b.transport, ROUTE_SELECT_PANEL_OP);
    assert_eq!(replacements.len(), 1);
    assert_eq!(replacements[0]["params"]["project_root"], json!(root_b));
    assert!(bodies(&a.transport, ROUTE_SELECT_PANEL_OP).is_empty());
    assert_eq!(
        *dialer.roots.lock().unwrap(),
        vec![root_b.clone(), root_a.clone(), root_b, root_a]
    );

    // On a fresh recorder, a decision-only caller has the report registration,
    // not the task or a cached project. It should still reach the selected root.
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "routing-project-connections",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    store
        .routing_report_register_decision("decision-B", Some("select-project-B"), 0)
        .unwrap();
    let restarted = LazyRoutingCooldownRecorder::with_dialer(dialer);
    restarted.set_report_store(store);
    restarted
        .set_decision_outcome("decision-B", RouteOutcome::Completed, None)
        .await
        .unwrap();
    assert_eq!(bodies(&b.transport, ROUTE_SET_DECISION_OUTCOME_OP).len(), 2);
    restarted.cancel_route_decision("decision-B").await.unwrap();
    let reports = bodies(&b.transport, "route.report");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0]["params"]["outcome"], "cancelled");
    assert!(bodies(&a.transport, "route.report").is_empty());
}

#[tokio::test]
async fn availability_public_rows_follow_timed_refusal_readings() {
    const TABLE: &[(&str, [&str; 3])] = &[
        ("available", ["available", "available", "available"]),
        ("route-cooldown", ["fallback", "wait", "wait"]),
        ("quota-wall", ["fallback", "wait", "wait"]),
        ("provider-wall", ["fallback", "wait", "wait"]),
        ("credential-fence", ["fallback", "wait", "wait"]),
        ("no-eligible-account", ["available", "available", "wait"]),
        ("all-accounts-held", ["available", "available", "wait"]),
        (
            "capacity-exhausted",
            ["available", "available", "available"],
        ),
        ("unsupported-pin", ["fallback", "fail", "fail"]),
        ("unsupported-runner", ["fail", "fail", "fail"]),
        ("unknown-reset", ["fallback", "fail", "fail"]),
        ("all-routes-timed-unavailable", ["wait", "wait", "wait"]),
        ("all-routes-untimed-unavailable", ["fail", "fail", "fail"]),
    ];
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../prefrontal-core-module/fixtures/routing-wire/replay/availability-public.golden.json");
    let corpus: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(corpus["cases"].as_array().unwrap().len(), TABLE.len());
    for (name, expected) in TABLE {
        let case = corpus["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["name"] == *name)
            .unwrap();
        let launches = case["launches"].as_array().unwrap();
        assert_eq!(launches.len(), 3, "{name}: fallback, no-fallback and probe");
        for (index, launch) in launches.iter().enumerate() {
            let pin = launch["params"]["pin"].as_str().unwrap();
            let reply = if launch["frame_type"] == "Response" {
                let mut answer: SelectAnswer =
                    serde_json::from_value(launch["reply"]["result"].clone()).unwrap();
                // The recorded provider uses a stand-in runner. Core asks for
                // Broca; native model identity remains the recorded one.
                answer.runner.module = BROCA_RUNNER_MODULE.into();
                assert!(
                    answer.pin_outcome.is_some(),
                    "{name}: pinned answers name their outcome"
                );
                Ok(answer_reply(&answer))
            } else {
                let refusal: Refusal = serde_json::from_value(launch["reply"].clone()).unwrap();
                Err(RoutingCallError::Module {
                    code: refusal.code.as_str().into(),
                    message: refusal.message,
                    detail: Some(Value::Object(refusal.detail)),
                })
            };
            let (recorder, routing) = routing(Ok(describe_reply()), vec![reply]);
            let reading = if index == 2 {
                match recorder.route_is_cooled(pin, pin, 1_800_000_000_000).await {
                    Ok(false) => "available",
                    Ok(true) => "wait",
                    Err(_) => "fail",
                }
            } else {
                let mut input = broca_input();
                input.pin = Some(json!(pin));
                input.pin_fallback = (index == 0).then(|| "route".into());
                input.exclude_route_keys = launch["params"]["exclude"]
                    .as_array()
                    .map(|keys| {
                        keys.iter()
                            .map(|key| key.as_str().unwrap().to_owned())
                            .collect()
                    })
                    .unwrap_or_default();
                match recorder.select_route(input).await {
                    Ok(selection) => {
                        let old = &launch["reply"]["result"]["route"];
                        assert_eq!(
                            selection.selected.route_key,
                            format!(
                                "{}/{}",
                                old["provider"].as_str().unwrap(),
                                old["model"].as_str().unwrap()
                            )
                        );
                        if selection.selected.prompt_params["pin_outcome"] == "fell_back" {
                            "fallback"
                        } else {
                            "available"
                        }
                    }
                    Err(error) => {
                        if v1_select_refusal(&error)
                            .and_then(|refusal| refusal.wait_until_ms())
                            .is_some()
                        {
                            "wait"
                        } else {
                            "fail"
                        }
                    }
                }
            };
            assert_eq!(reading, expected[index], "{name}/{}", launch["kind"]);
            assert_eq!(bodies(&routing, ROUTE_SELECT_OP).len(), 1, "{name}");
            if index != 2 {
                assert!(bodies(&routing, "route.report").is_empty());
            }
            assert!(bodies(&routing, ROUTE_RECORD_USAGE_OP).is_empty());
        }
    }
}

#[tokio::test]
async fn explicit_model_pin_overrides_slot_but_retains_its_tier_lookup() {
    let selected = answer("provider", "model", None)
        .with_pin_outcome(cortexkit_role_routing::select::PinOutcome::Pinned);
    let (recorder, routing) = routing(Ok(describe_reply()), vec![Ok(answer_reply(&selected))]);
    let mut input = broca_input();
    input.pin = Some(json!({"slot":"old_slot"}));
    input.pin_fallback = Some("route".into());
    recorder
        .select_pinned_route(input, "provider/model")
        .await
        .unwrap();
    let sent = bodies(&routing, ROUTE_SELECT_OP);
    let params = &sent[0]["params"];
    assert_eq!(params["pin"], "provider/model");
    assert_eq!(params["settings"]["tier_consumer"], "old_slot");
    assert!(params.get("pin_slot").is_none());
    assert!(params.get("pin_fallback").is_none());
}

#[tokio::test]
async fn task_ids_with_spaces_or_two_hundred_bytes_keep_only_log_correlation() {
    for task in ["task with space".to_owned(), "x".repeat(200)] {
        let (recorder, routing) = routing(
            Ok(describe_reply()),
            vec![Ok(answer_reply(&answer("provider", "model", None)))],
        );
        let mut input = broca_input();
        input.send_id = None;
        input.task_id = Some(task.clone());
        input.task_ref = Some(task.clone());
        let selected = recorder.select_route(input).await.unwrap();
        assert_eq!(selected.selected.route_key, "provider/model");
        let sent = bodies(&routing, ROUTE_SELECT_OP);
        let params = &sent[0]["params"];
        assert!(params.get("task_ref").is_none());
        assert_eq!(
            params["correlation_id"],
            task.chars()
                .take(cortexkit_role_routing::select::CORRELATION_ID_MAX_CHARS)
                .collect::<String>()
        );
    }
}

#[tokio::test]
async fn consumer_not_target_agent_controls_selection_and_consumerless_records_send_nothing() {
    let (recorder, routing) = routing(
        Ok(describe_reply()),
        vec![Ok(answer_reply(&answer("provider", "model", None)))],
    );
    let mut input = broca_input();
    input.target_agent = "mason".into();
    input.consumer = Some(prefrontal_core::module_name!(".wake").into());
    input.requirements = json!({});
    recorder.select_route(input.clone()).await.unwrap();
    assert_eq!(
        bodies(&routing, ROUTE_SELECT_OP)[0]["params"]["consumer"],
        prefrontal_core::module_name!(".wake")
    );
    for agent in ["oracle", "athena", "unknown", "none"] {
        input.consumer = None;
        input.target_agent = agent.into();
        let error = recorder.select_route(input.clone()).await.unwrap_err();
        let refusal = v1_select_refusal(&error).unwrap();
        assert_eq!(refusal.code, RefusalCode::UnknownConsumer);
        assert_eq!(refusal.detail["consumer"], agent);
    }
    assert_eq!(bodies(&routing, ROUTE_SELECT_OP).len(), 1);
}

#[test]
fn settings_chosen_fast_tier_passes_select_and_panel_contract_checks_without_a_local_cap() {
    use cortexkit_role_routing::{panel::*, service_tier::ServiceTier};
    let mut request = v1_select_request(&broca_input(), true).unwrap();
    let fast = answer("provider", "model", None).with_service_tier_chosen(ServiceTier::Fast);
    check_answer(&request, &fast).unwrap();
    let mut panel = SelectPanelRequest::new(PanelClass::Audit, "core");
    panel.settings = Some(SelectSettings::new());
    panel.runners = Some(vec![BROCA_RUNNER_MODULE.into()]);
    let result = SelectPanelAnswer::new(
        "panel",
        PanelPolicy::new(1, 1, 0),
        vec![PanelSeat::new(0, PanelPhase::Top, fast.clone())],
    );
    check_panel_answer(&panel, &result).unwrap();
    request.service_tier = Some(ServiceTier::Standard);
    panel.service_tier = Some(ServiceTier::Standard);
    assert!(check_answer(&request, &fast).is_err());
    assert!(check_panel_answer(&panel, &result).is_err());
    request.service_tier = None;
    panel.service_tier = None;
    let mut unknown = fast;
    unknown.service_tier_chosen = Some("unknown-tier".into());
    assert!(check_answer(&request, &unknown).is_err());
    let result = SelectPanelAnswer::new(
        "panel",
        PanelPolicy::new(1, 1, 0),
        vec![PanelSeat::new(0, PanelPhase::Top, unknown)],
    );
    assert!(check_panel_answer(&panel, &result).is_err());
}

#[tokio::test]
async fn the_base_runner_constraint_does_not_require_the_optional_harness_member_group() {
    let mut description: Value = serde_json::from_slice(&describe_reply()).unwrap();
    description["result"]["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|group| group != SELECT_HARNESS);
    let (recorder, routing) = routing(
        Ok(serde_json::to_vec(&description).unwrap()),
        vec![Ok(answer_reply(&answer("provider", "model", None)))],
    );
    recorder.select_route(broca_input()).await.unwrap();
    let sent = bodies(&routing, ROUTE_SELECT_OP);
    assert_eq!(sent.len(), 1);
    assert!(sent[0]["params"].get("runners").is_none());
    assert!(sent[0]["params"].get("harness").is_none());
}

#[tokio::test]
async fn invalid_pin_slots_are_refused_locally_before_discovery() {
    let (recorder, routing) = routing(Ok(describe_reply()), Vec::new());
    for slot in [
        json!(""),
        json!("Wrong"),
        json!("a b"),
        json!("a".repeat(65)),
        json!(7),
        Value::Null,
    ] {
        let mut input = broca_input();
        input.pin = Some(json!({"slot":slot}));
        let refusal = v1_select_refusal(&recorder.select_route(input).await.unwrap_err()).unwrap();
        assert_eq!(refusal.code, RefusalCode::InvalidRequest);
        assert_eq!(refusal.detail["field"], "pin_slot");
    }
    assert!(routing.bodies.lock().unwrap().is_empty());
}

#[test]
fn worker_placement_select_has_no_runner_or_harness_constraint() {
    let request = v1_select_request(&broca_input(), true).unwrap();
    let body = serde_json::to_value(&request).unwrap();
    assert!(body.get("runners").is_none());
    assert!(body.get("harness").is_none());
    assert!(body.get("available_routes").is_none());
    let mut selected = answer("provider", "model", None);
    selected.runner.module = crate::llm_runner_consumer::THALAMUS_MODULE_ID.into();
    selected.runner.harness = Some("pi".into());
    let result = route_select_from_v1(&request, selected).unwrap();
    let runner = result.selected.broca_runner().unwrap();
    assert_eq!(runner.placement().module, crate::llm_runner_consumer::THALAMUS_MODULE_ID);
    assert_eq!(runner.placement().harness, "pi");
}

/// Entorhinal with a list of projects that a test can add to.
#[cfg(test)]
#[derive(Default)]
struct ProjectList {
    registered: Mutex<Vec<(String, PathBuf)>>,
    reads: std::sync::atomic::AtomicUsize,
}
#[cfg(test)]
impl crate::projects_consumer::ProjectsConsumer for ProjectList {
    fn enumerate<'a>(
        &'a self,
    ) -> BoxFuture<
        'a,
        Result<
            crate::projects_consumer::ProjectsEnumerateResult,
            crate::projects_consumer::UnavailableCause,
        >,
    > {
        use crate::projects_consumer::{EnumeratedProject, ProjectsEnumerateResult};
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let projects = self
            .registered
            .lock()
            .unwrap()
            .iter()
            .map(|(id, root)| EnumeratedProject {
                rootless: false,
                project_id: id.clone(),
                name: id.clone(),
                workspace_id: None,
                roots: vec![root.to_string_lossy().into_owned()],
                root_records: None,
                implicit: false,
                ref_kind: "root".into(),
                device_fingerprint: None,
                last_route_activity_ms: None,
            })
            .collect();
        Box::pin(async move {
            Ok(ProjectsEnumerateResult {
                workspaces: Vec::new(),
                projects,
                generation: 1,
            })
        })
    }
    fn resolve<'a>(
        &'a self,
        _canonical_root: &'a str,
    ) -> BoxFuture<'a, Option<crate::projects_consumer::ProjectsResolveResult>> {
        Box::pin(async { None })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn a_project_registered_a_moment_ago_gets_its_model() {
    use std::sync::atomic::Ordering::SeqCst;
    let scratch = prefrontal_core_store::ScratchDir::new("routing-new-project");
    let (first, second) = (scratch.path().join("first"), scratch.path().join("second"));
    let link = |project: &str| {
        let answer = answer("provider", "model", None)
            .with_project_settings(cortexkit_role_routing::select::ProjectSettings::None);
        let transport = Arc::new(V1Routing {
            describe: Ok(describe_reply()),
            select: Mutex::new(vec![Ok(answer_reply(&answer))]),
            bodies: Mutex::new(Vec::new()),
        });
        Arc::new(StampedLink {
            project: project.into(),
            decisions: Arc::default(),
            transport,
        })
    };
    let dialer = Arc::new(ProjectDialer {
        default: link("none"),
        links: std::collections::HashMap::from([
            (first.clone(), link("pj-first")),
            (second.clone(), link("pj-second")),
        ]),
        roots: Mutex::new(Vec::new()),
    });
    let list = Arc::new(ProjectList::default());
    let recorder = LazyRoutingCooldownRecorder::with_dialer(dialer.clone());
    recorder.set_projects_consumer(crate::projects_consumer::SharedProjectsConsumer::new(
        list.clone(),
    ));
    // The list is read and good for a minute; both projects come after that.
    recorder.lease_project(Some("pj-first")).await.err().unwrap();
    let register = |id: &str, root: &PathBuf| {
        list.registered.lock().unwrap().push((id.into(), root.clone()));
    };

    register("pj-first", &first);
    let reads = list.reads.load(SeqCst);
    recorder.lease_project(Some("pj-first")).await.unwrap();
    assert_eq!(list.reads.load(SeqCst), reads + 1);
    recorder.lease_project(Some("pj-first")).await.unwrap();
    assert_eq!(list.reads.load(SeqCst), reads + 1, "a known project reads nothing");

    register("pj-second", &second);
    let mut input = broca_input();
    input.project_root = Some(second.to_string_lossy().into_owned());
    recorder.select_route(input).await.unwrap();
    assert_eq!(*dialer.roots.lock().unwrap(), [first, second]);

    let reads = list.reads.load(SeqCst);
    let refused = recorder.lease_project(Some("pj-missing")).await.err().unwrap();
    assert!(refused.contains("no registered folder"), "{refused}");
    assert_eq!(list.reads.load(SeqCst), reads + 1, "one more read per question");
}

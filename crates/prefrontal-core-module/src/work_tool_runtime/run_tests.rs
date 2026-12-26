use super::*;

#[test]
fn routing_refusal_summary_caps_untrusted_blocking_fields_and_drops_other_reasons() {
    use cortexkit_role_routing::errors::{NoRouteReason, Refusal};
    use prefrontal_base::routing_cooldown::v1_select_refusal_error;

    let long = "🧱".repeat(1_000);
    let mut refusal = Refusal::no_route(NoRouteReason::AllInadequate, None);
    refusal.message = format!("routing refused\n{long}");
    refusal.detail.insert(
        "blockingCauses".into(),
        json!([{"reason":format!("unknown-{long}"),"routeKey":format!("p/{long}")}]),
    );
    refusal.detail.insert(
        "rejected".into(),
        Value::Array(
            (0..100)
                .map(|n| json!({"reason":format!("reason-{n:03}-{long}"),"routeKey":long}))
                .collect(),
        ),
    );
    let rendered = routing_refusal_summary(&v1_select_refusal_error(&refusal));
    assert!(rendered.len() < 200, "{rendered}");
    assert_eq!(rendered.lines().count(), 2);
    assert!(rendered.lines().nth(1).unwrap().starts_with("unknown-"));
    assert!(rendered.ends_with("…."));

    let untyped = routing_refusal_summary(&long);
    assert!(untyped.len() <= 240);
    assert!(untyped.ends_with('…'));
}

type Calls = Arc<Mutex<Vec<(String, Value)>>>;

async fn fixture() -> (Arc<CoreState>, RouteContext) {
    use prefrontal_core::work_graph::{
        store::WorkGraphStore,
        types::{CreateWorkItemInput, WorkItemType},
    };

    let (handler, route) =
        crate::bind_identity_tests::session_state_fixture_with_manager("pi", true, |_| {}).await;
    let state = handler.state().unwrap();
    // The stubbed calls answer everything but who owns the item: that comes from the store.
    let mut item = CreateWorkItemInput::new(WorkItemType::Task, "Retry");
    item.id = Some("wi_retry".into());
    item.created_by = Some(route.session.clone());
    state.store.create_item(&item).unwrap();
    (state, route)
}

fn work<'a>(
    state: &'a Arc<CoreState>,
    route: &'a RouteContext,
    args: &'a Value,
    calls: &Calls,
    campaign: bool,
    launch_error: Option<bool>,
) -> Work<'a> {
    let calls = calls.clone();
    Work {
        state,
        route,
        args,
        id: args["id"].as_str().map(str::to_owned),
        ids: vec![],
        key: "work-run-ses_caller-call".into(),
        now: 1,
        ask_wake_probe: None,
        keepalive: None,
        items: Mutex::new(HashMap::from([(
            "wi_retry".into(),
            Some(
                json!({"id":"wi_retry", "type":"task", "status":"open", "title":"Retry", "description":"Original brief"}),
            ),
        )])),
        misses: Mutex::new(HashMap::new()),
        call_stub: Some(Box::new(move |method, params| {
            calls.lock().unwrap().push((method.into(), params));
            Some(match method {
                "work.campaign_view" if campaign => {
                    Ok(json!({"rows":[{"id":"wi_retry", "status":"cancelled"}]}))
                }
                "work.campaign_view" => Err(refused("not_campaign_owned", "not a campaign")),
                "work.executions" => Ok(json!(["bg_latest"])),
                "manager.get_task" => Ok(json!({"taskState":"cancelled"})),
                "manager.adopt_operator_launch" => Ok(json!({"adopted":false})),
                "manager.launch" | "work.rearm_slice" if launch_error == Some(false) => {
                    Err(refused(
                        "continue_from_refused",
                        "continue_from refused: bg_other is not an execution of wi_retry.",
                    ))
                }
                "manager.launch" if launch_error == Some(true) => Ok(
                    json!({"ok":false, "code":"continue_from_refused", "error":"continue_from refused: bg_other is not an execution of wi_retry."}),
                ),
                "manager.launch" => Ok(
                    json!({"retryPreservationNotice":"Preserving", "retryDecisionNotice":"Decision"}),
                ),
                "work.rearm_slice" => Ok(
                    json!({"itemId":"wi_retry", "attemptsSuperseded":2, "epicFailureCleared":true, "nextOrdinal":1, "restoredItemIds":["wi_retry"]}),
                ),
                other => panic!("unexpected operation {other}"),
            })
        })),
    }
}

/// A retry inspects each execution's task row for its reasoning demand (iq)
/// and again for the retry addenda of never-started executions; each row is
/// read from core once per call.
#[tokio::test]
async fn retry_reads_each_execution_task_once() {
    let (state, route) = fixture().await;
    let args = json!({"action":"run", "id":"wi_retry"});
    let calls = Calls::default();
    let mut work = work(&state, &route, &args, &calls, false, None);
    let recorded = calls.clone();
    work.call_stub = Some(Box::new(move |method, params| {
        recorded.lock().unwrap().push((method.into(), params));
        Some(match method {
            "work.campaign_view" => Err(refused("not_campaign_owned", "not a campaign")),
            "work.executions" => Ok(json!(["bg_first", "bg_second", "bg_latest"])),
            "manager.get_task" => Ok(json!({"taskState":"cancelled"})),
            other => panic!("unexpected operation {other}"),
        })
    }));
    // No execution names a reasoning demand (iq), so the retry stops at that check, after
    // both passes over the executions.
    assert_eq!(
        run(&work).await.unwrap(),
        "Error: work run requires iq as an integer 0-100."
    );
    let calls = calls.lock().unwrap();
    let mut reads: Vec<&str> = calls
        .iter()
        .filter(|(method, _)| method == "manager.get_task")
        .map(|(_, params)| params["backgroundTaskId"].as_str().unwrap())
        .collect();
    reads.sort();
    assert_eq!(reads, ["bg_first", "bg_latest", "bg_second"]);
}

#[tokio::test]
async fn retry_uses_recorded_model_pin_unless_the_caller_overrides_it() {
    let (state, route) = fixture().await;
    let original = "google/antigravity-gemini-4-neon:high";
    let override_pin = "openai/gpt-6.1-terra:xhigh";
    for (recorded_pin, explicit_pin, expected) in [
        (Some(original), None, Some(original)),
        (Some(original), Some(override_pin), Some(override_pin)),
        (None, None, None),
    ] {
        let mut args = json!({"action":"run", "id":"wi_retry"});
        if let Some(pin) = explicit_pin {
            args["model"] = json!(pin);
        }
        let calls = Calls::default();
        let mut work = work(&state, &route, &args, &calls, false, None);
        work.call_stub = Some(Box::new(move |method, params| {
            Some(match method {
                "work.campaign_view" => Err(refused("not_campaign_owned", "not a campaign")),
                "work.executions" => Ok(json!(["bg_old", "bg_latest"])),
                "manager.get_task" => {
                    let mut routing = json!({"requirements":{"iq":72},"routeKey":override_pin});
                    if params["backgroundTaskId"] == "bg_old" {
                        routing["modelPin"] = json!(recorded_pin);
                    }
                    Ok(json!({"taskState":"error", "routingJson":routing.to_string()}))
                }
                "manager.adopt_operator_launch" => Ok(json!({"adopted":false})),
                "manager.launch" => {
                    assert_eq!(params["routing"]["modelPin"].as_str(), expected);
                    Ok(json!({}))
                }
                other => panic!("unexpected operation {other}"),
            })
        }));
        let reply = run(&work).await.unwrap();
        assert!(reply.starts_with("Retried work wi_retry:"), "{reply}");
    }
}

#[tokio::test]
async fn ready_slice_run_names_its_campaign_pause() {
    let (state, route) = fixture().await;
    let args = json!({"action":"run", "id":"wi_retry"});
    let calls = Calls::default();
    let mut work = work(&state, &route, &args, &calls, true, None);
    work.call_stub = Some(Box::new(|method, _| {
        assert_eq!(method, "work.campaign_view");
        Some(Ok(json!({
            "campaign":{"id":"ct_paused", "paused":true},
            "rows":[{"id":"wi_retry", "status":"open", "blockedOn":[], "newestExecution":null, "campaignPaused":true}]
        })))
    }));
    let error = run(&work).await.unwrap_err();
    assert_eq!(error.code, "campaign_paused");
    assert!(
        error.message.starts_with("Campaign ct_paused is paused"),
        "{error:?}"
    );

    for paused in [false, true] {
        work.call_stub = Some(Box::new(move |method, _| {
            assert_eq!(method, "work.campaign_view");
            Some(Ok(json!({
                "campaign":{"id":"ct_paused", "paused":paused},
                "rows":[{"id":"wi_retry", "status":"open", "blockedOn":["wi_dependency"], "newestExecution":null}]
            })))
        }));
        assert_eq!(run(&work).await.unwrap(), "Error: work run cannot launch campaign item id wi_retry; re-arm requires an owner-cancelled, strike-cancelled, infrastructure-failed or failed-execution slice. Inspect work show; pending slices dispatch when their dependencies are settled.");
    }
}

#[tokio::test]
async fn continue_from_mint_refused_before_any_call_and_names_saved_brief() {
    let (state, route) = fixture().await;
    let calls = Calls::default();
    let brief = "# Mint brief\nKeep this wording, including the final newline.\n";
    let args = json!({"action":"run", "prompt":brief, "iq":50, "continue_from":"bg_old"});
    let error = run(&work(&state, &route, &args, &calls, false, None))
        .await
        .unwrap_err();
    assert_eq!(error.code, "continue_from_refused");
    assert!(calls.lock().unwrap().is_empty());
    let prompts = route
        .route_origin_path
        .join(".cortexkit/prefrontal/prompts");
    let files = std::fs::read_dir(&prompts)
        .unwrap_or_else(|err| panic!("expected a saved brief: {err}; {error:?}"))
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(files.len(), 1);
    let path = files[0].path();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), brief);
    assert!(error.message.contains(path.to_str().unwrap()), "{error:?}");
}

#[tokio::test]
async fn continue_from_retry_forwards_raw_value_and_changes_only_launch_identity() {
    let (state, route) = fixture().await;
    let mut requests: Vec<Value> = Vec::new();
    for value in [
        None,
        Some(json!("bg_old")),
        Some(json!("")),
        Some(json!(42)),
        Some(Value::Null),
    ] {
        let calls = Calls::default();
        let mut args = json!({"action":"run", "id":"wi_retry", "iq":50});
        if let Some(value) = value.clone() {
            args["continue_from"] = value;
        }
        let reply = run(&work(&state, &route, &args, &calls, false, None))
            .await
            .unwrap();
        assert_eq!(reply, "Preserving\nDecision\nThe retry launches automatically after preservation. A named failure will wake the owner; no new execution has been recorded yet.");
        let calls = calls.lock().unwrap();
        let mut request = calls
            .iter()
            .find(|(method, _)| method == "manager.launch")
            .unwrap()
            .1
            .clone();
        assert_eq!(request.get("continueFrom"), value.as_ref());
        let key = request["launchIdempotencyKey"].as_str().unwrap();
        assert_eq!(
            calls
                .iter()
                .find(|(method, _)| method == "manager.adopt_operator_launch")
                .unwrap()
                .1["launchIdempotencyKey"],
            key
        );
        if value.is_none() {
            assert_eq!(
                key,
                "work-run-v3:1131d5d914f19359a6017da18e0431863335c7bddb8d3377fe4086ef6db7c95c"
            );
        } else {
            assert_ne!(key, requests[0]["launchIdempotencyKey"]);
        }
        request["backgroundTaskId"] = json!("BG");
        request["directory"] = json!("ROOT");
        requests.push(request);
    }
    let mut expected = requests[0].clone();
    expected["continueFrom"] = json!("bg_old");
    expected["launchIdempotencyKey"] = requests[1]["launchIdempotencyKey"].clone();
    assert_eq!(requests[1], expected);
    let brief = "Original brief";
    assert_eq!(
        requests[0],
        json!({
            "backgroundTaskId":"BG", "providerId":"runner-head:ses_caller", "parentSessionId":"ses_caller",
            "agent":"mason", "workload":"mason", "directory":"ROOT", "description":"Retry", "prompt":brief,
            "initialPrompt":{"agent":"mason", "parts":[{"type":"text", "text":brief}]},
            "workItemID":"wi_retry", "workExecutionGeneration":2,
            "launchIdempotencyKey":"work-run-v3:1131d5d914f19359a6017da18e0431863335c7bddb8d3377fe4086ef6db7c95c",
            "routing":{"consumer":prefrontal_core::module_name!(".mason"), "targetAgent":"mason", "requirements":{"iq":50,"eq":0}, "excludedRouteKeys":[], "reselectAttempts":0},
            "parentToolCallID":"work-run-ses_caller-call"
        })
    );
}

#[tokio::test]
async fn continue_from_core_refusals_do_not_save_briefs_or_retain_items() {
    let (state, route) = fixture().await;
    for campaign in [false, true] {
        for envelope in [false, true] {
            let calls = Calls::default();
            let args =
                json!({"action":"run", "id":"wi_retry", "iq":50, "continue_from":"bg_other"});
            // Campaign slice re-arms reject routing-demand overrides such as iq.
            let mut args = args;
            if campaign {
                args.as_object_mut().unwrap().remove("iq");
            }
            if campaign && envelope {
                continue;
            }
            let error = run(&work(
                &state,
                &route,
                &args,
                &calls,
                campaign,
                Some(envelope),
            ))
            .await
            .unwrap_err();
            assert_eq!(error.code, "continue_from_refused");
            assert_eq!(
                error.message,
                "continue_from refused: bg_other is not an execution of wi_retry."
            );
            assert!(!calls
                .lock()
                .unwrap()
                .iter()
                .any(|(method, _)| matches!(method.as_str(), "work.create" | "work.get")));
            assert!(!route
                .route_origin_path
                .join(".cortexkit/prefrontal/prompts")
                .exists());
        }
    }
}

#[tokio::test]
async fn continue_from_rearm_field_rules_and_conditional_fresh_reply() {
    let (state, route) = fixture().await;
    let reply = "Re-armed wi_retry: 2 failed dispatch attempt(s) superseded; epic failure cleared; next ordinal 1. Restored: wi_retry. Original dependencies remain; slices dispatch when ready.";
    let fresh =
        "; the next dispatch starts fresh, because no failed execution has saved work to continue";
    for extra in [
        json!({}),
        json!({"prompt":"Addendum"}),
        json!({"continue_from":"bg_old"}),
        json!({"continue_from":null}),
        json!({"prompt":"Addendum", "continue_from":"bg_old", "base":"main"}),
        json!({"model":"anthropic/claude-opus-5-5:xhigh", "iq":80, "eq":70}),
    ] {
        let calls = Calls::default();
        let mut args = json!({"action":"run", "id":"wi_retry"});
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert_eq!(
            run(&work(&state, &route, &args, &calls, true, None))
                .await
                .unwrap(),
            format!(
                "{reply}{}",
                if extra.get("continue_from").is_none() {
                    fresh
                } else {
                    ""
                }
            )
        );
        let mut expected = json!({"id":"wi_retry", "callerSessionID":"ses_caller", "idempotencyKey":"work-run-ses_caller-call"});
        for (field, wire) in [
            ("continue_from", "continueFrom"),
            ("prompt", "prompt"),
            ("base", "base"),
            ("model", "model"),
            ("iq", "iq"),
            ("eq", "eq"),
        ] {
            if let Some(value) = extra.get(field) {
                expected[wire] = value.clone();
            }
        }
        assert_eq!(
            calls
                .lock()
                .unwrap()
                .iter()
                .find(|(method, _)| method == "work.rearm_slice")
                .unwrap()
                .1,
            expected
        );
    }
    for extra in [
        json!({"base":"main"}),
        json!({"continue_from":"bg_old", "title":"Other", "root":"/other"}),
    ] {
        let calls = Calls::default();
        let mut args = json!({"action":"run", "id":"wi_retry"});
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let fields = extra
            .as_object()
            .unwrap()
            .keys()
            .filter(|name| name.as_str() != "continue_from")
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(run(&work(&state, &route, &args, &calls, true, None)).await.unwrap(), format!("Error: work run on a re-armable slice accepts only id, prompt, continue_from, model, iq and eq; it does not accept {fields}."));
        assert!(!calls
            .lock()
            .unwrap()
            .iter()
            .any(|(method, _)| method == "work.rearm_slice"));
    }
}

#[tokio::test]
async fn campaign_slice_rearm_with_model_surfaces_the_owner_refusal() {
    let (state, route) = fixture().await;
    let calls = Calls::default();
    let args = json!({"action":"run", "id":"wi_retry", "model":"anthropic/claude-opus-5-5:xhigh"});
    let mut work = work(&state, &route, &args, &calls, true, None);
    let previous = work.call_stub.take().unwrap();
    work.call_stub = Some(Box::new(move |method, params| {
        if method == "work.rearm_slice" {
            assert_eq!(params["callerSessionID"], "ses_caller");
            Some(Err(refused(
                "rearm_slice_not_owner",
                "Only the campaign owner can re-arm a slice",
            )))
        } else {
            previous(method, params)
        }
    }));
    assert_eq!(run(&work).await.unwrap_err().code, "rearm_slice_not_owner");
}

#[tokio::test]
async fn campaign_slice_rearm_surfaces_advisory_failure_as_success() {
    let (state, route) = fixture().await;
    let calls = Calls::default();
    let args = json!({"action":"run", "id":"wi_retry", "prompt":"Try again"});
    let mut work = work(&state, &route, &args, &calls, true, None);
    let previous = work.call_stub.take().unwrap();
    work.call_stub = Some(Box::new(move |method, params| {
        if method == "work.rearm_slice" {
            Some(Ok(
                json!({"itemId":"wi_retry", "savedWorkWarning":"Could not confirm what earlier work the next dispatch will carry",
                "savedLeftoversPatches":["/repo/task-outputs/bg_old.leftovers.patch"]}),
            ))
        } else {
            previous(method, params)
        }
    }));
    let reply = run(&work).await.unwrap();
    assert!(reply.starts_with("Re-armed wi_retry:"), "{reply}");
    assert!(
        reply.contains("Could not confirm what earlier work"),
        "{reply}"
    );
    assert!(
        reply.contains("/repo/task-outputs/bg_old.leftovers.patch"),
        "{reply}"
    );
    assert!(!reply.contains("starts fresh"), "{reply}");
}

#[tokio::test]
async fn work_run_remedy_uses_the_effective_pins_recorded_provider_exclusion() {
    let (state, route) = fixture().await;
    for (excluded, opted_in, expects_override) in [
        ("openai", false, true),
        ("another-provider", false, false),
        ("openai", true, false),
    ] {
        let args = json!({"action":"run", "id":"wi_retry", "iq":50,
            "prompt":"Replacement prompt", "retry_refused_provider":opted_in});
        let calls = Calls::default();
        let mut work = work(&state, &route, &args, &calls, false, None);
        let item = work
            .items
            .get_mut()
            .unwrap()
            .get_mut("wi_retry")
            .unwrap()
            .as_mut()
            .unwrap();
        item["modelPin"] = json!("openai/gpt-6.2-sol:xhigh");
        item["excludedRouteKeys"] = json!([excluded]);
        let fallback = work.call_stub.take().unwrap();
        work.call_stub = Some(Box::new(move |method, params| {
            if method == "manager.launch" {
                assert_eq!(params["routing"]["modelPin"], "openai/gpt-6.2-sol:xhigh");
                Some(Err(refused(
                    "pinned_route_refused",
                    "pin_unavailable: no admitted selection",
                )))
            } else {
                fallback(method, params)
            }
        }));
        let error = run(&work).await.unwrap_err();
        assert_eq!(error.code, "pinned_route_refused");
        assert_eq!(
            error
                .message
                .contains("retry_refused_provider=true, prompt=\"<new prompt>\""),
            expects_override,
            "{error:?}"
        );
        assert_eq!(
            error
                .message
                .contains("Retry with work(action=\"run\", id=\"wi_retry\")"),
            !expects_override,
            "{error:?}"
        );
    }
}

/// A refused id retry with a new prompt saves both halves with labels, so a
/// reader resending the file does not mistake the original brief for the new
/// prompt. The first line says what to resend for each retry shape.
#[tokio::test]
async fn refused_retry_with_new_prompt_saves_both_parts_labeled() {
    let (state, route) = fixture().await;
    let args = json!({"action":"run", "id":"wi_retry", "iq":50, "prompt":"New fix brief"});
    let calls = Calls::default();
    let mut work = work(&state, &route, &args, &calls, false, None);
    let item = work
        .items
        .get_mut()
        .unwrap()
        .get_mut("wi_retry")
        .unwrap()
        .as_mut()
        .unwrap();
    item["modelPin"] = json!("openai/gpt-6.2-sol:xhigh");
    item["excludedRouteKeys"] = json!(["openai"]);
    let fallback = work.call_stub.take().unwrap();
    work.call_stub = Some(Box::new(move |method, params| {
        if method == "manager.launch" {
            Some(Err(refused(
                "pinned_route_refused",
                "pin_unavailable: no admitted selection",
            )))
        } else {
            fallback(method, params)
        }
    }));
    let error = run(&work).await.unwrap_err();
    assert_eq!(error.code, "pinned_route_refused");
    let path = error
        .message
        .rsplit("Brief saved at ")
        .next()
        .unwrap()
        .trim();
    let saved = std::fs::read_to_string(path).unwrap();
    let placeholder = saved.find("To retry with retry_refused_provider");
    assert!(
        placeholder.is_some(),
        "saved brief names what to resend: {saved}"
    );
    let original = saved.find("\n## Original brief\n");
    assert!(
        original.is_some(),
        "saved brief labels the original brief: {saved}"
    );
    let addendum = saved.find("\n## Retry addendum\n");
    assert!(
        addendum.is_some(),
        "saved brief labels the new prompt: {saved}"
    );
    assert!(
        placeholder.unwrap() < original.unwrap() && original.unwrap() < addendum.unwrap(),
        "{saved}"
    );
    assert!(saved.contains("Original brief"), "{saved}");
    assert!(saved.contains("New fix brief"), "{saved}");
}

#[tokio::test]
async fn work_run_renders_the_upstream_base_notice_once() {
    let (state, route) = fixture().await;
    let args = json!({"action":"run", "id":"wi_retry", "iq":50});
    let calls = Calls::default();
    let mut work = work(&state, &route, &args, &calls, false, None);
    let fallback = work.call_stub.take().unwrap();
    let notice = "Base: refs/remotes/origin/main at 1234567, not your checkout's HEAD, because the local branch is behind what was pushed. Pass `base` to start from another commit.";
    work.call_stub = Some(Box::new(move |method, params| {
        if method == "manager.launch" {
            Some(Ok(
                json!({"ok":true, "backgroundTaskId":"bg_upstream", "state":"queued", "upstreamBaseNotice":notice}),
            ))
        } else {
            fallback(method, params)
        }
    }));
    let text = run(&work).await.unwrap();
    assert_eq!(
        text.lines().filter(|line| *line == notice).count(),
        1,
        "{text}"
    );
}

#[tokio::test]
async fn work_run_renders_retry_carried_artifact_paths() {
    let (state, route) = fixture().await;
    let args = json!({"action":"run", "id":"wi_retry", "iq":50});
    for (paths, expected) in [
        (json!([".cortexkit/internal-docs/audits/report.md", ".cortexkit/scripts/check.sh"]),
            "Carried from the earlier execution: .cortexkit/internal-docs/audits/report.md, .cortexkit/scripts/check.sh"),
        (json!(["a", "b", "c", "d", "e"]), "Carried from the earlier execution: a, b, c, d, e"),
        (json!([]), "Carried from the earlier execution: nothing. No earlier internal docs or scripts could be found."),
    ] {
        let calls = Calls::default();
        let mut work = work(&state, &route, &args, &calls, false, None);
        let fallback = work.call_stub.take().unwrap();
        work.call_stub = Some(Box::new(move |method, params| {
            if method == "manager.launch" {
                Some(Ok(json!({"backgroundTaskId":"bg_retry", "state":"running", "retryCarriedPaths":paths})))
            } else {
                fallback(method, params)
            }
        }));
        let reply = run(&work).await.unwrap();
        assert!(reply.lines().any(|line| line == expected), "{reply}");
    }
}

#[tokio::test]
async fn work_run_summarizes_many_retry_carried_paths() {
    let (state, route) = fixture().await;
    let args = json!({"action":"run", "id":"wi_retry", "iq":50});
    let paths: Vec<String> = [
        (".cortexkit/internal-docs/audits/alpha", 60),
        (".cortexkit/internal-docs/research/beta", 50),
        (".cortexkit/scripts/tools", 25),
    ]
    .into_iter()
    .flat_map(|(folder, count)| (0..count).map(move |i| format!("{folder}/file-{i}.md")))
    .collect();
    let carried = paths.clone();
    let calls = Calls::default();
    let mut work = work(&state, &route, &args, &calls, false, None);
    let fallback = work.call_stub.take().unwrap();
    work.call_stub = Some(Box::new(move |method, params| {
        if method == "manager.launch" {
            Some(Ok(
                json!({"backgroundTaskId":"bg_retry", "state":"running", "retryCarriedPaths":carried}),
            ))
        } else {
            fallback(method, params)
        }
    }));
    let reply = run(&work).await.unwrap();
    assert!(reply.lines().any(|line| line == "Carried from the earlier execution: 135 files in 3 folders: .cortexkit/internal-docs/audits/alpha (60), .cortexkit/internal-docs/research/beta (50), .cortexkit/scripts/tools (25)"), "{reply}");
    for path in paths {
        assert!(!reply.contains(&path), "{reply}");
    }
}

#[tokio::test]
async fn work_run_places_skipped_files_before_notices() {
    let (state, route) = fixture().await;
    let args = json!({"action":"run", "id":"wi_retry", "iq":50});
    let calls = Calls::default();
    let mut work = work(&state, &route, &args, &calls, false, None);
    let fallback = work.call_stub.take().unwrap();
    work.call_stub = Some(Box::new(move |method, params| {
        if method == "manager.launch" {
            Some(Ok(
                json!({"backgroundTaskId":"bg_retry", "state":"running", "upstreamBaseNotice":"base notice", "retryContinuityNotice":"continuity notice\nSkipped files (left on disk in /old):\n\"scratch.db\" (16 bytes; database)\nNot carried: 1 cache directory.\nBranch tip moved since previous attempt (to abc); warning."}),
            ))
        } else {
            fallback(method, params)
        }
    }));
    let reply = run(&work).await.unwrap();
    assert!(reply.contains("Repository root: "));
    let after_root = reply
        .split_once("Repository root: ")
        .unwrap()
        .1
        .split_once('\n')
        .unwrap()
        .1;
    assert!(after_root.starts_with("Skipped files (left on disk in /old):\n\"scratch.db\" (16 bytes; database)\nNot carried: 1 cache directory.\nbase notice\ncontinuity notice\nBranch tip moved since previous attempt (to abc); warning."), "{reply}");
    assert_eq!(reply.matches("Skipped files (left on disk in ").count(), 1);
}

#[test]
fn retry_carried_summary_limits_folders_and_sorts_ties() {
    let paths = [
        ".cortexkit/scripts/z/file",
        ".cortexkit/scripts/a/file",
        ".cortexkit/scripts/e/file",
        ".cortexkit/scripts/b/file",
        ".cortexkit/scripts/d/file",
        ".cortexkit/scripts/c/file",
    ];
    assert_eq!(super::retry_render::carried_paths(&paths), "Carried from the earlier execution: 6 files in 6 folders: .cortexkit/scripts/a (1), .cortexkit/scripts/b (1), .cortexkit/scripts/c (1), .cortexkit/scripts/d (1), .cortexkit/scripts/e (1), and 1 more folder");
    let same_folder = [
        ".cortexkit/scripts/tool/a",
        ".cortexkit/scripts/tool/b",
        ".cortexkit/scripts/tool/c",
        ".cortexkit/scripts/tool/d",
        ".cortexkit/scripts/tool/e",
        ".cortexkit/scripts/tool/f",
    ];
    assert_eq!(
        super::retry_render::carried_paths(&same_folder),
        "Carried from the earlier execution: 6 files in 1 folder: .cortexkit/scripts/tool (6)"
    );
}

#[tokio::test]
async fn concurrency_full_work_run_reports_created_work_held_until_the_reset() {
    let (state, route) = fixture().await;
    let args = json!({"action":"run", "id":"wi_retry", "iq":50});
    let calls = Calls::default();
    let mut work = work(&state, &route, &args, &calls, false, None);
    let fallback = work.call_stub.take().unwrap();
    let reset = {
        let refusal: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/route-concurrency-full-v1/select.reply.json"
        )))
        .unwrap();
        assert_eq!(refusal["detail"]["reason"], "concurrency_full");
        refusal["detail"]["reset_at_ms"].as_i64().unwrap()
    };
    work.call_stub = Some(Box::new(move |method, params| {
        if method == "manager.launch" {
            // The manager's held-launch reply is pinned by the library's launch
            // test; the tool receives that reply, not routing's refusal.
            Some(Ok(
                json!({"ok":true, "backgroundTaskId":"bg_held", "state":"waiting",
                "reason":"concurrency_full", "retryAt":reset}),
            ))
        } else {
            fallback(method, params)
        }
    }));
    let text = run(&work).await.unwrap();
    assert!(!text.contains("launch refused"), "{text}");
    assert!(text.contains("Background Task ID: bg_held"), "{text}");
    assert!(
        text.contains("2027-01-15T08:01:00Z"),
        "the held reply names routing's reset: {text}"
    );
}

/// A retry starts a new session, so its brief repeats what every earlier
/// attempt was sent after its own brief: prompts and answers, in order.
#[tokio::test]
async fn retry_passes_on_the_messages_the_earlier_workers_got() {
    let (state, route) = fixture().await;
    state
        .store
        .with_board_write_for_test(|conn| {
            for (task, progress) in [
                ("bg_first", None),
                (
                    "bg_second",
                    Some(json!({"startupSteers":[{"effectId":"queued","text":"never drained","state":"dropped"}]}).to_string()),
                ),
            ] {
                conn.execute(
                    "INSERT INTO manager_task(background_task_id,description,substrate,task_state,status_snapshot,time_created,time_updated,started_at,session_id,progress_json)
                     VALUES(?1,?1,'broca','error','error',1,1,1,?1,?2)",
                    (task, progress),
                )?;
            }
            for (key, status) in [
                ("steer", "completed"),
                ("refused", "terminal"),
                ("joined", "waiting_on_run"),
            ] {
                conn.execute(
                    "INSERT INTO effect_intent(effect_id,effect_type,owner_provider,intent_epoch,payload_json,status,created_at)
                     VALUES(?1,'prompt_session','p',0,'{}',?2,1)",
                    (key, status),
                )?;
            }
            conn.execute(
                "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,question,asked_at,answered_at,answer)
                 VALUES('ask','parent_session','bg_first','bg_first','Which key?',90000,120000,'The new one.')",
                [],
            )
        })
        .unwrap();
    for (task, key, at, text) in [
        ("bg_first", "steer", 60_000, "Don't touch the lockfile."),
        ("bg_first", "refused", 70_000, "never arrived"),
        ("bg_second", "queued", 170_000, "never drained"),
        ("bg_second", "joined", 180_000, "Name the test."),
    ] {
        state
            .store
            .record_worker_prompt(task, key, text, at)
            .unwrap();
    }
    let brief = |args: Value| {
        let (state, route) = (&state, &route);
        async move {
            let calls = Calls::default();
            let mut work = work(state, route, &args, &calls, false, None);
            let fallback = work.call_stub.take().unwrap();
            work.call_stub = Some(Box::new(move |method, params| {
                if method == "work.executions" {
                    return Some(Ok(json!(["bg_first", "bg_second"])));
                }
                fallback(method, params)
            }));
            run(&work).await.unwrap();
            let calls = calls.lock().unwrap();
            let params = &calls
                .iter()
                .find(|(method, _)| method == "manager.launch")
                .unwrap()
                .1;
            let text = params["initialPrompt"]["parts"][0]["text"]
                .as_str()
                .unwrap();
            assert_eq!(params["prompt"], text);
            (
                text.to_owned(),
                params["launchIdempotencyKey"].as_str().unwrap().to_owned(),
            )
        }
    };
    let (text, key) =
        brief(json!({"action":"run", "id":"wi_retry", "iq":50, "prompt":"Try again."})).await;
    assert_eq!(
        text,
        "Original brief\n\n## Messages to the earlier worker\n\nAn earlier worker had this task and got these messages after the brief. They still count; where two disagree, the later one does.\n\n### 1970-01-01 00:01 UTC, instruction\nDon't touch the lockfile.\n\n### 1970-01-01 00:02 UTC, answer to its question\nQuestion: Which key?\nAnswer: The new one.\n\n### 1970-01-01 00:03 UTC, instruction\nName the test.\n\n## Retry addendum\n\nTry again."
    );
    // A resent call finds the same launch, also after a message was added.
    state
        .store
        .record_worker_prompt("bg_second", "later", "One more.", 190_000)
        .unwrap();
    let (later, same_key) =
        brief(json!({"action":"run", "id":"wi_retry", "iq":50, "prompt":"Try again."})).await;
    assert!(later.contains("One more."), "{later}");
    assert_eq!(same_key, key);
    // This prompt replaces what the provider refused, so nothing else is sent.
    let (replaced, _) = brief(json!({"action":"run", "id":"wi_retry", "iq":50, "prompt":"Reworded.", "retry_refused_provider":true})).await;
    assert_eq!(replaced, "Reworded.");
}

use super::*;
use prefrontal_core_module::core_config::applied::{fixtures, SettingsRefusal};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;
use subc_client_rs::test_support::{ModuleHarness, OperatorAnswer, OperatorRefusal};
use subc_protocol::Principal;

mod store_tool_replies;
mod tool_replies;

const PROJECT: &str = "fixture-project";

fn omitted(method: &str) -> Option<&'static str> {
    match method {
        // These can open a subscription with an empty filter and do not send a
        // terminal reply until the route is closed.
        "ask.watch_pending_for_user"
        | "artifact.list_for_user_watch"
        | "awaited_work.approvals_watch"
        | "board.versions_watch"
        | "fleet.status_watch"
        | "notice.watch"
        | "persona.list_watch"
        | "presence.delivery_watch"
        | "review.list_for_user_watch"
        | "rooms.watch_for_user"
        | "session.watch"
        | "work.graph_watch" => Some("opens a watch"),
        "runner_head.refetch_all" => Some("starts a refetch of all heads"),
        "project.folder_check" | "project.folder_hold" => {
            Some("recorded in project-folder-follow-v1")
        }
        "store.vacuum" => Some("compacts the store"),
        _ => None,
    }
}

/// Use bound-route snapshots, not caller fields in the request body. The SDK
/// still builds each RequestCtx and sends the bytes through CoreHandler.
fn callers(
    head: RouteContext,
    mut worker: RouteContext,
    root: &Path,
) -> Vec<(&'static str, Option<RouteContext>)> {
    let make = |harness: &str, carrier: Option<Principal>| RouteContext {
        route_origin_path: root.into(),
        classified_project_id: Some(PROJECT.into()),
        harness: harness.into(),
        session: "fixture-session".into(),
        scope: None,
        daemon_stamped_desktop: false,
        fed_operator: bind_is_fed_operator(carrier.as_ref()),
        principal: route_principal_label(carrier.as_ref()),
        carrier,
        ..head.clone()
    };
    let reserved = |module_id: &str| {
        Some(Principal::Reserved {
            module_id: module_id.into(),
        })
    };
    worker.principal = route_principal_label(worker.carrier.as_ref());
    let mut result = vec![
        (
            "desktop",
            Some(RouteContext {
                daemon_stamped_desktop: true,
                ..make("ck-desktop", Some(Principal::Direct))
            }),
        ),
        (
            "phone",
            Some(make("fed-phone:fixture", reserved("callosum"))),
        ),
        (
            "computer",
            Some(make("fed-computer:fixture", reserved("callosum"))),
        ),
        ("head", Some(head.clone())),
        ("worker", Some(worker)),
        ("direct", Some(make("script", Some(Principal::Direct)))),
        ("unclassified", Some(make("script", None))),
        ("no-context", None),
        (
            "catalog-consumer",
            Some(RouteContext {
                surface: RouteSurface::CatalogConsumer,
                ..make("entorhinal", reserved("entorhinal"))
            }),
        ),
    ];
    for module in [
        "amygdala",
        "astrocyte",
        "basal",
        "broca",
        "callosum",
        "cingulate",
        "entorhinal",
        "occipital",
        "prefrontal",
        "subc-mcp",
        "thalamus-harness",
        "wernicke",
    ] {
        result.push((module, Some(make(module, reserved(module)))));
    }
    result
}

fn answer(reply: &Value, root: &str) -> String {
    let result = reply.get("result").unwrap_or(reply);
    let error = if reply.get("code").is_some() {
        reply
    } else if result["error"].is_object() {
        &result["error"]
    } else if result["code"].is_string()
        && (result["ok"] == false || result["state"] == "refused" || result["status"] == "refused")
    {
        result
    } else {
        return "served".into();
    };
    let code = error["code"].as_str().expect("refusal has a code");
    let mut message = error["message"]
        .as_str()
        .or_else(|| error["reason"].as_str())
        .or_else(|| error["error"].as_str())
        .or_else(|| error["detail"].as_str())
        .unwrap_or_default()
        .replace(root, "<project>")
        .replace("ses_caller", "<session>")
        .replace("ses_old_parent", "<session>");
    if code == "breaker_active" {
        message = message.replace("Found 0s ago.", "Found <age> ago.");
    }
    json!([code, message]).to_string()
}

const MODES: [&str; 3] = ["normal", "breaker", "refused-settings"];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_operations_wire_reply() {
    // Send the SDK calls sequentially so that a preceding request can't still
    // be changing the fixture. The three state passes take several seconds.
    let rows: BTreeMap<_, _> = operations::Op::ALL
        .iter()
        .map(|op| (op.row().name, op.row()))
        // Unpublished manager operations still have a diagnostic wire path.
        // Closed tool-only rows are covered by the tool recording instead.
        .filter(|(_, row)| row.published || matches!(row.terminal, operations::Terminal::Served))
        .collect();
    let mut replies = BTreeMap::<&str, BTreeMap<String, [Vec<&str>; 3]>>::new();
    let mut caller_count = 0;
    let mut timeouts = Vec::new();
    for (mode, label) in MODES.into_iter().enumerate() {
        let (handler, worker, _) = bind_identity_tests::worker_session_gate_fixture().await;
        let state = handler.state().unwrap();
        let (_, head) = state.dispatch_route(&RouteHandle::detached(91, 1));
        let head = head.expect("registered parent route of the fixture worker");
        let root = handler.inner.connection_file_path.parent().unwrap();
        let settings = state.manager.core_config_files();
        settings.publish(fixtures::view(Some(json!({})), None));
        for project in [PROJECT, "pj-caller"] {
            settings.bind_project(root, project);
            if label == "refused-settings" {
                settings.note_project_unavailable(
                    project,
                    Some(SettingsRefusal {
                        code: "value_invalid".into(),
                        reason: "not a valid project setting".into(),
                        at_ms: 1,
                    }),
                );
            }
        }
        if label == "breaker" {
            let evidence = BreakerEvidence {
                boot_error: "fixture store damage".into(),
                attempts: 1,
                // Keep the relative age deterministic; it is not part of admission.
                first_failure_at_ms: u64::MAX,
                tripped_at_ms: u64::MAX,
                store_damaged: true,
            };
            assert!(state.breaker.0.set(evidence).is_ok());
            state.store.enter_read_only().unwrap();
        }

        let mut harness = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            std::iter::repeat_with(|| OperatorAnswer::Refused {
                refusal: OperatorRefusal::Declined,
                reason: "declined".into(),
            })
            .take(rows.len()),
        )
        .await;
        let mut routes = Vec::new();
        for (index, (caller, snapshot)) in callers(head, worker, root).into_iter().enumerate() {
            let route = harness
                .bind_route(RouteBindRequest::new(
                    RouteHandle::detached(200 + index as u16, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("script", "fixture-session"),
                ))
                .await;
            let mut bindings = state.route_contexts.lock().unwrap();
            if let Some(snapshot) = snapshot {
                bindings.records.insert(route, snapshot);
            } else {
                bindings.records.remove(&route);
            }
            routes.push((caller, route));
        }
        caller_count = routes.len();
        for &method in rows.keys() {
            if omitted(method).is_some() {
                continue;
            }
            let body = serde_json::to_vec(&json!({"method": method, "params": {}})).unwrap();
            for &(caller, route) in &routes {
                let corr = harness.send_request(route, body.clone()).await;
                let Ok(frame) =
                    tokio::time::timeout(Duration::from_secs(3), harness.read_reply(route, corr))
                        .await
                else {
                    harness.cancel_request(route, corr).await;
                    timeouts.push(format!("{method} gave no reply to {caller} in {label}"));
                    continue;
                };
                let reply: Value = serde_json::from_slice(&frame.body).unwrap_or_else(|error| {
                    panic!("{method} reply to {caller} in {label}: {error}")
                });
                let answer = answer(&reply, root.to_str().unwrap());
                replies
                    .entry(method)
                    .or_default()
                    .entry(answer)
                    .or_default()[mode]
                    .push(caller);
            }
        }
        harness.shutdown().await;
    }
    assert!(timeouts.is_empty(), "{}", timeouts.join("\n"));
    // Every caller here names its route's session, as Chat Views does in its real calls.
    for (method, answers) in &replies {
        for (answer, callers_by_mode) in answers {
            assert!(
                !answer.contains("Only Chat Views")
                    || !callers_by_mode
                        .iter()
                        .flatten()
                        .any(|caller| *caller == "occipital"),
                "{method} turns Chat Views itself away: {answer}"
            );
        }
    }

    // TSV: operation, groups of mode:caller sets (* means all), reply.
    let mut recording = String::new();
    for method in rows.keys() {
        if let Some(reason) = omitted(method) {
            writeln!(recording, "{method}\tomitted: {reason}").unwrap();
            continue;
        }
        for (answer, callers_by_mode) in &replies[method] {
            let mut groups = Vec::<(Vec<&str>, &[&str])>::new();
            for (mode, callers) in MODES.into_iter().zip(callers_by_mode) {
                if callers.is_empty() {
                    continue;
                }
                match groups.iter_mut().find(|(_, previous)| *previous == callers) {
                    Some((modes, _)) => modes.push(mode),
                    None => groups.push((vec![mode], callers)),
                }
            }
            let who = groups
                .into_iter()
                .map(|(modes, callers)| {
                    let callers = if callers.len() == caller_count {
                        "*".into()
                    } else {
                        callers.join(",")
                    };
                    format!("{}:{callers}", modes.join("+"))
                })
                .collect::<Vec<_>>()
                .join(";");
            writeln!(recording, "{method}\t{who}\t{answer}").unwrap();
        }
    }
    if let Some(path) = std::env::var_os("PREFRONTAL_RECORD_MANAGEMENT_REPLIES") {
        std::fs::write(path, &recording).unwrap();
    } else {
        let expected = include_str!("../../tests/fixtures/management/replies.tsv");
        for (index, (actual, expected)) in recording.lines().zip(expected.lines()).enumerate() {
            assert_eq!(actual, expected, "wire recording line {}", index + 1);
        }
        assert_eq!(recording, expected);
    }
}

#[tokio::test]
async fn app_refusal_values_arrive_on_the_wire_but_not_to_a_fonso() {
    let (handler, worker, _) = bind_identity_tests::worker_session_gate_fixture().await;
    let state = handler.state().unwrap();
    let (_, head) = state.dispatch_route(&RouteHandle::detached(91, 1));
    let root = handler.inner.connection_file_path.parent().unwrap();
    let settings = state.manager.core_config_files();
    settings.publish(fixtures::view(Some(json!({})), None));
    for project in [PROJECT, "pj-caller"] {
        settings.bind_project(root, project);
    }
    let mut harness = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let mut routes = BTreeMap::new();
    for (index, (caller, snapshot)) in callers(head.unwrap(), worker, root)
        .into_iter()
        .filter(|(caller, _)| matches!(*caller, "desktop" | "phone" | "head"))
        .enumerate()
    {
        let route = harness
            .bind_route(RouteBindRequest::new(
                RouteHandle::detached(200 + index as u16, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("script", "fixture-session"),
            ))
            .await;
        state
            .route_contexts
            .lock()
            .unwrap()
            .records
            .insert(route, snapshot.unwrap());
        routes.insert(caller, route);
    }

    let title = ask_wire(
        &mut harness,
        routes["phone"],
        "rooms.create",
        json!({
            "title": "a".repeat(121), "sendId": "long-title",
        }),
    )
    .await;
    assert_eq!(title["code"], "title_too_long", "{title}");
    assert_eq!(title["detail"]["most"], 120);
    assert_eq!(title["detail"]["causes"][0]["code"], "room_title_too_long");
    assert_eq!(title["detail"]["causes"][0]["values"]["most"], 120);

    let upload = ask_wire(
        &mut harness,
        routes["phone"],
        "attachment.begin",
        json!({
            "sha256": "0".repeat(64), "size": 20 * 1024 * 1024 + 1, "mime": "image/png",
        }),
    )
    .await;
    assert_eq!(upload["code"], "attachment_too_large", "{upload}");
    assert_eq!(upload["detail"]["causes"][0]["code"], "file_too_large");
    assert_eq!(
        upload["detail"]["causes"][0]["values"]["most"],
        20 * 1024 * 1024
    );

    let mut app = ask_wire(
        &mut harness,
        routes["desktop"],
        "ask.persist_answer",
        json!({
            "requestID": "ask_missing", "answer": "Yes",
        }),
    )
    .await;
    let fonso = ask_wire(
        &mut harness,
        routes["head"],
        "ask.persist_answer",
        json!({
            "requestID": "ask_missing", "answer": "Yes",
        }),
    )
    .await;
    assert_eq!(app["result"]["code"], "not_found", "{app}");
    assert_eq!(app["result"]["causes"][0]["code"], "question_gone");
    app["result"].as_object_mut().unwrap().remove("causes");
    assert_eq!(app, fonso);
    harness.shutdown().await;
}

async fn ask_wire(
    harness: &mut ModuleHarness,
    route: RouteHandle,
    method: &str,
    params: Value,
) -> Value {
    let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
    let corr = harness.send_request(route, body).await;
    serde_json::from_slice(&harness.read_reply(route, corr).await.body).unwrap()
}

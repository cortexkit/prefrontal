//! Every operation this module serves, called by a plain local program: a
//! process of the same user with no scope, no attested app and no module
//! identity, whether the daemon says so, says that it doesn't know, or says
//! nothing. Such a program must not act as the person or as a Fonso, and it
//! must not read their private text. Each operation therefore refuses it, asks
//! the person to confirm, or is named in [`OPEN`] with the reason it may answer.

use super::*;
use subc_client_rs::test_support::{ModuleHarness, OperatorAnswer, OperatorRefusal};
use subc_protocol::Principal;

/// The operations a plain local program may use, by reason. Before adding one,
/// check that its reply holds no text of a person, a Fonso or a worker, and that
/// it changes nothing for them.
const OPEN: &[(&str, &[&str])] = &[
    (
        "names, ids, labels, avatars and folders of Fonsos and projects, no text",
        &[
            "agent.avatar_read",
            "agent.github_identity",
            "agent.list",
            "agent.peer_roster",
            "agent.resolve",
            "agent.resolve_name",
            "project.resolve",
        ],
    ),
    (
        "a state, a count or a list of ids for something the caller already has the id of",
        &[
            "attachment.status",
            "session.user_command_status",
            "work.executions",
        ],
    ),
    (
        "for the terminal: the module's own health and what a restart would interrupt",
        &[
            "diagnostics.findings",
            "diagnostics.memory",
            "diagnostics.writes_census",
            "fleet.status",
            "fleet.status_watch",
            "observe.recent_runs",
            "runner_head.pending_changes",
            "window.check",
        ],
    ),
    (
        "rules for approvals, which other modules ask for; they hold no conversation text",
        &["policy.list", "policy.resolve"],
    ),
    (
        "what the module or a harness can do, no data",
        &["harness.capabilities", "role.describe"],
    ),
    (
        "ids and names for a session whose random scope ref the caller names; only a module that \
         serves the session gets to know the ref",
        &["session.describe"],
    ),
    (
        "test seams, which refuse every caller unless the module is started for a test",
        &[
            "manager.force_state",
            "manager.gate_eval",
            "manager.get_intent",
            "manager.run_inbox_pass",
            "manager.run_sweep",
            "manager.status",
            "manager.task_state",
        ],
    ),
];

/// Every code that says who may call, not what is wrong with the parameters.
const REFUSALS: &[&str] = &[
    "artifact_identity_required",
    "caller_not_admitted",
    "caller_not_module",
    "caller_not_permitted",
    "caller_not_phone",
    "caller_scope_required",
    "carrier_op_not_permitted",
    "events_get_carrier_refused",
    "facts_caller_refused",
    "head_not_registered",
    "head_reader_board_principal_required",
    "legacy_scope_unstamped",
    "not_permitted",
    "not_work_owner",
    "notice.module_principal_refused",
    "permissions_operator_required",
    "occipital_required",
    "operator_carrier_required",
    "operator_declined",
    "operator_required",
    "operator_route_required",
    "paired_prefrontal_required",
    "persona_unauthorized",
    "plain_connection_refused",
    "residence_delivery_retired",
    "session_scope_required",
    "sink_principal_refused",
    "unauthenticated",
    "unauthorized",
    "unauthorized_caller",
];

/// The chat of a Fonso on Broca, the only kind that takes a session command.
const COMMAND_SESSION: &str = "ses_command";

fn seed_command_session(state: &CoreState) {
    let agent = "agent_command";
    let store = &state.store;
    store
        .register_inbox_test_head(agent, "broca", COMMAND_SESSION)
        .unwrap();
    store
        .with_board_write_for_test(|conn| {
            let address = json!({"version": 1, "lineage": COMMAND_SESSION}).to_string();
            conn.execute(
                "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
                [agent, address.as_str()],
            )
        })
        .unwrap();
    store.register_head_session_scope(agent, 1).unwrap();
    store
        .upsert_primary_session_evidence_with_project_identity(
            COMMAND_SESSION,
            "/fixture",
            &prefrontal_core_store::ProjectIdentitySnapshot::new(
                "/fixture",
                "pj-command",
                false,
                None,
            )
            .unwrap(),
            1,
        )
        .unwrap();
}

/// Parameters for the operations that read them before they look at the caller.
fn params_before_the_gate(operation: &str) -> Value {
    match operation {
        "artifact.read_range" => {
            json!({"artifactId": "art_0000000000000001", "offset": 0, "length": 16})
        }
        "artifact.stat" => json!({"artifactId": "art_0000000000000001"}),
        "ask.attachment_content" => {
            json!({"requestID": "ask_private", "index": 0})
        }
        "llm.oneshot" => {
            json!({"prompt": "Hello", "model": {"provider": "example", "model": "fast"}})
        }
        "manager.cancel" | "manager.discard" => json!({"backgroundTaskId": "bg_broca"}),
        "peer.enqueue_message" => json!({"fromHarness": "opencode"}),
        "session.user_command" => json!({"session": COMMAND_SESSION, "command": "compact",
            "input": "", "invocation_id": "one"}),
        _ => json!({}),
    }
}

/// The reply's refusal code, wherever the operation puts it.
fn refusal_code(reply: &Value) -> Option<&str> {
    reply["code"]
        .as_str()
        .or_else(|| reply["result"]["error"]["code"].as_str())
        .or_else(|| {
            (reply["result"]["state"] == "refused")
                .then(|| reply["result"]["code"].as_str())
                .flatten()
        })
}

async fn call(
    module: &mut ModuleHarness,
    route: RouteHandle,
    method: &str,
    params: &Value,
) -> Value {
    call_within(module, route, method, params, 5).await
}

async fn call_within(
    module: &mut ModuleHarness,
    route: RouteHandle,
    method: &str,
    params: &Value,
    seconds: u64,
) -> Value {
    let request = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
    let corr = module.send_request(route, request).await;
    let read = module.read_reply(route, corr);
    match tokio::time::timeout(std::time::Duration::from_secs(seconds), read).await {
        Ok(frame) => serde_json::from_slice(&frame.body).unwrap(),
        Err(_) => {
            module.cancel_request(route, corr).await;
            json!({"error": format!("no reply in {seconds} seconds")})
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plain_program_gets_only_the_operations_that_are_open_to_it() {
    let (handler, _) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    prefrontal_core_store::agent_details_fixtures::seed(&state.store).unwrap();
    seed_command_session(&state);
    state
        .store
        .record_with_attachments_and_artifacts(
            &serde_json::from_value(json!({"requestID": "ask_private", "recipientKind": "user",
                "askerSessionID": "ses_caller", "question": "Proceed?", "askedAt": 1000}))
            .unwrap(),
            &[prefrontal_core_store::AskAttachment {
                title: "design.txt".into(),
                mime: "text/plain".into(),
                content_b64: "ZGVzaWdu".into(),
                byte_count: 6,
            }],
            &[],
            1_000,
        )
        .unwrap();

    let mut module = ModuleHarness::start(
        |handle| {
            assert!(handler.inner.confirm_handle.set(handle).is_ok());
            handler.clone()
        },
        std::iter::repeat_with(|| OperatorAnswer::Refused {
            refusal: OperatorRefusal::Declined,
            reason: "declined".into(),
        })
        .take(1000),
    )
    .await;
    let mut routes = Vec::new();
    // A program can also claim a Fonso's session: nothing checks the name.
    for (channel, harness, session, principal) in [
        (901, "script", "script-session", Some(Principal::Direct)),
        (902, "opencode", "ses_caller", Some(Principal::Direct)),
        (906, "opencode", "ses_caller", Some(Principal::Unverified)),
        (907, "opencode", "ses_caller", None),
    ] {
        let bind = RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new(harness, session),
        );
        let bind = match principal.clone() {
            Some(principal) => bind.with_principal(principal),
            None => bind,
        };
        let route = module.bind_route(bind).await;
        routes.push((format!("{session} ({principal:?})"), principal, route));
    }

    let served: std::collections::BTreeSet<_> =
        served_operations().into_iter().map(|op| op.name).collect();
    let open: std::collections::BTreeSet<_> = OPEN
        .iter()
        .flat_map(|(_, operations)| operations.iter().map(|name| (*name).to_owned()))
        .collect();
    let unknown: Vec<_> = open.difference(&served).collect();
    assert!(unknown.is_empty(), "not served any more: {unknown:?}");

    let mut answered = Vec::new();
    let mut closed = Vec::new();
    for operation in &served {
        for (session, principal, route) in &routes {
            let reply = call(
                &mut module,
                *route,
                operation,
                &params_before_the_gate(operation),
            )
            .await;
            let refused = refusal_code(&reply).is_some_and(|code| REFUSALS.contains(&code));
            match (open.contains(operation), refused) {
                (false, false) => answered.push(format!("{operation} as {session}: {reply}")),
                // An open operation may still require that the daemon attests the caller.
                (true, true) if *principal == Some(Principal::Direct) => {
                    closed.push(format!("{operation} as {session}: {reply}"))
                }
                _ => {}
            }
        }
    }
    assert!(
        answered.is_empty(),
        "a plain local program isn't refused by these operations; refuse it, or add the \
         operation to OPEN with the reason it may answer:\n{}",
        answered.join("\n")
    );
    assert!(
        closed.is_empty(),
        "these refuse a plain local program, so they don't belong in OPEN:\n{}",
        closed.join("\n")
    );

    module.shutdown().await;
}

/// The same rule on the route that serves tools: the program names a Fonso's
/// session there and must get neither its inbox nor work in its name.
#[tokio::test]
async fn a_plain_program_gets_no_tool_of_a_fonso_whose_session_it_names() {
    let (handler, _) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let bind = |channel| {
        RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ToolProvider {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new("opencode", "ses_caller"),
        )
    };
    let route = module
        .bind_route(bind(905).with_principal(Principal::Direct))
        .await;
    let unattested = [
        module
            .bind_route(bind(908).with_principal(Principal::Unverified))
            .await,
        module.bind_route(bind(909)).await,
    ];
    let head_tools = prefrontal_core_module::runner_head_tools::TOOLS;
    let seat_tools = ["submit", "emit_section", "record_claim", "record_finding"];
    let others = [
        "inbox",
        "sidekick",
        "knowhow",
        "tool.yield",
        "tool.stop_session",
    ];
    for name in head_tools.iter().chain(&seat_tools).chain(&others) {
        for route in unattested.into_iter().chain([route]) {
            let body = serde_json::to_vec(&json!({"name": name, "arguments": {}})).unwrap();
            let corr = module.send_request(route, body).await;
            let frame = module.read_reply(route, corr).await;
            let reply: Value = serde_json::from_slice(&frame.body).unwrap();
            assert_eq!(reply["code"], "session_scope_required", "{name}: {reply}");
        }
    }
    for name in ["role.describe", "tool.catalog", "tool.views"] {
        let body = serde_json::to_vec(&json!({"name": name, "arguments": {}})).unwrap();
        let corr = module.send_request(route, body).await;
        let frame = module.read_reply(route, corr).await;
        let reply: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_ne!(reply["code"], "session_scope_required", "{name}: {reply}");
    }
    module.shutdown().await;
}

/// Every quoted name with an operation's shape in the sources of the crates that
/// dispatch operations. A dispatcher can only match a name that is written there.
fn names_in_the_sources() -> std::collections::BTreeSet<String> {
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
    let mut folders: Vec<_> = [
        "prefrontal-ground",
        "prefrontal-runners",
        "prefrontal-base",
        "prefrontal-campaign",
        "prefrontal-core-module",
    ]
    .map(|name| crates.join(name).join("src"))
    .into();
    let name = regex::Regex::new(r#""([a-z][a-z_]*(?:\.[a-z_]+)+)""#).unwrap();
    let mut names = std::collections::BTreeSet::new();
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                let source = std::fs::read_to_string(path).unwrap();
                names.extend(name.captures_iter(&source).map(|found| found[1].to_owned()));
            }
        }
    }
    names
}

/// The manifest and the dispatchers name the operations separately. An operation
/// the dispatchers miss answers `unknown_method` although its handler's own tests
/// pass, and one the manifest misses would be served without anyone knowing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_wire_serves_exactly_the_declared_operations() {
    let (handler, _) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let mut module = ModuleHarness::start(
        |handle| {
            assert!(handler.inner.confirm_handle.set(handle).is_ok());
            handler.clone()
        },
        std::iter::repeat_with(|| OperatorAnswer::Confirmed).take(1000),
    )
    .await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            903,
            "alfonso-desktop",
            "every-operation",
        ))
        .await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(904, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("fed-phone:every", "every-operation"),
            )
            .with_principal(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        )
        .await;
    let mut lost = Vec::new();
    for operation in served_operations() {
        for (caller, route) in [("the desktop app", desktop), ("a phone", phone)] {
            // A watch may send nothing before its first change.
            let reply = call_within(&mut module, route, &operation.name, &json!({}), 1).await;
            if refusal_code(&reply) == Some("unknown_method") {
                lost.push(format!("{} from {caller}: {reply}", operation.name));
            }
        }
    }
    assert!(
        lost.is_empty(),
        "declared, but the request never reaches a handler:\n{}",
        lost.join("\n")
    );

    let declared: std::collections::BTreeSet<_> =
        served_operations().into_iter().map(|op| op.name).collect();
    let mut undeclared = Vec::new();
    for name in names_in_the_sources().difference(&declared) {
        // Entorhinal reaches these over internal services with their own admission.
        if name.starts_with("agent_data.") || name.starts_with("catalog_consumer.") {
            continue;
        }
        let reply = call_within(&mut module, desktop, name, &json!({}), 1).await;
        if refusal_code(&reply) != Some("unknown_method") {
            undeclared.push(format!("{name}: {reply}"));
        }
    }
    assert!(
        undeclared.is_empty(),
        "served, but the manifest doesn't declare them:\n{}",
        undeclared.join("\n")
    );
    module.shutdown().await;
}

/// The report names folders and sessions only by their number, but it is for the
/// person at this computer: a phone's request ends at the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_memory_report_answers_this_computer_and_refuses_a_phone() {
    let (handler, _) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let surface = || RouteTarget::ManagementSurface {
        module_id: prefrontal_core::MODULE_ID.into(),
    };
    let bind = |channel, harness: &str, principal| {
        RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            surface(),
            subc_protocol::BindIdentity::new(harness, "memory"),
        )
        .with_principal(principal)
    };
    let terminal = module
        .bind_route(bind(911, "script", Principal::Direct))
        .await;
    let callosum = Principal::Reserved {
        module_id: "callosum".into(),
    };
    let phone = module.bind_route(bind(912, "fed-phone:fp", callosum)).await;

    let method = prefrontal_core_module::manager_runtime::memory_report::OP;
    let reply = call(&mut module, terminal, method, &json!({})).await;
    for part in ["process", "sqlite", "held", "unexplained"] {
        assert!(reply["result"].get(part).is_some(), "no {part}: {reply}");
    }
    assert!(!reply["result"]["held"].as_array().unwrap().is_empty());
    let refused = call(&mut module, phone, method, &json!({})).await;
    assert_eq!(refusal_code(&refused), Some("not_permitted"), "{refused}");
    module.shutdown().await;
}

/// Naming a Fonso's session gives a plain program the reply it gets without one.
#[tokio::test]
async fn a_claimed_session_gives_a_plain_program_nothing() {
    let (handler, head) = bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let agent = head
        .scope
        .as_ref()
        .unwrap()
        .attributes
        .agent_id
        .clone()
        .unwrap();
    let mut claimed = head.clone();
    claimed.scope = None;
    for carrier in [None, Some(Principal::Unverified), Some(Principal::Direct)] {
        claimed.carrier = carrier;
        assert_eq!(bound_session(Some(&claimed)), None);
    }
    assert_eq!(bound_session(Some(&head)), Some(head.session.as_str()));

    let list = |route: &RouteContext| {
        futures_util::FutureExt::now_or_never(state.manager.dispatch_persona_flows(
            "persona.flows.list",
            json!({"agent": agent}),
            bound_session(Some(route)),
            operator_app_authority::operator_route(Some(route)),
            crate::app_operation::agent_configuration_app::admitted(Some(route)),
        ))
        .expect("the list waits for nothing")
    };
    let refused = list(&claimed).unwrap_err();
    assert_eq!(refused.code, "unauthorized");
    assert_eq!(refused.message, "an operator or owning agent is required");
    assert_eq!(list(&head).unwrap()["agent_id"], agent);
}

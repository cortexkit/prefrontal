//! Whose name a request carries: the caller comes from the bound route, never from the
//! request.

use super::*;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::{AskRequest, RecordAskInput};

/// A session that a runner bound: the daemon verified the module, so the session that
/// it names counts.
fn route(harness: &str, session: &str) -> RouteContext {
    RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: PathBuf::from("/tmp/route-origin"),
        classified_project_id: Some("pj-test".to_string()),
        provisional: false,
        provisional_since: None,
        generation: Some(1),
        active_identity_aware: true,
        harness: harness.to_string(),
        session: session.to_string(),
        surface: RouteSurface::Management,
        fed_operator: false,
        principal: None,
        carrier: Some(subc_protocol::Principal::Reserved {
            module_id: "thalamus-harness".into(),
        }),
        scope: None,
    }
}

fn fed_route(session: &str) -> RouteContext {
    // The daemon has verified the Callosum consumer, but the harness has no
    // phone class. Operations checking only the carrier still trust this route.
    RouteContext {
        fed_operator: true,
        ..route("alfonso-ios", session)
    }
}

fn caller_params() -> serde_json::Map<String, Value> {
    let mut object = serde_json::Map::new();
    object.insert("request".to_string(), json!("wake me at 9"));
    object.insert("callerHarness".to_string(), json!("opencode"));
    object.insert("callerSession".to_string(), json!("ses_real_caller"));
    object
}

#[test]
fn transport_caller_uses_the_bound_session_or_no_session() {
    let mut plugin = caller_params();
    stamp_transport_caller_identity(
        &mut plugin,
        Some(&route("alfonso", prefrontal_core::MODULE_ID)),
        &["callerHarness", "callerSession"],
    );
    assert_eq!(plugin["callerSession"], prefrontal_core::MODULE_ID);
    assert_eq!(plugin["callerHarness"], "alfonso");

    // Real bind identity: caller-authored fields are overwritten.
    let mut fed = caller_params();
    stamp_transport_caller_identity(
        &mut fed,
        Some(&route("opencode", "ses_bound_device")),
        &["callerHarness", "callerSession"],
    );
    assert_eq!(fed.get("callerSession"), Some(&json!("ses_bound_device")));
    assert_eq!(fed.get("callerHarness"), Some(&json!("opencode")));

    // No route: fields are removed so downstream authority fails closed.
    let mut unbound = caller_params();
    stamp_transport_caller_identity(&mut unbound, None, &["callerHarness", "callerSession"]);
    assert!(unbound.get("callerSession").is_none());
    assert!(unbound.get("callerHarness").is_none());
}

#[test]
fn ask_attachment_operator_stamp_comes_only_from_the_attested_principal() {
    let mut fed = json!({ "requestID": "ask_1", "callerOperatorAuthenticated": false });
    stamp_ask_attachment_operator(&mut fed, Some(&fed_route("phone-session")));
    assert_eq!(fed["callerOperatorAuthenticated"], true);

    // A caller-supplied true on an ordinary bind is stripped, not kept.
    let mut spoofed = json!({ "requestID": "ask_1", "callerOperatorAuthenticated": true });
    stamp_ask_attachment_operator(&mut spoofed, Some(&route("opencode", "ses_bound")));
    assert!(spoofed.get("callerOperatorAuthenticated").is_none());

    let mut unbound = json!({ "requestID": "ask_1", "callerOperatorAuthenticated": true });
    stamp_ask_attachment_operator(&mut unbound, None);
    assert!(unbound.get("callerOperatorAuthenticated").is_none());
}

#[test]
fn ask_mutation_caller_stamp_takes_the_caller_from_the_bound_route() {
    for (method, field) in [
        ("ask.append_context", "callerSession"),
        ("ask.update_user_ask", "askerSessionID"),
        ("ask.resolve_user_ask", "askerSessionID"),
        ("ask.resolve_user_ask_checked", "askerSessionID"),
    ] {
        let dismiss = method.starts_with("ask.resolve_user_ask");
        let mut claimed = json!({"requestID": "ask_x", "callerOperatorAuthenticated": true});
        claimed[field] = json!("ses_victim");

        // A real bind cannot name another session as the caller.
        let mut bound = claimed.clone();
        stamp_ask_mutation_caller_identity(
            method,
            &mut bound,
            Some(&route("opencode", "ses_bound")),
        );
        assert_eq!(bound[field], "ses_bound", "{method}");
        if dismiss {
            assert!(bound.get("callerOperatorAuthenticated").is_none());
        }

        // With no route there is no caller, so the op fails closed.
        let mut unrouted = claimed.clone();
        stamp_ask_mutation_caller_identity(method, &mut unrouted, None);
        assert!(unrouted.get(field).is_none(), "{method}");
        if dismiss {
            assert!(unrouted.get("callerOperatorAuthenticated").is_none());
        }

        let mut plugin = claimed.clone();
        stamp_ask_mutation_caller_identity(
            method,
            &mut plugin,
            Some(&route("alfonso", prefrontal_core::MODULE_ID)),
        );
        assert_eq!(plugin[field], prefrontal_core::MODULE_ID, "{method}");
        if dismiss {
            assert!(plugin.get("callerOperatorAuthenticated").is_none());
        }
    }
}

fn dismissal_fixture(recipient: &str) -> (SharedStore, AskRequest) {
    let scratch = prefrontal_test_support::ScratchDir::new("ask-dismissal-route");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            "ask-dismissal-route-test",
            scratch
                .path()
                .join("core.db")
                .to_string_lossy()
                .into_owned(),
        ))
        .unwrap()
        .with_test_scratch(scratch),
    );
    let input: RecordAskInput = serde_json::from_value(json!({
        "requestID": "ask_phone_dismissal",
        "recipientKind": recipient,
        "askerSessionID": if recipient == "user" { "ses_head" } else { "ses_worker" },
        "parentSessionID": "ses_parent",
        "question": "Should we proceed?",
        "askedAt": 1_000,
    }))
    .unwrap();
    let request = store.record(&input).unwrap();
    (store, request)
}

fn dismissal_params(request: &AskRequest) -> Value {
    json!({
        "requestID": request.request_id,
        "askerSessionID": request.asker_session_id,
        "resolution": "settled in chat",
        "at": 2_000,
    })
}

fn dismiss_from_route(store: &SharedStore, params: &mut Value, route: &RouteContext) -> Value {
    stamp_ask_mutation_caller_identity("ask.resolve_user_ask", params, Some(route));
    dispatch::dispatch("ask.resolve_user_ask", params.clone(), store, None).unwrap()
}

#[test]
fn fed_operator_phone_dismissal_settles_user_ask_and_records_resolution() {
    let (store, request) = dismissal_fixture("user");
    let mut params = dismissal_params(&request);
    params["callerOperatorAuthenticated"] = json!(false);
    let response = dismiss_from_route(&store, &mut params, &fed_route("phone-session"));
    assert_eq!(params["askerSessionID"], "phone-session");
    assert_eq!(params["requestID"], request.request_id);
    assert_eq!(response["ok"], true, "{response}");
    assert_eq!(response["request"]["requestID"], request.request_id);
    let settled = store.get(&request.request_id).unwrap().unwrap();
    assert_eq!(settled.asker_session_id, "ses_head");
    assert_eq!(settled.canceled_at, Some(2_000));
    assert_eq!(settled.answered_at, None);
    assert_eq!(settled.answer.as_deref(), Some("settled in chat"));
    let projection = store.ask_wire_projection(&settled).unwrap();
    assert_eq!(projection["resolution"], "dismissed");
    assert_eq!(projection["resolutionAtMs"], 2_000);
    assert!(store.list_pending_for_user(None).unwrap().is_empty());
}

#[test]
fn forged_operator_dismissal_on_agent_route_is_stripped_and_refused() {
    let (store, request) = dismissal_fixture("user");
    let mut params = dismissal_params(&request);
    params["callerOperatorAuthenticated"] = json!(true);
    let response = dismiss_from_route(&store, &mut params, &route("opencode", "ses_other"));
    assert!(params.get("callerOperatorAuthenticated").is_none());
    assert_eq!(params["askerSessionID"], "ses_other");
    assert_eq!(response, json!({"ok": false, "code": "not_found"}));
    assert_eq!(store.get(&request.request_id).unwrap().unwrap(), request);
}

#[test]
fn agent_dismissal_with_different_session_is_still_refused() {
    let (store, request) = dismissal_fixture("user");
    let mut params = dismissal_params(&request);
    let response = dismiss_from_route(&store, &mut params, &route("opencode", "ses_other"));
    assert_eq!(response, json!({"ok": false, "code": "not_found"}));
    assert_eq!(store.get(&request.request_id).unwrap().unwrap(), request);
}

#[test]
fn operator_dismissal_of_worker_to_head_ask_is_refused_by_name() {
    let (store, request) = dismissal_fixture("parent_session");
    let mut params = dismissal_params(&request);
    let response = dismiss_from_route(&store, &mut params, &fed_route("phone-session"));
    assert_eq!(response["ok"], false);
    assert_eq!(response["code"], "not_user_ask");
    assert!(response.get("request").is_none(), "{response}");
    assert_eq!(store.get(&request.request_id).unwrap().unwrap(), request);
}

#[test]
fn fed_operator_cannot_revise_another_sessions_user_ask() {
    let (store, request) = dismissal_fixture("user");
    let mut params = json!({
        "requestID": request.request_id,
        "askerSessionID": request.asker_session_id,
        "callerOperatorAuthenticated": true,
        "question": "A changed question",
    });
    stamp_ask_mutation_caller_identity(
        "ask.update_user_ask",
        &mut params,
        Some(&fed_route("phone-session")),
    );
    assert_eq!(params["askerSessionID"], "phone-session");
    let refused = dispatch::dispatch("ask.update_user_ask", params, &store, None).unwrap_err();
    assert_eq!(refused.message, "only the asker may update a user ask");
    assert_eq!(store.get(&request.request_id).unwrap().unwrap(), request);
}

fn clarification_params(request: &AskRequest) -> Value {
    json!({
        "requestID": request.request_id,
        "requestText": "Which service restarts?",
    })
}

fn clarify_from_route(
    store: &SharedStore,
    params: &mut Value,
    route: Option<&RouteContext>,
) -> Result<Value, op_error::OpError> {
    stamp_ask_mutation_caller_identity("ask.request_clarification", params, route);
    dispatch::dispatch("ask.request_clarification", params.clone(), store, None)
}

#[test]
fn clarification_stamp_takes_operator_only_from_the_attested_route() {
    let mut fed = json!({ "requestID": "ask_1", "requestText": "Which?", "callerOperatorAuthenticated": false });
    stamp_ask_mutation_caller_identity(
        "ask.request_clarification",
        &mut fed,
        Some(&fed_route("phone-session")),
    );
    assert_eq!(fed["callerOperatorAuthenticated"], true);

    // A caller-supplied true on an ordinary bind is stripped, not kept.
    let mut spoofed = json!({ "requestID": "ask_1", "requestText": "Which?", "callerOperatorAuthenticated": true });
    stamp_ask_mutation_caller_identity(
        "ask.request_clarification",
        &mut spoofed,
        Some(&route("opencode", "ses_bound")),
    );
    assert!(spoofed.get("callerOperatorAuthenticated").is_none());

    let mut unbound = json!({ "requestID": "ask_1", "requestText": "Which?", "callerOperatorAuthenticated": true });
    stamp_ask_mutation_caller_identity("ask.request_clarification", &mut unbound, None);
    assert!(unbound.get("callerOperatorAuthenticated").is_none());
}

#[test]
fn clarification_operator_route_clarifies_while_head_and_worker_routes_are_refused() {
    let (store, request) = dismissal_fixture("user");
    // The daemon-attested operator files the user's clarification.
    let mut operator = clarification_params(&request);
    let served = clarify_from_route(&store, &mut operator, Some(&fed_route("phone-session")))
        .expect("the operator's clarification serves");
    assert_eq!(served["requestID"], json!(request.request_id));
    assert_eq!(served["thread"][0]["who"], json!("user"));
    assert_eq!(
        served["thread"][0]["text"],
        json!("Which service restarts?")
    );
    // Every other caller is refused with the answer-authority refusal, whether
    // it names a head session, a worker session, or no route at all. The
    // refused calls write nothing: the operator's entry stays the only one.
    for route in [
        Some(route("opencode", "ses_head")),
        Some(route("opencode", "ses_worker")),
        None,
    ] {
        let mut params = clarification_params(&request);
        // A forged flag never survives stamping.
        params["callerOperatorAuthenticated"] = json!(true);
        let refused = clarify_from_route(&store, &mut params, route.as_ref())
            .expect_err("a non-operator clarification is refused");
        assert_eq!(
            refused.code, "ask_answer_authority_required",
            "{}",
            refused.message
        );
        assert!(
            refused.message.contains(&request.request_id),
            "{}",
            refused.message
        );
    }
    let seen = dispatch::dispatch(
        "ask.get",
        json!({ "requestID": request.request_id }),
        &store,
        None,
    )
    .expect("the refused clarifications wrote nothing");
    assert_eq!(seen["thread"].as_array().unwrap().len(), 1, "{seen}");
}

#[test]
fn ask_answer_stamp_marks_only_transport_authenticated_federation_callers() {
    let mut fed = Value::Object(caller_params());
    stamp_ask_answer_caller_identity(&mut fed, Some(&fed_route("phone-session")));
    assert_eq!(fed["callerSession"], "phone-session");
    assert_eq!(fed["callerOperatorAuthenticated"], true);
    assert_eq!(fed["_coreAnswerChannel"], "apps");

    let mut phone_route = fed_route("phone-session");
    phone_route.harness = "fed-phone:device".into();
    let mut phone = json!({"_coreAnswerChannel":"desktop_app"});
    stamp_ask_answer_caller_identity(&mut phone, Some(&phone_route));
    assert_eq!(phone["_coreAnswerChannel"], "phone");

    // The LIVE harness spelling without the attested principal must NOT
    // mark operator authentication: harness is profile prose, and the old
    // 'fed:' string predicate matched only its own fixture - this arm is
    // the counterexample that killed it.
    let mut prose_only = Value::Object(caller_params());
    stamp_ask_answer_caller_identity(
        &mut prose_only,
        Some(&route("alfonso-ios", "phone-session")),
    );
    assert_eq!(prose_only["callerSession"], "phone-session");
    assert!(prose_only.get("callerOperatorAuthenticated").is_none());

    let mut plugin = Value::Object(caller_params());
    plugin["callerOperatorAuthenticated"] = json!(true);
    plugin["_coreAnswerChannel"] = json!("phone");
    stamp_ask_answer_caller_identity(
        &mut plugin,
        Some(&route("alfonso", prefrontal_core::MODULE_ID)),
    );

    assert_eq!(plugin["callerSession"], prefrontal_core::MODULE_ID);
    assert!(plugin.get("callerOperatorAuthenticated").is_none());
    assert!(plugin.get("_coreAnswerChannel").is_none());
}

#[test]
fn ask_answer_actor_cannot_come_from_answered_by_or_caller_session() {
    let (store, request) = dismissal_fixture("parent_session");

    let mut answered_by_only = json!({
        "requestID": request.request_id,
        "answer": "a",
        "answeredBy": "ses_parent",
    });
    stamp_ask_answer_caller_identity(&mut answered_by_only, None);
    assert!(
        answered_by_only.get("callerSession").is_none(),
        "answeredBy is never promoted into the caller identity",
    );
    let refused =
        dispatch::dispatch("ask.persist_answer", answered_by_only, &store, None).unwrap_err();
    assert_eq!(refused.code, "ask_answer_identity_missing");
    assert!(store
        .get(&request.request_id)
        .unwrap()
        .unwrap()
        .answer
        .is_none());

    // The bound session overrides both request claims.
    let mut both = json!({
        "requestID": request.request_id,
        "answer": "a",
        "answeredBy": "ses_other",
        "callerSession": "ses_other",
        "callerHarness": "opencode",
    });
    stamp_ask_answer_caller_identity(&mut both, Some(&route("opencode", "ses_parent")));
    assert_eq!(both["callerSession"], "ses_parent");
    let answered = dispatch::dispatch("ask.persist_answer", both, &store, None).unwrap();
    assert_eq!(answered["ok"], true, "{answered}");
    assert_eq!(
        store
            .get(&request.request_id)
            .unwrap()
            .unwrap()
            .answer
            .as_deref(),
        Some("a"),
    );
}

#[test]
fn github_identity_binding_overwrites_caller_claims_or_removes_them() {
    let mut plugin = Value::Object(caller_params());
    stamp_agent_registry_caller_identity(
        agent_registry_ops::OP_SET_GITHUB_IDENTITY,
        &mut plugin,
        Some(&route("alfonso", prefrontal_core::MODULE_ID)),
    );
    assert_eq!(plugin["callerSession"], prefrontal_core::MODULE_ID);

    let mut real = Value::Object(caller_params());
    stamp_agent_registry_caller_identity(
        agent_registry_ops::OP_SET_GITHUB_IDENTITY,
        &mut real,
        Some(&route("opencode", "ses_bound_device")),
    );
    assert_eq!(real["callerSession"], "ses_bound_device");
    assert_eq!(real["callerHarness"], "opencode");

    let mut absent = Value::Object(caller_params());
    stamp_agent_registry_caller_identity(
        agent_registry_ops::OP_SET_GITHUB_IDENTITY,
        &mut absent,
        None,
    );
    assert!(absent.get("callerSession").is_none());
    assert!(absent.get("callerHarness").is_none());
}

fn assistant_create_params(store: &AlfonsoCoreStore, session: &str) -> Value {
    let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
    json!({
        "role": "assistant",
        "name": session.trim_start_matches("ses_"),
        "tag": "route test",
        "residence": {
            "machine_id": machine_id,
            "harness": "opencode",
            "address_json": { "version": 1, "server": "local", "session": session },
        },
    })
}

fn live_agent_at(store: &AlfonsoCoreStore, session: &str) -> Option<String> {
    store
        .find_live_agent_id_by_residence_session("opencode", session)
        .expect("registry read")
}

mod agent_create_route;
mod role_shape_reader;
use role_shape_reader::agent_create_fixture;

#[tokio::test(flavor = "multi_thread")]
async fn cut_route_stamps_every_identity_gate_and_preserves_upstream_detail() {
    use prefrontal_core_module::agent_identity_relay::{IdentityRelay, RelayFailure};
    struct Refusing(std::sync::Mutex<Vec<(String, Value)>>);
    #[async_trait::async_trait]
    impl IdentityRelay for Refusing {
        async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
            self.0.lock().unwrap().push((op.into(), body));
            let mut b =
                subc_protocol::ErrorBody::new("agent_project_taken", "head slot already taken");
            b.detail = Some(json!({"agent_id":"imported-head","request_key":null}));
            Err(RelayFailure::Refused(b))
        }
    }
    let (store, manager) = agent_create_fixture("cut-route-gates");
    prefrontal_core_module::identity_test_support::await_first_identity_import(&store);
    store
        .seed_board_boot_agent_for_tests(
            "test-operator",
            "ses_operator",
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    let link = Arc::new(Refusing(std::sync::Mutex::new(vec![])));
    manager.set_identity_relay(link.clone());
    let cases = [
        (
            agent_registry_ops::OP_CREATE,
            assistant_create_params(&store, "ses_head"),
        ),
        (
            agent_registry_ops::OP_RENAME,
            json!({"agent_id":"agent_00000001","name":"Ada"}),
        ),
        (
            agent_registry_ops::OP_UPDATE_TAG,
            json!({"agent_id":"agent_00000001","tag":"tag"}),
        ),
        (
            agent_registry_ops::OP_SET_LABELS,
            json!({"agent_id":"agent_00000001","labels":[]}),
        ),
        (
            agent_registry_ops::OP_SET_AVATAR,
            json!({"agentId":"agent_00000001","genome":"upstream-validates","type":"creature.classic"}),
        ),
        (
            agent_registry_ops::OP_SET_GITHUB_IDENTITY,
            json!({"agent_id":"agent_00000001","github_identity":null}),
        ),
        (
            agent_registry_ops::OP_DISPOSE,
            json!({"agent_id":"agent_00000001"}),
        ),
        (
            agent_registry_ops::OP_MERGE,
            json!({"agent_id":"agent_00000001","into_agent_id":"agent_00000002"}),
        ),
        (
            agent_registry_ops::OP_IMPORT,
            json!({"snapshot_path":"not-read-before-gate","expected_digest":"digest"}),
        ),
    ];
    for (op, p) in cases {
        let mut forged = p.clone();
        forged["callerHarness"] = json!("opencode");
        forged["callerSession"] = json!("ses_operator");
        // The route's own session replaces the forged operator. Create and
        // the self-service writes then refuse a caller that is neither the
        // named residence nor the target agent with identity_conflict; the
        // writes for the person's apps refuse it unauthorized.
        let expected = match op {
            agent_registry_ops::OP_CREATE
            | agent_registry_ops::OP_SET_LABELS
            | agent_registry_ops::OP_SET_AVATAR
            | agent_registry_ops::OP_UPDATE_TAG
            | agent_registry_ops::OP_SET_GITHUB_IDENTITY => "identity_conflict",
            _ => "unauthorized",
        };
        let mut refused = vec![
            None,
            Some(route("opencode", "ses_foreign")),
            Some(route("pi", "ses_pi_head")),
        ];
        if expected == "unauthorized" {
            // A primary board doesn't make a session the person.
            refused.push(Some(route("opencode", "ses_operator")));
        }
        for caller in refused {
            let e = dispatch_agent_registry_for_route(
                &manager,
                &store,
                op,
                forged.clone(),
                caller.as_ref(),
            )
            .await
            .unwrap_err();
            assert_eq!(e.code, expected, "{op}");
        }
        assert!(link
            .0
            .lock()
            .unwrap()
            .iter()
            .all(|(called, _)| called != op));
        if prefrontal_core_module::agent_identity_relay::handles(op)
            && op != agent_registry_ops::OP_IMPORT
        {
            let caller = fed_route("operator-device");
            let e = dispatch_agent_registry_for_route(&manager, &store, op, p, Some(&caller))
                .await
                .unwrap_err();
            let HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            } = registry_error_outcome(e)
            else {
                panic!("upstream refusal must retain detail");
            };
            assert_eq!(code, "agent_project_taken");
            assert_eq!(message, "head slot already taken");
            assert_eq!(
                detail,
                json!({"agent_id":"imported-head","request_key":null})
            );
        }
    }
    // A head registering its own session reaches the relay without the
    // primary board: the route's session is the residence it names.
    let e = dispatch_agent_registry_for_route(
        &manager,
        &store,
        agent_registry_ops::OP_CREATE,
        assistant_create_params(&store, "ses_head"),
        Some(&authority_tests::with_head_stamp(
            route("opencode", "ses_head"),
            "agent_00000001",
        )),
    )
    .await
    .unwrap_err();
    assert_eq!(e.upstream_code.as_deref(), Some("agent_project_taken"));
    let plugin = route("alfonso", prefrontal_core::MODULE_ID);
    let p = json!({"agent_id":"agent_00000001","name":"Operator rename","callerHarness":"opencode","callerSession":"ses_operator","request_key":"rename-key"});
    let call_count = link.0.lock().unwrap().len();
    let e = dispatch_agent_registry_for_route(
        &manager,
        &store,
        agent_registry_ops::OP_RENAME,
        p.clone(),
        Some(&plugin),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, "unauthorized");
    assert_eq!(link.0.lock().unwrap().len(), call_count);

    let e = dispatch_agent_registry_for_route(
        &manager,
        &store,
        agent_registry_ops::OP_RENAME,
        p,
        Some(&fed_route("operator-device")),
    )
    .await
    .unwrap_err();
    assert_eq!(e.upstream_code.as_deref(), Some("agent_project_taken"));
    let calls = link.0.lock().unwrap();
    assert_eq!(calls.last().unwrap().1["request_key"], "rename-key");
    assert!(calls.iter().all(
        |(_, body)| body.get("callerSession").is_none() && body.get("callerHarness").is_none()
    ));
}

#[test]
fn directory_field_stamps_from_route_origin_on_any_bind() {
    let mut fed = caller_params();
    fed.insert("callerDirectory".to_string(), json!("/spoofed/path"));
    fed.insert("callerSessionID".to_string(), json!("ses_spoofed"));
    stamp_transport_caller_identity(
        &mut fed,
        Some(&route("opencode", "ses_bound_device")),
        &[
            "callerHarness",
            "callerSession",
            "callerSessionID",
            "callerDirectory",
        ],
    );
    assert_eq!(
        fed.get("callerDirectory"),
        Some(&json!("/tmp/route-origin"))
    );
    assert!(fed.get("callerSessionID").is_none());

    let mut plugin = caller_params();
    plugin.insert("callerDirectory".to_string(), json!("/real/caller/dir"));
    stamp_transport_caller_identity(
        &mut plugin,
        Some(&route("alfonso", prefrontal_core::MODULE_ID)),
        &["callerHarness", "callerSession", "callerDirectory"],
    );
    assert_eq!(
        plugin.get("callerDirectory"),
        Some(&json!("/tmp/route-origin"))
    );
}

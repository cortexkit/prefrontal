use super::*;
use prefrontal_core_store::hire_request::HireDecisionAction;
use subc_protocol::scope::{
    FederatedAttributes, FederatedPeerClass, ScopeAttributes, ScopeKind, ScopeStamp,
};

pub(super) fn route(harness: &str, desktop: bool, attested: bool) -> RouteContext {
    let carrier = if attested {
        callosum()
    } else {
        Principal::Direct
    };
    RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: desktop,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: "/work".into(),
        classified_project_id: None,
        provisional: true,
        provisional_since: None,
        generation: None,
        active_identity_aware: false,
        harness: harness.into(),
        session: "hire-app".into(),
        surface: crate::RouteSurface::Management,
        fed_operator: attested,
        principal: crate::route_principal_label(Some(&carrier)),
        carrier: Some(carrier),
        scope: None,
    }
}

/// A paired desktop's route as the serving computer sees it: Callosum
/// attestation, the `fed-app` device class, and a federated App scope with no
/// remote claim. The caller's own computer holds no project of its own, so the
/// origin is the no-project sentinel; the serving computer owns the project.
pub(super) fn paired_desktop() -> RouteContext {
    let mut route = route("fed-app:sample", false, true);
    route.route_origin_path = "/".into();
    route.scope = Some(
        ScopeStamp::new(callosum(), "fed-app", 1, ScopeKind::Federated).with_attributes(
            ScopeAttributes::default().with_federated(Some(FederatedAttributes::new(
                FederatedPeerClass::App,
                "b".repeat(32),
                "hire-app-pairing".into(),
                "Paired desktop".into(),
            ))),
        ),
    );
    route
}

/// The same hire call from a paired computer, which must not act as the
/// person. The computer's federated scope stays on the route (only the
/// phone/desktop scopes read as unscoped), and the harness names its class.
pub(super) fn paired_computer() -> RouteContext {
    let mut route = route("fed-computer:sample", false, true);
    route.route_origin_path = "/".into();
    route.scope = Some(
        ScopeStamp::new(callosum(), "fed-computer", 1, ScopeKind::Federated).with_attributes(
            ScopeAttributes::default().with_federated(Some(FederatedAttributes::new(
                FederatedPeerClass::Computer,
                "c".repeat(32),
                "hire-app-pairing".into(),
                "Paired computer".into(),
            ))),
        ),
    );
    route
}

pub(super) fn hiree() -> Value {
    json!({"project_id":PROJECT,"hire":true})
}

pub(super) fn params(key: &str, placement: Value) -> Value {
    let name = key.strip_prefix("recheck-").unwrap_or(key);
    let name = name.chars().take(24).collect::<String>();
    json!({"request_key":key, "name":name, "tag":name, "placement":placement,
        "persona":DEFAULT_HEAD_PERSONA, "purpose":"Triage new GitHub issues for this project.", "harness":"opencode2",
        "model":{"provider":"anthropic","model":"claude-opus-4-7"}})
}

pub(super) async fn capture(
    fixture: &Fixture,
    samples: &mut Samples,
    name: &'static str,
    route: &RouteContext,
    params: Value,
    runner: RunnerReply,
) -> Value {
    if params["persona"].is_string()
        || params["persona"].is_null()
        || params["persona"]["compose"].is_object()
    {
        fixture.publish_default_persona().await;
    }
    let checks = fixture.checks(name);
    let outcome = dispatch_using(
        fixture.store(),
        fixture.manager(),
        Some(route),
        params.clone(),
        &checks,
        |request| {
            if let Some(agent) = request
                .agent_id
                .as_deref()
                .filter(|_| request.reply.is_none())
            {
                checks.before_runner_start(agent);
            }
            sample_runner::finish(fixture.manager(), request, &checks, None, runner)
        },
    )
    .await;
    let outcome = if crate::operator_app_authority::operator_app(Some(route)) {
        crate::management_request::refusal_causes::add(OP, outcome)
    } else {
        outcome
    };
    let HandlerOutcome::Response(body) = outcome else {
        panic!("{name} did not return a hire reply");
    };
    let reply: Value = serde_json::from_slice(&body).unwrap();
    if name != "prepare-identity-key-conflict" {
        record(samples, name, request(OP, params), reply.clone());
    }
    reply["result"].clone()
}

fn assert_reply(value: &Value, state: &str, code: &str, step: &str) {
    assert_eq!(value["state"], state, "{value}");
    assert_eq!(value["code"].as_str().unwrap_or(""), code, "{value}");
    assert_eq!(value["step"].as_str().unwrap_or(""), step, "{value}");
    if state == "refused" {
        assert!(value.get("agent_id").is_none(), "{value}");
    }
}

#[tokio::test]
async fn final_unknown_send_hire_finishes_without_replaying_the_note() {
    let f = Fixture::new();
    let route = paired_desktop();
    let mut input = params("hire-uncertain-note", json!({"project_id":PROJECT}));
    input["start_folder"] = json!(f.root.join("project"));
    let hire = |reply| {
        let f = &f;
        let route = &route;
        let input = input.clone();
        async move {
            capture(
                f,
                &mut Samples::new(),
                "uncertain-note",
                route,
                input,
                reply,
            )
            .await
        }
    };
    let started = hire(RunnerReply::NoteOutcomeUnknown).await;
    assert_reply(&started, "started", "", "");
    let head = started["agent_id"].as_str().unwrap();
    let binding = f.store().runner_head_binding(head).unwrap().unwrap();
    let note = f
        .store()
        .typed_runner_head_first_send(&binding)
        .unwrap()
        .unwrap();
    assert_eq!(
        note.final_unknown_send_id.as_deref(),
        Some("hire-note:hire-uncertain-note")
    );
    assert_eq!(hire(RunnerReply::RefuseSend).await, started);
    assert!(f
        .store()
        .replay_typed_runner_head_first_send(&binding, "hire-note:hire-uncertain-note")
        .unwrap()
        .is_none());
    sample_runner::send_after_hire(
        f.manager(),
        &binding,
        json!({"send_id":"next","prompt":"a different message"}),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn spending_wait_hire_keeps_the_pending_note_then_renews_only_its_expired_send_id() {
    for (reason, code, deadline_ms) in [
        ("spend_check", "spend_check_unavailable", 60_123),
        ("spending_unsettled", "spending_unsettled", 30_123),
    ] {
        let f = Fixture::new();
        let route = paired_desktop();
        let mut params = params("hire-spend-check", json!({"project_id":PROJECT}));
        params["start_folder"] = json!(f.root.join("project"));
        let attempt = |runner| {
            let f = &f;
            let route = &route;
            let params = params.clone();
            async move { capture(f, &mut Samples::new(), "spend-check", route, params, runner).await }
        };
        let pending = attempt(RunnerReply::NoteWaitsForSpending(reason, deadline_ms)).await;
        assert_reply(&pending, "failed", "note_failed", "e");
        let head = pending["agent_id"].as_str().unwrap();
        let binding = f.store().runner_head_binding(head).unwrap().unwrap();
        let initial = "hire-note:hire-spend-check";
        let saved = f
            .store()
            .replay_typed_runner_head_first_send(&binding, initial)
            .unwrap()
            .unwrap();

        let expired = attempt(RunnerReply::NoteSpendingWaitExpired(code)).await;
        assert_reply(&expired, "failed", "note_failed", "e");
        let renewed = f
            .store()
            .typed_runner_head_first_send(&binding)
            .unwrap()
            .unwrap()
            .send_id
            .unwrap();
        assert_ne!(renewed, initial);
        let mut expected = saved;
        expected["send_id"] = json!(renewed);
        assert_eq!(
            f.store()
                .replay_typed_runner_head_first_send(&binding, &renewed)
                .unwrap()
                .unwrap(),
            expected
        );

        let finished = attempt(RunnerReply::Accept).await;
        assert_eq!(finished["agent_id"], head);
        assert_eq!(finished["state"], "started");
    }
}

pub(super) struct Hired {
    pub head: String,
    pub hiree: String,
    pub workspace_head: String,
}

fn with_avatar(key: &str, avatar: Value) -> Value {
    let mut input = params(
        key,
        json!({"workspace_id":WORKSPACE,"role":"workspace_head"}),
    );
    input["avatar"] = avatar;
    input
}

#[tokio::test]
async fn hire_without_avatar_version_never_sends_set_avatar() {
    let f = Fixture::new();
    let mut input = params(
        "unversioned-avatar",
        json!({"workspace_id":WORKSPACE,"role":"workspace_head"}),
    );
    input["avatar"] = json!({"type":"creature.classic","genome":"ab".repeat(1024)});
    let desktop = route("ck-desktop", true, false);
    let pending = capture(
        &f,
        &mut Samples::new(),
        "unversioned-avatar",
        &desktop,
        input.clone(),
        RunnerReply::Accept,
    )
    .await;
    assert_reply(&pending, "failed", "identity_pending", "b");
    let frozen = f
        .store()
        .hire_request("unversioned-avatar")
        .unwrap()
        .unwrap()
        .avatar
        .unwrap();
    assert_eq!(json!(frozen), input["avatar"]);

    let reply = capture(
        &f,
        &mut Samples::new(),
        "unversioned-avatar",
        &desktop,
        input,
        RunnerReply::Accept,
    )
    .await;
    assert_reply(&reply, "started", "", "");
    let versions: Vec<_> = f
        .relay
        .avatar_calls
        .lock()
        .unwrap()
        .iter()
        .map(|body| body.get("version").cloned())
        .collect();
    assert!(
        versions.is_empty(),
        "agent.set_avatar versions: {versions:?}"
    );
    let stored = f.store().get_agent_avatar(&id(&reply)).unwrap().unwrap();
    assert_eq!(stored.genome, "cd".repeat(1024));
    assert_eq!(stored.version, Some(2));
}

#[tokio::test]
async fn hire_avatar_refusal_keeps_the_seed_and_completes() {
    let f = Fixture::new();
    let desktop = route("ck-desktop", true, false);
    let avatar = json!({"type":"creature.classic","genome":"ab","version":2});
    let input = with_avatar("avatar-refused", avatar.clone());
    let started = capture(
        &f,
        &mut Samples::new(),
        "avatar-refused",
        &desktop,
        input.clone(),
        RunnerReply::Accept,
    )
    .await;
    assert_reply(&started, "started", "", "");
    let id = id(&started);
    let stored = f.store().get_agent_avatar(&id).unwrap().unwrap();
    assert_eq!(stored.genome, "cd".repeat(1024));
    let relay = f
        .store()
        .agent_identity_relay_intent("hire-avatar:avatar-refused")
        .unwrap()
        .unwrap();
    for field in ["type", "genome", "version"] {
        assert_eq!(relay.body[field], avatar[field]);
    }
    assert_eq!(relay.outcome_kind.as_deref(), Some("refusal"));
    let outcome = relay.outcome.unwrap();
    assert_eq!(outcome["code"], "invalid_request");
    assert_eq!(
        outcome["message"],
        "The genome has the wrong length for that avatar type."
    );
    let replay = capture(
        &f,
        &mut Samples::new(),
        "avatar-refused",
        &desktop,
        input,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(replay, started);
    assert_eq!(f.relay.avatar_calls.lock().unwrap().len(), 1);
}

pub(super) async fn collect_avatars(f: &Fixture, samples: &mut Samples) {
    let desktop = route("ck-desktop", true, false);

    let classic = "ab".repeat(1024);
    let input = with_avatar(
        "avatar-classic",
        json!({"type":"creature.classic","genome":classic,"version":2}),
    );
    let started = capture(
        f,
        samples,
        "hire-avatar-classic",
        &desktop,
        input,
        RunnerReply::Accept,
    )
    .await;
    assert_reply(&started, "started", "", "");
    let stored = f.store().get_agent_avatar(&id(&started)).unwrap().unwrap();
    assert_eq!(stored.avatar_type.as_deref(), Some("creature.classic"));
    assert_eq!(stored.genome, classic);
    assert_eq!(stored.version, Some(2));

    let input = with_avatar("avatar-wild", json!({"type":"creature.wild","version":1}));
    let pending = capture(
        f,
        &mut Samples::new(),
        "avatar-reply-lost",
        &desktop,
        input.clone(),
        RunnerReply::Accept,
    )
    .await;
    assert_reply(&pending, "failed", "identity_pending", "b");
    assert!(f
        .store()
        .runner_head_binding(&id(&pending))
        .unwrap()
        .is_none());
    let frozen = f
        .store()
        .hire_request("avatar-wild")
        .unwrap()
        .unwrap()
        .avatar
        .unwrap();
    assert_eq!(frozen.genome.len(), 32_768);
    assert!(frozen.genome.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_eq!(frozen.version, Some(1));
    let started = capture(
        f,
        samples,
        "hire-avatar-wild",
        &desktop,
        input,
        RunnerReply::Accept,
    )
    .await;
    assert_reply(&started, "started", "", "");
    assert_eq!(id(&pending), id(&started));
    let stored = f.store().get_agent_avatar(&id(&started)).unwrap().unwrap();
    assert_eq!(stored.avatar_type.as_deref(), Some("creature.wild"));
    assert_eq!(stored.genome, frozen.genome);
    assert_eq!(stored.version, Some(1));
    assert_eq!(f.relay.create_calls.lock().unwrap()["hire:avatar-wild"], 1);
    {
        let calls = f.relay.avatar_calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0]["version"], 2);
        assert_eq!(calls[1]["version"], 1);
        assert_eq!(calls[1], calls[2]);
    }

    let sprouts =
        json!({"type":"creature.sprouts","genome":"0123456789abcdef".repeat(2048),"version":1});
    let started = capture(
        f,
        samples,
        "hire-avatar-sprouts",
        &desktop,
        with_avatar("avatar-sprouts", sprouts.clone()),
        RunnerReply::Accept,
    )
    .await;
    assert_reply(&started, "started", "", "");
    {
        let calls = f.relay.avatar_calls.lock().unwrap();
        let sent = calls.last().unwrap();
        assert_eq!(sent["agentId"], id(&started));
        for field in ["type", "genome", "version"] {
            assert_eq!(sent[field], sprouts[field]);
        }
    }

    for (name, avatar) in [
        (
            "hire-avatar-wrong-length",
            json!({"type":"creature.classic","genome":"abc"}),
        ),
        (
            "hire-avatar-unknown-type",
            json!({"type":"creature.unknown"}),
        ),
        (
            "hire-avatar-nonhex",
            json!({"type":"creature.classic","genome":"zz".repeat(1024)}),
        ),
        (
            "hire-avatar-extra-field",
            json!({"type":"creature.classic","unknown":2}),
        ),
        (
            "hire-avatar-empty-type",
            json!({"type":"","genome":"ab","version":1}),
        ),
        (
            "hire-avatar-oversize",
            json!({"type":"creature.sprouts","genome":"ab".repeat(16_385),"version":1}),
        ),
        (
            "hire-avatar-fractional-version",
            json!({"type":"creature.classic","version":1.5}),
        ),
    ] {
        let mut discarded = Samples::new();
        let output = if name == "hire-avatar-wrong-length" {
            &mut *samples
        } else {
            &mut discarded
        };
        let refused = capture(
            f,
            output,
            name,
            &desktop,
            with_avatar(name, avatar),
            RunnerReply::Accept,
        )
        .await;
        assert_reply(&refused, "refused", "invalid_params", "");
        assert!(f.store().hire_request(name).unwrap().is_none());
        assert!(!f
            .relay
            .create_calls
            .lock()
            .unwrap()
            .contains_key(&format!("hire:{name}")));
    }
}

pub(super) async fn collect(f: &Fixture, samples: &mut Samples) -> Hired {
    use RunnerReply::{Accept, NoteWaitsForModule, RefuseSend, RefuseStart};
    let desktop = route("ck-desktop", true, false);
    let phone = route("ck-app", false, true);
    let fed = route("fed-phone:sample", false, true);
    let head_params = params("head", json!({"project_id":PROJECT}));
    let head = capture(
        f,
        samples,
        "hire-project-head",
        &desktop,
        head_params.clone(),
        Accept,
    )
    .await;
    assert_reply(&head, "started", "", "");
    let mut workspace_head_params = params(
        "workspace-head",
        json!({"workspace_id":WORKSPACE,"role":"workspace_head"}),
    );
    workspace_head_params["purpose"] = Value::Null;
    let workspace_head = capture(
        f,
        samples,
        "hire-workspace-head",
        &phone,
        workspace_head_params,
        Accept,
    )
    .await;
    assert_reply(&workspace_head, "started", "", "");
    f.relay.supervisor_served.store(false, Ordering::SeqCst);
    let refused = capture(f, samples, "hire-workspace-head-hierarchy-unavailable", &phone,
        params("reports-to", json!({"workspace_id":WORKSPACE,"role":"workspace_head","reports_to":workspace_head["agent_id"]})),
        Accept,
    ).await;
    assert_reply(
        &refused,
        "refused",
        "workspace_head_hierarchy_unavailable",
        "",
    );
    assert_eq!(
        refused["detail"],
        "A Fonso that reports to another one needs a newer version of CortexKit on this computer. Hire it without Reports to, or update CortexKit and try again."
    );
    assert!(!f
        .relay
        .create_calls
        .lock()
        .unwrap()
        .contains_key("hire:reports-to"));
    f.relay.supervisor_served.store(true, Ordering::SeqCst);
    let legacy = capture(
        f,
        &mut Samples::new(),
        "legacy-placement",
        &phone,
        params(
            "legacy-placement",
            json!({"workspace_id":WORKSPACE,"role":"cto"}),
        ),
        Accept,
    )
    .await;
    assert_reply(&legacy, "refused", "invalid_params", "");
    let mut hiree_params = params("hiree", hiree());
    hiree_params["start_folder"] = json!(f.root.join("project"));
    let failed = capture(
        f,
        samples,
        "hire-first-note-failed",
        &fed,
        hiree_params.clone(),
        RefuseSend,
    )
    .await;
    assert_reply(&failed, "failed", "note_failed", "e");
    let waits = capture(
        f,
        samples,
        "hire-first-note-waits-for-module",
        &fed,
        hiree_params.clone(),
        NoteWaitsForModule,
    )
    .await;
    assert_reply(&waits, "failed", "note_failed", "e");
    assert_eq!(
        waits["detail"],
        "The team-rules module didn't answer in time."
    );
    let hired = capture(
        f,
        samples,
        "hire-supervised-resumed",
        &fed,
        hiree_params.clone(),
        Accept,
    )
    .await;
    assert_reply(&hired, "started", "", "");
    assert_eq!(failed["agent_id"], hired["agent_id"]);
    let replay = capture(
        f,
        samples,
        "hire-exact-replay",
        &fed,
        hiree_params.clone(),
        RefuseStart,
    )
    .await;
    assert_eq!(replay, hired);
    assert_eq!(f.relay.create_calls.lock().unwrap()["hire:hiree"], 1);

    let unauthenticated = route("opencode2", false, false);
    let refusal = capture(
        f,
        samples,
        "hire-caller-not-admitted",
        &unauthenticated,
        head_params,
        Accept,
    )
    .await;
    assert_reply(&refusal, "refused", "caller_not_admitted", "");
    let mut conflicting = hiree_params;
    conflicting["name"] = json!("another-name");
    assert_reply(
        &capture(
            f,
            samples,
            "hire-request-key-conflict",
            &desktop,
            conflicting,
            Accept,
        )
        .await,
        "refused",
        "request_key_conflict",
        "",
    );

    for (name, code, input) in [
        (
            "hire-request-key-reserved",
            "request_key_reserved",
            params("hire-ask:test", hiree()),
        ),
        (
            "hire-invalid-params",
            "invalid_params",
            params(
                "invalid",
                json!({"project_id":PROJECT,"workspace_id":WORKSPACE}),
            ),
        ),
        (
            "hire-project-has-no-head",
            "project_has_no_head",
            params(
                "no-supervisor",
                json!({"project_id":EMPTY_PROJECT,"hire":true}),
            ),
        ),
        (
            "hire-placement-taken",
            "placement_taken",
            params("taken", json!({"project_id":PROJECT})),
        ),
        (
            "hire-folder-missing",
            "folder_missing",
            params("missing", json!({"project_id":GONE_PROJECT})),
        ),
        (
            "hire-project-unknown",
            "project_unknown",
            params("unknown", json!({"project_id":"absent"})),
        ),
        (
            "hire-workspace-root-unset",
            "workspace_root_unset",
            params(
                "unset",
                json!({"workspace_id":"unset","role":"workspace_head"}),
            ),
        ),
        (
            "hire-workspace-root-not-approved",
            "workspace_root_not_approved",
            params(
                "unapproved",
                json!({"workspace_id":"unapproved","role":"workspace_head"}),
            ),
        ),
        (
            "hire-workspace-root-remote",
            "workspace_root_not_on_this_computer",
            params(
                "remote",
                json!({"workspace_id":"remote","role":"workspace_head"}),
            ),
        ),
    ] {
        if code == "project_has_no_head" {
            approve_project(f.manager(), EMPTY_PROJECT, true);
        }
        let reply = capture(f, samples, name, &desktop, input, Accept).await;
        assert_reply(&reply, "refused", code, "");
        if code == "placement_taken" {
            assert_eq!(
                reply["detail"],
                "The project already has its first Fonso, head. Hire this one as a Fonso that reports to head."
            );
        }
        approve_project(f.manager(), PROJECT, true);
    }
    for (name, code, field, value) in [
        (
            "hire-persona-not-head-persona",
            "persona_not_head_persona",
            "persona",
            json!("mason"),
        ),
        (
            "hire-harness-not-supported",
            "harness_not_supported",
            "harness",
            json!("pi"),
        ),
        (
            "hire-model-not-offered",
            "model_not_offered",
            "model",
            json!({"provider":"anthropic","model":"unoffered"}),
        ),
        (
            "hire-purpose-required",
            "purpose_required",
            "purpose",
            Value::Null,
        ),
        (
            "hire-purpose-too-long",
            "purpose_too_long",
            "purpose",
            json!("a".repeat(501)),
        ),
        (
            "hire-proposal-not-open",
            "proposal_not_open",
            "proposal",
            json!("ask-no-longer-open"),
        ),
    ] {
        let mut input = params(name, hiree());
        input[field] = value;
        assert_reply(
            &capture(f, samples, name, &desktop, input, Accept).await,
            "refused",
            code,
            "",
        );
    }
    approve_project(f.manager(), PROJECT, false);
    assert_reply(
        &capture(
            f,
            samples,
            "hire-folder-not-approved",
            &desktop,
            params("no-approval", hiree()),
            Accept,
        )
        .await,
        "refused",
        "folder_not_approved",
        "",
    );
    approve_project(f.manager(), PROJECT, true);
    collect_faults(f, samples, &desktop).await;
    for (case, key, workspace, supervisor, code) in [
        (
            "hire-workspace-head-under-supervisor",
            "reports-to",
            WORKSPACE,
            &workspace_head["agent_id"],
            "",
        ),
        (
            "hire-workspace-head-invalid-supervisor",
            "invalid-supervisor",
            WORKSPACE,
            &head["agent_id"],
            "invalid_supervisor",
        ),
        (
            "hire-workspace-head-cross-workspace",
            "cross-workspace",
            "different-workspace",
            &workspace_head["agent_id"],
            "invalid_supervisor",
        ),
        (
            "hire-workspace-head-supervisor-cycle",
            "cycle",
            WORKSPACE,
            &workspace_head["agent_id"],
            "supervisor_cycle",
        ),
        (
            "hire-workspace-head-missing-supervisor-op",
            "missing-op",
            WORKSPACE,
            &workspace_head["agent_id"],
            "unknown_op",
        ),
    ] {
        let reply = capture(
            f,
            samples,
            case,
            &phone,
            params(
                key,
                json!({"workspace_id":workspace,"role":"workspace_head","reports_to":supervisor}),
            ),
            Accept,
        )
        .await;
        assert_reply(
            &reply,
            if code.is_empty() {
                "started"
            } else {
                "refused"
            },
            code,
            "",
        );
        if !code.is_empty() {
            assert_eq!(
                reply["detail"],
                "Who the new Fonso reports to couldn't be set. Change Reports to on its details page."
            );
            let stored = f.store().hire_request(key).unwrap().unwrap();
            assert_eq!(json!(stored.terminal_reply().unwrap()), reply);
            assert!(f
                .store()
                .runner_head_binding(stored.agent_id.as_deref().unwrap())
                .unwrap()
                .is_none());
        }
    }
    Hired {
        head: id(&head),
        hiree: id(&hired),
        workspace_head: id(&workspace_head),
    }
}

pub(super) struct PairedDesktopHire {
    pub proposal: String,
    pub hiree: String,
}

/// The desktop's Change-first hire from a paired desktop: an open hire
/// proposal filed on the serving computer, completed with `proposal` and a
/// fresh `request_key`, plus the same call refused from a paired computer.
pub(super) async fn collect_paired_desktop_hire(
    f: &Fixture,
    head: &str,
    samples: &mut Samples,
) -> PairedDesktopHire {
    // The serving computer owns the project. Earlier refusal cases leave the
    // shared fixture with no local folders for it, so restore the serving
    // computer's folder before hiring.
    super::set_project_roots(f.store(), &f.root.join("project"));
    let session = f
        .store()
        .runner_head_binding(head)
        .unwrap()
        .unwrap()
        .native_session;
    let mut proposed = params("paired-desktop-change-first", hiree());
    proposed.as_object_mut().unwrap().remove("request_key");
    proposed["start_folder"] = json!(f.root.join("project"));
    let ask = "ask-paired-desktop-change-first";
    f.store()
        .record_hire_decision(
            head,
            &serde_json::from_value(json!({
                "requestID": ask, "recipientKind": "user", "askerSessionID": session,
                "question": QUESTION, "context": CONTEXT, "whyItMatters": WHY,
                "options": [{"label": "Approve"}, {"label": "Decline"}], "askedAt": AT
            }))
            .unwrap(),
            &HireDecisionAction::Hire {
                params: proposed.clone(),
            },
        )
        .unwrap()
        .unwrap();
    let mut input = proposed;
    input["request_key"] = json!("paired-desktop-change-first");
    input["proposal"] = json!(ask);
    input["name"] = json!("paired-triage");
    input["tag"] = json!("paired-triage");
    let desktop = paired_desktop();
    let computer = paired_computer();
    let refused = capture(
        f,
        samples,
        "hire-change-first-paired-computer-refused",
        &computer,
        input.clone(),
        RunnerReply::Accept,
    )
    .await;
    assert_reply(&refused, "refused", "caller_not_admitted", "");
    let hired = capture(
        f,
        samples,
        "hire-change-first-paired-desktop",
        &desktop,
        input,
        RunnerReply::Accept,
    )
    .await;
    assert_reply(&hired, "started", "", "");
    PairedDesktopHire {
        proposal: ask.into(),
        hiree: id(&hired),
    }
}

pub(super) async fn collect_paired_desktop_catalog_hire(
    f: &Fixture,
    head: &str,
    samples: &mut Samples,
) {
    use prefrontal_core_module::persona_selection_test_support::{
        catalog_fixture, default_persona_pin,
    };
    let catalog = catalog_fixture(f.manager(), &f.root);
    catalog.publish(3, &[default_persona_pin(&f.root)]).await;
    let session = f
        .store()
        .runner_head_binding(head)
        .unwrap()
        .unwrap()
        .native_session;
    let mut proposed = params("paired-desktop-catalog", hiree());
    proposed.as_object_mut().unwrap().remove("request_key");
    proposed["start_folder"] = json!(f.root.join("project"));
    proposed["persona"] = json!({"package":"@cortexkit/persona-swe-head"});
    let ask = "ask-paired-desktop-catalog";
    f.store()
        .record_hire_decision(
            head,
            &serde_json::from_value(json!({
                "requestID": ask, "recipientKind": "user", "askerSessionID": session,
                "question": QUESTION, "context": CONTEXT, "whyItMatters": WHY,
                "options": [{"label": "Approve"}, {"label": "Decline"}], "askedAt": AT
            }))
            .unwrap(),
            &HireDecisionAction::Hire {
                params: proposed.clone(),
            },
        )
        .unwrap()
        .unwrap();
    let mut input = proposed;
    input["request_key"] = json!("paired-desktop-catalog");
    input["proposal"] = json!(ask);
    input["name"] = json!("catalog-triage");
    input["tag"] = json!("catalog-triage");
    let hired = capture(
        f,
        samples,
        "hire-catalog-change-first-paired-desktop",
        &paired_desktop(),
        input,
        RunnerReply::AcceptWithCatalogPlan,
    )
    .await;
    assert_reply(&hired, "started", "", "");

    // The same without a proposal: the person hires into a project whose
    // folder is on the serving computer, not on their own.
    let mut direct = params("paired-desktop-direct", hiree());
    direct["start_folder"] = json!(f.root.join("project"));
    direct["persona"] = json!({"package":"@cortexkit/persona-swe-head"});
    let hired = capture(
        f,
        samples,
        "hire-paired-desktop",
        &paired_desktop(),
        direct,
        RunnerReply::AcceptWithCatalogPlan,
    )
    .await;
    assert_reply(&hired, "started", "", "");
}

fn id(reply: &Value) -> String {
    reply["agent_id"].as_str().unwrap().into()
}

async fn collect_faults(f: &Fixture, samples: &mut Samples, route: &RouteContext) {
    use RunnerReply::{Accept, RefuseStart, WithoutHostStart};
    f.sql(
        "CREATE TRIGGER fixture_store_error BEFORE INSERT ON hire_requests
        BEGIN SELECT RAISE(FAIL, 'fixture fault'); END;",
    );
    assert_reply(
        &capture(
            f,
            samples,
            "hire-store-error",
            route,
            params("store-error", hiree()),
            Accept,
        )
        .await,
        "refused",
        "store_error",
        "",
    );
    f.sql("DROP TRIGGER fixture_store_error;");
    assert!(f.store().hire_request("store-error").unwrap().is_none());

    let refused = capture(
        f,
        samples,
        "hire-identity-refused",
        route,
        params("identity-refused", hiree()),
        Accept,
    )
    .await;
    assert_reply(&refused, "refused", "identity_refused", "");
    assert_eq!(refused["detail"], "name_taken");
    assert_reply(
        &capture(
            f,
            samples,
            "hire-identity-pending",
            route,
            params("identity-pending", hiree()),
            Accept,
        )
        .await,
        "failed",
        "identity_pending",
        "b",
    );
    let conflict = params("identity-key-conflict", hiree());
    assert_reply(
        &capture(
            f,
            samples,
            "prepare-identity-key-conflict",
            route,
            conflict.clone(),
            Accept,
        )
        .await,
        "failed",
        "identity_pending",
        "b",
    );
    f.sql("UPDATE agent_identity_relay SET op='agent.rename' WHERE request_key='hire:identity-key-conflict';");
    assert_reply(
        &capture(
            f,
            samples,
            "hire-identity-key-conflict",
            route,
            conflict,
            Accept,
        )
        .await,
        "refused",
        "identity_key_conflict",
        "",
    );

    f.sql(
        "CREATE TRIGGER fixture_persona_error BEFORE INSERT ON agent_purpose
        BEGIN SELECT RAISE(FAIL, 'fixture fault'); END;",
    );
    let partial = capture(
        f,
        samples,
        "hire-persona-failed",
        route,
        params("persona-failed", hiree()),
        Accept,
    )
    .await;
    assert_reply(&partial, "failed", "hire_catalog_activation_pending", "c");
    assert!(partial["agent_id"].is_string());
    f.sql("DROP TRIGGER fixture_persona_error;");

    assert_reply(
        &capture(
            f,
            samples,
            "hire-start-failed",
            route,
            params("start-failed", hiree()),
            RefuseStart,
        )
        .await,
        "failed",
        "start_failed",
        "d",
    );
    let unsupported = params("unsupported", hiree());
    let partial = capture(
        f,
        samples,
        "hire-runner-unsupported",
        route,
        unsupported.clone(),
        WithoutHostStart,
    )
    .await;
    assert_reply(&partial, "failed", "runner_unsupported", "d");
    f.relay.terminal(&id(&partial), false);
    let abandoned = capture(f, samples, "hire-abandoned", route, unsupported, Accept).await;
    assert_reply(&abandoned, "abandoned", "hire_abandoned", "");
    assert_eq!(partial["agent_id"], abandoned["agent_id"]);

    for (name, code) in [
        ("recheck-folder-missing", "folder_missing"),
        ("recheck-folder-not-approved", "folder_not_approved"),
        ("recheck-placement-root-changed", "placement_root_changed"),
        ("recheck-model-not-offered", "model_not_offered"),
    ] {
        let folder = f.root.join(name);
        std::fs::create_dir(&folder).unwrap();
        set_project_roots(f.store(), &folder);
        let mut input = params(name, hiree());
        if code == "model_not_offered" {
            input["model"]["model"] = json!("lost-offer");
        }
        assert_reply(
            &capture(f, samples, name, route, input, Accept).await,
            "failed",
            code,
            "d",
        );
        std::fs::create_dir_all(f.root.join("project")).unwrap();
        approve_project(f.manager(), PROJECT, true);
        set_project_roots(f.store(), &f.root.join("project"));
    }
    for (name, code, workspace) in [
        (
            "recheck-workspace-unset",
            "workspace_root_unset",
            "recheck-unset",
        ),
        (
            "recheck-workspace-unapproved",
            "workspace_root_not_approved",
            "recheck-unapproved",
        ),
        (
            "recheck-workspace-remote",
            "workspace_root_not_on_this_computer",
            "recheck-remote",
        ),
    ] {
        let input = params(
            name,
            json!({"workspace_id":workspace,"role":"workspace_head"}),
        );
        assert_reply(
            &capture(f, samples, name, route, input, Accept).await,
            "failed",
            code,
            "d",
        );
    }

    f.sql("CREATE TRIGGER fixture_notice_error BEFORE INSERT ON inbox_item
        WHEN NEW.delegated_source='hire_supervisor' BEGIN SELECT RAISE(FAIL, 'fixture fault'); END;");
    assert_reply(
        &capture(
            f,
            samples,
            "hire-supervisor-notice-failed",
            route,
            params("notice-failed", hiree()),
            Accept,
        )
        .await,
        "failed",
        "notice_failed",
        "f",
    );
    f.sql("DROP TRIGGER fixture_notice_error;");
}

//! Operator elevation belongs to the direct wire entry, not the shared executors.

use super::*;
use prefrontal_core_module::runner_head::{OP_FLUSH, OP_SET_MODEL};

mod plain_connection_writes;
pub(super) use plain_connection_writes::refusal as plain_write_refusal;

// Keep the existing audit attribution for the person acting on a local route.
pub(super) const CONFIRMED_TERMINAL_ACTOR: &str = "operator:local-direct";

pub(super) fn named_operation(method: &str) -> Option<&'static str> {
    let row = crate::operations::lookup(method)?;
    (!matches!(row.confirm, crate::operations::Confirm::No)).then_some(row.name)
}

/// What the person is asked to allow, or `None` when the request needs no
/// confirmation. A session command and a model request are read first, and one
/// that can't run as sent is refused here: the person must see whose chat or
/// which model it is about, and never a card for a request that does nothing.
pub(super) fn card(
    route: Option<&RouteContext>,
    state: &CoreState,
    operation: &str,
    params: &Value,
) -> Result<Option<String>, HandlerOutcome> {
    let from_terminal = route.is_some_and(|route| {
        route.surface == RouteSurface::Management && runner_head_maintenance::terminal_route(route)
    });
    match operation {
        prefrontal_core_module::user_commands::INVOKE if from_terminal => {
            let (fonso, command) = state
                .manager
                .work
                .check_user_command(params, user_command_caller(route).as_deref())
                .map_err(error_body_outcome)?;
            Ok(Some(format!(
                "Agent Coordination: run the command {} in {}'s chat",
                bounded_fact(&command),
                bounded_fact(&fonso)
            )))
        }
        OP_LLM_ONESHOT if from_terminal => {
            let request = LlmOneshotParams::parse(params)
                .map_err(|message| error_outcome("invalid_request", message))?;
            Ok(Some(format!(
                "Agent Coordination: send one request to the model {}/{}",
                bounded_fact(&request.provider),
                bounded_fact(&request.model)
            )))
        }
        _ => Ok(summary(route, &state.store, operation, params)),
    }
}

fn summary(
    route: Option<&RouteContext>,
    store: &AlfonsoCoreStore,
    operation: &str,
    params: &Value,
) -> Option<String> {
    let route = route?;
    // Nothing here asks a Fonso, a module or a paired phone. The desktop app is
    // asked for what is hard to undo.
    if !runner_head_maintenance::terminal_route(route)
        && !operator_app_authority::operator_desktop(route)
    {
        return None;
    }
    if matches!(operation, OP_FLUSH | OP_SET_MODEL) {
        if route.surface != RouteSurface::Management
            || !runner_head_maintenance::terminal_route(route)
        {
            return None;
        }
        let target = params["agent_id"]
            .as_str()
            .map(bounded_fact)
            .unwrap_or_else(|| "(unspecified agent)".into());
        if operation == OP_FLUSH {
            return Some(if let Some(agents) = params["agent_ids"].as_array() {
                format!(
                    "Agent Coordination: apply waiting plan changes for {} Fonsos",
                    agents.len()
                )
            } else {
                format!("Agent Coordination: apply waiting plan changes for {target}")
            });
        }
        let model = &params["model"];
        let selection = model["provider"]
            .as_str()
            .zip(model["model"].as_str())
            .map(|(provider, name)| {
                format!(" to {}/{}", bounded_fact(provider), bounded_fact(name))
            })
            .unwrap_or_default();
        return Some(format!(
            "Agent Coordination: change the model of {target}{selection}"
        ));
    }
    // A tool window's refetch runs from the operator's terminal once the
    // provider's new tools are live, so the person confirms it there.
    if operation == prefrontal_core_module::runner_head_refresh::OP_REFETCH_ALL {
        if route.surface != RouteSurface::Management
            || !runner_head_maintenance::terminal_route(route)
        {
            return None;
        }
        let provider = params["provider"]
            .as_str()
            .map(bounded_fact)
            .unwrap_or_else(|| "(unspecified provider)".into());
        return Some(format!(
            "Agent Coordination: refetch {provider}'s tools for every running Fonso and worker"
        ));
    }
    if operation == agent_registry_ops::OP_SET_PERSONA {
        if route.surface != RouteSurface::Management
            || operator_app_authority::operator_desktop(route)
        {
            return None;
        }
        let target = params["agent_id"]
            .as_str()
            .map(bounded_fact)
            .unwrap_or_else(|| "(unspecified agent)".into());
        let selection = match params.get("persona") {
            Some(Value::String(name)) => format!(" to {}", bounded_fact(name)),
            Some(Value::Null) => " to the default".into(),
            _ => String::new(),
        };
        return Some(format!(
            "Agent Coordination: {operation} {target}{selection}"
        ));
    }
    if operation == persona::wire::OP_FLUSH {
        if route.surface != RouteSurface::Management
            || !runner_head_maintenance::terminal_route(route)
        {
            return None;
        }
        return Some("Agent Coordination: activate persona changes".into());
    }
    let widening = match operation {
        // A head managing its own worker is routine work; only another owner's
        // needs the person. The executor keeps its own check: it still compares
        // its caller with the worker's parent session.
        "manager.resume" => {
            !caller_session(route).is_some_and(|caller| caller_owns_task(store, caller, params))
        }
        "persona.rollback" | "store.vacuum" => true,
        _ => false,
    };
    if !widening {
        return None;
    }
    let target = [
        "id",
        "itemId",
        "workItemId",
        "backgroundTaskId",
        "agentId",
        "target",
        "selector",
        "package_id",
        "packageId",
        "flowId",
        "name",
        "key",
        "scope",
    ]
    .iter()
    .find_map(|key| params[*key].as_str())
    .map(bounded_fact)
    .or_else(|| {
        params["targets"].as_array().map(|targets| {
            format!(
                "{} targets beginning with {}",
                targets.len(),
                targets
                    .first()
                    .and_then(Value::as_str)
                    .map(bounded_fact)
                    .unwrap_or_else(|| "(unnamed)".into())
            )
        })
    })
    .unwrap_or_else(|| "core state".into());
    let destination = ["targetBranch", "baseBranch", "branch", "ref"]
        .iter()
        .find_map(|key| params[*key].as_str())
        .map(|branch| format!(" onto {}", bounded_fact(branch)))
        .unwrap_or_default();
    Some(format!(
        "Agent Coordination: {operation} {target}{destination}"
    ))
}

pub(super) async fn confirm(
    handle: Option<&subc_client_rs::ModuleHandle>,
    ctx: &RequestCtx,
    summary: &str,
) -> Result<(), HandlerOutcome> {
    confirm_request(handle, ctx, summary, None).await
}

pub(super) async fn confirm_request(
    handle: Option<&subc_client_rs::ModuleHandle>,
    ctx: &RequestCtx,
    summary: &str,
    named_operation: Option<&str>,
) -> Result<(), HandlerOutcome> {
    let handle = handle.ok_or_else(no_confirmation_channel)?;
    let asked_at = std::time::Instant::now();
    let caller_route = ctx.route_handle();
    tokio::select! {
        result = async {
            match named_operation {
                Some(operation) => handle.confirm_operation(summary, &caller_route, operation).await,
                None => handle.confirm_operator(summary, &caller_route).await,
            }
        } => {
            result.map_err(|error| refusal(error, asked_at.elapsed()))
        }
        _ = ctx.cancelled() => Err(HandlerOutcome::Streamed),
    }
}

/// The session a worker-management request speaks for. A per-session route
/// names its caller itself, so a session named in the params cannot widen it.
fn caller_session(route: &RouteContext) -> Option<&str> {
    let session = route.session.as_str();
    Some(session).filter(|session| !session.trim().is_empty())
}

fn same_session(left: &str, right: &str) -> bool {
    let bare = prefrontal_core_module::llm_runner_consumer::unwrap_broca_session;
    bare(left) == bare(right)
}

/// Whether `caller` is the head that launched the worker the params name.
fn caller_owns_task(store: &AlfonsoCoreStore, caller: &str, params: &Value) -> bool {
    let Some(id) = params["backgroundTaskId"].as_str() else {
        return false;
    };
    matches!(
        store.get_task(id),
        Ok(Some(task)) if task
            .parent_session_id
            .as_deref()
            .is_some_and(|parent| same_session(parent, caller))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use subc_client_rs::test_support::{ModuleHarness, OperatorAnswer, OperatorRefusal};

    #[tokio::test]
    async fn remaining_writes_refuse_plain_connections_but_not_scoped_routes() {
        use subc_protocol::scope::{ScopeKind, ScopeStamp};
        use subc_protocol::Principal;

        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
        let direct = bind(&mut module, 916, Principal::Direct, None).await;
        let mislabeled = bind_mislabeled_direct(&mut module, 923).await;
        let head = bind(
            &mut module,
            917,
            Principal::Direct,
            Some(ScopeStamp::new(
                Principal::Reserved {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                "0123456789abcdef0123456789abcdef",
                1,
                ScopeKind::Head,
            )),
        )
        .await;
        let state = handler.state().unwrap();
        let scoped = state.route_contexts.lock().unwrap().records[&head].clone();
        assert!(scoped.scope.is_some());

        for op in [
            "work.create",
            "work.settle",
            "work.restamp",
            "work.rescore",
            "athena.cancel",
            "athena.pause",
            "athena.resume",
            "attachment.begin",
            "attachment.append",
            "attachment.commit",
            "artifact.create",
            "artifact.append",
            "artifact.seal",
            "agent.deliver",
            "persona.flows.override",
            "wake.create",
            "policy.set",
        ] {
            for route in [direct, mislabeled] {
                let reply = call(&mut module, route, op, json!({"status":"done"})).await;
                assert_eq!(reply["code"], "plain_connection_refused", "{op}: {reply}");
                assert_eq!(
                    reply["message"],
                    format!(
                        "{op} can't run on a plain connection: it needs a Fonso, app or paired-device route."
                    ),
                    "{op}"
                );
            }
            // Passing the plain-connection gate does not grant permission to execute.
            assert!(plain_write_refusal(Some(&scoped), op).is_none(), "{op}");
        }
        assert_eq!(module.confirm_requests().count(), 0);
        module.shutdown().await;
    }

    #[tokio::test]
    async fn widening_inventory_keeps_its_existing_confirmations() {
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
        let direct = bind(&mut module, 915, subc_protocol::Principal::Direct, None).await;
        for op in ["manager.resume", "persona.rollback", "store.vacuum"] {
            let reply = call(&mut module, direct, op, json!({})).await;
            assert_eq!(
                reply["code"], "operator_presence_unavailable",
                "{op}: {reply}"
            );
        }
        let state = handler.state().unwrap();
        let route = state
            .route_contexts
            .lock()
            .unwrap()
            .records
            .get(&direct)
            .cloned()
            .unwrap();
        assert!(summary(Some(&route), &state.store, "manager.launch", &json!({})).is_none());
        let text = summary(
            Some(&route),
            &state.store,
            "persona.rollback",
            &json!({"itemId": "x\n\u{202e}".repeat(300), "branch":"b".repeat(300)}),
        )
        .unwrap();
        assert!(
            text.len() < 200 && text.is_ascii() && !text.contains('\n'),
            "{text}"
        );
        module.shutdown().await;
    }

    #[tokio::test]
    async fn plain_named_operations_obey_the_daemon_and_keep_desktop_admission() {
        use subc_protocol::session::OperatorConfirmKind;

        let decline = || OperatorAnswer::Refused {
            refusal: OperatorRefusal::Declined,
            reason: "declined".into(),
        };
        let (handler, head) =
            crate::bind_identity_tests::session_state_fixture("broca", true).await;
        let state = handler.state().unwrap();
        // The relay finds a chat's folder through what its session said it works on.
        let folder = head.route_origin_path.to_str().unwrap();
        state
            .store
            .upsert_primary_session_evidence_with_project_identity(
                &head.session,
                folder,
                &prefrontal_core_store::ProjectIdentitySnapshot::new(
                    folder,
                    "pj-caller",
                    false,
                    None,
                )
                .unwrap(),
                1,
            )
            .unwrap();
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [
                decline(),
                OperatorAnswer::Confirmed,
                decline(),
                decline(),
                decline(),
                decline(),
                decline(),
            ],
        )
        .await;
        let direct = bind(&mut module, 918, subc_protocol::Principal::Direct, None).await;
        let mislabeled = bind_mislabeled_direct(&mut module, 924).await;
        let desktop = module
            .bind_route(operator_app_authority::desktop_bind_request(
                919,
                "opencode",
                "operator-test",
            ))
            .await;

        let refused = call(&mut module, direct, "persona.flush", json!({})).await;
        assert_eq!(refused["code"], "operator_declined", "{refused}");
        for route in [direct, desktop] {
            let reply = call(&mut module, route, "persona.flush", json!({})).await;
            assert_eq!(
                reply["result"]["error"]["code"], "invalid_request",
                "{reply}"
            );
        }
        let refused = call(&mut module, mislabeled, "persona.flush", json!({})).await;
        assert_eq!(refused["code"], "operator_declined", "{refused}");
        assert_eq!(module.confirm_requests().count(), 3);

        // A request that can't run as sent, or that names no Fonso core knows,
        // is refused without a card.
        let command = |session: &str| json!({"session":session, "command":"compact now", "input":"", "invocation_id":"one"});
        let mut without_input = command("ses_caller");
        without_input.as_object_mut().unwrap().remove("input");
        let model = json!({"provider":"example", "model":"fast\nmodel"});
        for (operation, params, code) in [
            ("session.user_command", json!({}), "invalid_request"),
            ("session.user_command", without_input, "invalid_request"),
            (
                "session.user_command",
                command("ses_unknown"),
                "user_commands_unsupported",
            ),
            ("llm.oneshot", json!({}), "invalid_request"),
            ("llm.oneshot", json!({"model":model}), "invalid_request"),
        ] {
            for route in [direct, mislabeled, desktop] {
                let reply = call(&mut module, route, operation, params.clone()).await;
                assert_eq!(reply["code"], code, "{operation} {params}: {reply}");
            }
        }
        assert_eq!(module.confirm_requests().count(), 3);

        for (operation, params) in [
            ("session.user_command", command("ses_caller")),
            ("llm.oneshot", json!({"prompt":"Hello", "model":model})),
        ] {
            for route in [direct, mislabeled] {
                let refused = call(&mut module, route, operation, params.clone()).await;
                assert_eq!(
                    refused["code"], "operator_declined",
                    "{operation}: {refused}"
                );
            }
        }
        let command_card = "Agent Coordination: run the command compact in Caller's chat";
        let model_card = "Agent Coordination: send one request to the model example/fast_model";
        let expected = [
            (
                direct,
                "persona.flush",
                "Agent Coordination: activate persona changes",
            ),
            (
                direct,
                "persona.flush",
                "Agent Coordination: activate persona changes",
            ),
            (
                mislabeled,
                "persona.flush",
                "Agent Coordination: activate persona changes",
            ),
            (direct, "session.user_command", command_card),
            (mislabeled, "session.user_command", command_card),
            (direct, "llm.oneshot", model_card),
            (mislabeled, "llm.oneshot", model_card),
        ];
        let requests: Vec<_> = module
            .confirm_requests()
            .map(|(_, request)| request)
            .collect();
        assert_eq!(requests.len(), expected.len());
        for (request, (route, operation, summary)) in requests.iter().zip(expected) {
            assert_eq!(
                (request.route_channel, request.route_epoch),
                (route.channel, route.epoch)
            );
            assert_eq!(request.kind, Some(OperatorConfirmKind::Operation));
            assert_eq!(request.operation.as_deref(), Some(operation));
            assert_eq!(request.summary, summary);
        }
        module.shutdown().await;
    }

    /// Persona operations that reach past one Fonso belong to the person: their
    /// app, or a request they just confirmed. A Fonso reaches only itself, and
    /// its primary board doesn't change that.
    #[tokio::test]
    async fn persona_operations_serve_the_person_and_no_other_fonso() {
        let (handler, head) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        assert!(
            prefrontal_core_module::agent_registry_ops::is_primary_board_session(
                &state.store,
                Some(&head.session)
            )
        );
        let own = head.scope.as_ref().unwrap().attributes.agent_id.clone();
        let own = format!("agent:{}", own.unwrap());
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            // Only the plain route's flush and rollback, and every rollback, ask.
            [
                OperatorAnswer::Confirmed,
                OperatorAnswer::Confirmed,
                OperatorAnswer::Confirmed,
                OperatorAnswer::Refused {
                    refusal: OperatorRefusal::Declined,
                    reason: "declined".into(),
                },
                OperatorAnswer::Refused {
                    refusal: OperatorRefusal::Declined,
                    reason: "declined".into(),
                },
            ],
        )
        .await;
        let request = |channel: u16, session: &str| {
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("opencode", session),
            )
            .with_principal(subc_protocol::Principal::Direct)
        };
        let app = module
            .bind_route(crate::operator_app_authority::desktop_bind_request(
                930,
                "ck-desktop",
                "ckdesk-install",
            ))
            .await;
        let plain = module.bind_route(request(931, "")).await;
        let fonso = module
            .bind_route(request(932, &head.session).with_scope(head.scope.clone().unwrap()))
            .await;

        let flush = json!({"selector": "global", "reason": "edited a persona"});
        let rollback = json!({
            "targets": [own],
            "revision": {"activation_id": "missing"},
            "expected_active": [{"target": own, "source_revision_hash": "a".repeat(64)}],
            "reason": "went wrong",
        });
        let render = json!({
            "context_version": "persona-context/v2",
            "target": {"kind": "role", "role": "mason"},
            "context": {
                "agent": {"name": null, "agent_id": null, "project": null, "workspace": null, "role": "mason"},
                "model": {"provider": "openai", "id": "gpt-5", "family": "gpt-5", "variant": "default"},
                "harness": {"id": "opencode", "capabilities": {"steer_native": false, "enqueue_native": false}},
                "tools": {}, "mcp": {}, "demand": {"iq": 100, "eq": 90},
                "config": {"tools": {"mode": "work"}, "board": {"enabled": false}, "athena": {"enabled": false}, "status_line": {"gh": false}, "substrates": {"default": "opencode", "workloads": {}}},
                "env": {"os": "darwin", "timezone": "UTC", "locale": "en-US"},
            },
            "selector": {"staged": true},
        });
        let reads = [
            ("persona.render", render),
            ("persona.check", json!({"selector": "global"})),
            (
                "persona.active_revision",
                json!({"targets": ["agent:somebody-else"]}),
            ),
        ];
        let refused = ["persona_unauthorized", "unauthenticated"];
        let code = |reply: &Value| reply["result"]["error"]["code"].clone();

        for (operation, params) in reads
            .iter()
            .map(|(operation, params)| (*operation, params))
            .chain([("persona.flush", &flush)])
        {
            let served = call(&mut module, app, operation, params.clone()).await;
            assert!(served["result"].is_object(), "{operation}: {served}");
            assert!(
                !refused.iter().any(|refusal| code(&served) == *refusal),
                "{operation}: {served}"
            );
            let other = call(&mut module, fonso, operation, params.clone()).await;
            // A route scoped to a Fonso doesn't carry these operations at all.
            assert_eq!(
                other["code"], "carrier_op_not_permitted",
                "{operation}: {other}"
            );
        }
        for (operation, params) in &reads {
            let nobody = call(&mut module, plain, operation, params.clone()).await;
            assert_eq!(code(&nobody), "unauthenticated", "{operation}: {nobody}");
        }
        assert_eq!(module.confirm_requests().count(), 0);

        let served = call(&mut module, app, "persona.rollback", rollback.clone()).await;
        assert_eq!(code(&served), "persona_unknown_revision", "{served}");
        let served = call(&mut module, plain, "persona.flush", flush.clone()).await;
        assert_eq!(served["result"]["selector"], "global", "{served}");
        let served = call(&mut module, plain, "persona.rollback", rollback.clone()).await;
        assert_eq!(code(&served), "persona_unknown_revision", "{served}");
        for (operation, params) in [("persona.flush", flush), ("persona.rollback", rollback)] {
            let unconfirmed = call(&mut module, plain, operation, params).await;
            assert_eq!(unconfirmed["code"], "operator_declined", "{unconfirmed}");
        }
        assert_eq!(module.confirm_requests().count(), 5);
        module.shutdown().await;
    }

    /// The owning head can resume its worker without a prompt. An unscoped
    /// route from another session cannot claim the owner. The desktop route
    /// bearing the daemon's operator-app stamp still needs confirmation.
    #[tokio::test]
    async fn head_worker_owner_bypasses_confirmation_but_stamped_desktop_still_asks() {
        let (handler, head) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let session = head.session.as_str();
        let state = handler.state().unwrap();
        let declined = || OperatorAnswer::Refused {
            refusal: OperatorRefusal::Declined,
            reason: "declined".into(),
        };
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [declined()],
        )
        .await;
        for id in ["bg_head_paused_a", "bg_head_paused_b"] {
            let task = state
                .store
                .record_task(
                    &prefrontal_core::manager::RecordTaskInput {
                        background_task_id: id.into(),
                        parent_session_id: Some(session.into()),
                        parent_directory: Some(
                            head.route_origin_path.to_string_lossy().into_owned(),
                        ),
                        substrate: Some("broca".into()),
                        agent: Some("mason".into()),
                        status_snapshot: "running".into(),
                        task_state: Some("running".into()),
                        ..Default::default()
                    },
                    now_ms() as i64 - 1_000,
                )
                .unwrap();
            state
                .store
                .set_task_session(
                    id,
                    &format!("ses_worker_{id}"),
                    task.row_version,
                    now_ms() as i64,
                )
                .unwrap();
            // The worker was idle when its head paused it, so there is no run
            // to stop and resume goes straight to the continuation turn.
            assert!(state
                .store
                .record_task_pause(id, session, "owner hold", None, now_ms() as i64)
                .unwrap());
        }
        let bind_as = |channel: u16, harness: &str, session: &str| {
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(harness, session),
            )
            .with_principal(subc_protocol::Principal::Direct)
        };
        // Compare an unstamped bind with the head's scoped route.
        let plugin = module
            .bind_route(bind_as(921, "alfonso", prefrontal_core::MODULE_ID))
            .await;
        let head_route = module
            .bind_route(bind_as(922, "opencode", session).with_scope(head.scope.unwrap()))
            .await;
        let other_route = module
            .bind_route(bind_as(923, "opencode", "ses_other_head"))
            .await;
        let desktop = module
            .bind_route(crate::operator_app_authority::desktop_bind_request(
                925,
                "ck-desktop",
                "ckdesk-install",
            ))
            .await;
        let resume = |id: &str, caller: &str| {
            json!({"backgroundTaskId":id, "callerSessionID":caller,
                "prompt":"continue with the reviewed plan", "idempotencyKey":format!("resume-{id}-{caller}")})
        };

        // Refuse before prompting when the route cannot act as the owner.
        for (route, caller, code) in [
            (plugin, "ses_other_head", "not_work_owner"),
            (plugin, session, "not_work_owner"),
            (other_route, session, "not_work_owner"),
            (desktop, "ckdesk-install", "operator_declined"),
        ] {
            let refused = call(
                &mut module,
                route,
                "manager.resume",
                resume("bg_head_paused_a", caller),
            )
            .await;
            assert_eq!(refused["code"], code, "{refused}");
        }
        assert_eq!(module.confirm_requests().count(), 1);
        let untouched = state
            .store
            .get_task_pause("bg_head_paused_a")
            .unwrap()
            .unwrap();
        assert!(untouched.resumed_at.is_none() && untouched.resume_prompt.is_none());

        let reply = call(
            &mut module,
            head_route,
            "manager.resume",
            resume("bg_head_paused_b", session),
        )
        .await;
        assert!(
            !reply["code"]
                .as_str()
                .is_some_and(|code| code.starts_with("operator_")),
            "{reply}"
        );
        // The resume executor accepted the head as owner and prepared the
        // worker's continuation turn carrying the head's steer.
        let pause = state
            .store
            .get_task_pause("bg_head_paused_b")
            .unwrap()
            .unwrap();
        assert!(
            pause
                .resume_prompt
                .as_deref()
                .is_some_and(|turn| turn.contains("continue with the reviewed plan")),
            "{reply} {pause:?}"
        );
        assert_eq!(module.confirm_requests().count(), 1);

        module.shutdown().await;
    }

    fn refusal_parts(outcome: HandlerOutcome) -> (String, String) {
        match outcome {
            HandlerOutcome::Error { code, message } => (code, message),
            _ => panic!("operator refusals are errors"),
        }
    }

    /// Every confirmation failure names what happened, and none of them blames
    /// a platform the daemon did not report.
    fn assert_refusal(
        error: subc_client_rs::OperatorConfirmError,
        code: &str,
        names: &str,
    ) -> String {
        let (actual, message) = refusal_parts(refusal(error, std::time::Duration::from_secs(3)));
        assert_eq!(actual, code, "{message}");
        assert!(message.contains(names), "{message}");
        assert!(!message.contains("Linux"), "{message}");
        message
    }

    #[test]
    fn refusal_names_a_declined_prompt() {
        assert_refusal(
            subc_client_rs::OperatorConfirmError::Declined,
            "operator_declined",
            "declined this request at the confirmation prompt",
        );
    }

    #[test]
    fn refusal_names_a_backoff_with_its_remaining_time() {
        assert_refusal(
            subc_client_rs::OperatorConfirmError::Backoff {
                retry_after_ms: Some(4_200),
            },
            "operator_declined",
            "holding new confirmation prompts for 5 s and did not ask",
        );
    }

    #[test]
    fn refusal_names_a_backoff_without_its_remaining_time() {
        assert_refusal(
            subc_client_rs::OperatorConfirmError::Backoff {
                retry_after_ms: None,
            },
            "operator_declined",
            "holding new confirmation prompts for a short time and did not ask",
        );
    }

    #[test]
    fn refusal_names_a_route_the_daemon_will_not_prompt_for() {
        assert_refusal(
            subc_client_rs::OperatorConfirmError::NotPermitted,
            "operator_request_not_permitted",
            "refused to ask the operator for this route",
        );
    }

    #[test]
    fn refusal_names_a_rejected_summary_as_a_core_defect() {
        assert_refusal(
            subc_client_rs::OperatorConfirmError::SummaryInvalid,
            "operator_summary_invalid",
            "This is a core defect",
        );
    }

    #[test]
    fn refusal_names_a_daemon_without_operator_confirmation() {
        assert_refusal(
            subc_client_rs::OperatorConfirmError::Unsupported,
            "operator_presence_unavailable",
            "needs \"Verify it's you\", but the running daemon can't show that prompt",
        );
    }

    #[test]
    fn refusal_names_another_open_prompt() {
        let message = assert_refusal(
            subc_client_rs::OperatorConfirmError::PresenceBusy,
            "operator_presence_unavailable",
            "another prompt of Agent Coordination is still open",
        );
        assert!(!message.contains("phone"), "{message}");
    }

    #[test]
    fn refusal_names_an_unanswered_prompt_with_the_time_waited() {
        use subc_client_rs::OperatorConfirmError;
        for error in [
            OperatorConfirmError::PresenceUnavailable,
            OperatorConfirmError::PresenceUnsupportedPlatform,
            OperatorConfirmError::PresenceTimedOut,
            OperatorConfirmError::PresenceSetupRequired,
            OperatorConfirmError::PresenceAppOnly,
            OperatorConfirmError::ConnectionLost,
        ] {
            let message = assert_refusal(
                error,
                "operator_presence_unavailable",
                "returned no answer after 3 s",
            );
            assert!(
                message.contains("another one may still be waiting")
                    && message.contains("nobody answered it in time"),
                "{message}"
            );
        }
    }

    #[test]
    fn refusal_names_a_missing_confirmation_channel() {
        let (code, message) = refusal_parts(no_confirmation_channel());
        assert_eq!(code, "operator_presence_unavailable");
        assert!(
            message.contains("isn't connected to the daemon's prompt")
                && !message.contains("Linux"),
            "{message}"
        );
    }

    /// Through the wire: each daemon refusal the scripted provider sends comes
    /// back as its own sentence, and a presence failure the daemon gives any
    /// reason for, including `unsupported_platform`, never claims a platform.
    #[tokio::test]
    async fn daemon_refusals_reach_the_caller_with_their_own_sentences() {
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let refused = |refusal, reason: &str| OperatorAnswer::Refused {
            refusal,
            reason: reason.into(),
        };
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [
                refused(OperatorRefusal::Declined, "person"),
                refused(OperatorRefusal::Declined, "backoff"),
                refused(OperatorRefusal::PresenceUnavailable, "unsupported_platform"),
                refused(OperatorRefusal::PresenceUnavailable, "queue_full"),
                refused(OperatorRefusal::NotPermitted, "not_permitted"),
                refused(OperatorRefusal::SummaryInvalid, "summary"),
                OperatorAnswer::UnknownOp,
            ],
        )
        .await;
        let direct = bind(&mut module, 925, subc_protocol::Principal::Direct, None).await;
        for (code, names) in [
            ("operator_declined", "declined this request"),
            ("operator_declined", "holding new confirmation prompts"),
            ("operator_presence_unavailable", "returned no answer"),
            ("operator_presence_unavailable", "returned no answer"),
            (
                "operator_request_not_permitted",
                "refused to ask the operator",
            ),
            ("operator_summary_invalid", "core defect"),
            (
                "operator_presence_unavailable",
                "running daemon can't show that prompt",
            ),
        ] {
            let reply = call(&mut module, direct, "store.vacuum", json!({})).await;
            let message = reply["message"].as_str().unwrap_or_default();
            assert_eq!(reply["code"], code, "{reply}");
            assert!(
                message.contains(names) && !message.contains("Linux"),
                "{reply}"
            );
        }
        module.shutdown().await;
    }

    async fn call(
        module: &mut ModuleHarness,
        route: RouteHandle,
        method: &str,
        params: Value,
    ) -> Value {
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
            )
            .await;
        serde_json::from_slice(&module.read_reply(route, corr).await.body).unwrap()
    }

    async fn bind(
        module: &mut ModuleHarness,
        channel: u16,
        principal: subc_protocol::Principal,
        scope: Option<subc_protocol::scope::ScopeStamp>,
    ) -> RouteHandle {
        let mut request = RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new("opencode", "operator-test"),
        )
        .with_principal(principal);
        request.scope = scope;
        module.bind_route(request).await
    }

    async fn bind_mislabeled_direct(module: &mut ModuleHarness, channel: u16) -> RouteHandle {
        module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(channel, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("fed-phone:claimed", "operator-test"),
                )
                .with_principal(subc_protocol::Principal::Direct),
            )
            .await
    }

    #[tokio::test]
    async fn head_review_executor_files_review_without_operator_confirmation() {
        let (handler, head) = crate::bind_identity_tests::session_state_fixture("pi", true).await;
        let state = handler.state().unwrap();
        let file = head.route_origin_path.join("design.md");
        std::fs::write(&file, "# Design\n\nBuild a bounded feature.\n").unwrap();
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [],
        )
        .await;
        let route = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(916, 1),
                    RouteTarget::ToolProvider {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("pi", "ses_caller"),
                )
                .with_principal(subc_protocol::Principal::Reserved {
                    module_id: prefrontal_core::MODULE_ID.into(),
                })
                .with_scope(head.scope.clone().unwrap()),
            )
            .await;
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({
                    "name":"review", "arguments":{"action":"request", "text":"Is the design ready?",
                        "subject":{"kind":"file", "path":file}}
                }))
                .unwrap(),
            )
            .await;
        let reply: Value =
            serde_json::from_slice(&module.read_reply(route, corr).await.body).unwrap();
        assert_ne!(reply["isError"], true, "{reply}");
        // Tool text is rendered for readers; machine-readable review and ask IDs stay structured.
        let result = &reply["structuredContent"];
        let review = result["review"].as_str().unwrap();
        let ask = result["ask"].as_str().unwrap();
        let stored =
            crate::dispatch::dispatch("ask.get", json!({"requestID":ask}), &state.store, None)
                .unwrap();
        assert_eq!(stored["review"], review);
        assert!(summary(
            Some(&head),
            &state.store,
            "provider.tool_call",
            &json!({"name":"review"})
        )
        .is_none());
        assert_eq!(module.confirm_requests().count(), 0);
        module.shutdown().await;
    }

    #[tokio::test]
    async fn direct_confirmed_acts_declined_and_linux_unavailable_refuse_before_writing() {
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [
                OperatorAnswer::Confirmed,
                OperatorAnswer::Refused {
                    refusal: OperatorRefusal::Declined,
                    reason: "declined".into(),
                },
                OperatorAnswer::Refused {
                    refusal: OperatorRefusal::PresenceUnavailable,
                    reason: "no_provider".into(),
                },
            ],
        )
        .await;
        let direct = bind(&mut module, 911, subc_protocol::Principal::Direct, None).await;
        assert_eq!(
            call(&mut module, direct, "store.vacuum", json!({})).await["result"]["ok"],
            true
        );
        let declined = call(&mut module, direct, "store.vacuum", json!({})).await;
        assert_eq!(declined["code"], "operator_declined", "{declined}");
        let unavailable = call(&mut module, direct, "store.vacuum", json!({})).await;
        assert_eq!(
            unavailable["code"], "operator_presence_unavailable",
            "{unavailable}"
        );
        let message = unavailable["message"].as_str().unwrap();
        assert!(
            message.contains("returned no answer") && !message.contains("Linux"),
            "{message}"
        );
        assert_eq!(module.confirm_requests().count(), 3);
        for (_, request) in module.confirm_requests() {
            assert_eq!(request.route_channel, direct.channel);
            assert_eq!(request.route_epoch, direct.epoch);
            assert!(request
                .summary
                .starts_with("Agent Coordination: store.vacuum"));
        }
        module.shutdown().await;
    }

    #[tokio::test]
    async fn terminal_agent_set_persona_confirms_each_change_and_refuses_before_writing() {
        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        crate::agent_details_vectors::publish_picker_catalog(&state.manager, &root).await;
        let agent = "agent_terminal_persona";
        state
            .store
            .register_inbox_test_head(agent, "opencode", "ses_persona_head")
            .unwrap();
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [
                OperatorAnswer::Confirmed,
                OperatorAnswer::Refused {
                    refusal: OperatorRefusal::Declined,
                    reason: "declined".into(),
                },
                OperatorAnswer::Refused {
                    refusal: OperatorRefusal::PresenceUnavailable,
                    reason: "no_provider".into(),
                },
                OperatorAnswer::UnknownOp,
            ],
        )
        .await;
        let route = bind(&mut module, 931, subc_protocol::Principal::Direct, None).await;
        let selected = || {
            state
                .store
                .agent_configuration(agent)
                .unwrap()
                .map(|config| config.persona_id)
        };
        assert_eq!(selected(), None);
        let result = call(
            &mut module,
            route,
            agent_registry_ops::OP_SET_PERSONA,
            json!({"agent_id":agent,"persona":"@example/persona"}),
        )
        .await;
        assert_eq!(
            result["result"],
            json!({"agent_id":agent,"persona":"@example/persona","plan_sent":false}),
            "{result}"
        );
        assert_eq!(selected().as_deref(), Some("@example/persona"));
        for (code, message) in [
            ("operator_declined", "operator declined"),
            ("operator_presence_unavailable", "returned no answer"),
            (
                "operator_presence_unavailable",
                "running daemon can't show that prompt",
            ),
        ] {
            let refused = call(
                &mut module,
                route,
                agent_registry_ops::OP_SET_PERSONA,
                json!({"agent_id":agent,"persona":null}),
            )
            .await;
            assert_eq!(refused["code"], code, "{refused}");
            assert!(
                refused["message"].as_str().unwrap().contains(message),
                "{refused}"
            );
            assert_eq!(selected().as_deref(), Some("@example/persona"));
        }
        let requests: Vec<_> = module
            .confirm_requests()
            .map(|(_, request)| request)
            .collect();
        assert_eq!(requests.len(), 4);
        for (index, request) in requests.into_iter().enumerate() {
            assert_eq!(
                (request.route_channel, request.route_epoch),
                (route.channel, route.epoch)
            );
            let persona = if index == 0 {
                "@example/persona"
            } else {
                "the default"
            };
            assert_eq!(
                request.summary,
                format!("Agent Coordination: agent.set_persona {agent} to {persona}")
            );
        }
        let refused = call(
            &mut module,
            route,
            "agent.details",
            json!({"agentId":agent}),
        )
        .await;
        assert_eq!(refused["code"], "operator_carrier_required", "{refused}");
        module.shutdown().await;
    }

    #[tokio::test]
    async fn terminal_runner_head_pending_changes_does_not_prompt_or_grant_app_access() {
        use prefrontal_core_module::runner_head::OP_PENDING_CHANGES;
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [],
        )
        .await;
        let terminal = bind(&mut module, 937, subc_protocol::Principal::Direct, None).await;
        let reply = call(
            &mut module,
            terminal,
            OP_PENDING_CHANGES,
            json!({"agent_id":"unknown-maintenance-head"}),
        )
        .await;
        assert_eq!(reply["code"], "runner_head_not_runner_head", "{reply}");
        let refused = call(
            &mut module,
            terminal,
            "agent.details",
            json!({"agentId":"unknown-maintenance-head"}),
        )
        .await;
        assert_eq!(refused["code"], "operator_carrier_required", "{refused}");
        let refused = call(
            &mut module,
            terminal,
            "dnd.clear",
            json!({"scope":{"kind":"fleet"}}),
        )
        .await;
        assert_eq!(refused["code"], "operator_carrier_required", "{refused}");
        assert_eq!(module.confirm_requests().count(), 0);
        module.shutdown().await;
    }

    #[test]
    fn named_operations_declare_only_routine_actions_as_routine_in_hello() {
        use prefrontal_core_module::runner_head::OP_FLUSH;

        let manifest = crate::manifest(prefrontal_core::MODULE_ID, &Default::default());
        let routine = vec![
            OP_FLUSH.to_owned(),
            "dnd.set".into(),
            "dnd.clear".into(),
            "llm.oneshot".into(),
            prefrontal_core_module::runner_head_refresh::OP_REFETCH_ALL.into(),
        ];
        let mut confirm = routine.clone();
        confirm.extend(["persona.flush".into(), "session.user_command".into()]);
        assert_eq!(manifest.confirm_operations.as_ref(), Some(&confirm));
        assert_eq!(manifest.routine_operations.as_ref(), Some(&routine));
        let hello = json!({"manifest": manifest});
        subc_protocol::manifest::validate_hello_confirm_operations(&hello).unwrap();
        subc_protocol::manifest::validate_hello_routine_operations(&hello).unwrap();
    }

    #[tokio::test]
    async fn terminal_refetch_all_runs_only_after_the_person_confirms() {
        use prefrontal_core_module::runner_head_refresh::OP_REFETCH_ALL;
        use subc_protocol::{session::OperatorConfirmKind, Principal};

        let (handler, _root) = crate::bind_identity_tests::initialized_handler_at();
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [
                OperatorAnswer::Refused {
                    refusal: OperatorRefusal::Declined,
                    reason: "declined".into(),
                },
                OperatorAnswer::Confirmed,
            ],
        )
        .await;
        let terminal = bind(&mut module, 943, Principal::Direct, None).await;
        let params = json!({"provider":"aft"});
        let declined = call(&mut module, terminal, OP_REFETCH_ALL, params.clone()).await;
        assert_eq!(declined["code"], "operator_declined", "{declined}");
        let confirmed = call(&mut module, terminal, OP_REFETCH_ALL, params).await;
        assert_ne!(confirmed["code"], "not_permitted", "{confirmed}");
        assert_ne!(confirmed["code"], "operator_declined", "{confirmed}");
        let requests: Vec<_> = module
            .confirm_requests()
            .map(|(_, request)| request)
            .collect();
        assert_eq!(requests.len(), 2);
        for request in requests {
            assert_eq!(request.kind, Some(OperatorConfirmKind::Operation));
            assert_eq!(request.operation.as_deref(), Some(OP_REFETCH_ALL));
        }
        module.shutdown().await;
    }

    #[tokio::test]
    async fn terminal_runner_head_flush_uses_named_confirmation_but_desktop_does_not() {
        use prefrontal_core_module::runner_head::OP_FLUSH;
        use subc_protocol::{session::OperatorConfirmKind, Principal};

        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        let (agent, _) = seed_maintenance_head(&state.store, &root);
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [OperatorAnswer::Confirmed, OperatorAnswer::Confirmed],
        )
        .await;
        let terminal = bind(&mut module, 939, Principal::Direct, None).await;
        let mislabeled = bind_mislabeled_direct(&mut module, 941).await;
        let desktop = module
            .bind_route(operator_app_authority::desktop_bind_request(
                940,
                "ck-desktop",
                "flush",
            ))
            .await;
        for route in [terminal, mislabeled, desktop] {
            let reply = call(&mut module, route, OP_FLUSH, json!({"agent_id":agent})).await;
            assert_eq!(reply["result"]["outcome"], "unchanged", "{reply}");
        }
        let requests: Vec<_> = module
            .confirm_requests()
            .map(|(_, request)| request)
            .collect();
        assert_eq!(requests.len(), 2);
        for (request, route) in requests.into_iter().zip([terminal, mislabeled]) {
            assert_eq!(
                (request.route_channel, request.route_epoch),
                (route.channel, route.epoch)
            );
            assert_eq!(request.kind, Some(OperatorConfirmKind::Operation));
            assert_eq!(request.operation.as_deref(), Some(OP_FLUSH));
        }
        module.shutdown().await;
    }

    #[tokio::test]
    async fn terminal_runner_head_set_model_asks_and_decline_leaves_the_model_unchanged() {
        use prefrontal_core_module::runner_head::OP_SET_MODEL;
        use subc_protocol::Principal;

        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        let (agent, model) = seed_maintenance_head(&state.store, &root);
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [
                OperatorAnswer::Refused {
                    refusal: OperatorRefusal::Declined,
                    reason: "declined".into(),
                },
                OperatorAnswer::Refused {
                    refusal: OperatorRefusal::PresenceUnavailable,
                    reason: "no_provider".into(),
                },
                OperatorAnswer::Confirmed,
            ],
        )
        .await;
        let terminal = bind(&mut module, 941, Principal::Direct, None).await;
        let desktop = module
            .bind_route(operator_app_authority::desktop_bind_request(
                942,
                "ck-desktop",
                "set-model",
            ))
            .await;
        let selection = json!({"provider":"anthropic","model":"different-model"});
        for code in ["operator_declined", "operator_presence_unavailable"] {
            let reply = call(
                &mut module,
                terminal,
                OP_SET_MODEL,
                json!({"agent_id":agent,"model":selection}),
            )
            .await;
            assert_eq!(reply["code"], code, "{reply}");
            let binding = state.store.runner_head_binding(agent).unwrap().unwrap();
            assert_eq!(binding.model, model);
            assert_eq!(binding.plan["model"], model);
        }
        // A confirmed request and a trusted app both reach the same executor check.
        for route in [terminal, desktop] {
            let reply = call(
                &mut module,
                route,
                OP_SET_MODEL,
                json!({"agent_id":"missing-head","model":selection}),
            )
            .await;
            assert_eq!(reply["code"], "runner_head_not_runner_head", "{reply}");
        }
        assert_eq!(module.confirm_requests().count(), 3);
        for (_, request) in module.confirm_requests() {
            assert_eq!(
                (request.route_channel, request.route_epoch),
                (terminal.channel, terminal.epoch)
            );
            assert_eq!(request.kind, None);
            assert_eq!(request.operation, None);
        }
        module.shutdown().await;
    }

    fn seed_maintenance_head(
        store: &AlfonsoCoreStore,
        root: &std::path::Path,
    ) -> (&'static str, Value) {
        use prefrontal_core_store::runner_head::RunnerHeadBinding;

        let agent = "agent_terminal_maintenance";
        let session = "ses_operator_maintenance";
        store
            .register_inbox_test_head(agent, "opencode", session)
            .unwrap();
        let model = json!({"provider":"anthropic","model":"original-model"});
        let plan = json!({"model":model,"composition":{"providers":[]}});
        let plan_identity = prefrontal_base::fetch_plan::plan::plan_identity(&plan).unwrap();
        store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: agent.into(),
                    runner_module: "thalamus-harness".into(),
                    harness: "opencode".into(),
                    native_session: session.into(),
                    project_root: root.to_string_lossy().into(),
                    model: model.clone(),
                    plan,
                    plan_identity: plan_identity.clone(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                1,
            )
            .unwrap();
        assert!(store
            .mark_runner_head_adopted(agent, &plan_identity, 2)
            .unwrap());
        (agent, model)
    }

    #[tokio::test]
    async fn terminal_move_hold_confirms_before_set_or_clear() {
        use subc_protocol::{session::OperatorConfirmKind, Principal};

        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        let agent = "agent_window";
        state
            .store
            .register_inbox_test_head(agent, "opencode", "ses_window")
            .unwrap();
        let decline = || OperatorAnswer::Refused {
            refusal: OperatorRefusal::Declined,
            reason: "declined".into(),
        };
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [
                decline(),
                OperatorAnswer::Confirmed,
                decline(),
                OperatorAnswer::Confirmed,
            ],
        )
        .await;
        let terminal = bind(&mut module, 943, Principal::Direct, None).await;
        let mislabeled = bind_mislabeled_direct(&mut module, 944).await;
        let scope = json!({"kind":"agent_move","agent_id":agent});
        let deadline = now_ms() + 60_000;
        let set = json!({"scope":scope,"until_ms":deadline});
        let clear = json!({"scope":scope});

        let reply = call(&mut module, terminal, "dnd.set", clear.clone()).await;
        assert_eq!(reply["code"], "person_route_required", "{reply}");
        let reply = call(
            &mut module,
            terminal,
            "dnd.set",
            json!({"scope":scope,"until_ms":1}),
        )
        .await;
        assert_eq!(reply["code"], "until_not_in_future", "{reply}");
        assert_eq!(module.confirm_requests().count(), 0);

        let layers = || state.store.inbox_dnd_layers().unwrap();
        let refused = call(&mut module, mislabeled, "dnd.set", set.clone()).await;
        assert_eq!(refused["code"], "operator_declined", "{refused}");
        assert!(layers().is_empty());
        let reply = call(&mut module, terminal, "dnd.set", set).await;
        assert_eq!(
            reply["result"]["held_by"],
            json!([{"claim":"restart","until_ms":deadline}]),
            "{reply}"
        );
        assert_eq!(layers().len(), 1);

        let refused = call(&mut module, mislabeled, "dnd.clear", clear.clone()).await;
        assert_eq!(refused["code"], "operator_declined", "{refused}");
        assert_eq!(layers().len(), 1);
        let reply = call(&mut module, terminal, "dnd.clear", clear).await;
        assert_eq!(reply["result"]["cleared"], true, "{reply}");
        assert_eq!(reply["result"]["held"], false, "{reply}");
        assert!(layers().is_empty());

        let requests: Vec<_> = module
            .confirm_requests()
            .map(|(_, request)| request)
            .collect();
        assert_eq!(requests.len(), 4);
        for (request, (route, op, summary)) in requests.into_iter().zip([
            (
                mislabeled,
                "dnd.set",
                "Hold this Fonso for an update window",
            ),
            (terminal, "dnd.set", "Hold this Fonso for an update window"),
            (
                mislabeled,
                "dnd.clear",
                "Release this Fonso after an update window",
            ),
            (
                terminal,
                "dnd.clear",
                "Release this Fonso after an update window",
            ),
        ]) {
            assert_eq!(
                (request.route_channel, request.route_epoch),
                (route.channel, route.epoch)
            );
            assert_eq!(request.kind, Some(OperatorConfirmKind::Operation));
            assert_eq!(request.operation.as_deref(), Some(op));
            assert_eq!(request.summary, summary);
        }
        module.shutdown().await;
    }

    #[tokio::test]
    async fn terminal_agent_set_persona_with_no_confirmation_reply_times_out_without_writing() {
        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        crate::agent_details_vectors::publish_picker_catalog(&state.manager, &root).await;
        let agent = "agent_terminal_unanswered";
        state
            .store
            .register_inbox_test_head(agent, "opencode", "ses_unanswered_head")
            .unwrap();
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [OperatorAnswer::NoAnswer],
        )
        .await;
        let route = bind(&mut module, 932, subc_protocol::Principal::Direct, None).await;
        tokio::time::pause();
        let refused = tokio::time::timeout(
            std::time::Duration::from_secs(300),
            call(
                &mut module,
                route,
                agent_registry_ops::OP_SET_PERSONA,
                json!({"agent_id":agent,"persona":"@example/persona"}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            refused["code"], "operator_presence_unavailable",
            "{refused}"
        );
        assert!(
            refused["message"]
                .as_str()
                .unwrap()
                .contains("returned no answer"),
            "{refused}"
        );
        assert!(state.store.agent_configuration(agent).unwrap().is_none());
        assert_eq!(module.confirm_requests().count(), 1);
        tokio::time::resume();
        module.shutdown().await;
    }

    #[tokio::test]
    async fn missing_confirmation_fails_closed_but_reads_and_cadence_do_not_prompt() {
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        state
            .store
            .set_cadence_silence_loops_enabled(now_ms() as i64)
            .unwrap();
        let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
        let direct = bind(&mut module, 912, subc_protocol::Principal::Direct, None).await;
        let reply = call(&mut module, direct, "store.vacuum", json!({})).await;
        assert_eq!(reply["code"], "operator_presence_unavailable", "{reply}");
        let read = call(&mut module, direct, "fleet.status", json!({})).await;
        assert!(read.get("result").is_some(), "{read}");
        assert!(state.store.cadence_silence_loops_enabled().unwrap());
        let cancel = call(
            &mut module,
            direct,
            "work.settle",
            json!({"id":"wi_absent", "status":"cancelled"}),
        )
        .await;
        assert_eq!(cancel["code"], "plain_connection_refused", "{cancel}");
        assert_eq!(module.confirm_requests().count(), 0);
        module.shutdown().await;
    }

    #[tokio::test]
    async fn scoped_and_phone_checks_and_internal_executor_dispatch_are_not_elevated() {
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [],
        )
        .await;
        let scope = subc_protocol::scope::ScopeStamp::new(
            subc_protocol::Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            "0123456789abcdef0123456789abcdef",
            1,
            subc_protocol::scope::ScopeKind::Head,
        )
        .with_owner_authorized(true);
        // The existing scoped-carrier allowlist, not elevation, decides this call.
        let head = bind(
            &mut module,
            913,
            subc_protocol::Principal::Direct,
            Some(scope),
        )
        .await;
        let reply = call(&mut module, head, "store.vacuum", json!({})).await;
        assert_eq!(reply["code"], "carrier_op_not_permitted", "{reply}");
        let phone = bind(
            &mut module,
            914,
            subc_protocol::Principal::Reserved {
                module_id: "callosum".into(),
            },
            None,
        )
        .await;
        assert_eq!(
            call(&mut module, phone, "store.vacuum", json!({})).await["result"]["ok"],
            true
        );
        assert_eq!(state.manager.store_vacuum_op().unwrap()["ok"], true);
        assert_eq!(module.confirm_requests().count(), 0);
        module.shutdown().await;
    }
}

// Prompt facts are short printable ASCII: caller text cannot insert a second
// line, bidi control or invisible suffix into the daemon's authentication prompt.
fn bounded_fact(value: &str) -> String {
    let value: String = value
        .chars()
        .take(48)
        .map(|c| {
            if c.is_ascii_graphic() || c == ' ' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let value = value.trim();
    if value.is_empty() {
        "(unnamed)".into()
    } else {
        value.into()
    }
}

/// The refusal for a request whose confirmation never reached the daemon
/// because core has no daemon connection to ask through yet.
pub(super) fn no_confirmation_channel() -> HandlerOutcome {
    error_outcome(
        "operator_presence_unavailable",
        "this needs \"Verify it's you\", but prefrontal core isn't connected to the daemon's prompt yet, so no prompt was shown; nothing was changed. Retry once core has finished starting.",
    )
}

/// The refusal for each way the daemon's `operator.confirm` can fail, in a
/// sentence that names what the daemon reported. `waited` is how long core
/// waited for the answer.
///
/// Keep the same wire code and conservative sentence for failures the SDK
/// used to group under presence unavailable, without claiming a platform.
pub(super) fn refusal(
    error: subc_client_rs::OperatorConfirmError,
    waited: std::time::Duration,
) -> HandlerOutcome {
    use subc_client_rs::OperatorConfirmError;
    match error {
        OperatorConfirmError::Declined => error_outcome(
            "operator_declined",
            "the operator declined this request at the confirmation prompt; nothing was changed",
        ),
        OperatorConfirmError::Backoff {
            retry_after_ms: Some(retry_after_ms),
        } => error_outcome(
            "operator_declined",
            format!(
                "the operator declined a recent request, so the daemon is holding new confirmation prompts for {} s and did not ask; nothing was changed. Retry after that.",
                retry_after_ms.div_ceil(1_000)
            ),
        ),
        OperatorConfirmError::Backoff {
            retry_after_ms: None,
        } => error_outcome(
            "operator_declined",
            "the operator declined a recent request, so the daemon is holding new confirmation prompts for a short time and did not ask; nothing was changed. Retry after a short wait.",
        ),
        OperatorConfirmError::NotPermitted => error_outcome(
            "operator_request_not_permitted",
            "the daemon refused to ask the operator for this route (it prompts only for an open route with a verified caller on core's own connection), so no prompt was shown; nothing was changed",
        ),
        OperatorConfirmError::SummaryInvalid => error_outcome(
            "operator_summary_invalid",
            "the daemon refused the confirmation text prefrontal core wrote for this request, so no prompt was shown; nothing was changed. This is a core defect, not a problem with your input.",
        ),
        OperatorConfirmError::Unsupported => error_outcome(
            "operator_presence_unavailable",
            "this needs \"Verify it's you\", but the running daemon can't show that prompt, so no prompt was shown; nothing was changed. Run it from the phone, or update subc.",
        ),
        OperatorConfirmError::PresenceUnavailable
        | OperatorConfirmError::PresenceUnsupportedPlatform
        | OperatorConfirmError::PresenceTimedOut
        | OperatorConfirmError::PresenceSetupRequired
        | OperatorConfirmError::PresenceAppOnly
        | OperatorConfirmError::ConnectionLost => error_outcome(
            "operator_presence_unavailable",
            format!(
                "this needs \"Verify it's you\", and the daemon returned no answer after {} s: the prompt could not be shown (another one may still be waiting, or this computer has no prompt), nobody answered it in time, or the connection to the daemon dropped. Nothing was changed; retry when the person can answer the prompt, or run it from the phone.",
                waited.as_secs()
            ),
        ),
        // The service shows one prompt of a module at a time, on every device alike, so
        // another device doesn't help here.
        OperatorConfirmError::PresenceBusy => error_outcome(
            "operator_presence_unavailable",
            "this needs \"Verify it's you\", but another prompt of Agent Coordination is still open, so this one wasn't shown; nothing was changed. Try again when the open one is answered.",
        ),
        // The client's error enum is non-exhaustive: a newer reason still
        // refuses, and its own text is the best description available.
        other => error_outcome(
            "operator_presence_unavailable",
            format!("this needs \"Verify it's you\", which failed: {other}; nothing was changed"),
        ),
    }
}

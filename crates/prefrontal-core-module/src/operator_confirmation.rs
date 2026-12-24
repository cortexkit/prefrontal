//! Operator elevation belongs to the direct wire entry, not the shared executors.

use super::*;
use prefrontal_core_module::inbox::phone;
use prefrontal_core_module::runner_head::{OP_FLUSH, OP_SET_MODEL};

mod plain_connection_writes;
pub(super) use plain_connection_writes::refusal as plain_write_refusal;

// Keep the existing audit attribution for the person acting on a local route.
pub(super) const CONFIRMED_TERMINAL_ACTOR: &str = "operator:local-direct";

pub(super) const ROUTINE_OPERATIONS: [&str; 5] = [
    OP_FLUSH,
    phone::OP_SET,
    phone::OP_CLEAR,
    OP_LLM_ONESHOT,
    prefrontal_core_module::runner_head_refresh::OP_REFETCH_ALL,
];

const PROMPT_OPERATIONS: [&str; 2] = [
    persona::wire::OP_FLUSH,
    prefrontal_core_module::user_commands::INVOKE,
];

pub(super) fn named_operations() -> impl Iterator<Item = &'static str> {
    ROUTINE_OPERATIONS.into_iter().chain(PROMPT_OPERATIONS)
}

pub(super) fn manifest_confirm_operations() -> Vec<String> {
    named_operations().map(str::to_owned).collect()
}

pub(super) fn summary(
    route: Option<&RouteContext>,
    store: &AlfonsoCoreStore,
    operation: &str,
    params: &Value,
) -> Option<String> {
    let route = route?;
    if route.scope.is_some()
        || !matches!(route.carrier, Some(subc_protocol::Principal::Direct))
        || route.fed_operator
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
    let switch_harness = operation == prefrontal_core_module::runner_head::OP_SWITCH_HARNESS;
    if operation == agent_registry_ops::OP_SET_PERSONA || switch_harness {
        if route.surface != RouteSurface::Management
            || operator_app_authority::operator_desktop(route)
            || (switch_harness && !runner_head_maintenance::terminal_route(route))
        {
            return None;
        }
        let switch_id = if switch_harness {
            params["switch_id"].as_str()
        } else {
            None
        };
        let target = params["agent_id"]
            .as_str()
            .or(switch_id)
            .map(bounded_fact)
            .unwrap_or_else(|| "(unspecified agent)".into());
        let selection = match params.get(if switch_harness { "harness" } else { "persona" }) {
            Some(Value::String(name)) => format!(" to {}", bounded_fact(name)),
            Some(Value::Null) if !switch_harness => " to the default".into(),
            _ => String::new(),
        };
        return Some(format!(
            "Agent Coordination: {operation} {target}{selection}"
        ));
    }
    if operation == OP_LLM_ONESHOT || PROMPT_OPERATIONS.contains(&operation) {
        if route.surface != RouteSurface::Management
            || !runner_head_maintenance::terminal_route(route)
        {
            return None;
        }
        let action = match operation {
            persona::wire::OP_FLUSH => "activate persona changes",
            prefrontal_core_module::user_commands::INVOKE => "run a session command",
            _ => "make one model request",
        };
        return Some(format!("Agent Coordination: {action}"));
    }
    let widening = match operation {
        // A head managing its own worker or its own item is routine work, like
        // the pause and prompt it pairs with; only another owner's needs the
        // person. An item is the head's own when its session or its registry
        // agent (through any of the agent's sessions) owns it. The executors
        // keep their own checks (resume still compares its caller with the
        // worker's parent session).
        "manager.finalize" | "manager.resume" => {
            !caller_session(route).is_some_and(|caller| caller_owns_task(store, caller, params))
        }
        "work.stamp_merged" => {
            !caller_session(route).is_some_and(|caller| caller_owns_item(store, caller, params))
        }
        "work.mint_graph" | "persona.rollback" | "store.vacuum" => true,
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
    .unwrap_or_else(|| match operation {
        "work.mint_graph" => "new work".into(),
        _ => "core state".into(),
    });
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

/// Whether `caller` owns the work item the params name: it created the item,
/// launched one of its executions, or owns the campaign the item belongs to;
/// or the registry agent behind `caller` owns it through another of its
/// sessions, as when a head comes back in a new session and stamps work its
/// earlier session launched.
fn caller_owns_item(store: &AlfonsoCoreStore, caller: &str, params: &Value) -> bool {
    let Some(id) = ["itemId", "id"]
        .iter()
        .find_map(|key| params[*key].as_str())
    else {
        return false;
    };
    let bare = prefrontal_core_module::llm_runner_consumer::unwrap_broca_session(caller);
    store
        .work_item_owner_sessions(id)
        .is_ok_and(|owners| owners.iter().any(|owner| same_session(owner, caller)))
        || store
            .work_item_owned_by_agent_of_session(id, bare)
            .unwrap_or(false)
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
            "work.add_dep",
            "work.claim",
            "work.close_epic",
            "work.cancel_campaign_item",
            "work.rearm_slice",
            "work.claim_dispatch",
            "work.mark_dispatch_launched",
            "work.link_execution",
            "work.set_status",
            "work.settle",
            "work.restamp",
            "work.rescore",
            "work.integrate",
            "work.unblock",
            "work.delegations",
            "manager.retry_queued_launch",
            "athena.consult",
            "athena.cancel",
            "athena.pause",
            "athena.resume",
            "attachment.begin",
            "attachment.append",
            "attachment.commit",
            "ask.prompt_campaign",
            "ask.clear_answer",
            "ask.mark_consumed",
            "ask.mark_answer_delivered",
            "ask.clear_consumed",
            "ask.release_claim",
            "ask.mark_auto_proceeded",
            "ask.clear_auto_proceeded",
            "ask.reassign_owner",
            "ask.mark_canceled_for_task",
            "ask.mark_canceled_by_request_id",
            "ask.mark_renudged",
            "artifact.create",
            "artifact.append",
            "artifact.seal",
            "agent.deliver",
            "agent.rebind_machine",
            "persona.flows.override",
            "wake.policy_set",
            "wake.policy_delete",
            "wake.schedule_set",
            "wake.schedule_delete",
            "wake.create",
            "policy.set",
            "policy.delete",
            "policy.park",
            "wake.fire_ack",
            "gather.cancel",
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
        for op in [
            "work.mint_graph",
            "work.stamp_merged",
            "manager.finalize",
            "manager.resume",
            "persona.rollback",
            "store.vacuum",
        ] {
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
        for op in ["manager.prompt", "manager.adopt_operator_launch"] {
            assert!(
                summary(Some(&route), &state.store, op, &json!({})).is_none(),
                "{op}"
            );
        }
        let text = summary(
            Some(&route),
            &state.store,
            "work.stamp_merged",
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

        let operations = [
            ("persona.flush", "activate persona changes"),
            ("session.user_command", "run a session command"),
            ("llm.oneshot", "make one model request"),
        ];
        let decline = || OperatorAnswer::Refused {
            refusal: OperatorRefusal::Declined,
            reason: "declined".into(),
        };
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            operations
                .into_iter()
                .flat_map(|_| [decline(), OperatorAnswer::Confirmed, decline()]),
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
        for (operation, _) in operations {
            let params = if operation == "llm.oneshot" {
                json!({"maxWaitMs": 1})
            } else {
                json!({})
            };
            let refused = call(&mut module, direct, operation, params.clone()).await;
            assert_eq!(
                refused["code"], "operator_declined",
                "{operation}: {refused}"
            );
            for route in [direct, desktop] {
                let reply = call(&mut module, route, operation, params.clone()).await;
                let code = if operation == "persona.flush" {
                    &reply["result"]["error"]["code"]
                } else {
                    &reply["code"]
                };
                assert_eq!(code, "invalid_request", "{operation}: {reply}");
            }
            let refused = call(&mut module, mislabeled, operation, params).await;
            assert_eq!(
                refused["code"], "operator_declined",
                "{operation}: {refused}"
            );
        }
        let requests: Vec<_> = module
            .confirm_requests()
            .map(|(_, request)| request)
            .collect();
        let mut requests = requests.iter();
        for (operation, action) in operations {
            for route in [direct, direct, mislabeled] {
                let request = requests.next().expect("plain request must ask the daemon");
                assert_eq!(
                    (request.route_channel, request.route_epoch),
                    (route.channel, route.epoch)
                );
                assert_eq!(request.kind, Some(OperatorConfirmKind::Operation));
                assert_eq!(request.operation.as_deref(), Some(operation));
                assert_eq!(request.summary, format!("Agent Coordination: {action}"));
            }
        }
        assert!(
            requests.next().is_none(),
            "desktop requests must not prompt"
        );
        module.shutdown().await;
    }

    /// The owning head can resume its worker without a prompt. An unscoped
    /// route from another session cannot claim the owner. The desktop route
    /// bearing the daemon's operator-app stamp still needs confirmation.
    #[tokio::test]
    async fn head_worker_owner_bypasses_confirmation_but_stamped_desktop_still_asks() {
        use prefrontal_core::work_graph::types::{CreateWorkItemInput, WorkItemType};
        use prefrontal_core::work_graph::WorkGraphStore;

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
            [declined(), declined(), declined()],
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

        let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Head-owned leaf");
        input.created_by = Some(session.into());
        let item = state.store.create_item(&input).unwrap();
        let stamp = |caller: &str| {
            json!({"itemId":item.id, "ref":"0".repeat(40), "callerSessionID":caller,
                "idempotencyKey":format!("stamp-{caller}")})
        };
        let foreign = call(
            &mut module,
            plugin,
            "work.stamp_merged",
            stamp("ses_other_head"),
        )
        .await;
        assert_eq!(foreign["code"], "operator_declined", "{foreign}");
        assert_eq!(module.confirm_requests().count(), 2);
        let own = call(&mut module, plugin, "work.stamp_merged", stamp(session)).await;
        assert_eq!(own["code"], "operator_declined", "{own}");
        assert_eq!(module.confirm_requests().count(), 3);
        module.shutdown().await;
    }

    /// A head that came back in a new session still owns the item its earlier
    /// session created: its registry agent is the owner, so stamping it asks
    /// no one. A session belonging to no agent that owns the item still asks.
    #[tokio::test]
    async fn a_head_stamps_its_agents_item_from_a_new_session_unprompted() {
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        // agent_vector's residence session `head-vector` created `wi_running`.
        state.store.work_status_test_seed_vector().unwrap();
        state
            .store
            .work_status_test_insert_head_scope(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                1,
                "agent_vector",
                "ses_head_resumed",
            )
            .unwrap();
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [OperatorAnswer::Refused {
                refusal: OperatorRefusal::Declined,
                reason: "person".into(),
            }],
        )
        .await;
        let terminal = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(924, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("opencode", "ses_other_head"),
                )
                .with_principal(subc_protocol::Principal::Direct),
            )
            .await;
        let head = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(926, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("opencode", "ses_head_resumed"),
                )
                .with_principal(subc_protocol::Principal::Direct),
            )
            .await;
        let stamp = |caller: &str| {
            json!({"itemId":"wi_running", "ref":"0".repeat(40), "callerSessionID":caller,
                "idempotencyKey":format!("agent-stamp-{caller}")})
        };
        let foreign = call(
            &mut module,
            terminal,
            "work.stamp_merged",
            stamp("ses_other_head"),
        )
        .await;
        assert_eq!(foreign["code"], "operator_declined", "{foreign}");
        assert_eq!(module.confirm_requests().count(), 1);
        let own = call(
            &mut module,
            head,
            "work.stamp_merged",
            stamp("ses_other_head"),
        )
        .await;
        assert!(
            !own["code"]
                .as_str()
                .is_some_and(|code| code.starts_with("operator_")),
            "{own}"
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
    fn refusal_names_an_unanswered_prompt_with_the_time_waited() {
        use subc_client_rs::OperatorConfirmError;
        for error in [
            OperatorConfirmError::PresenceUnavailable,
            OperatorConfirmError::PresenceUnsupportedPlatform,
            OperatorConfirmError::PresenceTimedOut,
            OperatorConfirmError::PresenceSetupRequired,
            OperatorConfirmError::PresenceBusy,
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
    async fn terminal_runner_head_switch_harness_confirms_but_operator_apps_do_not() {
        use prefrontal_core_module::runner_head::OP_SWITCH_HARNESS;
        use subc_protocol::Principal;

        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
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
        let terminal = bind(&mut module, 933, Principal::Direct, None).await;
        let desktop = module
            .bind_route(operator_app_authority::desktop_bind_request(
                934,
                "ck-desktop",
                "switch",
            ))
            .await;
        let params = json!({
            "action":"prepare", "agent_id":"unknown-switch-head", "harness":"claude-code",
            "model":{"provider":"anthropic","model":"synthetic-model"}
        });
        let refused = call(&mut module, terminal, OP_SWITCH_HARNESS, params.clone()).await;
        assert_eq!(refused["code"], "operator_declined", "{refused}");
        for route in [terminal, desktop] {
            let reply = call(&mut module, route, OP_SWITCH_HARNESS, params.clone()).await;
            assert_eq!(reply["code"], "runner_head_switch_no_source", "{reply}");
        }
        for (channel, harness) in [(935, "fed-phone:switch"), (936, "fed-app:switch")] {
            let route = module
                .bind_route(
                    RouteBindRequest::new(
                        RouteHandle::detached(channel, 1),
                        RouteTarget::ManagementSurface {
                            module_id: prefrontal_core::MODULE_ID.into(),
                        },
                        subc_protocol::BindIdentity::new(harness, "switch"),
                    )
                    .with_principal(Principal::Reserved {
                        module_id: "callosum".into(),
                    }),
                )
                .await;
            let reply = call(&mut module, route, OP_SWITCH_HARNESS, params.clone()).await;
            assert_eq!(reply["code"], "runner_head_switch_no_source", "{reply}");
        }
        assert_eq!(module.confirm_requests().count(), 2);
        for (_, request) in module.confirm_requests() {
            assert_eq!(
                (request.route_channel, request.route_epoch),
                (terminal.channel, terminal.epoch)
            );
            assert_eq!(
                request.summary,
                "Agent Coordination: runner_head.switch_harness unknown-switch-head to claude-code"
            );
        }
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
        let read = call(
            &mut module,
            direct,
            "work.is_ready",
            json!({"id":"wi_absent"}),
        )
        .await;
        assert!(read.get("result").is_some(), "{read}");
        assert!(state.store.cadence_silence_loops_enabled().unwrap());
        let cancel = call(
            &mut module,
            direct,
            "work.set_status",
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
        assert_eq!(
            state
                .manager
                .dispatch_with_scope(None, "store.vacuum", json!({}))
                .await
                .unwrap()["ok"],
            true
        );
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
        | OperatorConfirmError::PresenceBusy
        | OperatorConfirmError::PresenceAppOnly
        | OperatorConfirmError::ConnectionLost => error_outcome(
            "operator_presence_unavailable",
            format!(
                "this needs \"Verify it's you\", and the daemon returned no answer after {} s: the prompt could not be shown (another one may still be waiting, or this computer has no prompt), nobody answered it in time, or the connection to the daemon dropped. Nothing was changed; retry when the person can answer the prompt, or run it from the phone.",
                waited.as_secs()
            ),
        ),
        // The client's error enum is non-exhaustive: a newer reason still
        // refuses, and its own text is the best description available.
        other => error_outcome(
            "operator_presence_unavailable",
            format!("this needs \"Verify it's you\", which failed: {other}; nothing was changed"),
        ),
    }
}

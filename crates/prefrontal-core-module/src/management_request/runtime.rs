//! Operations that need the running manager or bound residence.

use super::*;

pub(super) async fn oneshot(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let Request {
        state,
        route_context,
        ctx,
        envelope,
        ..
    } = request;
    let project = route_context.as_ref().and_then(oneshot_caller_project);
    handle_llm_oneshot(ctx, envelope.params, Arc::clone(&state.manager), project).await
}

// Persona operations need the bound session or attested operator route;
// generic manager dispatch has neither and refuses them.
pub(super) async fn persona_flows(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    let route = route_context.as_ref();
    let reply = prefrontal_base::heap_future::heap_future(|| {
        state.manager.dispatch_persona_flows(
            &envelope.method,
            envelope.params,
            bound_session(route),
            operator_app_authority::operator_route(route),
            app_operation::agent_configuration_app::admitted(route),
        )
    })
    .await;
    match reply {
        Ok(reply) => result_outcome(reply),
        Err(error) => error_body_outcome(error),
    }
}

pub(super) async fn persona(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state,
        route_context,
        envelope,
        confirmed,
        ..
    } = request;
    // The person is their own app's route, or a request the daemon just
    // had them confirm. A Fonso speaks for itself only.
    let person = confirmed || operator_app_authority::operator_route(route_context.as_ref());
    let actor = if person {
        Some(persona::wire::AuthenticatedActor::person(
            route_context
                .as_ref()
                .map_or("", |route| route.session.as_str()),
        ))
    } else {
        persona::wire::AuthenticatedActor::from_route_session(bound_session(route_context.as_ref()))
    };
    result_outcome(
        state
            .manager
            .dispatch_persona_with_project_async(
                &envelope.method,
                envelope.params,
                actor,
                route_context
                    .as_ref()
                    .and_then(|route| route.caller_project_from_stamp_or_unstamped_route().folder),
            )
            .await,
    )
}

pub(super) async fn agent_facts(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    let route = route_context.as_ref();
    match prefrontal_core_module::manager_runtime::facts_runtime::dispatch(
        &state.manager,
        route.and_then(|route| route.principal.as_deref()),
        route.and_then(|route| route.scope.as_ref()),
        envelope.params,
        now_ms() as i64,
    )
    .await
    {
        Ok(result) => result_outcome(result),
        Err(error) => error_outcome(error.code, error.message),
    }
}

pub(super) async fn approvals(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request { state, .. } = request;
    phone_watch::awaited_work_approvals::serve_read(Arc::clone(&state.store)).await
}

// The fleet view serves from memory; see `fleet_status`.
pub(super) async fn fleet(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state, envelope, ..
    } = request;
    match state.manager.fleet_view().read(envelope.params).await {
        Ok(result) => result_outcome(result),
        Err(error) => error_outcome(error.code, error.message),
    }
}

// Registry operations need the manager's residence drivers and identity
// relay. The synchronous fallback cannot contact or materialize a residence.
pub(super) async fn registry(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    match dispatch_agent_registry_for_route(
        &state.manager,
        state.store.as_ref(),
        &envelope.method,
        envelope.params,
        route_context.as_ref(),
    )
    .await
    {
        Ok(result) => result_outcome(result),
        Err(error) => registry_error_outcome(error),
    }
}

pub(super) async fn wake(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    let mut wake_params = envelope.params;
    if let Some(object) = wake_params.as_object_mut() {
        stamp_transport_caller_identity(
            object,
            route_context.as_ref(),
            &["callerHarness", "callerSession"],
        );
    }
    match prefrontal_core_module::wake_ops::dispatch(
        &envelope.method,
        wake_params,
        &state.store,
        operator_app_authority::operator_route(route_context.as_ref()),
    ) {
        Ok(result) => {
            policy_write_committed(state.as_ref());
            if result.get("scheduleId").is_some() {
                state
                    .manager
                    .rearm_recovery(RecoveryRearmSite::WakeScheduleSet);
            }
            if result.get("pendingRegistration").is_some() {
                state
                    .manager
                    .rearm_recovery(RecoveryRearmSite::WakeRegistrationSet);
            }
            result_outcome(result)
        }
        Err(error) => error_outcome(error.code, error.message),
    }
}

// policy.resolve resolves both the subject and project root internally,
// so callers receive only a verdict rather than the project topology.
// Authoring identity comes from the route, never from caller params.
pub(super) async fn policy(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    let mut policy_params = envelope.params;
    if let Some(object) = policy_params.as_object_mut() {
        stamp_transport_caller_identity(
            object,
            route_context.as_ref(),
            &["callerHarness", "callerSession"],
        );
    }
    let projects = state.projects_consumer.load();
    match prefrontal_core_module::policy_ops::dispatch(
        &envelope.method,
        policy_params,
        &state.store,
        projects.as_ref(),
        operator_app_authority::operator_route(route_context.as_ref()),
    )
    .await
    {
        Ok(result) => {
            if envelope.method == prefrontal_core_module::policy_ops::OP_SET {
                policy_write_committed(state.as_ref());
            }
            result_outcome(result)
        }
        Err(error) => error_outcome(error.code, error.message),
    }
}

pub(super) async fn project_resolve(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state, envelope, ..
    } = request;
    let Some(root) = envelope
        .params
        .get("project_root")
        .and_then(Value::as_str)
        .filter(|root| !root.is_empty())
    else {
        return error_outcome("invalid_request", "project_root is required");
    };
    match prefrontal_core_module::project_resolve::resolve(
        state.projects_consumer.load().as_ref(),
        root,
    )
    .await
    {
        Ok(reply) => {
            result_outcome(serde_json::to_value(reply).expect("project resolution serializes"))
        }
        Err(error) => error_outcome("host_unavailable", error),
    }
}

// Route-scope claims are checked here, after the common admission gates. The
// legacy data dispatchers also need the ask's own route stamps before dispatch.
pub(super) async fn prepare_data(
    request: &mut Request<'_>,
) -> Result<Option<prefrontal_core_store::FilingHead>, HandlerOutcome> {
    let Request {
        state,
        route_context,
        ctx,
        envelope,
        connection,
        ..
    } = request;
    if envelope.method == "ask.attachment_content" {
        stamp_ask_attachment_operator(&mut envelope.params, route_context.as_ref());
    }
    let filing_head = if envelope.method == "ask.record" {
        Some(stamp_plain_ask_head(&mut envelope.params, route_context.as_ref(), &state).await)
    } else {
        None
    };
    if envelope.method == "ask.get" {
        stamp_ask_attachment_operator(&mut envelope.params, route_context.as_ref());
    }

    stamp_ask_mutation_caller_identity(
        &envelope.method,
        &mut envelope.params,
        route_context.as_ref(),
    );

    if matches!(envelope.method.as_str(), "manager.resume") {
        if let Some(object) = envelope.params.as_object_mut() {
            object.remove("_coreAnswerChannel");
            if let Some(channel) = operator_app_authority::answer_channel(route_context.as_ref()) {
                object.insert("_coreAnswerChannel".into(), json!(channel));
            }
        }
    }
    if envelope.method == "ask.persist_answer" {
        let params = &mut envelope.params;
        stamp_ask_answer_caller_identity(params, route_context.as_ref());
        // A review round sent with the answer is checked first, so an
        // over-cap field is refused with its detail before anything is
        // written; the answer, the round and any photos then commit together.
        if params.get("reviewRound").is_some() && params["reply"].is_null() {
            if let Err(error) =
                prefrontal_core_module::reviews::answer_round_notes(&state.store, params)
            {
                return Err(review_error_outcome(error));
            }
        }
    }

    // Check route-scope claims here, not project filters guarded by their own admission.
    if route_project_scope_applies(&envelope.method) {
        if let Some(requested_project_id) = envelope.params.get("project_id") {
            let Some(requested_project_id) =
                requested_project_id.as_str().filter(|id| !id.is_empty())
            else {
                return Err(error_outcome(
                    "invalid_project_id_request",
                    "project_id must be a non-empty string",
                ));
            };
            let authorized = state
                .route_contexts
                .lock()
                .expect("route bindings poisoned")
                .get(*connection, &ctx.route_handle())
                .is_some_and(|route| route.active_credential_matches(requested_project_id));
            if !authorized {
                return Err(error_outcome(
                    "binding_project_mismatch",
                    "project_id does not match this connection's active route binding",
                ));
            }
        }
    }
    Ok(filing_head)
}

impl Request<'_> {
    // Hold the liveness entry until the handler replies or drops its future.
    pub(super) fn track_data(&self) -> prefrontal_base::request_liveness::InFlightRequest {
        self.state.manager.request_liveness().begin(
            &self.envelope.method,
            self.ctx.route_handle().channel,
            self.ctx.corr(),
        )
    }
}

pub(super) async fn window_check(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    window_check_wire::handle(&state, route_context.as_ref(), envelope.params).await
}

pub(super) async fn page_bundle(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state,
        route_context,
        envelope,
        handler,
        ..
    } = request;
    if let Some(refusal) = manager_app_read_refusal(&envelope.method, route_context.as_ref()) {
        return refusal;
    }
    // The bundle's refusals pass a provider's code and detail through
    // unchanged, which a ManagerOpError cannot hold.
    let ask = match prefrontal_core_module::page_bundle::request_ask(&envelope.params) {
        Ok(ask) => ask,
        Err(error) => return error_body_outcome(error),
    };
    if prefrontal_core_module::page_bundle::request_needs_operator(&envelope.params)
        && !content_list_operator(route_context.as_ref())
    {
        let message = prefrontal_core_module::page_bundle::OPERATOR_ONLY;
        return error_outcome("operator_required", message);
    }
    if let Some(ask) = ask {
        // Apply ask.get's admission and read filter to the real caller,
        // never to the asking session that will publish the bundle.
        let mut read: MethodEnvelope = serde_json::from_value(json!({
            "method": "ask.get", "params": {"requestID": ask}
        }))
        .expect("ask.get envelope");
        if let Err(outcome) = admit_read_request(
            &state,
            &handler.inner.module_id,
            route_context.as_ref(),
            &mut read,
            SessionStateStamp::Run,
        ) {
            return outcome;
        }
        match dispatch_with_identity_and_config_with_workspace_roster(
            "ask.get",
            read.params,
            &state.store,
            route_context
                .as_ref()
                .map(|route| route.route_origin_path.as_path()),
            bound_session(route_context.as_ref()),
            None,
            None,
            paired_app_caller(route_context.as_ref()),
        ) {
            Ok(reply) if reply.get("ok") == Some(&Value::Bool(false)) => {
                return error_body_outcome(subc_protocol::ErrorBody {
                    code: "ask_not_found".into(),
                    message: "page.bundle: core has no readable ask".into(),
                    detail: Some(json!({"ask": ask})),
                });
            }
            Err(error) => return error_outcome(error.code, error.message),
            _ => {}
        }
    }
    match state.manager.page_bundle_op(envelope.params).await {
        Ok(reply) => result_outcome(reply),
        Err(error) => error_body_outcome(error),
    }
}

pub(super) async fn user_command(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state,
        route_context,
        envelope,
        ..
    } = request;
    if let Some(refusal) = manager_app_read_refusal(&envelope.method, route_context.as_ref()) {
        return refusal;
    }
    let manager_params = envelope.params;
    let caller = user_command_caller(route_context.as_ref());
    match state
        .manager
        .work
        .session_user_command_op(&envelope.method, manager_params, caller.as_deref())
        .await
    {
        Ok(reply) => result_outcome(reply),
        Err(error) => error_body_outcome(error),
    }
}

pub(super) async fn manager(mut request: Request<'_>) -> HandlerOutcome {
    if let Err(refusal) = prepare_data(&mut request).await {
        return refusal;
    }
    let _live = request.track_data();
    let Request {
        state,
        route_context,
        envelope,
        work_actor,
        ..
    } = request;
    if envelope.method == prefrontal_core_module::scope_owner::describe_agent::OP
        && !operator_app_authority::operator_route(route_context.as_ref())
    {
        return error_outcome(
            "operator_carrier_required",
            "scope.describe_agent is admitted only for the desktop app the daemon trusts; trust this build with `ck app trust`",
        );
    }
    if let Some(refusal) = manager_app_read_refusal(&envelope.method, route_context.as_ref()) {
        return refusal;
    }
    let mut manager_params = envelope.params;
    if matches!(envelope.method.as_str(), "work.settle" | "work.rescore") {
        if let Some(object) = manager_params.as_object_mut() {
            stamp_transport_caller_identity(
                object,
                route_context.as_ref(),
                &["callerSession", "callerSessionID", "callerDirectory"],
            );
        }
    }
    // Settlement bypasses ManagerOpError because it must preserve typed refusal detail.
    match authority::dispatch_manager(
        &state,
        route_context.as_ref(),
        &envelope.method,
        manager_params,
        work_actor,
    )
    .await
    {
        Ok(result) => result_outcome(result),
        Err(op_err) => error_outcome(op_err.code, op_err.message),
    }
}

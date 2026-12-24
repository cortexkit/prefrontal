//! The management-surface half of `CoreHandler::handle_request_inner`.
use super::*;

#[path = "sidekick_module_stop/route.rs"]
mod sidekick_module_stop_route;

impl CoreHandler {
    /// Serve one management-surface request: everything core does with a request
    /// after the tool-call branch. It is a separate function, entered through a
    /// boxed future, because unoptimized builds give an async function a stack
    /// slot for every future it awaits: kept inline, these operations' slots made
    /// every tool call's frame several hundred KB and overflowed the worker stack.
    pub(super) async fn handle_management_request(
        &self,
        ctx: RequestCtx,
        envelope: serde_json::Result<MethodEnvelope>,
        state: Arc<CoreState>,
        route_context: Option<RouteContext>,
        connection: u64,
        chat_request_hash: Option<[u8; 32]>,
    ) -> HandlerOutcome {
        let mut envelope = match envelope {
            Ok(e) => e,
            Err(e) => {
                return error_outcome(
                    "invalid_request",
                    format!("route request body has no decodable method: {e}"),
                )
            }
        };

        if dispatch::TOOL_OPERATIONS.contains(&envelope.method.as_str()) {
            let unknown = op_error::ManagerOpError::unknown(&envelope.method);
            return error_outcome(unknown.code, unknown.message);
        }

        if let Some(outcome) = entorhinal_routes::agent_data(
            &state,
            route_context.as_ref(),
            &envelope,
            &self.inner.connection_file_path,
        )
        .await
        {
            return outcome;
        }

        if let Some(op) = app_operation::AppOperation::from_method(&envelope.method) {
            return op
                .serve(self, ctx, envelope, state, route_context, connection)
                .await;
        }

        if let Some(refusal) = breaker_method_gate(state.breaker.as_ref(), &envelope.method) {
            return refusal;
        }
        if let Some(outcome) = module_route_ops::serve_chat(
            &state,
            route_context.as_ref(),
            &envelope,
            chat_request_hash,
        )
        .await
        {
            return outcome;
        }
        if state.breaker.is_none() {
            if let Some(refusal) = project_config_refusal(
                &state.manager,
                route_context.as_ref(),
                Some(&envelope.method),
            )
            .await
            {
                return error_outcome(refusal.token(), refusal.message());
            }
        }
        if let Some(refusal) =
            operator_confirmation::plain_write_refusal(route_context.as_ref(), &envelope.method)
        {
            return refusal;
        }

        if envelope.method.starts_with("catalog_consumer.")
            || route_context
                .as_ref()
                .is_some_and(|route| route.surface == RouteSurface::CatalogConsumer)
        {
            if !route_context
                .as_ref()
                .is_some_and(|route| route.surface == RouteSurface::CatalogConsumer)
            {
                return error_outcome("catalog_entorhinal_required", "catalog consumer calls require verified reserved:entorhinal on the catalog-consumer internal service");
            }
            let Some(catalog) = &state.catalog else {
                return error_outcome("catalog_unavailable", "catalog consumer is unavailable");
            };
            return match catalog
                .internal(
                    route_context
                        .as_ref()
                        .and_then(|route| route.carrier.as_ref()),
                    &envelope.method,
                    envelope.params,
                )
                .await
            {
                Ok(value) => result_outcome(value),
                Err(refusal) => catalog_refusal_outcome(refusal),
            };
        }

        if prefrontal_core_module::module_notice::handles(&envelope.method) {
            return match state
                .manager
                .dispatch_module_notice(
                    route_context
                        .as_ref()
                        .filter(|route| route.surface == RouteSurface::Management)
                        .and_then(|route| route.principal.as_deref()),
                    &envelope.method,
                    envelope.params,
                )
                .await
            {
                Ok(result) => result_outcome(result),
                Err(error) => error_body_outcome(error),
            };
        }
        if prefrontal_core_module::module_permissions::handles(&envelope.method) {
            let caller = route_context
                .as_ref()
                .filter(|route| route.surface == RouteSurface::Management && route.scope.is_none())
                .and_then(|route| route.carrier.as_ref());
            let reply =
                state
                    .manager
                    .dispatch_permissions(caller, &envelope.method, &envelope.params);
            return reply.map_or_else(error_body_outcome, result_outcome);
        }
        if prefrontal_core_module::sidekick_module_stop::handles(&envelope.method) {
            return sidekick_module_stop_route::dispatch(
                &state.manager,
                route_context.as_ref(),
                &envelope.method,
                envelope.params,
            );
        }
        if prefrontal_core_module::harness_delivery_ops::handles(&envelope.method) {
            return match state.manager.dispatch_harness_delivery(
                route_context
                    .as_ref()
                    .and_then(|route| route.carrier.as_ref()),
                &envelope.method,
                envelope.params,
            ) {
                Ok(result) => result_outcome(result),
                Err(error) => error_body_outcome(error),
            };
        }

        if prefrontal_core_module::inbox::module_post::handles(&envelope.method) {
            return module_route_ops::serve_inbox(self, &state, route_context.as_ref(), envelope)
                .await;
        }
        if envelope.method == dispatch::agent_hire::OP {
            return prefrontal_base::heap_future::heap_future(|| {
                dispatch::agent_hire::dispatch(
                    &state.store,
                    &state.manager,
                    route_context.as_ref(),
                    envelope.params,
                )
            })
            .await;
        }
        if dispatch::persona_authoring::handles(&envelope.method) {
            return dispatch::persona_authoring::dispatch(
                &state.manager,
                route_context.as_ref(),
                &envelope.method,
                envelope.params,
            )
            .await;
        }
        if envelope.method == dispatch::agent_supervisor::OP {
            return dispatch::agent_supervisor::dispatch(
                &state,
                route_context.as_ref(),
                envelope.params,
                self.inner.confirm_handle.get(),
                &ctx,
            )
            .await;
        }

        if envelope.method == dispatch::agent_purpose::OP {
            return dispatch::agent_purpose::dispatch(
                &state.store,
                route_context.as_ref(),
                envelope.params,
            );
        }

        let work_actor = match admit_read_request(
            &state,
            &self.inner.module_id,
            route_context.as_ref(),
            &mut envelope,
            SessionStateStamp::Run,
        ) {
            Ok(actor) => actor,
            Err(refusal) => return refusal,
        };

        if envelope.method == ask_operator::KEEP_FOR_LATER {
            return ask_operator::keep_for_later(
                &state.store,
                route_context.as_ref(),
                envelope.params,
            );
        }

        // A confirmation belongs to this request, not to the bound route.
        let confirmed = if let Some(summary) = operator_confirmation::summary(
            route_context.as_ref(),
            &state.store,
            &envelope.method,
            &envelope.params,
        ) {
            let operation = operator_confirmation::named_operations()
                .find(|&operation| operation == envelope.method);
            if let Err(refusal) = operator_confirmation::confirm_request(
                self.inner.confirm_handle.get(),
                &ctx,
                &summary,
                operation,
            )
            .await
            {
                return refusal;
            }
            true
        } else {
            false
        };

        if prefrontal_core_module::codemode_scope::handles(&envelope.method) {
            return match state
                .manager
                .dispatch_codemode_scope(
                    route_context
                        .as_ref()
                        .and_then(|route| route.carrier.as_ref()),
                    &envelope.method,
                    envelope.params,
                )
                .await
            {
                Ok(result) => result_outcome(result),
                Err(error) => error_body_outcome(error),
            };
        }
        if envelope.method == prefrontal_core_module::scope_bind_proof::OP {
            let caller = route_context.as_ref().map(|route| {
                (
                    route.harness.as_str(),
                    route.session.as_str(),
                    route.carrier.as_ref(),
                )
            });
            return state
                .manager
                .dispatch_scope_register(envelope.params, caller)
                .await
                .map_or_else(error_body_outcome, result_outcome);
        }
        if envelope.method == prefrontal_core_module::workspace_document::OP {
            let route = route_context.as_ref();
            return match state
                .manager
                .dispatch_workspace_document(
                    route.and_then(|route| route.carrier.as_ref()),
                    route.is_some_and(|route| route.surface == RouteSurface::Management),
                    route.is_some_and(operator_app_authority::operator_desktop),
                    envelope.params,
                )
                .await
            {
                Ok(result) => result_outcome(result),
                Err(error) if error.code == "workspace_index_unavailable" => {
                    HandlerOutcome::ErrorWithDetail {
                        code: error.code.into(),
                        message: error.message,
                        detail: json!({"retryable": true, "retry_after_ms": 60_000}),
                    }
                }
                Err(error) => error_outcome(error.code, error.message),
            };
        }
        if envelope.method == prefrontal_core_module::session_notice::auth::OP {
            return match state
                .manager
                .dispatch_session_notice(
                    route_context
                        .as_ref()
                        .and_then(|route| route.carrier.as_ref()),
                    envelope.params,
                )
                .await
            {
                Ok(result) => result_outcome(result),
                Err(error) => error_outcome(error.code, error.message),
            };
        }
        if envelope.method == prefrontal_core_module::digest_events::OP {
            return match state.manager.dispatch_events_get(
                route_context
                    .as_ref()
                    .and_then(|route| route.carrier.as_ref()),
                route_context
                    .as_ref()
                    .and_then(|route| route.scope.as_ref()),
                envelope.params,
            ) {
                Ok(result) => result_outcome(result),
                Err(error) => error_outcome(error.code, error.message),
            };
        }
        if envelope.method == prefrontal_core_module::runner_head::OP_ATTACH {
            // Only a runner core lets host Pi heads may attach a session, and
            // only on its own daemon-verified route: the module is the runner.
            let runner = route_context
                .as_ref()
                .filter(|route| route.scope.is_none())
                .and_then(|route| route.principal.as_deref())
                .and_then(|principal| principal.strip_prefix("reserved:"))
                .filter(|module| {
                    prefrontal_core_module::runner_head::ATTACH_RUNNERS
                        .iter()
                        .any(|(runner, _)| runner == module)
                })
                .map(str::to_owned);
            let Some(runner) = runner else {
                return error_outcome(
                    "not_permitted",
                    format!(
                        "{} is served only to a runner that hosts heads, on its own unscoped route",
                        envelope.method
                    ),
                );
            };
            return match state
                .manager
                .runner_head_attach(&runner, envelope.params)
                .await
            {
                Ok(result) => result_outcome(result),
                Err(error) => error_body_outcome(error),
            };
        }
        if prefrontal_core_module::scenario::handles(&envelope.method) {
            let operator = route_context.as_ref().is_some_and(|route| {
                route.scope.is_none() && operator_app_authority::operator_route(Some(route))
            });
            let result = match envelope.method.as_str() {
                prefrontal_core_module::scenario::OP_DELIVER => {
                    state
                        .manager
                        .scenario_deliver(envelope.params, operator)
                        .await
                }
                prefrontal_core_module::scenario::OP_RESET => {
                    state
                        .manager
                        .scenario_reset(envelope.params, operator)
                        .await
                }
                prefrontal_core_module::scenario::OP_ROOM => {
                    state.manager.scenario_room(envelope.params, operator)
                }
                _ => state.manager.scenario_calls(envelope.params, operator),
            };
            return match result {
                Ok(value) => result_outcome(value),
                Err(error) => error_body_outcome(error),
            };
        }
        if prefrontal_core_module::runner_head::handles(&envelope.method) {
            let operator = route_context.as_ref().is_some_and(|route| {
                route.scope.is_none() && operator_app_authority::operator_route(Some(route))
            });
            // The person confirmed a terminal refetch on this request above.
            let refetch_confirmed = confirmed
                && envelope.method == prefrontal_core_module::runner_head_refresh::OP_REFETCH_ALL;
            if !operator && !refetch_confirmed {
                if envelope.method == prefrontal_core_module::runner_head_refresh::OP_REFETCH_ALL {
                    return error_outcome(
                        "not_permitted",
                        prefrontal_core_module::runner_head_refresh::tool_refetch::OPERATOR_REFUSAL,
                    );
                }
                if matches!(
                    envelope.method.as_str(),
                    prefrontal_core_module::runner_head::OP_IMPORT_HISTORY
                        | prefrontal_core_module::runner_head::OP_INSTALL_VIEW
                ) {
                    return error_outcome("not_permitted", "runner_head.import_history and runner_head.install_view are served only on the operator's attested unscoped app route; a head, worker or module route can't move a head's history.");
                }
                if envelope.method == prefrontal_core_module::runner_head::OP_FRESH_SESSION {
                    return error_outcome("not_permitted", "runner_head.fresh_session is served only on the operator's attested unscoped app route; a head, worker or module route can't restart a head's session.");
                }
                if envelope.method == prefrontal_core_module::runner_head::OP_START {
                    return error_outcome("not_permitted", "runner_head.start is served only on the operator's attested unscoped app route; a head, worker or module route can't start a runner session.");
                }
                return error_outcome(
                    "not_permitted",
                    format!(
                        "{} is the operator's: call it from an attested operator app route with no scope",
                        envelope.method
                    ),
                );
            }
            return match envelope.method.as_str() {
                prefrontal_core_module::runner_head_refresh::OP_STATUS => {
                    match state.manager.runner_head_status(envelope.params) {
                        Ok(result) => result_outcome(result),
                        Err(error) => error_body_outcome(error),
                    }
                }
                prefrontal_core_module::runner_head_refresh::OP_REFRESH => {
                    match state.manager.runner_head_refresh(envelope.params).await {
                        Ok(result) => result_outcome(result),
                        Err(error) => error_body_outcome(error),
                    }
                }
                prefrontal_core_module::runner_head_refresh::OP_REFETCH_ALL => {
                    match state.manager.runner_head_refetch_all(envelope.params).await {
                        Ok(result) => result_outcome(result),
                        Err(error) => error_body_outcome(error),
                    }
                }
                prefrontal_core_module::runner_head::OP_PREPARE => {
                    match state.manager.runner_head_prepare(envelope.params).await {
                        Ok(result) => result_outcome(result),
                        Err(error) => error_body_outcome(error),
                    }
                }
                prefrontal_core_module::runner_head::OP_START => {
                    match state.manager.runner_head_start(envelope.params).await {
                        Ok(result) => result_outcome(result),
                        Err(error) => error_body_outcome(error),
                    }
                }
                prefrontal_core_module::runner_head::OP_FRESH_SESSION => {
                    match state
                        .manager
                        .runner_head_fresh_session(envelope.params)
                        .await
                    {
                        Ok(result) => result_outcome(result),
                        Err(error) => error_body_outcome(error),
                    }
                }
                prefrontal_core_module::runner_head::OP_IMPORT_HISTORY => {
                    match state
                        .manager
                        .runner_head_import_history(envelope.params)
                        .await
                    {
                        Ok(result) => result_outcome(result),
                        Err(error) => error_body_outcome(error),
                    }
                }
                prefrontal_core_module::runner_head::OP_INSTALL_VIEW => {
                    match state
                        .manager
                        .runner_head_install_view(envelope.params)
                        .await
                    {
                        Ok(result) => result_outcome(result),
                        Err(error) => error_body_outcome(error),
                    }
                }
                prefrontal_core_module::runner_head::OP_RELEASE => {
                    match state.manager.runner_head_release(envelope.params) {
                        Ok(result) => result_outcome(result),
                        Err(error) => error_body_outcome(error),
                    }
                }
                _ => match state.manager.runner_head_adopt(envelope.params).await {
                    Ok(result) => result_outcome(result),
                    Err(error) => error_body_outcome(error),
                },
            };
        }
        if prefrontal_core_module::flow_sinks::handles_board(&envelope.method)
            || matches!(
                envelope.method.as_str(),
                "sink.digest"
                    | prefrontal_core_module::flow_sinks::ROOM_POST_OP
                    | prefrontal_core_module::flow_notice::SEND
                    | prefrontal_core_module::flow_notice::RESOLVE
                    | prefrontal_core_module::flow_wait_resolve::OP
                    | "sink.status"
                    | "flow.owner_notice"
                    | prefrontal_core_module::work_unsettled::OP
            )
        {
            return match state
                .manager
                .dispatch_flow_sink_scoped(
                    route_context
                        .as_ref()
                        .and_then(|route| route.principal.as_deref()),
                    route_context
                        .as_ref()
                        .and_then(|route| route.scope.as_ref()),
                    &envelope.method,
                    envelope.params,
                )
                .await
            {
                Ok(result) => result_outcome(result),
                Err(error) => error_body_outcome(error.into()),
            };
        }
        if prefrontal_core_module::push_auth::handles(&envelope.method) {
            // Only the attested phone route names a phone: its fingerprint is
            // the identity the acknowledgement is stored under, never a field
            // of the request. The simulator profile is refused.
            let phone = route_context
                .as_ref()
                .filter(|route| paired_phone_caller(Some(route)))
                .and_then(|route| route.harness.strip_prefix("fed-phone:"));
            return match state
                .manager
                .push_auth()
                .serve_phone_op(&envelope.method, &envelope.params, phone, now_ms() as i64)
                .await
            {
                Ok(result) => result_outcome(result),
                Err(error) => match error.detail {
                    Some(detail) => HandlerOutcome::ErrorWithDetail {
                        code: error.code.to_string(),
                        message: error.message,
                        detail,
                    },
                    None => error_outcome(error.code, error.message),
                },
            };
        }

        #[cfg(feature = "heap-profile")]
        if envelope.method == prefrontal_core_module::heap_profile::OP {
            let operator = operator_app_authority::operator_route(route_context.as_ref())
                && route_context
                    .as_ref()
                    .is_some_and(|route| route.scope.is_none());
            if !operator {
                return error_outcome(
                    "operator_required",
                    "Heap profiles are written only for the operator on an unscoped route.",
                );
            }
            return match state.manager.heap_profile_dump().await {
                Ok(profile) => result_outcome(json!({
                    "path": profile.path.to_string_lossy(),
                    "allocated_bytes": profile.allocated_bytes,
                })),
                Err(error) => error_outcome(
                    "heap_profile_failed",
                    format!("The heap profile could not be written: {error}"),
                ),
            };
        }

        if prefrontal_core_module::head_reader::handles(&envelope.method) {
            let operator = operator_app_authority::head_reader_route(route_context.as_ref());
            let module = operator_app_authority::head_reader_end_module(route_context.as_ref());
            let result = if envelope.method == prefrontal_core_module::head_reader::BOARD {
                state
                    .manager
                    .head_reader_board(envelope.params, module)
                    .await
            } else if envelope.method == prefrontal_core_module::head_reader::END
                && operator.is_none()
                && module.is_some()
            {
                state
                    .manager
                    .head_reader_end_from_module(envelope.params, module.unwrap())
                    .await
            } else {
                state
                    .manager
                    .head_reader_op(&envelope.method, envelope.params, operator)
                    .await
            };
            return match result {
                Ok(result) => result_outcome(result),
                Err(error) => error_body_outcome(error),
            };
        }

        use prefrontal_core_module::manager_runtime::memory_report;
        if envelope.method == memory_report::OP {
            let local = route_context
                .as_ref()
                .is_some_and(operator_app_authority::local_program);
            let result = if local {
                state.manager.memory_report().await
            } else {
                Err(memory_report::refused())
            };
            return match result {
                Ok(result) => result_outcome(result),
                Err(error) => error_outcome(error.code, error.message),
            };
        }

        if runner_head_maintenance::handles(&envelope.method) {
            let result = runner_head_maintenance::dispatch(
                &state.manager,
                &envelope.method,
                envelope.params,
                route_context.as_ref(),
                confirmed,
            )
            .await;
            return match result {
                Ok(result) => result_outcome(result),
                Err(error) => error_body_outcome(error),
            };
        }

        use prefrontal_core_module::inbox::phone;
        if phone::handles(&envelope.method) {
            use prefrontal_core_store::inbox::MoveHoldOwner;
            let owner = operator_app_authority::dnd_move_hold_owner(route_context.as_ref());
            // A command-line caller can hold an agent for restart. Only the
            // person's apps can put an individual agent or the fleet to Sleep.
            let admitted = match owner {
                Some(MoveHoldOwner::Person) => true,
                Some(MoveHoldOwner::Restart) => envelope.params["scope"]["kind"] == "agent_move",
                Some(MoveHoldOwner::Move) | None => false,
            };
            if owner == Some(MoveHoldOwner::Restart) && admitted {
                if let Err(error) = phone::validate_restart_move_hold(
                    &envelope.method,
                    &envelope.params,
                    now_ms() as i64,
                ) {
                    return error_outcome(error.code, error.message);
                }
                let summary = if envelope.method == phone::OP_SET {
                    "Hold this Fonso for an update window"
                } else {
                    "Release this Fonso after an update window"
                };
                if let Err(refusal) = operator_confirmation::confirm_request(
                    self.inner.confirm_handle.get(),
                    &ctx,
                    summary,
                    Some(&envelope.method),
                )
                .await
                {
                    return refusal;
                }
            }
            return match state
                .manager
                .dispatch_operator_dnd(&envelope.method, envelope.params, admitted, owner)
                .await
            {
                Ok(result) => result_outcome(result),
                Err(error) => error_outcome(error.code, error.message),
            };
        }

        if operator_disk_ops::handles(&envelope.method) {
            return operator_disk_ops::dispatch(
                &ctx,
                envelope.method,
                envelope.params,
                route_context.as_ref(),
            )
            .await;
        }

        if prefrontal_core_module::content_lists::handles(&envelope.method) {
            let operator = content_list_operator(route_context.as_ref());
            let store = Arc::clone(&state.store);
            return match tokio::task::spawn_blocking(move || {
                prefrontal_core_module::content_lists::dispatch(
                    &envelope.method,
                    envelope.params,
                    &store,
                    operator,
                )
            })
            .await
            {
                Ok(Ok(result)) => result_outcome(result),
                Ok(Err(error)) => error_outcome(error.code, error.message),
                Err(error) => error_outcome(
                    "executor_error",
                    format!("content list worker failed: {error}"),
                ),
            };
        }

        if prefrontal_core_module::reviews::handles(&envelope.method) {
            return dispatch_review_op(
                &state,
                &envelope.method,
                envelope.params,
                route_context.as_ref(),
            )
            .await;
        }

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
        if matches!(
            envelope.method.as_str(),
            "ask.supervisor_answer" | "ask.supervisor_escalate"
        ) {
            stamp_supervisor_ask_actor(&mut envelope.params, route_context.as_ref(), &state).await;
        }

        stamp_ask_mutation_caller_identity(
            &envelope.method,
            &mut envelope.params,
            route_context.as_ref(),
        );

        if matches!(envelope.method.as_str(), "manager.resume") {
            if let Some(object) = envelope.params.as_object_mut() {
                object.remove("_coreAnswerChannel");
                if let Some(channel) =
                    operator_app_authority::answer_channel(route_context.as_ref())
                {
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
                    return review_error_outcome(error);
                }
            }
        }

        // Check route-scope claims here, not project filters guarded by their own admission.
        if route_project_scope_applies(&envelope.method) {
            if let Some(requested_project_id) = envelope.params.get("project_id") {
                let Some(requested_project_id) =
                    requested_project_id.as_str().filter(|id| !id.is_empty())
                else {
                    return error_outcome(
                        "invalid_project_id_request",
                        "project_id must be a non-empty string",
                    );
                };
                let authorized = state
                    .route_contexts
                    .lock()
                    .expect("route bindings poisoned")
                    .get(connection, &ctx.route_handle())
                    .is_some_and(|route| route.active_credential_matches(requested_project_id));
                if !authorized {
                    return error_outcome(
                        "binding_project_mismatch",
                        "project_id does not match this connection's active route binding",
                    );
                }
            }
        }

        if envelope.method == OP_LLM_ONESHOT {
            let project = route_context.as_ref().and_then(oneshot_caller_project);
            return handle_llm_oneshot(ctx, envelope.params, Arc::clone(&state.manager), project)
                .await;
        }
        if matches!(envelope.method.as_str(), "knowhow.get" | "knowhow.search") {
            let route = route_context.as_ref();
            return knowhow_search_runtime::handle_knowhow_rpc(
                envelope.method.trim_start_matches("knowhow."),
                envelope.params,
                route,
                route.and_then(|route| tool_call_keepalive::sender(&ctx, route)),
                ctx.cancelled(),
                &state,
                &self.inner.connection_file_path,
            )
            .await;
        }
        if matches!(
            envelope.method.as_str(),
            OP_GATHER_WAIT_STATUS | OP_GATHER_CANCEL
        ) {
            return match codemode_head_runtime::gather_op(
                &state,
                route_context.as_ref(),
                &envelope.method,
                envelope.params,
            ) {
                Ok(value) => result_outcome(value),
                Err(error) => error_outcome(error.code, error.message),
            };
        }

        // Accepted-but-unreplied liveness: register EVERY data request for its handler's
        // lifetime (RAII: reply, error-reply, and panic unwind all clear it). The ticker WARNs
        // with the METHOD NAME while any request stays unreplied past the threshold, so a wedge
        // names its own culprit instead of presenting as silent client-side 10s timeouts.
        let _live = state.manager.request_liveness().begin(
            &envelope.method,
            ctx.route_handle().channel,
            ctx.corr(),
        );

        // Persona operations need the bound session or attested operator route;
        // generic manager dispatch has neither and refuses them.
        if prefrontal_core_module::persona_flows_ops::handles(&envelope.method) {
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
            return match reply {
                Ok(reply) => result_outcome(reply),
                Err(error) => error_body_outcome(error),
            };
        }
        if persona::wire::handles(&envelope.method) {
            return result_outcome(
                state
                    .manager
                    .dispatch_persona_with_project_async(
                        &envelope.method,
                        envelope.params,
                        if confirmed {
                            // The person confirmed this very request, so it needs no
                            // scope behind its session. The ledger records that session.
                            route_context.as_ref().map(|route| route.session.as_str())
                        } else {
                            bound_session(route_context.as_ref())
                        },
                        route_context.as_ref().and_then(|route| {
                            route.caller_project_from_stamp_or_unstamped_route().folder
                        }),
                    )
                    .await,
            );
        }

        if envelope.method == prefrontal_core_module::session_model::OP {
            // Admission comes from the route's scope stamp and attested
            // carrier only, never from the params (see `session_model`).
            let route = route_context.as_ref();
            let scope = |scope_ref: &str| {
                state
                    .store
                    .session_scope_for_ref(scope_ref)
                    .map_err(|error| error.to_string())
            };
            let gate = prefrontal_core_module::forwarding_provider::system_text::ScopeGate {
                route: prefrontal_core_module::forwarding_provider::system_text::TextRoute {
                    carrier: route.and_then(|route| route.carrier.as_ref()),
                    stamp: route.and_then(|route| route.scope.as_ref()),
                },
                core_module_id: &self.inner.module_id,
                scope: &scope,
                rendering_carriers: &prefrontal_core_module::scope_owner::rendering_carriers,
            };
            return match prefrontal_core_module::session_model::dispatch(
                &state.store,
                &gate,
                envelope.params,
                now_ms() as i64,
            ) {
                Ok(result) => result_outcome(result),
                Err(body) => error_body_outcome(body),
            };
        }

        if envelope.method == prefrontal_core_module::agent_facts::OP {
            let route = route_context.as_ref();
            return match prefrontal_core_module::manager_runtime::facts_runtime::dispatch(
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
            };
        }

        if envelope.method == agent_registry_ops::OP_REBIND_MACHINE {
            if let Err(error) = agent_registry_ops::require_primary_operator(
                state.store.as_ref(),
                route_context.as_ref().map(|route| route.session.as_str()),
            ) {
                return error_outcome(error.code, error.message);
            }
            return match state
                .manager
                .dispatch_agent_registry(&envelope.method, envelope.params)
                .await
            {
                Ok(result) => result_outcome(result),
                Err(error) => error_outcome(error.code, error.message),
            };
        }

        if envelope.method == prefrontal_base::awaited_work::approvals::READ {
            return phone_watch::awaited_work_approvals::serve_read(Arc::clone(&state.store)).await;
        }

        // The fleet view serves from memory; see `fleet_status`.
        if envelope.method == prefrontal_core_module::fleet_status::OP_FLEET_STATUS {
            return match state.manager.fleet_view().read(envelope.params).await {
                Ok(result) => result_outcome(result),
                Err(error) => error_outcome(error.code, error.message),
            };
        }

        // Registry operations need the manager's residence drivers and identity
        // relay. The synchronous fallback cannot contact or materialize a residence.
        if agent_registry_ops::handles(&envelope.method) {
            return match dispatch_agent_registry_for_route(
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
            };
        }

        if prefrontal_core_module::wake_ops::handles(&envelope.method) {
            let mut wake_params = envelope.params;
            if let Some(object) = wake_params.as_object_mut() {
                stamp_transport_caller_identity(
                    object,
                    route_context.as_ref(),
                    &["callerHarness", "callerSession"],
                );
            }
            return match prefrontal_core_module::wake_ops::dispatch(
                &envelope.method,
                wake_params,
                &state.store,
            ) {
                Ok(result) => {
                    if envelope.method == prefrontal_core_module::wake_ops::OP_CREATE {
                        state
                            .manager
                            .rearm_recovery(RecoveryRearmSite::WakePolicyChange);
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
                    } else if envelope.method == prefrontal_core_module::wake_ops::OP_SCHEDULE_SET {
                        state
                            .manager
                            .rearm_recovery(RecoveryRearmSite::WakeScheduleSet);
                    } else if matches!(
                        envelope.method.as_str(),
                        prefrontal_core_module::wake_ops::OP_POLICY_SET
                            | prefrontal_core_module::wake_ops::OP_POLICY_DELETE
                    ) {
                        policy_write_committed(state.as_ref());
                    }
                    result_outcome(result)
                }
                Err(error) => error_outcome(error.code, error.message),
            };
        }

        // policy.resolve resolves both the subject and project root internally,
        // so callers receive only a verdict rather than the project topology.
        // Authoring identity comes from the route, never from caller params.
        if prefrontal_core_module::policy_ops::handles(&envelope.method) {
            let mut policy_params = envelope.params;
            if let Some(object) = policy_params.as_object_mut() {
                stamp_transport_caller_identity(
                    object,
                    route_context.as_ref(),
                    &["callerHarness", "callerSession"],
                );
            }
            let projects = state.projects_consumer.load();
            return match prefrontal_core_module::policy_ops::dispatch(
                &envelope.method,
                policy_params,
                &state.store,
                projects.as_ref(),
            )
            .await
            {
                Ok(result) => {
                    if matches!(
                        envelope.method.as_str(),
                        prefrontal_core_module::policy_ops::OP_SET
                            | prefrontal_core_module::policy_ops::OP_DELETE
                    ) {
                        policy_write_committed(state.as_ref());
                    }
                    result_outcome(result)
                }
                Err(error) => error_outcome(error.code, error.message),
            };
        }

        if prefrontal_core_module::project_resolve::handles(&envelope.method) {
            let Some(root) = envelope
                .params
                .get("project_root")
                .and_then(Value::as_str)
                .filter(|root| !root.is_empty())
            else {
                return error_outcome("invalid_request", "project_root is required");
            };
            return match prefrontal_core_module::project_resolve::resolve(
                state.projects_consumer.load().as_ref(),
                root,
            )
            .await
            {
                Ok(reply) => result_outcome(
                    serde_json::to_value(reply).expect("project resolution serializes"),
                ),
                Err(error) => error_outcome("host_unavailable", error),
            };
        }
        // The manager domain is async (it awaits outbound host-effect calls), so it is
        // routed here BEFORE the sync store dispatch rather than inside `dispatch`.
        if ManagerRuntime::handles(&envelope.method) {
            if envelope.method == prefrontal_core_module::window_check::OP {
                return window_check_wire::handle(&state, route_context.as_ref(), envelope.params)
                    .await;
            }
            if envelope.method == prefrontal_core_module::scope_owner::describe_agent::OP
                && !operator_app_authority::operator_route(route_context.as_ref())
            {
                return error_outcome(
                    "operator_carrier_required",
                    "scope.describe_agent is admitted only for the desktop app the daemon trusts; trust this build with `ck app trust`",
                );
            }
            if let Some(refusal) =
                manager_app_read_refusal(&envelope.method, route_context.as_ref())
            {
                return refusal;
            }
            // The bundle's refusals pass a provider's code and detail through
            // unchanged, which a ManagerOpError cannot hold.
            if envelope.method == prefrontal_core_module::page_bundle::OP {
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
                        &self.inner.module_id,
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
                return match state.manager.page_bundle_op(envelope.params).await {
                    Ok(reply) => result_outcome(reply),
                    Err(error) => error_body_outcome(error),
                };
            }
            let mut manager_params = envelope.params;
            if prefrontal_core_module::user_commands::handles(&envelope.method) {
                let caller = user_command_caller(route_context.as_ref());
                return match state
                    .manager
                    .work
                    .session_user_command_op(&envelope.method, manager_params, caller.as_deref())
                    .await
                {
                    Ok(reply) => result_outcome(reply),
                    Err(error) => error_body_outcome(error),
                };
            }
            if envelope.method == prefrontal_core_module::work_delegations::OP_DELEGATIONS {
                // The operator's device queries OTHER agents' delegations by
                // design: on the daemon-attested fed-operator principal the
                // subject params pass through untouched. Overwriting the selected
                // agent's callerSession with the transport's own session would
                // turn a correct request into a clean empty reply. Every other real
                // bind keeps the anti-spoof overwrite: worker seats never query foreign scopes.
                let operator_route = operator_app_authority::operator_route(route_context.as_ref());
                if !operator_route {
                    if let Some(object) = manager_params.as_object_mut() {
                        stamp_transport_caller_identity(
                            object,
                            route_context.as_ref(),
                            &["callerSession", "callerDirectory"],
                        );
                    }
                }
            } else if matches!(
                envelope.method.as_str(),
                "work.resolve_alias"
                    | "work.list_scoped"
                    | "work.show_composite"
                    | "work.settle"
                    | "work.rescore"
                    | "work.integrate"
                    | "work.unblock"
            ) {
                if let Some(object) = manager_params.as_object_mut() {
                    stamp_transport_caller_identity(
                        object,
                        route_context.as_ref(),
                        &["callerSession", "callerSessionID", "callerDirectory"],
                    );
                }
            }
            if envelope.method == "athena.consult" {
                if let Some(object) = manager_params.as_object_mut() {
                    stamp_transport_caller_identity(
                        object,
                        route_context.as_ref(),
                        &["callerSession"],
                    );
                }
            }
            // wake.author resolves the caller's identity and inventory from the
            // transport bind identity: caller-supplied identity fields are
            // REMOVED first and replaced with the route's bound identity when
            // one exists, so a caller cannot spoof identity. A route with no
            // bound identity leaves the fields absent and the lane fails closed.
            if envelope.method == "wake.author" {
                if let Some(object) = manager_params.as_object_mut() {
                    stamp_transport_caller_identity(
                        object,
                        route_context.as_ref(),
                        &["callerHarness", "callerSession"],
                    );
                }
            }
            // Settlement bypasses ManagerOpError because it must preserve typed refusal detail.
            return match authority::dispatch_manager(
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
            };
        }

        let route_project_root = route_context.as_ref().and_then(|route| {
            route
                .caller_project_from_stamp_or_unstamped_route()
                .folder
                .map(Path::to_path_buf)
        });
        let verified_words = if let Some(refs) =
            attestation_runtime::send_references(&envelope.method, &envelope.params)
        {
            let Some(route) = route_context.as_ref() else {
                let error = prefrontal_core_module::attestation::refusal("attest_sender_missing");
                return error_outcome(error.code, error.message);
            };
            match attestation_runtime::resolve(&state, route, &route.session, Some(refs), None)
                .await
            {
                Ok(words) => words,
                Err(error) => return error_outcome(error.code, error.message),
            }
        } else {
            Vec::new()
        };
        if let Some(route) = route_context.as_ref() {
            if let Some(result) = dispatch::dispatch_workspace_peer(
                &state,
                route,
                &envelope.method,
                &envelope.params,
                &verified_words,
            )
            .await
            {
                return match result {
                    Ok(value) => result_outcome(value),
                    Err(error) => op_error_outcome(error),
                };
            }
        }
        if envelope.method.starts_with("rooms.") {
            let caller_directory = envelope
                .params
                .get("callerDirectory")
                .and_then(Value::as_str)
                .unwrap_or("");
            let last_route = if caller_directory.is_empty() {
                None
            } else {
                Some(encode_room_last_route(
                    ctx.route_handle().channel,
                    caller_directory,
                ))
            };
            let signal_seq = room_signal_seq(&envelope.method, &envelope.params);
            return match dispatch::dispatch_room_with_attestation(
                &envelope.method,
                envelope.params,
                &state.store,
                route_project_root.as_deref(),
                last_route,
                &verified_words,
            ) {
                Ok(result) => {
                    // Room ops return here, before the generic dispatch's push hooks.
                    // A room's mention pushes are queued by the store in the
                    // transaction that commits the post, never planned from a reply.
                    if let Some(retire) = result.retire_hint {
                        if let Err(error) = state.manager.rooms.retire_room_hint(
                            &retire.member,
                            &retire.room_id,
                            retire.watermark_seq,
                        ) {
                            eprintln!("[rooms] room hint retirement failed: {error}");
                        }
                    }
                    result_outcome(result.value)
                }
                Err(op_err) => room_op_error_outcome(op_err, signal_seq),
            };
        }

        let knowhow_project_root = if envelope.method.starts_with("knowhow.")
            || ask_method_needs_verified_root(&envelope.method)
        {
            route_context
                .as_ref()
                .and_then(|route| knowhow_route_root(route, &state.store))
        } else {
            None
        };
        let route_identity_context = if envelope.method.starts_with("knowhow.")
            || ask_method_needs_verified_root(&envelope.method)
        {
            knowhow_project_root.as_deref()
        } else {
            route_project_root.as_deref()
        };
        // Compatibility dispatch receives the stamped binding snapshot selected
        // by this route handle. It never recovers a scope from request fields.
        let route_binding_snapshot = route_context
            .as_ref()
            .and_then(RouteContext::binding_snapshot);
        let workspace_roster = if envelope.method == "peer.list_peers" {
            let Some(binding) = route_binding_snapshot.as_ref() else {
                return error_outcome(
                    "legacy_scope_unstamped",
                    "the request has no addressed stamped route binding",
                );
            };
            let scope = match agent_registry_ops::PeerListScope::parse(&envelope.params) {
                Ok(scope) => scope,
                Err(error) => return error_outcome(error.code, &error.message),
            };
            let projects = state.projects_consumer.load();
            Some(
                agent_registry_ops::peer_list_roster_for_project(
                    state.store.as_ref(),
                    projects.as_ref(),
                    &binding.project_id,
                    scope,
                )
                .await
                .map(|mut roster| {
                    // Each row says whether its agent is busy or idle, from the
                    // readings core already holds in memory; no host is asked.
                    roster.record_session_activity(|session| {
                        state.manager.session_activity_reading(session)
                    });
                    roster
                }),
            )
        } else {
            None
        };
        if matches!(
            envelope.method.as_str(),
            "board.state" | "board.detail" | "board.versions"
        ) {
            fleet_share::board::refresh_read(&state, &envelope);
            // A board read can render a board whose counter moved (tens of
            // milliseconds each) or wait for another reader's render of the
            // same board. Both block a thread, so they run on the blocking
            // pool rather than on an async worker.
            let store = Arc::clone(&state.store);
            let method = envelope.method.clone();
            let params = envelope.params;
            let root = route_identity_context.map(Path::to_path_buf);
            let principal = bound_session(route_context.as_ref()).map(str::to_owned);
            let paired_app = paired_app_caller(route_context.as_ref());
            return match tokio::task::spawn_blocking(move || {
                prefrontal_core::write_ledger::with_store_label(method.clone(), || {
                    dispatch_with_identity_and_config_with_workspace_roster(
                        &method,
                        params,
                        &store,
                        root.as_deref(),
                        principal.as_deref(),
                        route_binding_snapshot,
                        None,
                        paired_app,
                    )
                })
            })
            .await
            {
                Ok(Ok(result)) => result_outcome(result),
                Ok(Err(op_err)) => op_error_outcome(op_err),
                Err(error) => error_outcome(
                    "executor_error",
                    format!("board read worker failed: {error}"),
                ),
            };
        }
        let push_params = if envelope.method == prefrontal_base::attachments::commands::APPEND {
            Value::Null
        } else {
            envelope.params.clone()
        };
        let mut artifact_principal = bound_session(route_context.as_ref()).map(str::to_owned);
        if dispatch::artifact_range::handles(&envelope.method) {
            // Module and operator grants read the daemon-stamped route context, not the agent principal.
            return dispatch::artifact_range::dispatch(
                &ctx,
                &envelope.method,
                envelope.params,
                &state.store,
                artifact_principal.as_deref(),
                route_binding_snapshot.as_ref(),
                route_context.as_ref(),
            );
        }
        let artifact_seal_was_open = envelope.method
            == prefrontal_core_module::artifacts_v2::OP_SEAL
            && envelope
                .params
                .get("artifact_id")
                .and_then(Value::as_str)
                .and_then(|artifact_id| state.store.artifact(artifact_id).ok().flatten())
                .is_some_and(|record| !record.sealed);
        let mut clock = if envelope.method == "ask.list_pending_for_user" {
            Some(self.inner.phone_watches.snapshot_clock().await)
        } else {
            None
        };
        // A head outside an operator route gets excerpts. Operator reads and
        // watches serve full records within the app's bounded window.
        let head_ask_session = (envelope.method == "ask.list_pending_for_user"
            && !operator_app_authority::operator_route(route_context.as_ref())
            && envelope.params["callerIsHead"].as_bool() == Some(true))
        .then(|| envelope.params["callerSession"].as_str())
        .flatten();
        if let Err(refusal) = managed_settings::ensure_ask_settings(
            &state,
            &envelope.method,
            &envelope.params,
            route_identity_context,
        )
        .await
        {
            return error_outcome(refusal.token(), refusal.message());
        }
        let dispatched = if envelope.method == prefrontal_base::attachments::commands::APPEND {
            use prefrontal_base::attachments::commands::{dispatch_append, APPEND};

            let store = Arc::clone(&state.store);
            // Keep the entire mutation on the blocking pool: its upload lock spans
            // both the durable spool write and the landed-offset update.
            match tokio::task::spawn_blocking(move || {
                prefrontal_core::write_ledger::with_store_label(APPEND, || {
                    dispatch_append(envelope.params, envelope.payload.as_deref(), &store)
                })
            })
            .await
            {
                Ok(result) => result.map_err(|error| dispatch::OpError {
                    detail: None,
                    code: error.code,
                    message: error.message,
                    retry_after_ms: None,
                }),
                Err(error) => return error_outcome(
                    "executor_error",
                    format!("attachment.append did not finish: {error}. Check attachment.status before retrying."),
                ),
            }
        } else if let Some(session) = head_ask_session {
            dispatch::list_head_asks(
                &state.store,
                prefrontal_core_store::AskListScope::Session {
                    session,
                    is_head: true,
                },
                envelope.params["state"].as_str().unwrap_or("open"),
                None,
            )
            .map(|page| Value::Array(page.into_summaries()))
        } else if let Some((route, module_id)) =
            artifact_routes::module_caller(route_context.as_ref(), &envelope.method)
        {
            artifact_routes::dispatch(
                &state.store,
                route,
                module_id,
                &envelope.method,
                envelope.params,
            )
            .map(|(result, owner_session)| {
                artifact_principal = Some(owner_session);
                result
            })
        } else if envelope.method == "work.rearm_slice" {
            dispatch::dispatch_slice_rearm(
                envelope.params,
                &state.store,
                route_identity_context,
                &state.manager,
            )
        } else if envelope.method == "board.update" {
            let admissions = prefrontal_base::heap_future::heap_future(|| {
                fleet_share::board::admissions(&state, &envelope.params["ops"])
            })
            .await;
            dispatch::board::update_with_fleet_waits(
                envelope.params,
                &state.store,
                false,
                Some(&admissions),
            )
        } else {
            let ask_caller_head = crate::ask_route_identity::ask_owner_on_route(
                &envelope.method,
                route_context.as_ref(),
                &state,
            )
            .await;
            dispatch::dispatch_with_attestation(
                &envelope.method,
                envelope.params,
                &state.store,
                route_identity_context,
                artifact_principal.as_deref(),
                route_binding_snapshot,
                workspace_roster.as_ref(),
                operator_app_authority::operator_app(route_context.as_ref()),
                &verified_words,
                Some(dispatch::ask::AskDispatchContext {
                    observed: None,
                    caller_head_agent: ask_caller_head.as_deref(),
                    filing_head: filing_head.as_ref(),
                }),
            )
        };
        match dispatched {
            Ok(mut result) => {
                if envelope.method == "ask.prompt_campaign" {
                    result = finish_spec_refire(&state.manager, result).await;
                }
                if let Some(clock) = clock.as_mut() {
                    let version = phone_watch::snapshot_version(clock, &state.store);
                    phone_watch::stamp_ask_read(&mut result, &version);
                }
                match envelope.method.as_str() {
                    "attachment.begin" => state
                        .manager
                        .rearm_recovery(RecoveryRearmSite::AttachmentsBegin),
                    "attachment.commit" => state
                        .manager
                        .rearm_recovery(RecoveryRearmSite::AttachmentsCommit),
                    _ => {}
                }
                if envelope.method == "ask.persist_answer"
                    && result.get("ok").and_then(Value::as_bool) == Some(true)
                {
                    let manager = Arc::clone(&state.manager);
                    {
                        // Consult-owned clarification and owner-loop asks must re-enter the
                        // campaign drive instead of the ordinary worker-answer delivery sweep.
                        let consult_woken = serde_json::from_value::<AskRequest>(
                            result.get("request").cloned().unwrap_or(Value::Null),
                        )
                        .ok()
                        .is_some_and(|ask| {
                            manager
                                .campaign()
                                .wake_consult_answer(manager.owned_campaign_ports(), &ask)
                        });
                        if !consult_woken {
                            tokio::spawn(async move {
                                manager
                                    .work
                                    .deliver_answered_llm_runner_parent_asks(
                                        &manager.work_context(),
                                        now_ms() as i64,
                                    )
                                    .await;
                            });
                        }
                    }
                }
                // The lifecycle event goes to the authenticated session, if any.
                emit_artifact_lifecycle_from_result(
                    state.as_ref(),
                    artifact_principal.as_deref(),
                    &envelope.method,
                    &result,
                    artifact_seal_was_open,
                );
                state
                    .manager
                    .recheck_queued_notices_after_mutation(&envelope.method, None)
                    .await;
                maybe_push_ask_transition(&state, &envelope.method, &push_params, &result);
                result_outcome(result)
            }
            Err(op_err) => op_error_outcome(op_err),
        }
    }
}

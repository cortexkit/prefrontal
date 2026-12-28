use super::*;

#[path = "ask_pre_record.rs"]
pub(crate) mod ask_pre_record;

#[cfg(test)]
mod seat_record_dispatch_tests;
pub(super) mod seat_record_tool;

/// Log once at the wire boundary, not in serializers that may wrap one another
/// or construct a candidate reply before replacing it with a size refusal.
pub(super) fn log_tool_error(outcome: &HandlerOutcome, method: &str, mut log: impl FnMut(&str)) {
    #[derive(Default, serde::Deserialize)]
    #[serde(default, rename_all = "camelCase")]
    struct ToolErrorFields {
        is_error: bool,
        error_code: Value,
    }

    let HandlerOutcome::Response(body) = outcome else {
        return;
    };
    // Serde also accepts positional arrays for structs; only a reply object has named fields.
    if body.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return;
    }
    let Ok(reply) = serde_json::from_slice::<ToolErrorFields>(body) else {
        return;
    };
    if !reply.is_error {
        return;
    }
    // The code comes from the tool's provider, so log it only when it has the
    // shape of a code; free text in that field would reach the log otherwise.
    let code = reply
        .error_code
        .as_str()
        .filter(|code| {
            !code.is_empty()
                && code.len() <= 64
                && code
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.-".contains(&b))
        })
        .unwrap_or("unknown");
    log(&format!(
        "[{PREFRONTAL_MODULE_ID}] tool error {}",
        json!({"method": method, "code": code})
    ));
}

/// The tools that describe the module and belong to no session.
pub(super) fn open_to_plain_programs(tool: &str) -> bool {
    matches!(tool, "role.describe" | "tool.catalog" | "tool.views")
}

/// Every tool and call control that some caller can use here.
fn serves(name: &str) -> bool {
    use prefrontal_core_module::{forwarding_provider::ForwardingTool, inbox, runner_head_tools};
    runner_head_tools::is_core_tool(name)
        || inbox::tools::is_inbox_tool(name)
        || held_worker_asks::handles(name)
        || ForwardingTool::from_name(name).is_some()
        || matches!(
            name,
            "sidekick"
                | "knowhow"
                | "submit"
                | "emit_section"
                | "record_claim"
                | "record_finding"
                | "tool.yield"
                | "tool.stop_session"
        )
}

pub(super) async fn handle_tool_call(
    ctx: RequestCtx,
    mut call: ToolCallEnvelope,
    body: Vec<u8>,
    state: Arc<CoreState>,
    mut route: RouteContext,
    keepalive: Option<Arc<dyn prefrontal_core_module::call_keepalive::Keepalive>>,
    open: Option<session_tool_control::Open>,
    core_module_id: &str,
    connection_file: &Path,
) -> HandlerOutcome {
    if sidekick_route::foreign_worker_owner(&route).is_some()
        && !matches!(
            call.name.as_str(),
            "sidekick" | "role.describe" | "tool.catalog"
        )
    {
        return tool_error_result(
            "module_tool_not_admitted",
            "A session another module owns may call only sidekick from prefrontal.",
        );
    }
    // Any program of the same user can open this route and name any session, and
    // nothing checks that name. Without a scope it speaks for no Fonso and no
    // worker, so it gets only what describes the module.
    if runner_head_maintenance::terminal_route(&route) && !open_to_plain_programs(&call.name) {
        if !serves(&call.name) {
            return error_body_outcome(prefrontal_core_module::tool_provider_errors::unknown_tool(
                &call.name,
            ));
        }
        return error_body_outcome(subc_protocol::ErrorBody::new(
            "session_scope_required",
            "This tool runs only for a Fonso or a worker, inside its own session.",
        ));
    }
    let _tool_duration = state
        .manager
        .request_liveness()
        .time_tool_call(&call.name, &call.arguments);
    let is_program = route
        .scope
        .as_ref()
        .is_some_and(|stamp| stamp.kind == subc_protocol::scope::ScopeKind::Ephemeral);
    let prompt_ingress =
        (is_program && call.name == "work" && call.arguments["action"] == "prompt")
            .then(|| (now_ms() as i64, tokio::time::Instant::now()));
    // Direct notify calls check the caller before generic validation. A repeated client
    // ID can then return the original receipt instead of sending again.
    if call.name == "notify" && !is_program {
        if let Err(error) =
            prefrontal_core_module::notify::admit(&state.store, route.scope.as_ref())
        {
            return json_response(prefrontal_core_module::notify::tool_result(Err(error)));
        }
    }
    if prefrontal_core_module::forwarding_provider::tool_display::SERVE_TOOL_VIEWS
        && call.name == "tool.views"
    {
        return match prefrontal_core_module::forwarding_provider::tool_display::answer_views(
            &call.arguments,
        ) {
            Ok(answer) => json_response(answer),
            Err(error) => error_body_outcome(error),
        };
    }
    if matches!(call.name.as_str(), "tool.yield" | "tool.stop_session") {
        return session_tool_control::serve(&state, &route, &call).await;
    }
    if held_worker_asks::handles(&call.name) {
        return held_worker_asks::serve(&state, &route, &call);
    }
    if call.name == prefrontal_core_module::runner_head_tools::WORKSPACE {
        return prefrontal_base::heap_future::heap_future(|| {
            crate::workspace_tool::handle_call(&state, &route, &call)
        })
        .await;
    }
    if call.name == "ask" {
        if let Err(error) = held_worker_asks::hold(&route, call.call_key.as_deref()) {
            return error;
        }
    }
    // A sidekick session's codemode program reaches core under its run's
    // scope; core's relay checks each call against the run's own catalog.
    if let Some(result) = state
        .manager
        .sidekick_program_tool_call(
            prefrontal_core_module::codemode_scope::sidekick_run::Route {
                carrier: route.carrier.as_ref(),
                stamp: route.scope.as_ref(),
                harness: &route.harness,
                session: &route.session,
            },
            &call.name,
            &call.arguments,
            &call.schema_pin,
            keepalive.clone(),
        )
        .await
    {
        return match result {
            Ok(value) => json_response(value),
            Err(error) => error_body_outcome(error),
        };
    }
    // Older callers may still send retry IDs. Drop them before either head
    // path checks arguments against the current schema.
    let old_retry_field = match call.name.as_str() {
        "peer_send" => Some("send_id"),
        _ => None,
    };
    if let (Some(field), Some(args)) = (old_retry_field, call.arguments.as_object_mut()) {
        args.remove(field);
    }
    // A head hosted by an llm-runner: its runner calls core's head tools under
    // the head's scope, and core runs them as that head.
    if prefrontal_core_module::runner_head_tools::is_core_tool(&call.name) {
        match route_runner_head(&state, &route) {
            Ok(Some(binding)) => {
                let work_root = (call.name == "work").then(|| PathBuf::from(&binding.project_root));
                let outcome = prefrontal_base::heap_future::heap_future(|| {
                    runner_head_tool_runtime::handle_call(
                        ctx,
                        state,
                        route,
                        binding,
                        call,
                        keepalive,
                        open,
                        connection_file,
                    )
                })
                .await;
                return match work_root {
                    Some(root) => crate::work_tool_runtime::bound_runner_work_reply(&root, outcome),
                    None => codemode_head_runtime::bound_unpaged_result(outcome),
                };
            }
            Ok(None) => {}
            Err(error) => return codemode_head_runtime::refusal(error),
        }
    }
    let say_display = call.say_display_record(&route);
    if is_program && !matches!(call.name.as_str(), "role.describe" | "tool.catalog") {
        if let Err(error) =
            check_scoped_carrier_operation(&state, Some(&route), &call.name, &call.arguments)
        {
            return codemode_head_runtime::refusal(error);
        }
        let (head_route, outer_call_key) = match codemode_head_runtime::head_route(
            &state.store,
            &route,
            core_module_id,
            &call.name,
            now_ms() as i64,
        ) {
            Ok(route) => route,
            Err(error) => return codemode_head_runtime::refusal(error),
        };
        let program_route = std::mem::replace(&mut route, head_route);
        if let Some(refusal) = project_config_refusal(&state.manager, Some(&route), None).await {
            return codemode_head_runtime::refusal(subc_protocol::ErrorBody::new(
                refusal.token(),
                refusal.message(),
            ));
        }
        let Some(root) = route.caller_project_from_stamp_or_unstamped_route().folder else {
            return codemode_head_runtime::refusal(project_required());
        };
        if let Err(error) = check_current_tool_config(&state, root, &call.name) {
            return codemode_head_runtime::refusal(error);
        }
        if !call.schema_pin.is_null() {
            if let Err(error) = call.check_owned_tool(
                prefrontal_core_module::codemode_head::catalog_tool(&call.name),
            ) {
                return codemode_head_runtime::pin_refusal(&call.name, error);
            }
        }
        if let Err(error) =
            prefrontal_core_module::codemode_head::validate(&call.name, &call.arguments)
        {
            return codemode_head_runtime::refusal(error);
        }
        // A program cannot supply the head relay's session-directory override.
        call.caller_session_directory = None;
        match prefrontal_core_module::scenario::scope_is_probe(&state.store, route.scope.as_ref()) {
            Ok(true) => {
                let agent = route
                    .scope
                    .as_ref()
                    .and_then(|scope| scope.attributes.agent_id.as_deref())
                    .expect("resolved head route");
                if call.arguments.get("attest").is_some()
                    && (call.name == "peer_send"
                        || (matches!(call.name.as_str(), "room" | "meeting")
                            && call.arguments["action"] == "post"))
                {
                    return codemode_head_runtime::refusal(
                        prefrontal_core_module::attestation::refusal("attest_probe_refused"),
                    );
                }
                if matches!(call.name.as_str(), "room" | "meeting")
                    && call.arguments["action"] == "post"
                {
                    if let Err(error) = prefrontal_core_module::scenario::check_room(
                        &state.store,
                        agent,
                        call.arguments["room_id"].as_str().unwrap_or(""),
                    ) {
                        return codemode_head_runtime::refusal(error);
                    }
                }
                if runner_head_tool_runtime::probe_stubbed(&call.name, &call.arguments) {
                    return match runner_head_tool_runtime::probe_stub(
                        &state,
                        agent,
                        &call.name,
                        &call.arguments,
                    ) {
                        Ok(reply) => codemode_head_runtime::program_result(tool_result(
                            reply.text,
                            None,
                            reply.structured,
                        )),
                        Err(error) => codemode_head_runtime::refusal(error),
                    };
                }
            }
            Ok(false) => {}
            Err(error) => return codemode_head_runtime::refusal(error),
        }
        if call.name == "knowhow" {
            return codemode_head_runtime::program_result(
                handle_knowhow_tool_call(
                    &state,
                    &route,
                    call.arguments,
                    connection_file,
                    keepalive,
                    ctx.cancelled(),
                )
                .await,
            );
        }
        if call.name == "ask" {
            return runner_head_tool_runtime::program_ask(&state, &route, &call.arguments).await;
        }
        if call.name == "notify" {
            return codemode_head_runtime::program_result(
                handle_notify_tool_call(&state, &route, &call, keepalive).await,
            );
        }
        if call.name == "review" {
            return codemode_head_runtime::program_result(
                handle_review_tool_call_controlled(&state, &route, &call, keepalive).await,
            );
        }
        if call.name == prefrontal_core_module::inbox::tools::INBOX {
            return codemode_head_runtime::program_result(handle_inbox_tool_call(
                &state, &route, &call,
            ));
        }
        if call.name == "sidekick" {
            let caller = match sidekick_tool_caller(&route, &call, &state) {
                Ok(caller) => caller,
                Err(error) => return codemode_head_runtime::refusal(error),
            };
            let result = state
                .manager
                .serve_sidekick_tool_yielding(
                    call.arguments,
                    caller,
                    ctx.cancelled(),
                    std::future::pending(),
                    keepalive.as_deref(),
                )
                .await
                .to_tool_result();
            return codemode_head_runtime::program_result(json_response(result));
        }
        if prefrontal_core_module::codemode_head::TOOLS.contains(&call.name.as_str())
            && call.name != "knowhow"
        {
            let key = call
                .call_key
                .clone()
                .or(call.tool_call_id.clone())
                .unwrap_or_else(|| wire_tool_call_fallback_id(ctx.route_handle(), ctx.corr()));
            let verified = if call.name == "peer_send"
                || (matches!(call.name.as_str(), "room" | "meeting")
                    && call.arguments["action"] == "post")
            {
                // The runner saw the outer codemode call, not the inner tool call.
                // Keep the inner key for retries and message IDs.
                match attestation_runtime::resolve(
                    &state,
                    &route,
                    &route.session,
                    call.arguments.get("attest"),
                    outer_call_key.as_deref().or(call.call_key.as_deref()),
                )
                .await
                {
                    Ok(words) => words,
                    Err(error) => return codemode_head_runtime::refusal(error),
                }
            } else {
                Vec::new()
            };
            let answer = match call.name.as_str() {
                "work" => {
                    if let Some((received_at, started)) = prompt_ingress {
                        use crate::work_tool_runtime::ask_wake::{Probe, ProbeCall, PROBE_TIMEOUT};

                        let outer_key = outer_call_key.as_deref().filter(|key| !key.is_empty());
                        let binding = outer_key.and_then(|_| {
                            let agent = route.scope.as_ref()?.attributes.agent_id.as_deref()?;
                            state.store.runner_head_route(agent).ok().flatten()
                        });
                        let canceled = ctx.cancellation_token();
                        // Only the recorded program run can authorize a probe
                        // on its head's runner. A stopped program loses
                        // that authority even if a runner read is outstanding.
                        let still_waiting = || {
                            !canceled.is_cancelled()
                                && program_route.scope.as_ref().is_some_and(|stamp| {
                                    prefrontal_core_module::codemode_head::resolve_head(
                                        &state.store,
                                        stamp,
                                        program_route.carrier.as_ref(),
                                        core_module_id,
                                        "work",
                                        now_ms() as i64,
                                    )
                                    .is_ok_and(|(_, key)| key.as_deref() == outer_key)
                                })
                        };
                        crate::work_tool_runtime::execute_program(
                            &state,
                            &route,
                            &call.arguments,
                            &key,
                            received_at,
                            binding
                                .as_ref()
                                .zip(outer_key)
                                .map(|(binding, outer_key)| Probe {
                                    binding,
                                    reader: state.manager.as_ref(),
                                    call: ProbeCall::ProgramOuter(outer_key),
                                    deadline: started + PROBE_TIMEOUT,
                                    still_waiting: &still_waiting,
                                }),
                            keepalive,
                        )
                        .await
                    } else {
                        crate::work_tool_runtime::execute_program(
                            &state,
                            &route,
                            &call.arguments,
                            &key,
                            now_ms() as i64,
                            None,
                            keepalive,
                        )
                        .await
                    }
                }
                name @ ("room_wait" | "meeting_wait") => {
                    runner_head_tool_runtime::room_wait(
                        &state,
                        &route,
                        &call.arguments,
                        if name == "room_wait" {
                            "room"
                        } else {
                            "meeting"
                        },
                        keepalive.as_deref(),
                    )
                    .await
                }
                _ => {
                    codemode_head_runtime::execute_with_attestation(
                        &state,
                        &route,
                        &call.name,
                        &call.arguments,
                        &key,
                        now_ms() as i64,
                        &verified,
                    )
                    .await
                }
            };
            return match answer {
                Ok(reply) => codemode_head_runtime::bound_unpaged_result(tool_result(
                    reply.text.clone(),
                    reply
                        .text
                        .starts_with("Error:")
                        .then_some("tool_execution_failed"),
                    reply.structured,
                )),
                Err(error) => codemode_head_runtime::refusal(error),
            };
        }
    }
    if call.name == "ask" {
        if let Err(error) =
            authenticate_session_action(&state, core_module_id, Some(&route), &call.arguments)
        {
            return error_body_outcome(error);
        }
    }
    let admission =
        check_scoped_carrier_operation(&state, Some(&route), &call.name, &call.arguments);
    // Only the bound runner head can get the cached-plan refusal. The other
    // callers must see an absent tool, not an instruction to ask for a grant.
    let retired_tool = matches!(
        call.name.as_str(),
        "browser_use"
            | "computer_use"
            | "code_search"
            | "edit"
            | "bash"
            | "record_evidence"
            | "research"
            | "changed_text"
    );
    if let Err(body) = admission {
        if retired_tool && body.code == prefrontal_core_module::carrier_ops::NOT_PERMITTED {
            return error_body_outcome(prefrontal_core_module::tool_provider_errors::unknown_tool(
                &call.name,
            ));
        }
        return error_body_outcome(body);
    }
    if let Some(refusal) =
        forwarding_tool_runtime::retired_runner_head_relay_refusal(&state, &route, &call.name).await
    {
        return error_body_outcome(refusal);
    }
    if retired_tool {
        return error_body_outcome(prefrontal_core_module::tool_provider_errors::unknown_tool(
            &call.name,
        ));
    }
    if !matches!(call.name.as_str(), "role.describe" | "tool.catalog") {
        if let Err(error) =
            managed_settings::ensure_head_tool_settings(&state, &route, &call.name).await
        {
            return error_body_outcome(error);
        }
        if let Err(error) = check_head_tool_config(&state, &route, &call.name) {
            return codemode_head_runtime::refusal(error);
        }
    }
    if !call.schema_pin.is_null() {
        if let Err(error) = call.check_owned_tool(call.classic_owned_catalog_tool(&state, &route)) {
            return error_body_outcome(error);
        }
    }
    let method_label =
        if call.name == "sidekick" && sidekick_route::foreign_worker_owner(&route).is_some() {
            "tool_call.sidekick:module".to_owned()
        } else {
            prefrontal_core_module::request_liveness::tool_call_label(&call.name, &call.arguments)
        };
    let _live = state.manager.request_liveness().begin(
        &method_label,
        ctx.route_handle().channel,
        ctx.corr(),
    );

    match call.name.as_str() {
        // tool-provider/v1 role ops and the forwarding tools; see
        // `forwarding_provider`.
        cortexkit_role_tool_provider::ops::ROLE_DESCRIBE => {
            json_response(if held_worker_asks::advertised(&route) {
                held_worker_asks::role_describe()
            } else {
                prefrontal_core_module::forwarding_provider::role_describe()
            })
        }
        cortexkit_role_tool_provider::ops::TOOL_CATALOG => {
            handle_tool_catalog(&state, &route, core_module_id, &call.arguments).await
        }
        name if prefrontal_core_module::forwarding_provider::ForwardingTool::from_name(name)
            .is_some() =>
        {
            tokio::select! {
                biased;
                () = ctx.cancelled() => error_outcome("turn_stopped", "The tool call was cancelled."),
                answer = handle_forwarding_call(&state, &route, &body, keepalive) => answer,
            }
        }
        // Sidekick map and explore sessions end with a core-served `submit`
        // holding their answer. Core recorded each session's kind (map or
        // explore) when it opened it, and that record picks the handler.
        // The handler takes the answer from the call's arguments, so the model
        // only needs to know it was recorded; echoing the checked answer back
        // would show it its own JSON a second time.
        "submit" => match state
            .manager
            .sidekick_map_submit_call(&route.session, call.arguments.clone())
            .await
        {
            Ok(()) => json_response(
                json!({"content":[{"type":"text","text":SUBMIT_RECORDED}],"isError":false}),
            ),
            Err(error) => tool_error_result("sidekick_submit_failed", error),
        },
        "ask" => handle_ask_tool_call(ctx, state, route, call, keepalive).await,
        prefrontal_core_module::say::tool::NAME => {
            let key = call
                .call_key
                .as_deref()
                .or(call.tool_call_id.as_deref())
                .unwrap_or_default();
            let runner = match route.carrier.as_ref() {
                Some(subc_protocol::Principal::Reserved { module_id }) => Some(module_id.as_str()),
                _ => None,
            };
            prefrontal_core_module::call_keepalive::with_work_sender(
                keepalive,
                handle_say_tool_call(&state, &route, call.arguments, key, runner, say_display),
            )
            .await
        }
        "notify" => handle_notify_tool_call(&state, &route, &call, keepalive).await,
        name if prefrontal_core_module::inbox::tools::is_inbox_tool(name) => {
            handle_inbox_tool_call(&state, &route, &call)
        }
        prefrontal_core_module::reviews::tool::TOOL_NAME => {
            handle_review_tool_call_controlled(&state, &route, &call, keepalive).await
        }
        "sidekick" => {
            let caller = match sidekick_tool_caller(&route, &call, &state) {
                Ok(caller) => caller,
                Err(error) => return error_body_outcome(error),
            };
            json_response(
                state
                    .manager
                    .serve_sidekick_tool_yielding(
                        call.arguments,
                        caller,
                        ctx.cancelled(),
                        std::future::pending(),
                        keepalive.as_deref(),
                    )
                    .await
                    .to_tool_result(),
            )
        }
        "knowhow" => {
            handle_knowhow_tool_call(
                &state,
                &route,
                call.arguments,
                connection_file,
                keepalive,
                ctx.cancelled(),
            )
            .await
        }
        "emit_section" => handle_emit_section_tool_call(ctx, state, route, call),
        "record_claim" | "record_finding" => seat_record_tool::dispatch(&state, &route, &call),
        other => error_body_outcome(prefrontal_core_module::tool_provider_errors::unknown_tool(
            other,
        )),
    }
}

async fn handle_notify_tool_call(
    state: &CoreState,
    route: &RouteContext,
    call: &ToolCallEnvelope,
    keepalive: Option<Arc<dyn prefrontal_core_module::call_keepalive::Keepalive>>,
) -> HandlerOutcome {
    json_response(prefrontal_core_module::notify::tool_result(
        state
            .manager
            .notify_call_controlled(
                route.scope.as_ref(),
                &prefrontal_core_module::notify::with_call_key(
                    &call.arguments,
                    call.call_key.as_deref().or(call.tool_call_id.as_deref()),
                ),
                || now_ms() as i64,
                keepalive,
            )
            .await,
    ))
}

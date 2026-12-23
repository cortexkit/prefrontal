use super::*;

#[cfg(test)]
pub(super) async fn handle_review_tool_call(
    state: &Arc<CoreState>,
    route: &RouteContext,
    call: &ToolCallEnvelope,
) -> HandlerOutcome {
    handle_review_tool_call_controlled(state, route, call, None).await
}

pub(super) async fn handle_review_tool_call_controlled(
    state: &Arc<CoreState>,
    route: &RouteContext,
    call: &ToolCallEnvelope,
    keepalive: Option<Arc<dyn prefrontal_core_module::call_keepalive::Keepalive>>,
) -> HandlerOutcome {
    use prefrontal_core_module::reviews::{self, tool};
    let refused = |error: reviews::ReviewError| {
        tool_error_json(
            error.code,
            format!("{}: {}", error.code, error.message),
            json!({"code": error.code, "message": error.message, "detail": error.detail}),
        )
    };
    let Some(folder) = route.caller_project_from_stamp_or_unstamped_route().folder else {
        return error_body_outcome(project_required());
    };
    let directory = folder.to_string_lossy().into_owned();
    let project_id = route
        .caller_project_from_stamp_or_unstamped_route()
        .project_id
        .map(str::to_string);
    let session = route.session.clone();
    let worker_route = is_worker_runner_route(route);
    let store = Arc::clone(&state.store);
    let read = call.arguments["action"] == "read";
    let mut arguments = call.arguments.clone();
    if let Some(offset) = arguments
        .as_object_mut()
        .and_then(|args| args.remove("offset"))
    {
        if !read || offset.as_u64().is_none() {
            return tool_error_result(
                "invalid_arguments",
                "offset works only with the read action.",
            );
        }
    }
    // A request reads the file or the diff range: both block.
    use prefrontal_core_module::call_keepalive::blocking;
    let outcome = blocking::run_until_cancel(keepalive, move || {
        blocking::check()
            .map_err(|error| reviews::ReviewError::new("turn_stopped", error.to_string()))?;
        let tool_route = tool::ReviewToolRoute {
            session: &session,
            directory: &directory,
            project_id: project_id.as_deref(),
            worker_route,
        };
        tool::call(
            &store,
            &tool_route,
            &arguments,
            now_ms() as i64,
            reviews::new_review_id,
        )
    })
    .await;
    let outcome = match outcome {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(error)) => return refused(error),
        Err(error) => {
            return tool_error_result(
                "review_worker_failed",
                format!("review worker failed: {error}"),
            )
        }
    };
    match outcome {
        tool::ToolOutcome::Done { value, push_review } => {
            if let Some(review) = push_review {
                prefrontal_core_module::manager_runtime::schedule_reply_push(
                    Arc::clone(&state.manager),
                    review,
                );
            }
            if read {
                let text = prefrontal_base::tool_result_pages::data_text(&value);
                return match crate::codemode_head_runtime::ProgramReply::rendered(text, value)
                    .page_read(&call.arguments)
                {
                    Ok(reply) => tool_result(reply.text, None, reply.structured),
                    Err(error) => refused(reviews::ReviewError::new(
                        "invalid_arguments",
                        error.message,
                    )),
                };
            }
            crate::codemode_head_runtime::bound_unpaged_result(tool_success_record(value))
        }
        tool::ToolOutcome::Request(prepared) => {
            match file_review_request(&state.store, folder, *prepared) {
                Ok(filed) => {
                    maybe_push_ask_transition(state, "ask.record", &filed.ask_params, &filed.ask);
                    tool_success_record(filed.reply)
                }
                Err(error) => refused(error),
            }
        }
    }
}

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
    let call_key = call.call_key.clone();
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
            call_key: call_key.as_deref(),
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
            let settings = crate::managed_settings::ask_settings(
                state,
                "ask.record",
                &prepared.ask_params,
                Some(folder),
            )
            .await;
            match file_review_request(&state.store, folder, settings.as_ref(), *prepared) {
                Ok(filed) => {
                    if let Some(ask) = &filed.ask {
                        maybe_push_ask_transition(state, "ask.record", &filed.ask_params, ask);
                    }
                    tool_success_record(filed.reply)
                }
                Err(error) => refused(error),
            }
        }
    }
}

pub(super) struct FiledReviewRequest {
    /// The tool's result: the review and its ask.
    reply: Value,
    ask_params: Value,
    /// What `ask.record` replied, or `None` when an overlapping repeat of the
    /// same call had already filed the ask.
    ask: Option<Value>,
}

/// Write a requested review and file its ask in one transaction, so a review
/// request never exists without its ask.
pub(super) fn file_review_request(
    store: &SharedStore,
    route_directory: &Path,
    settings: Option<&Value>,
    prepared: prefrontal_core_module::reviews::tool::PreparedRequest,
) -> Result<FiledReviewRequest, prefrontal_core_module::reviews::ReviewError> {
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core_module::reviews::{self, ReviewError};
    let mut review = prepared.review;
    let mut params = prepared.ask_params;
    // An earlier run of this same call can have written the review, so its ask
    // takes that review's id.
    let send = review.send.clone();
    let earlier_run = || {
        let replay = store.review_send_replay(send.as_ref()?).ok()??;
        Some(replay.ok()?.review_id)
    };
    let already_filed = |review_id: &str, params: &Value| {
        let ask_id = format!("ask_{review_id}");
        store.get(&ask_id).ok()??;
        Some(FiledReviewRequest {
            reply: json!({"review": review_id, "ask": ask_id}),
            ask_params: params.clone(),
            ask: None,
        })
    };
    if let Some(review_id) = earlier_run() {
        params["requestID"] = json!(format!("ask_{review_id}"));
        if let Some(filed) = already_filed(&review_id, &params) {
            return Ok(filed);
        }
        review.review_id = Some(review_id);
    }
    let review_id = review.review_id.clone().unwrap_or_default();
    let ask_id = params["requestID"].as_str().unwrap_or_default().to_owned();
    let recorded = dispatch::record_review_request_ask(
        params.clone(),
        store,
        Some(route_directory),
        review.file_path.as_deref().map(Path::new),
        Some(&review),
        settings,
    );
    // The copy of the subject was stored before, and stays only if the review uses it.
    if let Err(error) = store.release_unused_review_snapshot(review.snapshot.as_ref()) {
        eprintln!("[reviews] unused copy of review {review_id}'s subject stays stored: {error}");
    }
    reviews::collect_snapshot_garbage(store);
    let result = match recorded {
        Ok(result) => result,
        Err(error) => {
            // An overlapping run of the same call can have filed both just before.
            return earlier_run()
                .and_then(|review_id| already_filed(&review_id, &params))
                .ok_or_else(|| ReviewError::new(error.code, error.message));
        }
    };
    let attachments = result["request"]["attachments"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let artifact_count = attachments
        .iter()
        .filter(|attachment| attachment.get("artifactId").is_some())
        .count();
    eprintln!(
        "[reviews] filed review={} ask={} attachments={} bytes={} form={}",
        review_id,
        ask_id,
        attachments.len(),
        attachments
            .iter()
            .filter_map(|attachment| attachment["byteCount"].as_i64())
            .sum::<i64>(),
        if artifact_count == 0 {
            "inline"
        } else if artifact_count == attachments.len() {
            "artifact"
        } else {
            "inline+artifact"
        },
    );
    Ok(FiledReviewRequest {
        reply: json!({"review": review_id, "ask": ask_id}),
        ask_params: params,
        ask: Some(result),
    })
}

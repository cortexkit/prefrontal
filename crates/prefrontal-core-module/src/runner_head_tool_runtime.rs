//! Tool calls from a head hosted by an llm-runner (see
//! `prefrontal_core_module::runner_head_tools`). The runner calls core's head
//! tools on a route under the head's own scope; core checks the call against
//! the head's plan, re-points the route at the head's native session and runs
//! the call through the same executors OpenCode heads and programs use.
//! Every reply is a `tool-result/v1` envelope.

use super::*;
use crate::tool_call_dispatch::ask_pre_record;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use prefrontal_core_module::artifacts_v2::{CopyFailure, PrivateCopy};
use prefrontal_core_module::call_keepalive::{Checkpoints, Keepalive};
use prefrontal_core_module::runner_head_tools;
use std::sync::atomic::{AtomicBool, Ordering};
use subc_protocol::ErrorBody;

use crate::codemode_head_runtime::{program_result, refusal, AttachmentBody, ProgramReply};

mod ask;
mod ask_attachment;
mod available_models;
pub(crate) mod hire_tool;

pub(super) async fn handle_call(
    ctx: RequestCtx,
    state: Arc<CoreState>,
    route: RouteContext,
    binding: prefrontal_core_store::runner_head::RunnerHeadSubscriptionBinding,
    mut call: ToolCallEnvelope,
    keepalive: Option<Arc<dyn Keepalive>>,
    open: Option<session_tool_control::Open>,
    connection_file: &Path,
) -> HandlerOutcome {
    let prompt_deadline =
        tokio::time::Instant::now() + crate::work_tool_runtime::ask_wake::PROBE_TIMEOUT;
    let received_at = now_ms() as i64;
    // The plan is the grant: the runner may call only the core tools the
    // head's frozen plan composed.
    if let Err(error) =
        check_scoped_carrier_operation(&state, Some(&route), &call.name, &call.arguments)
    {
        return refusal(error);
    }
    if let Err(outcome) = crate::runner_head_admission::check_call_key(call.call_key.as_deref()) {
        return outcome;
    }
    if open
        .as_ref()
        .is_some_and(session_tool_control::Open::stopped)
    {
        return refusal(ErrorBody::new(
            "turn_stopped",
            "The user stopped this agent's work before this call began, so nothing was done.",
        ));
    }
    let mut yield_rx = open.as_ref().map(|open| open.rx.clone());
    let mut stop_rx = yield_rx.clone();
    let say_display = call.say_display_record(&route);
    let route = match codemode_head_runtime::runner_head_route(
        &state.store,
        &route,
        &binding,
        &call.name,
    ) {
        Ok(route) => route,
        Err(error) => return refusal(error),
    };
    if let Some(refused) = project_config_refusal(&state.manager, Some(&route), None).await {
        return refusal(ErrorBody::new(refused.token(), refused.message()));
    }
    // The plan is a grant, but current config can remove a granted tool.
    let root = route
        .caller_project_from_stamp_or_unstamped_route()
        .folder
        .unwrap_or_else(|| Path::new(&binding.project_root));
    if !runner_head_tools::is_core_tool(&call.name) {
        return refusal(ErrorBody::new("unknown_tool", &call.name));
    }
    if let Err(error) = state.manager.core_config_files().ensure_root(root).await {
        return refusal(ErrorBody::new(error.token(), error.message()));
    }
    if let Err(error) = check_current_tool_config(&state, root, &call.name) {
        return refusal(error);
    }
    if !call.schema_pin.is_null() {
        if let Err(error) = call.check_owned_tool(runner_head_tools::catalog_tool(&call.name)) {
            return error_body_outcome(error);
        }
    }
    // Notify checks head admission and replay before validating content. A generic
    // schema refusal here would bypass its ordered refusal and replay contract.
    if !matches!(
        call.name.as_str(),
        "notify" | prefrontal_core_module::say::tool::NAME
    ) {
        if let Err(error) = runner_head_tools::validate(&call.name, &call.arguments) {
            return refusal(error);
        }
    }
    match state.store.runner_head_is_probe(&binding.agent_id) {
        Ok(true) => {
            if call.arguments.get("attest").is_some()
                && (call.name == "peer_send"
                    || (matches!(call.name.as_str(), "room" | "meeting")
                        && call.arguments["action"] == "post"))
            {
                return refusal(prefrontal_core_module::attestation::refusal("attest_probe_refused"));
            }
            if matches!(call.name.as_str(), "room" | "meeting")
                && call.arguments["action"] == "post"
            {
                let room = call.arguments["room_id"].as_str().unwrap_or("");
                if let Err(error) = prefrontal_core_module::scenario::check_room(
                    &state.store,
                    &binding.agent_id,
                    room,
                ) {
                    return refusal(error);
                }
            }
            if probe_stubbed(&call.name, &call.arguments) {
                return reply(probe_stub(
                    &state,
                    &binding.agent_id,
                    &call.name,
                    &call.arguments,
                ));
            }
        }
        Ok(false) => {}
        Err(_) => {
            return refusal(ErrorBody::new(
                "probe_store",
                "Core couldn't read whether this agent is a scenario probe, so the call didn't run. Try it again.",
            ))
        }
    }
    // The runner cannot supply the head relay's session-directory override.
    call.caller_session_directory = None;
    let method_label =
        prefrontal_core_module::request_liveness::tool_call_label(&call.name, &call.arguments);
    let _live = state.manager.request_liveness().begin(
        &method_label,
        ctx.route_handle().channel,
        ctx.corr(),
    );
    let key = call
        .call_key
        .clone()
        .or(call.tool_call_id.clone())
        .unwrap_or_else(|| wire_tool_call_fallback_id(ctx.route_handle(), ctx.corr()));
    let now = now_ms() as i64;
    let verified = if call.name == "peer_send"
        || (call.name == "room" && call.arguments["action"] == "post")
    {
        match crate::attestation_runtime::resolve(
            &state,
            &route,
            &route.session,
            call.arguments.get("attest"),
            call.call_key.as_deref(),
        )
        .await
        {
            Ok(words) => words,
            Err(error) => return refusal(error),
        }
    } else {
        Vec::new()
    };
    match call.name.as_str() {
        runner_head_tools::MACHINES => match state.manager.remote_providers.read().await {
            Ok(inventory) => program_result(tool_result(
                runner_head_tools::machines_reply(&inventory),
                None,
                None,
            )),
            Err(error) => {
                tracing::debug!(%error, "Could not read Callosum remote providers for machines");
                refusal(ErrorBody::new(
                    "remote_providers_unavailable",
                    "The list of paired computers can't be read right now. Try again in a minute.",
                ))
            }
        },
        "knowhow" => program_result(
            handle_knowhow_tool_call(
                &state,
                &route,
                call.arguments,
                connection_file,
                keepalive,
                ctx.cancelled(),
            )
            .await,
        ),
        "review" => program_result(
            handle_review_tool_call_controlled(&state, &route, &call, keepalive).await,
        ),
        prefrontal_core_module::say::tool::NAME => program_result(
            prefrontal_core_module::call_keepalive::with_work_sender(
                keepalive,
                handle_say_tool_call(
                    &state,
                    &route,
                    call.arguments,
                    &key,
                    Some(&binding.runner_module),
                    say_display,
                ),
            )
            .await,
        ),
        "notify" => program_result(json_response(prefrontal_core_module::notify::tool_result(
            state
                .manager
                .notify_call_controlled(
                    route.scope.as_ref(),
                    &prefrontal_core_module::notify::with_call_key(&call.arguments, Some(&key)),
                    || now_ms() as i64,
                    keepalive,
                )
                .await,
        ))),
        prefrontal_core_module::inbox::tools::INBOX => {
            program_result(handle_inbox_tool_call(&state, &route, &call))
        }
        "sidekick" => {
            let caller = match sidekick_tool_caller(&route, &call, &state) {
                Ok(caller) => caller,
                Err(error) => return refusal(error),
            };
            let result = state
                    .manager
                    .serve_sidekick_tool_yielding(call.arguments, caller,
                        async { tokio::select! { () = ctx.cancelled() => {}, () = wait_signal(&mut stop_rx, session_tool_control::Signal::Stop) => {} } },
                         wait_signal(&mut yield_rx, session_tool_control::Signal::Yield), keepalive.as_deref())
                    .await
                    .to_tool_result();
            if stop_rx
                .as_ref()
                .is_some_and(|rx| *rx.borrow() == session_tool_control::Signal::Stop)
            {
                program_result(tool_result(
                    "The user stopped this agent's work, so this research was cancelled and no answer will arrive.".into(),
                    None,
                    Some(json!({"outcome":"stopped"})),
                ))
            } else {
                program_result(json_response(result))
            }
        }
        "work" if call.arguments["action"] == "wait" => {
            wait_until_cancelled(
                &ctx,
                &mut yield_rx,
                crate::work_tool_runtime::execute_with_keepalive(
                    &state,
                    &route,
                    &call.arguments,
                    &key,
                    now,
                    keepalive,
                ),
            )
            .await
        }
        "work" if call.arguments["action"] == "prompt" => {
            let canceled = ctx.cancellation_token();
            let proof = open.as_ref().and_then(|open| open.prompt_proof.as_deref());
            let still_waiting = || {
                !canceled.is_cancelled()
                    && proof.is_some_and(|proof| proof.load(std::sync::atomic::Ordering::Acquire))
            };
            reply(
                crate::work_tool_runtime::execute_with_ask_wake_probe(
                    &state,
                    &route,
                    &call.arguments,
                    &key,
                    received_at,
                    call.call_key
                        .as_deref()
                        .filter(|key| !key.is_empty())
                        .map(|call_key| crate::work_tool_runtime::ask_wake::Probe {
                            binding: &binding,
                            reader: state.manager.as_ref(),
                            call: crate::work_tool_runtime::ask_wake::ProbeCall::Direct(call_key),
                            deadline: prompt_deadline,
                            still_waiting: &still_waiting,
                        }),
                    keepalive,
                )
                .await,
            )
        }
        "work" if matches!(call.arguments["action"].as_str(), Some("run" | "spec")) => {
            tokio::select! {
                biased;
                () = ctx.cancelled() => refusal(ErrorBody::new("turn_stopped", "The call was cancelled. Anything already recorded stays; check `work list` before trying again.")),
                outcome = crate::work_tool_runtime::execute_with_keepalive(&state, &route, &call.arguments, &key, now, keepalive) => reply(outcome),
            }
        }
        "work" => reply(
            crate::work_tool_runtime::execute_with_keepalive(
                &state,
                &route,
                &call.arguments,
                &key,
                now,
                keepalive,
            )
            .await,
        ),
        "room" | "meeting" => reply(
            crate::runner_head_rooms::room_tool_routed(
                &state,
                &route,
                &call.name,
                &call.arguments,
                &key,
                now,
                &verified,
            )
            .await,
        ),
        "peer_inbox" => reply(
            crate::runner_head_rooms::peer_inbox(
                &state,
                &route,
                &call.arguments,
                crate::runner_head_rooms::external::ConversationMode::Direct,
                now,
            )
            .await,
        ),
        name @ ("board" | "peer_send" | "peer_list") => reply(
            codemode_head_runtime::execute_with_attestation(
                &state,
                &route,
                name,
                &call.arguments,
                &key,
                now,
                &verified,
            )
            .await,
        ),
        "room_wait" | "meeting_wait" => {
            let tool = if call.name == "room_wait" {
                "room"
            } else {
                "meeting"
            };
            wait_until_cancelled(
                &ctx,
                &mut yield_rx,
                room_wait(&state, &route, &call.arguments, tool, keepalive.as_deref()),
            )
            .await
        }
        name => reply(
            prefrontal_base::heap_future::heap_future(|| {
                execute(&state, &route, name, &call.arguments, now)
            })
            .await,
        ),
    }
}

pub(super) fn probe_stubbed(name: &str, arguments: &Value) -> bool {
    match name {
        "work" | "peer_send" | "ask" | "notify" | "sidekick" => true,
        // Only a valid start is simulated. Other calls keep the real validation
        // and consult controls rather than getting a fake start receipt.
        "athena" => {
            matches!(arguments["action"].as_str(), None | Some("start"))
                && trimmed(&arguments["prompt"]).is_some()
                && arguments.get("consult_id").is_none()
        }
        "review" => arguments["action"] != "read",
        "room" | "meeting" => {
            !matches!(arguments["action"].as_str(), Some("post" | "list" | "read"))
        }
        _ => false,
    }
}

pub(super) fn probe_stub(
    state: &CoreState,
    agent: &str,
    name: &str,
    args: &Value,
) -> Result<ProgramReply, ErrorBody> {
    let invalid = || {
        ErrorBody::new(
            "invalid_arguments",
            "These arguments don't match the tool's schema.",
        )
    };
    match name {
        "work" => {
            let action = args["action"].as_str().unwrap_or("");
            let id = trimmed(&args["id"]);
            let ids: Vec<String> = if let Some(ids) = args["id"].as_array() {
                ids.iter()
                    .map(|id| trimmed(id).unwrap_or("").to_owned())
                    .collect()
            } else {
                id.into_iter().map(str::to_owned).collect()
            };
            if args["id"].is_array() && action != "wait" || ids.iter().any(String::is_empty) {
                return Err(invalid());
            }
            if crate::work_tool_runtime::validate(&mut args.clone(), action, id, &ids).is_some() {
                return Err(invalid());
            }
        }
        "ask" => {
            validate_ask_arguments(args)?;
        }
        "peer_send" => {
            if codemode_head_runtime::peer_argument_failure(args).is_some() {
                return Err(invalid());
            }
        }
        "notify" => {
            prefrontal_core_module::notify::validate_probe(args)?;
        }
        "review" => {
            prefrontal_core_module::reviews::tool::validate_probe(args)
                .map_err(|error| ErrorBody::new(error.code, error.message))?;
        }
        _ => {}
    }
    let seq = state
        .store
        .record_runner_head_probe_call(agent, name, args, now_ms() as i64)
        .map_err(|_| {
            ErrorBody::new(
                "probe_store",
                "Core couldn't record this call, so it wasn't accepted. Try it again.",
            )
        })?;
    let text = probe_receipt_text(name, args, seq);
    let structured = match name {
        "notify" if args["action"] == "send" => Some(
            json!({"id":seq,"outcome":"created","rateLimited":"none","deliveredSeverity":args["severity"]}),
        ),
        "notify" if args["action"] == "resolve" => Some(
            json!({"id":args["id"].as_i64().unwrap_or(seq),"state":"resolved","resolution":args["resolution"]}),
        ),
        "notify" => Some(json!({"notices":[]})),
        "review" if args["action"] == "request" => {
            Some(json!({"review":format!("rv_probe_{seq}"),"ask":format!("ask_rv_probe_{seq}")}))
        }
        _ => None,
    };
    Ok(match structured {
        Some(value) => ProgramReply::structured(text, value),
        None => ProgramReply::text(text),
    })
}

/// A probe's stubbed call gets a short receipt worded like the real tool's, so the
/// model carries on as it would after a real call. Ids carry `probe` and lead nowhere.
fn probe_receipt_text(name: &str, args: &Value, seq: i64) -> String {
    let action = args["action"].as_str().unwrap_or("");
    match (name, action) {
        ("work", "run") => format!(
            "Created work wi_probe_{seq}. The worker has started; a completion notice will wake you when it delivers."
        ),
        ("work", "prompt") => "Delivered to the worker.".to_owned(),
        ("work", "settle") => "Settled.".to_owned(),
        ("work", "cancel") => "Cancelled.".to_owned(),
        ("work", _) => "Done.".to_owned(),
        ("peer_send", _) => format!("queued pmid=pm_probe_{seq}"),
        ("ask", "create") | ("ask", "") => format!(
            "ask_probe_{seq} · filed. The user sees it in the chat and on the phone, so don't repeat it in your reply."
        ),
        ("ask", _) => "Done.".to_owned(),
        ("notify", "send") => format!("Notice {seq} sent."),
        ("notify", "resolve") => "Notice resolved.".to_owned(),
        ("notify", _) => "No notices.".to_owned(),
        ("review", "request") => format!("Review rv_probe_{seq} requested; the user's verdict comes back as an answer."),
        ("sidekick", _) => format!(
            "Sidekick is working on this as sk_probe_{seq}. Its answer arrives by itself as a notice."
        ),
        ("athena", _) => format!(
            "Consult ct_probe_{seq} started. A notice wakes you with its verdict when it finishes."
        ),
        _ => "Done.".to_owned(),
    }
}

fn validate_ask_arguments(args: &Value) -> Result<(), ErrorBody> {
    if args.get("attachment").is_some()
        && (args["action"] != "read"
            || args.get("entries").is_some()
            || args.get("query").is_some())
    {
        return Err(invalid_argument(
            "attachment works only with ask read, and not together with entries or query.",
        ));
    }
    if args.get("after").is_some() && args["action"] != "list" {
        return Err(invalid_argument("after works only with ask list."));
    }
    if args.get("limit").is_some() && args["action"] != "list" {
        return Err(invalid_argument("limit works only with ask list."));
    }
    if args.get("to").is_some() && args["action"] != "list" {
        return Err(invalid_argument("to works only with ask list."));
    }
    if args.get("offset").is_some() && args["action"] != "read" && args["action"] != "list" {
        return Err(invalid_argument("offset works only with ask read or list."));
    }
    match args["action"].as_str().unwrap_or("create") {
        "create" if trimmed(&args["question"]).is_none() && args.get("questions").is_none() => {
            Err(invalid_argument("question is required."))
        }
        "read" if trimmed(&args["id"]).is_none() => {
            Err(invalid_argument("id is required to read a question."))
        }
        "append" if trimmed(&args["id"]).is_none() => Err(invalid_argument(
            "id is required to append clarification context.",
        )),
        "append" if trimmed(&args["text"]).is_none() => Err(invalid_argument(
            "text is required to append clarification context.",
        )),
        "dismiss" if trimmed(&args["id"]).is_none() => Err(invalid_argument(
            "id is required to dismiss a parked question.",
        )),
        "update" if trimmed(&args["id"]).is_none() => Err(invalid_argument(
            "id is required to update a parked question.",
        )),
        "answer" | "escalate" if trimmed(&args["id"]).is_none() => Err(invalid_argument(
            "id is required to answer or escalate an ask routed to you.",
        )),
        "park" | "unpark" => ask::validate_park_arguments(args),
        "reopen" => ask::validate_reopen_arguments(args),
        "create" | "read" | "append" | "dismiss" | "update" | "list" | "answer" | "escalate" => {
            Ok(())
        }
        other => Err(invalid_argument(&format!(
            "unsupported ask action {other:?}."
        ))),
    }
}

/// Drop only the held wait when its runner cancels the request. The work or
/// room being observed remains available to a later call.
async fn wait_until_cancelled(
    ctx: &RequestCtx,
    control: &mut Option<tokio::sync::watch::Receiver<session_tool_control::Signal>>,
    wait: impl std::future::Future<Output = Result<ProgramReply, ErrorBody>>,
) -> HandlerOutcome {
    tokio::select! {
        biased;
        signal = wait_control(control) => {
            let (text, outcome) = match signal {
                session_tool_control::Signal::Yield => ("This wait ended because the user sent a message. What it was waiting on is unaffected: its result or new posts still arrive as notices, or you can wait again.", "yielded"),
                session_tool_control::Signal::Restart => ("This wait ended because Agent Coordination is restarting, for example for an update. What it was waiting on is unaffected: its result or new posts still arrive as notices, or you can wait again in a minute.", "restarting"),
                _ => ("This wait ended because the user stopped this agent's work.", "stopped"),
            };
            reply(Ok(ProgramReply::structured(text.into(), json!({"outcome":outcome}))))
        },
        () = ctx.cancelled() => refusal(ErrorBody::new(
            "turn_stopped",
            "This wait ended because your turn was stopped. What it was waiting on is unaffected: wait again or read it later.",
        )),
        outcome = wait => reply(outcome),
    }
}

async fn wait_control(
    control: &mut Option<tokio::sync::watch::Receiver<session_tool_control::Signal>>,
) -> session_tool_control::Signal {
    let Some(rx) = control else {
        return std::future::pending().await;
    };
    loop {
        let value = *rx.borrow_and_update();
        if value != session_tool_control::Signal::Running {
            return value;
        }
        if rx.changed().await.is_err() {
            return std::future::pending().await;
        }
    }
}

async fn wait_signal(
    control: &mut Option<tokio::sync::watch::Receiver<session_tool_control::Signal>>,
    wanted: session_tool_control::Signal,
) {
    match control {
        Some(rx) => session_tool_control::signal(rx, wanted).await,
        None => std::future::pending().await,
    }
}

fn reply(outcome: Result<ProgramReply, ErrorBody>) -> HandlerOutcome {
    match outcome {
        Ok(reply) if reply.attachment.is_some() => {
            let mut result =
                prefrontal_core_module::tool_result_pages::result(reply.text, None, None);
            if let Some(AttachmentBody::Image {
                mime,
                bytes,
                width,
                height,
            }) = reply.attachment
            {
                result["content"].as_array_mut().unwrap().push(json!({
                    "type": "image",
                    "mimeType": mime,
                    "data": base64::engine::general_purpose::STANDARD.encode(bytes),
                    "width": width,
                    "height": height,
                }));
            }
            program_result(json_response(result))
        }
        Ok(reply) => {
            let error_code = reply.error_code();
            program_result(tool_result(reply.text, error_code, reply.structured))
        }
        Err(error) => refusal(error),
    }
}

/// Native head handlers shared by direct runner calls and head programs.
pub(super) async fn execute(
    state: &Arc<CoreState>,
    route: &RouteContext,
    name: &str,
    args: &Value,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    match name {
        "ask" => ask(state, route, args, now, false).await,
        runner_head_tools::AVAILABLE_MODELS => available_models::execute(state, route, args).await,
        "hire" => {
            prefrontal_base::heap_future::heap_future(|| {
                hire_tool::execute(state, route, args, now)
            })
            .await
        }
        "room_wait" => room_wait(state, route, args, "room", None).await,
        "meeting_wait" => room_wait(state, route, args, "meeting", None).await,
        "athena" => athena::athena(state, route, args, now).await,
        _ => Err(ErrorBody::new("unknown_tool", name)),
    }
}

fn invalid_argument(message: &str) -> ErrorBody {
    ErrorBody::new("invalid_argument", message)
}

fn trimmed(value: &Value) -> Option<&str> {
    value
        .as_str()
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

fn caller_directory(route: &RouteContext) -> String {
    route
        .caller_project_from_stamp_or_unstamped_route()
        .folder
        .map(|folder| folder.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// `keep_others`: the questions sent change the open round one by one, by their id, and
/// the round's other questions stay. Whose form it is, the update itself checks.
fn keep_other_questions(
    state: &CoreState,
    id: &str,
    args: &Value,
    params: &mut Value,
) -> Result<(), ErrorBody> {
    if args["follow_up"] == true {
        return Err(invalid_argument(
            "keep_others changes the questions that are open. follow_up asks new ones, so leave keep_others out.",
        ));
    }
    let Some(sent) = params["questions"].as_array().cloned() else {
        return Ok(());
    };
    let form = state
        .store
        .get_ask_form(id)
        .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
    // A single question has no others: the update refuses the form fields itself.
    let Some((form, round)) = form
        .as_ref()
        .and_then(|form| Some((form, form.rounds.last()?)))
    else {
        return Ok(());
    };
    let mut questions: Vec<Value> = round.questions.iter().map(|q| q.0.clone()).collect();
    for question in sent {
        match questions
            .iter_mut()
            .find(|kept| kept["id"].is_string() && kept["id"] == question["id"])
        {
            Some(kept) => *kept = question,
            None => questions.push(question),
        }
    }
    params["questions"] = json!(questions);
    // Another change since this read would otherwise be undone.
    params["expectedRevision"] = json!(form.revision);
    Ok(())
}

fn invalid_form_message(errors: &Value) -> String {
    use std::fmt::Write as _;

    let mut message = String::from(
        "This form wasn't saved. Each line names a field it can't accept and why; fix those fields and call again.",
    );
    for error in errors.as_array().into_iter().flatten() {
        let _ = write!(
            message,
            "\nfield={} reason={}",
            error["field"], error["reason"],
        );
        for key in ["question_id", "option_id"] {
            if let Some(id) = error.get(key).filter(|id| id.is_string()) {
                let _ = write!(message, " {key}={id}");
            }
        }
        if error["reason"] == "kind_changed" {
            message.push_str(
                "; a question keeps its kind for as long as it keeps its id, so give the question a new id",
            );
        }
    }
    message
}

/// One ask operation as the head, with the steps core's management route
/// runs around the same operation for an OpenCode head: the asker's identity
/// and head placement stamped from the route, then artifact events and the
/// phone push for the ask's transition. An `{ok: false}` reply is the ask
/// store's refusal and comes back as an error.
async fn ask_op(
    state: &Arc<CoreState>,
    route: &RouteContext,
    op: crate::operations::Op,
    mut params: Value,
) -> Result<Value, ErrorBody> {
    let method = op.row().name;
    stamp_ask_mutation_caller_identity(method, &mut params, Some(route));
    if matches!(method, "ask.supervisor_answer" | "ask.supervisor_escalate") {
        crate::stamp_supervisor_ask_actor(&mut params, Some(route), state).await;
    }
    let result = codemode_head_runtime::op(state, route, op, params.clone()).await?;
    if result.get("ok") == Some(&json!(false)) {
        let code = result["code"].as_str().unwrap_or("ask_refused").to_owned();
        // The model sees the message, not the structured detail attached to it.
        let message = if code == "invalid_form" {
            invalid_form_message(&result["errors"])
        } else {
            result["error"].as_str().unwrap_or(&code).to_owned()
        };
        return Err(ErrorBody::new(code, message).with_detail(result));
    }
    emit_artifact_lifecycle_from_result(state, Some(&route.session), method, &result, false);
    maybe_push_ask_transition(state, method, &params, &result);
    Ok(result)
}

async fn render_ask(
    state: &CoreState,
    route: &RouteContext,
    mut input: Value,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    prefrontal_core_module::forwarding_provider::tool_display::note_ask(&input);
    input["now_ms"] = json!(now);
    let refresh_text =
        prefrontal_core_module::ask_attachment_refresh::render(&input["attachmentRefresh"]);
    let mut rendered =
        codemode_head_runtime::op(state, route, crate::operations::Op::AskRender, input).await?;
    let structured = rendered["structured_content"].take();
    let mut text = codemode_head_runtime::text(rendered)?;
    text.push_str(&refresh_text);
    Ok(ProgramReply::rendered(text, structured))
}

async fn list_asks(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    now: i64,
    program: bool,
) -> Result<ProgramReply, ErrorBody> {
    use prefrontal_base::tool_result_pages as pages;
    use prefrontal_core_store::{AskListFilter, AskListKey, AskListScope, AskListTo};

    let offset = pages::offset(args).map_err(|error| ErrorBody::new("invalid_request", error))?;
    let after = args
        .get("after")
        .map(|value| {
            if offset != 0 {
                return Err(invalid_argument(
                    "after and a nonzero offset cannot be combined.",
                ));
            }
            let decode = || {
                let bytes = URL_SAFE_NO_PAD.decode(value.as_str()?).ok()?;
                let (asked_at, request_id) =
                    serde_json::from_slice::<(i64, String)>(&bytes).ok()?;
                Some(AskListKey {
                    asked_at,
                    request_id,
                })
            };
            decode().ok_or_else(|| invalid_argument("Invalid after cursor."))
        })
        .transpose()?;
    let list_state = args["state"].as_str().unwrap_or("open");
    let filter = AskListFilter {
        to: match args["to"].as_str() {
            None => None,
            Some("user") => Some(AskListTo::User),
            Some("me") => Some(AskListTo::Me),
            Some(_) => return Err(invalid_argument("to takes user or me.")),
        },
        query: args["query"].as_str(),
    };
    let limit = match args.get("limit") {
        None => None,
        Some(value) => Some(
            value
                .as_u64()
                .and_then(|limit| usize::try_from(limit).ok())
                .filter(|limit| (1..=prefrontal_core_store::ASK_LIST_LIMIT).contains(limit))
                .ok_or_else(|| invalid_argument("limit takes a number from 1 to 25."))?,
        ),
    };
    let session = &route.session;
    let owner = crate::ask_route_identity::ask_owner_on_route("ask.list", Some(route), state).await;
    let scope = match owner.as_deref() {
        Some(agent) => AskListScope::HeadUser { session, agent },
        None => AskListScope::User { session },
    };
    let mut page = state
        .store
        .list_filtered_ask_summary_page(scope, list_state, after.as_ref(), filter)
        .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
    if let Some(limit) = limit.filter(|limit| *limit < page.rows.len()) {
        page.rows.truncate(limit);
        page.has_more = true;
    }
    for ask in page.rows.iter_mut().map(|row| &mut row.summary) {
        // The other actions take a question's id as `id`. A program passes on what it
        // reads here, so the list names it the same way.
        ask["id"] = ask["requestID"].clone();
    }
    if let Some(owner) = owner.as_deref() {
        for ask in page.rows.iter_mut().map(|row| &mut row.summary) {
            if ask["recipientAgentID"] == owner {
                let filer = ask["askerAgentID"].as_str().unwrap_or_default();
                let name = state.store.ask_supervisor_name(filer).ok().flatten();
                ask["waitsOnYou"] = json!({"from": name});
            }
        }
    }
    let total = state
        .store
        .count_filtered_ask_list(scope, list_state, filter)
        .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;

    if offset != 0 {
        // An older continuation is a byte position in the original newest-asks
        // presentation. Rebuild that text rather than using it as a row cursor.
        let view = json!({"operation": "list", "state": list_state, "asks": page.into_summaries(), "total": total});
        let reply = render_ask(state, route, view, now).await?;
        let page = pages::page_fitting(
            &reply.text,
            offset,
            &[],
            Value::Null,
            |end| {
                let mut next = args.clone();
                next["offset"] = json!(end);
                next
            },
            |page| ask_list_fits(&pages::page_text(page), None, program),
        )
        .map_err(|error| ErrorBody::new("invalid_request", error))?;
        return Ok(ProgramReply::text(pages::page_text(&page)));
    }

    let asks = page.rows.iter().map(|row| &row.summary).collect::<Vec<_>>();
    let render_page = |rows: &[&Value], truncated: bool| {
        let next = (!rows.is_empty() && (rows.len() < asks.len() || page.has_more)).then(|| {
            let key = &page.rows[rows.len() - 1].key;
            let after = URL_SAFE_NO_PAD.encode(json!([key.asked_at, key.request_id]).to_string());
            let mut next = json!({"action": "list", "state": list_state, "after": after});
            if let Some(limit) = limit {
                next["limit"] = json!(limit);
            }
            for key in ["to", "query"] {
                if let Some(value) = args.get(key) {
                    next[key] = value.clone();
                }
            }
            next
        });
        let mut structured =
            program.then(|| json!({"state": list_state, "asks": rows, "total": total}));
        if let Some(next) = &next {
            structured.get_or_insert_with(|| json!({}))["next"] = next.clone();
        }
        if truncated {
            structured.get_or_insert_with(|| json!({}))["truncated"] = json!(true);
        }
        let mut view = json!({"operation": "list", "state": list_state, "asks": rows});
        // The renderer's count footer describes the newest asks, not later pages.
        if after.is_none() {
            view["total"] = json!(total);
        }
        let add_read_hint = truncated && (after.is_some() || total <= rows.len());
        async move {
            let mut reply = render_ask(state, route, view, now).await?;
            if add_read_hint {
                reply
                    .text
                    .push_str("\nUse ask(action=\"read\", id=…) to read an ask.");
            }
            if let Some(next) = next {
                reply.text = pages::page_text(&json!({"text": reply.text, "next": next}));
            }
            reply.structured = structured;
            Ok::<_, ErrorBody>(reply)
        }
    };
    let fits =
        |reply: &ProgramReply| ask_list_fits(&reply.text, reply.structured.as_ref(), program);
    let full = render_page(&asks, false).await?;
    if fits(&full) {
        return Ok(full);
    }

    // Fit whole rows, so the continuation starts strictly after the last ask sent.
    // Check the full page separately because its continuation may be absent.
    let (mut low, mut high) = (0, asks.len().saturating_sub(1));
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        let candidate = render_page(&asks[..mid], false).await?;
        if fits(&candidate) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    if low > 0 {
        return render_page(&asks[..low], false).await;
    }
    if let Some(first) = asks.first() {
        // The list projection can still be bigger than the tool reply. Keep
        // the summary and ID, leaving the full form and history for ask(read).
        let excerpt = compact_ask_summary(first);
        let single = render_page(&[&excerpt], true).await?;
        if fits(&single) {
            return Ok(single);
        }
    }
    Err(ErrorBody::new(
        "result_too_large",
        "Ask list result is too large.",
    ))
}

fn ask_list_fits(text: &str, structured: Option<&Value>, program: bool) -> bool {
    use prefrontal_base::tool_result_pages as pages;

    pages::fits(text, pages::MAX_MODEL_VISIBLE_BYTES)
        && (!program
            || pages::result(text.to_owned(), None, structured.cloned())
                .to_string()
                .len()
                <= pages::MAX_MODEL_VISIBLE_BYTES)
}

fn compact_ask_summary(ask: &Value) -> Value {
    Value::Object(
        [
            "id",
            "requestID",
            "askedAt",
            "question",
            "context",
            "answer",
            "answeredAt",
            "answeredAtMs",
            "autoProceededAt",
            "canceledAt",
            "resolution",
            "silencePolicy",
        ]
        .into_iter()
        .filter_map(|key| ask.get(key).map(|value| (key.to_owned(), value.clone())))
        .collect(),
    )
}

/// Tell the Board this turn filed an ask, so its end-of-turn check does not
/// record the question as a leak. Bookkeeping only: a failure never replaces
/// the ask's own result.
async fn note_ask_filed(state: &CoreState, route: &RouteContext, now: i64) {
    let noted = state.manager.status_line_holder().stamp_json(
        json!({"action": "ask_filed", "session_id": route.session}),
        now as u64,
    );
    if let Err(error) = noted {
        eprintln!(
            "[runner-head] filed-ask turn note not recorded for {}: {}",
            route.session, error.message
        );
    }
}

/// The titles of the attachments on an ask wire projection, in order.
fn attachment_titles(request: &Value) -> Vec<String> {
    request
        .get("attachments")
        .and_then(Value::as_array)
        .map(|attachments| {
            attachments
                .iter()
                .filter_map(|attachment| {
                    attachment
                        .get("title")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Describe how an ask update changed the attachment list, so the update reply
/// can name what a replacement removed. Returns `None` when the list is
/// unchanged: an update that keeps the attachments adds nothing to the reply.
fn update_attachment_change(before: &[String], after: &Value) -> Option<Value> {
    let after = attachment_titles(after);
    if before == after.as_slice() {
        return None;
    }
    let removed: Vec<Value> = before
        .iter()
        .filter(|title| !after.contains(title))
        .map(|title| Value::String((*title).clone()))
        .collect();
    Some(json!({"before": before.len(), "after": after.len(), "removed": removed}))
}

/// The ask fields shared by create and update, renamed to the wire's names.
fn ask_fields(args: &Value, params: &mut Value, update: bool) {
    for (from, to) in [
        ("context", "context"),
        ("why_it_matters", "whyItMatters"),
        ("scope", "scope"),
        ("default_decision", "defaultDecision"),
    ] {
        // Create drops blank text; update keeps it, so a blank clears a field.
        let value = if update {
            args[from].as_str().map(str::trim)
        } else {
            trimmed(&args[from])
        };
        if let Some(value) = value {
            params[to] = json!(value);
        }
    }
    for (from, to) in [
        ("title", "title"),
        ("questions", "questions"),
        ("reversibility", "reversibility"),
        ("material_damage", "materialDamage"),
        ("options", "options"),
        ("recommended", "recommended"),
        ("urgency", "urgency"),
    ] {
        if let Some(value) = args.get(from) {
            params[to] = value.clone();
        }
    }
}

pub(super) async fn program_ask(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
) -> HandlerOutcome {
    reply(
        ask(state, route, args, now_ms() as i64, true)
            .await
            .map_err(|mut error| {
                error.detail = None;
                error
            }),
    )
}

/// `ask` for a head: a question is parked for the user and the call returns
/// at once, as the OpenCode head's tool does. The answer reaches the head
/// later as an inbox item, which the inbox delivers to a runner head as a
/// `session.send`, so no call ever waits on the user.
async fn ask(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    now: i64,
    program: bool,
) -> Result<ProgramReply, ErrorBody> {
    let mut reply = ask_inner(state, route, args, now, program).await?;
    if reply.error_code().is_none() {
        crate::work_id_notice::append_ask_notice(state.store.as_ref(), args, &mut reply.text);
    }
    Ok(reply)
}

async fn ask_inner(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    now: i64,
    program: bool,
) -> Result<ProgramReply, ErrorBody> {
    let session = route.session.clone();
    validate_ask_arguments(args)?;
    let id = trimmed(&args["id"]);
    match args["action"].as_str().unwrap_or("create") {
        "create" => {
            let question = trimmed(&args["question"]);
            if question.is_none() && args.get("questions").is_none() {
                return Err(invalid_argument("question is required."));
            }
            let artifact_ids =
                materialize_attachments(state, route, args.get("attachments"), None).await?;
            let mut params = json!({
                "recipientKind": "user",
                "askerSessionID": session,
                "callerSession": session,
                "callerDirectory": caller_directory(route),
            });
            if let Some(question) = question {
                params["question"] = json!(question);
            }
            ask_fields(args, &mut params, false);
            if !artifact_ids.is_empty() {
                params["artifact_ids"] = json!(artifact_ids);
            }
            let recorded = ask_op(state, route, crate::operations::Op::AskRecord, params).await?;
            if recorded["mode"] != "park" {
                return Err(ErrorBody::new(
                    "ask_not_parked",
                    format!(
                        "ask.record answered mode {} for a head session; a head's ask must park for the user",
                        recorded["mode"]
                    ),
                ));
            }
            note_ask_filed(state, route, now).await;
            let mut request = recorded["request"].clone();
            request["recordMode"] = recorded["mode"].clone();
            if let Some(warning) = recorded.get("warning").filter(|value| !value.is_null()) {
                request["recordWarning"] = warning.clone();
            }
            let owner =
                crate::ask_route_identity::ask_owner_on_route("ask.list", Some(route), state).await;
            let kept_scope = match owner.as_deref() {
                Some(agent) => prefrontal_core_store::AskListScope::HeadUser {
                    session: &session,
                    agent,
                },
                None => prefrontal_core_store::AskListScope::User { session: &session },
            };
            let mut input = json!({"operation": "create", "request": request});
            match state.store.list_kept_for_later_asks(kept_scope, 3) {
                Ok(kept) => {
                    input["kept_questions"] = Value::Array(
                        kept.into_iter()
                            .map(|ask| json!({"requestID": ask.request_id, "question": ask.question}))
                            .collect(),
                    );
                }
                Err(error) => eprintln!("[runner-head] could not read kept questions: {error}"),
            }
            render_ask(state, route, input, now).await
        }
        "list" => list_asks(state, route, args, now, program).await,
        "park" | "unpark" => ask::park(state, route, args, now).await,
        "reopen" => {
            let id = id.ok_or_else(|| invalid_argument("id is required to reopen a question."))?;
            ask::reopen(state, route, id, args, now).await
        }
        "read" => {
            let id = id.ok_or_else(|| invalid_argument("id is required to read a question."))?;
            let request = ask_op(
                state,
                route,
                crate::operations::Op::AskGet,
                // Its list shows the questions that its workers asked it, so it reads them, too.
                json!({"requestID": id, "callerSession": session, "callerHarness": route.harness,
                    "callerIsHead": true}),
            )
            .await?;
            if request.is_null() {
                return Err(ErrorBody::new("not_found", "ask not found."));
            }
            if let Some(attachment) = args.get("attachment") {
                let attachment = attachment.as_str().ok_or_else(|| {
                    invalid_argument(
                        "attachment takes the art_ id of one file attached to the question.",
                    )
                })?;
                prefrontal_core_module::forwarding_provider::tool_display::note_ask(
                    &json!({"request": request}),
                );
                return ask_attachment::read(&state.store, id, attachment, args).await;
            }
            let mut view =
                json!({"operation": "read", "request": request, "include_structured": program});
            for key in ["entries", "query"] {
                if let Some(value) = args.get(key) {
                    view[key] = value.clone();
                }
            }
            render_ask(state, route, view, now).await?.page_read(args)
        }
        "append" => {
            let id = id.ok_or_else(|| {
                invalid_argument("id is required to append clarification context.")
            })?;
            let text = trimmed(&args["text"]).ok_or_else(|| {
                invalid_argument("text is required to append clarification context.")
            })?;
            let artifact_ids =
                materialize_attachments(state, route, args.get("attachments"), None).await?;
            let mut params = json!({"requestID": id, "text": text, "callerSession": session});
            if !artifact_ids.is_empty() {
                params["artifact_ids"] = json!(artifact_ids);
            }
            let appended = ask_op(
                state,
                route,
                crate::operations::Op::AskAppendContext,
                params,
            )
            .await?;
            let thread_length = appended["thread"].as_array().map_or(0, Vec::len);
            let mut result =
                json!({"requestID": appended["requestID"], "threadLength": thread_length});
            if appended["duplicate_of_recent"] == true {
                result["duplicate_of_recent"] = json!(true);
            }
            render_ask(
                state,
                route,
                json!({"operation": "append", "result": result, "attachmentRefresh": appended["attachmentRefresh"]}),
                now,
            )
            .await
        }
        "dismiss" => {
            let id =
                id.ok_or_else(|| invalid_argument("id is required to dismiss a parked question."))?;
            let mut params = json!({"requestID": id, "askerSessionID": session});
            if let Some(resolution) = trimmed(&args["resolution"]) {
                params["resolution"] = json!(resolution);
            }
            // Direct calls render store refusals as text. Programs reject instead,
            // without revealing whether another session filed a non-user ask.
            let (status, routed) = match ask_op(
                state,
                route,
                crate::operations::Op::AskResolveUserAsk,
                params,
            )
            .await
            {
                Ok(result) => (
                    json!("resolved"),
                    result["request"]["recipientKind"] == "supervisor",
                ),
                Err(error) if error.code == "ask_kept_by_user" => return Err(error),
                Err(error) if !program && error.detail.is_some() => (json!(error.code), false),
                Err(error) if error.code == "not_user_ask" => {
                    return Err(ErrorBody::new("not_found", "ask not found"));
                }
                Err(error) => return Err(error),
            };
            render_ask(
                state,
                route,
                json!({"operation": "dismiss", "request_id": id, "status": status, "routed":routed}),
                now,
            )
            .await
        }
        "update" => {
            let id =
                id.ok_or_else(|| invalid_argument("id is required to update a parked question."))?;
            let mut params = json!({"requestID": id, "askerSessionID": session, "callerDirectory": caller_directory(route)});
            if let Some(question) = args["question"].as_str() {
                params["question"] = json!(question.trim());
            }
            if let Some(follow_up) = args.get("follow_up") {
                params["follow_up"] = follow_up.clone();
            }
            ask_fields(args, &mut params, true);
            if args["keep_others"] == true {
                keep_other_questions(state, id, args, &mut params)?;
            }
            // Omitted attachments keep the stored ones; a list, even one that
            // materializes to nothing, replaces them. Read the current titles
            // first, so the reply can name what a replacement removed.
            let before_attachments = if args.get("attachments").is_some() {
                ask_op(
                    state,
                    route,
                    crate::operations::Op::AskGet,
                    json!({"requestID": id, "callerSession": session, "callerHarness": route.harness}),
                )
                .await
                .ok()
                .map(|request| attachment_titles(&request))
            } else {
                None
            };
            let mut kept = Vec::new();
            if args.get("attachments").is_some() {
                let before = state.store.ask_artifact_pointers(id).unwrap_or_default();
                params["artifact_ids"] = json!(
                    materialize_attachments(state, route, args.get("attachments"), Some(id))
                        .await?
                );
                kept = kept_files(&args["attachments"], &params["artifact_ids"], &before);
            }
            let updated = ask_op(
                state,
                route,
                crate::operations::Op::AskUpdateUserAsk,
                params,
            )
            .await?;
            note_ask_filed(state, route, now).await;
            let mut input =
                json!({"operation": "update", "request_id": id, "status": updated["status"]});
            input["attachmentRefresh"] = updated["attachmentRefresh"].clone();
            input["keptFiles"] = json!(kept);
            if let Some(change) = before_attachments.as_ref().and_then(|before| {
                updated
                    .get("request")
                    .filter(|value| !value.is_null())
                    .and_then(|after| update_attachment_change(before, after))
            }) {
                input["attachmentChange"] = change;
            }
            if let Some(request) = updated.get("request").filter(|value| !value.is_null()) {
                let mut request = request.clone();
                if let Some(mode) = updated.get("mode").filter(|value| !value.is_null()) {
                    request["recordMode"] = mode.clone();
                }
                if let Some(warning) = updated.get("warning").filter(|value| !value.is_null()) {
                    request["recordWarning"] = warning.clone();
                }
                input["request"] = request;
            }
            render_ask(state, route, input, now).await
        }
        action @ ("answer" | "escalate") => {
            let id = id.ok_or_else(|| {
                invalid_argument("id is required to answer or escalate an ask routed to you.")
            })?;
            let mut params = json!({"requestID":id});
            let method = if action == "answer" {
                for field in ["answer", "answers"] {
                    if let Some(value) = args.get(field) {
                        params[field] = value.clone();
                    }
                }
                crate::operations::Op::AskSupervisorAnswer
            } else {
                params["note"] = args["note"].clone();
                crate::operations::Op::AskSupervisorEscalate
            };
            let result = ask_op(state, route, method, params).await?;
            let done = if result["request"]["remotePending"] == true {
                if action == "answer" {
                    format!("{id} · answered · the Fonso that asked runs on another computer; your answer reaches it when that computer is online.")
                } else {
                    format!("{id} · passed to the user with your note · the Fonso that asked runs on another computer, so the user sees it there once it arrives.")
                }
            } else if action == "answer" {
                format!("{id} · answered · the Fonso that asked gets your answer.")
            } else {
                format!("{id} · passed to the user with your note · a copy of the user's answer comes back to you.")
            };
            Ok(ProgramReply::rendered(done, result))
        }
        other => Err(invalid_argument(&format!(
            "unsupported ask action {other:?}."
        ))),
    }
}

/// The MIME type an attached file is stored with, by extension.
fn mime_for_path(path: &std::path::Path) -> &'static str {
    prefrontal_core_module::artifacts_v2::mime_for_path(path)
}

/// Create and update already share a deadline with routing and validation.
/// Other callers, such as append, still bound their attachment work here.
async fn materialize_attachments(
    state: &Arc<CoreState>,
    route: &RouteContext,
    attachments: Option<&Value>,
    updating_ask: Option<&str>,
) -> Result<Vec<String>, ErrorBody> {
    let Some(items) = attachments.and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    if let Some(protected_read_pending) = ask_pre_record::pending_protected_read() {
        return prepare_attachments(state, route, items, updating_ask, &protected_read_pending)
            .await;
    }
    let protected_read_pending = Arc::new(AtomicBool::new(false));
    tokio::time::timeout(
        ask_pre_record::PREPARE_LIMIT,
        prepare_attachments(state, route, items, updating_ask, &protected_read_pending),
    )
    .await
    .map_err(|_| ask_pre_record::timeout_error(&protected_read_pending))?
}

/// Turn an ask's `attachments` into artifact ids, the way the OpenCode head's
/// tool does: an artifact id is kept, a URL becomes a link artifact, and a
/// file (absolute, `~/`, or relative to the head's project directory) is
/// copied once and stored as a file artifact owned by the head's session.
async fn prepare_attachments(
    state: &Arc<CoreState>,
    route: &RouteContext,
    items: &[Value],
    updating_ask: Option<&str>,
    protected_read_pending: &Arc<AtomicBool>,
) -> Result<Vec<String>, ErrorBody> {
    let mut ids = Vec::new();
    let mut unchanged_files = Vec::new();
    for (index, item) in items.iter().enumerate() {
        let refused = |detail: String| invalid_argument(&format!("attachments[{index}]: {detail}"));
        let (selector, title, mime) = match item {
            Value::String(text) => (text.clone(), None, None),
            Value::Object(object) => {
                let selector = ["artifact_id", "url", "path"]
                    .iter()
                    .find_map(|field| object.get(*field).and_then(Value::as_str))
                    .ok_or_else(|| refused("expected one of path, url or artifact_id".into()))?;
                (
                    selector.to_owned(),
                    object.get("title").and_then(trimmed).map(str::to_owned),
                    object.get("mime").and_then(trimmed).map(str::to_owned),
                )
            }
            _ => return Err(refused("attachment must be a string or an object".into())),
        };
        if prefrontal_core_store::valid_artifact_id(&selector) {
            ids.push(selector);
            continue;
        }
        if selector.starts_with("art_") {
            return Err(refused(format!("artifact_id_invalid: {selector:?}")));
        }
        let lower = selector.to_ascii_lowercase();
        let created = if lower.starts_with("http://") || lower.starts_with("https://") {
            let segment = selector
                .split(['?', '#'])
                .next()
                .and_then(|path| path.trim_end_matches('/').rsplit('/').next())
                .filter(|segment| !segment.is_empty() && !segment.contains(':'))
                .unwrap_or(&selector)
                .to_owned();
            create_artifact(
                state,
                route,
                json!({"kind": "link", "title": title.unwrap_or(segment), "mime": mime.unwrap_or_else(|| "text/uri-list".into()), "url": selector}),
            )
            .await?
        } else {
            let file = AttachedFile {
                selector,
                title,
                mime,
            };
            let (id, unchanged) =
                attach_file(state, route, &file, updating_ask, protected_read_pending)
                    .await
                    .map_err(|error| {
                        if error.code == "invalid_argument" {
                            refused(error.message)
                        } else {
                            error
                        }
                    })?;
            if unchanged {
                unchanged_files.push((ids.len(), file));
            }
            ids.push(id);
            continue;
        };
        let id = created["artifact_id"]
            .as_str()
            .filter(|id| prefrontal_core_store::valid_artifact_id(id))
            .ok_or_else(|| refused("artifact.create returned an invalid artifact_id".into()))?;
        ids.push(id.to_owned());
    }
    if !unchanged_files.is_empty() {
        // An edit in the same step may land only after the file was read. Give it a
        // moment, then look once more. If that fails, the first look counts.
        tokio::time::sleep(ATTACHMENT_SETTLED_AFTER).await;
        for (index, file) in unchanged_files {
            if let Ok((id, _)) =
                attach_file(state, route, &file, updating_ask, protected_read_pending).await
            {
                ids[index] = id;
            }
        }
    }
    Ok(ids)
}

/// A local file as an ask names it.
struct AttachedFile {
    selector: String,
    title: Option<String>,
    mime: Option<String>,
}

/// Copy and store one local file. The flag says that the ask being updated already
/// holds the same bytes from this path; then its copy stays.
async fn attach_file(
    state: &Arc<CoreState>,
    route: &RouteContext,
    file: &AttachedFile,
    updating_ask: Option<&str>,
    protected_read_pending: &Arc<AtomicBool>,
) -> Result<(String, bool), ErrorBody> {
    let (path, copy) =
        resolve_attachment_file(&state.store, route, &file.selector, protected_read_pending)
            .await?;
    if let Some(ask) = updating_ask {
        let store = state.store.clone();
        let route = route.clone();
        let ask = ask.to_owned();
        let path = path.clone();
        let digest = copy.digest().to_owned();
        let existing =
            run_attachment_io(move || matching_ask_file(&store, &route, &ask, &path, &digest))
                .await?;
        if let Some(id) = existing {
            return Ok((id, true));
        }
    }
    let title = file.title.clone().unwrap_or_else(|| {
        path.file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| file.selector.clone())
    });
    let mime = file
        .mime
        .clone()
        .unwrap_or_else(|| mime_for_path(&path).to_owned());
    let created = store_file_artifact(state, route, copy, title, mime, path).await?;
    let id = created["artifact_id"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    Ok((id, false))
}

/// The files that an update named by path and whose stored copy it kept, with the
/// size of that copy.
fn kept_files(
    attachments: &Value,
    ids: &Value,
    before: &[prefrontal_core_store::AskArtifactPointer],
) -> Vec<Value> {
    let (Some(attachments), Some(ids)) = (attachments.as_array(), ids.as_array()) else {
        return Vec::new();
    };
    attachments
        .iter()
        .zip(ids)
        .filter(|(item, id)| {
            let named_by_id = item.as_str() == id.as_str()
                || item.get("artifact_id").is_some_and(|named| named == *id);
            !named_by_id
        })
        .filter_map(|(_, id)| {
            before.iter().find(|pointer| {
                Some(pointer.artifact_id.as_str()) == id.as_str() && pointer.source_path.is_some()
            })
        })
        .map(|pointer| json!({"title": pointer.title, "byteCount": pointer.byte_count}))
        .collect()
}

/// Compare against this ask's current copy, so re-attaching identical bytes changes
/// nothing even when that copy is too old for artifact creation to reuse it.
fn matching_ask_file(
    store: &SharedStore,
    route: &RouteContext,
    ask: &str,
    path: &Path,
    digest: &str,
) -> Option<String> {
    use prefrontal_core_module::artifacts_v2;

    let path = path.to_string_lossy();
    let (_, pointer) = store
        .ask_artifact_refresh_candidates(ask)
        .ok()?
        .into_iter()
        .find(|(_, pointer)| {
            pointer.sealed && pointer.source_path.as_deref() == Some(path.as_ref())
        })?;
    let caller = path_artifact_caller(store, route).ok()?;
    let record = artifacts_v2::authorized_artifact(store, &pointer.artifact_id, &caller).ok()?;
    (record.digest.as_deref() == Some(digest)).then_some(record.artifact_id)
}

/// How long resolving an ask attachment waits for a local path that is not
/// there yet, or is still being written. A step runs its calls concurrently, so
/// a `write` that creates a file and an `ask` that attaches it can race: the
/// write lands a moment after the ask's attachment check ran. Waiting briefly
/// lets the write land instead of refusing a path that appears at once.
const ATTACHMENT_MISSING_WAIT: std::time::Duration = std::time::Duration::from_millis(2000);
/// How often the wait above rechecks for the path, with an async sleep that
/// never blocks a thread.
const ATTACHMENT_MISSING_POLL: std::time::Duration = std::time::Duration::from_millis(100);
/// A file that changed this recently may still be being written, and a copy
/// would hold only its beginning. It isn't read until it stands still.
const ATTACHMENT_SETTLED_AFTER: std::time::Duration = std::time::Duration::from_millis(300);

/// True only for a missing path; any other I/O failure refuses at once.
fn attachment_not_found(error: &std::io::Error) -> bool {
    error.kind() == std::io::ErrorKind::NotFound
}

fn unresolved_attachment_path(route: &RouteContext, path: &str) -> Result<PathBuf, String> {
    let home = prefrontal_base::user_home;
    if path == "~" {
        home().ok_or_else(|| "the home directory is unknown".to_owned())
    } else if let Some(rest) = path.strip_prefix("~/") {
        home()
            .ok_or_else(|| "the home directory is unknown".to_owned())
            .map(|home| home.join(rest))
    } else if path.starts_with('~') {
        Err(format!("unsupported home-directory path {path:?}"))
    } else if std::path::Path::new(path).is_absolute() {
        Ok(PathBuf::from(path))
    } else {
        route
            .caller_project_from_stamp_or_unstamped_route()
            .folder
            .ok_or_else(|| project_required().message)
            .map(|folder| folder.join(path))
    }
}

enum AttachmentFile {
    Copied {
        path: PathBuf,
        copy: PrivateCopy,
        /// The file as it was after the copy.
        state: FileState,
        /// Whether the file changed during the copy or shortly before it.
        just_changed: bool,
        /// Whether the copy is a picture without its end.
        cut_off: bool,
    },
    /// The file may still be being written, so it wasn't read.
    Changing,
    NotRegular,
}

/// What shows that a file is being written without reading it.
#[derive(Clone, Copy, PartialEq)]
struct FileState {
    size: u64,
    modified: Option<std::time::SystemTime>,
}

impl FileState {
    fn of(file: &std::fs::File) -> std::io::Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            size: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }

    /// A time that can't be read or lies ahead says nothing about a writer.
    fn just_changed(self) -> bool {
        self.modified
            .and_then(|changed| changed.elapsed().ok())
            .is_some_and(|age| age < ATTACHMENT_SETTLED_AFTER)
    }
}

/// How `read_attachment_file` treats a file that may still be being written.
#[derive(Clone, Copy)]
enum AttachmentLook {
    /// Leave it alone until it stands still. A picture that was cut off in this
    /// state stays unread until it changes.
    WhenSettled { cut_off: Option<FileState> },
    /// Take it as it is.
    Last,
}

fn privacy_protected_attachment_path(canonical: &Path, home: &Path) -> bool {
    let home = std::fs::canonicalize(home).unwrap_or_else(|_| home.to_owned());
    let mut parts = canonical.components();
    // macOS commonly uses case-insensitive volumes. Compare whole components
    // so a sibling like Downloads-old isn't treated as Downloads.
    for part in home.components() {
        if !parts
            .next()
            .is_some_and(|candidate| candidate.as_os_str().eq_ignore_ascii_case(part.as_os_str()))
        {
            return false;
        }
    }
    parts.next().is_some_and(|part| {
        ["Downloads", "Desktop", "Documents"].iter().any(|folder| {
            part.as_os_str()
                .eq_ignore_ascii_case(std::ffi::OsStr::new(folder))
        })
    })
}

/// On macOS `open` can wait for a privacy prompt. Record the canonical path's
/// classification before doing file I/O, but let permitted opens succeed.
fn canonical_attachment_read_path(
    unresolved: &Path,
    protected_home: Option<&Path>,
    protected_read_pending: &AtomicBool,
) -> std::io::Result<PathBuf> {
    let canonical = std::fs::canonicalize(unresolved)?;
    protected_read_pending.store(
        protected_home.is_some_and(|home| privacy_protected_attachment_path(&canonical, home)),
        Ordering::Relaxed,
    );
    Ok(canonical)
}

fn read_attachment_file(
    unresolved: &Path,
    max_bytes: u64,
    look: AttachmentLook,
    protected_home: Option<&Path>,
    protected_read_pending: &AtomicBool,
) -> Result<AttachmentFile, CopyFailure> {
    let canonical =
        canonical_attachment_read_path(unresolved, protected_home, protected_read_pending)?;
    if !std::fs::metadata(&canonical)?.is_file() {
        return Ok(AttachmentFile::NotRegular);
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // A named pipe or symlink can replace the file between the metadata
        // check and open. Do not block on a pipe or follow a new final symlink.
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW);
    }
    let file = options.open(&canonical)?;
    if !file.metadata()?.is_file() {
        return Ok(AttachmentFile::NotRegular);
    }
    let before = FileState::of(&file)?;
    if let AttachmentLook::WhenSettled { cut_off } = look {
        // A file over the limit is refused at once: waiting won't make it fit.
        if before.size <= max_bytes && (before.just_changed() || cut_off == Some(before)) {
            return Ok(AttachmentFile::Changing);
        }
    }
    let copy = PrivateCopy::of_file(&file, max_bytes)?;
    // Asked again after reading, so that a change during the copy counts too.
    let state = FileState::of(&file)?;
    let cut_off =
        prefrontal_core_module::attachment_thumbnail::image_is_cut_off(&copy.picture_bytes()?);
    Ok(AttachmentFile::Copied {
        path: canonical,
        copy,
        state,
        just_changed: state != before || state.just_changed(),
        cut_off,
    })
}

async fn run_attachment_io<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ErrorBody> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| ErrorBody::new("executor_error", error.to_string()))
}

/// Poll for a file that is missing or still being written. Refuse any other
/// failure at once. After the wait, a file that never stops changing, such as a
/// log, is taken as it is, but a picture without its end is refused: nobody could
/// open it, and only the person would find out.
async fn wait_for_attachment_file(
    unresolved: &Path,
    selector: &str,
    max_bytes: u64,
    protected_read_pending: &Arc<AtomicBool>,
) -> Result<(PathBuf, PrivateCopy), ErrorBody> {
    let deadline = tokio::time::Instant::now() + ATTACHMENT_MISSING_WAIT;
    let mut known_cut_off = None;
    loop {
        let path = unresolved.to_owned();
        let reader_pending = protected_read_pending.clone();
        let look = if tokio::time::Instant::now() >= deadline {
            AttachmentLook::Last
        } else {
            AttachmentLook::WhenSettled {
                cut_off: known_cut_off,
            }
        };
        // The worker doing the read holds no store connection or lock, and
        // its copy is removed if the preparation times out first.
        let attempt = run_attachment_io(move || {
            let home = if cfg!(target_os = "macos") {
                std::env::home_dir()
            } else {
                None
            };
            read_attachment_file(&path, max_bytes, look, home.as_deref(), &reader_pending)
        })
        .await;
        // A later stall publishing the artifact is not a stalled source read.
        protected_read_pending.store(false, Ordering::Relaxed);
        match attempt? {
            Ok(AttachmentFile::Copied {
                path,
                copy,
                state,
                just_changed,
                cut_off,
            }) => {
                let waited = tokio::time::Instant::now() >= deadline;
                if cut_off && waited {
                    return Err(ErrorBody::new(
                        "ask_attachment_cut_off",
                        format!(
                            "{selector:?} is only the beginning of a picture ({} bytes), so nobody could open it. Something may still be writing it. Attach it again once the file is complete.",
                            copy.byte_count()
                        ),
                    ));
                }
                if waited || !(cut_off || just_changed) {
                    return Ok((path, copy));
                }
                known_cut_off = cut_off.then_some(state);
            }
            Ok(AttachmentFile::Changing) => {}
            Ok(AttachmentFile::NotRegular) => {
                return Err(ErrorBody::new(
                    "ask_attachment_not_regular",
                    "That attachment path isn't a regular file (it's a folder, pipe or device). Attach a file instead.",
                ));
            }
            Err(CopyFailure::Source(error)) => {
                if !attachment_not_found(&error) || tokio::time::Instant::now() >= deadline {
                    return Err(invalid_argument(&format!(
                        "attachment path {selector:?} failed: {error}"
                    )));
                }
            }
            Err(failure) => {
                let error = failure.into_op_error(max_bytes);
                return Err(ErrorBody::new(error.code, error.message));
            }
        }
        tokio::time::sleep(ATTACHMENT_MISSING_POLL).await;
    }
}

/// Resolve `selector` to a canonical path and copy the file, waiting briefly
/// when the path is missing or still being written, so a concurrent `write` in
/// the same step can land first. Any other failure is returned without polling.
async fn resolve_attachment_file(
    store: &SharedStore,
    route: &RouteContext,
    selector: &str,
    protected_read_pending: &Arc<AtomicBool>,
) -> Result<(PathBuf, PrivateCopy), ErrorBody> {
    let unresolved = unresolved_attachment_path(route, selector)
        .map_err(|message| invalid_argument(&message))?;
    let max_bytes = prefrontal_core_module::artifacts_v2::load_max_bytes(store)
        .map_err(|error| ErrorBody::new(error.code, error.message))?;
    wait_for_attachment_file(
        &unresolved,
        selector,
        max_bytes.unsigned_abs(),
        protected_read_pending,
    )
    .await
}

/// Store the copy of a local file with the path it came from, outside the
/// public request fields, while preserving the head's ownership and lifecycle
/// events. One file and one store write, whatever its size.
async fn store_file_artifact(
    state: &Arc<CoreState>,
    route: &RouteContext,
    copy: PrivateCopy,
    title: String,
    mime: String,
    path: PathBuf,
) -> Result<Value, ErrorBody> {
    let state = state.clone();
    let route = route.clone();
    run_attachment_io(move || {
        let caller = path_artifact_caller(&state.store, &route)?;
        let (record, _) = copy
            .publish(&state.store, &caller, &title, &mime, Some(&path))
            .map_err(|error| ErrorBody::new(error.code, error.message))?;
        let result = json!({"artifact_id": record.artifact_id});
        emit_artifact_lifecycle_from_result(
            &state,
            Some(&route.session),
            prefrontal_core_module::artifacts_v2::OP_CREATE,
            &result,
            false,
        );
        Ok(result)
    })
    .await?
}

fn path_artifact_caller(
    store: &SharedStore,
    route: &RouteContext,
) -> Result<prefrontal_core_module::artifacts_v2::ArtifactCaller, ErrorBody> {
    prefrontal_core_module::artifacts_v2::caller_from_route(
        store,
        Some(&route.session),
        route
            .caller_project_from_stamp_or_unstamped_route()
            .project_id,
    )
    .map_err(|error| ErrorBody::new(error.code, error.message))
}

/// Create an artifact with the management dispatcher's route checks and
/// lifecycle events. Artifact storage must not block the deadline timer.
async fn create_artifact(
    state: &Arc<CoreState>,
    route: &RouteContext,
    params: Value,
) -> Result<Value, ErrorBody> {
    let state = state.clone();
    let route = route.clone();
    run_attachment_io(move || {
        let method = prefrontal_core_module::artifacts_v2::OP_CREATE;
        use crate::management_request::store::{call, StoreContext};
        let binding = route.binding_snapshot();
        let result = call(
            crate::operations::Op::ArtifactCreate,
            params,
            &state.store,
            StoreContext {
                principal: Some(&route.session),
                route_binding: binding.as_ref(),
                ..StoreContext::default()
            },
        )
        .map_err(|error| ErrorBody::new(error.code, error.message))?;
        emit_artifact_lifecycle_from_result(&state, Some(&route.session), method, &result, false);
        Ok(result)
    })
    .await?
}

/// One `rooms.*` op as the head, as core's management route runs it.
pub(super) fn room_op(
    state: &CoreState,
    route: &RouteContext,
    op: crate::operations::Op,
    params: Value,
) -> Result<Value, ErrorBody> {
    room_op_with_attestation(state, route, op, params, &[])
}

pub(super) fn room_op_with_attestation(
    state: &CoreState,
    route: &RouteContext,
    op: crate::operations::Op,
    params: Value,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<Value, ErrorBody> {
    let reply = crate::dispatch::dispatch_room_with_attestation(
        op,
        params,
        &state.store,
        route.caller_project_from_stamp_or_unstamped_route().folder,
        None,
        verified,
    )
    .map_err(|error| ErrorBody::new(error.code, error.message))?;
    if let Some(retire) = reply.retire_hint {
        state
            .manager
            .rooms
            .retire_room_hint(&retire.member, &retire.room_id, retire.watermark_seq)
            .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
    }
    Ok(reply.value)
}

/// The longest one wait between `rooms.wait_step` polls, the same floor the
/// OpenCode head's tool keeps when no hint arrives.
const ROOM_WAIT_POLL_FLOOR_MS: i64 = 30_000;

/// `room_wait` and `meeting_wait` (`tool` is `room` or `meeting`): the
/// OpenCode head's wait loop over `rooms.wait_step`, with the budget capped
/// at `runner_head_tools::ROOM_WAIT_MAX_MS` so a call never outlives the
/// reply bound its catalog entry declares. Core renders every reply; this
/// loop only applies the step's effects and sleeps until the step's next
/// wake time.
pub(super) async fn room_wait(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    tool: &str,
    keepalive: Option<&dyn Keepalive>,
) -> Result<ProgramReply, ErrorBody> {
    if let Some(reply) =
        crate::runner_head_rooms::external::room_wait(state, route, args, tool).await
    {
        return reply;
    }
    let room_id = trimmed(&args["room_id"])
        .map(crate::dispatch::canonical_room_id)
        .ok_or_else(|| invalid_argument("room_id is required."))?;
    let since_seq = args["since_seq"]
        .as_f64()
        .map(|seq| seq.floor().max(1.0) as i64);
    let offset = prefrontal_base::tool_result_pages::offset(args)
        .map_err(|error| invalid_argument(&error))?;
    if args.get("offset").is_some() && since_seq.is_none() {
        return Err(invalid_argument(
            "offset needs since_seq: pass the since_seq from the continuation line.",
        ));
    }
    let max = runner_head_tools::ROOM_WAIT_MAX_MS as f64;
    let budget_ms = if since_seq.is_some() {
        0
    } else {
        args["budget_ms"]
            .as_f64()
            .unwrap_or(max)
            .floor()
            .clamp(0.0, max) as i64
    };
    let budget_ms = prefrontal_core_module::tool_wait_budget::remaining(
        std::time::Duration::from_millis(budget_ms as u64),
    )
    .as_millis() as i64;
    let ack_through = args["ack_through"]
        .as_f64()
        .map(|seq| seq.floor().max(0.0) as i64);
    let started = now_ms() as i64;
    let monotonic_start = tokio::time::Instant::now();
    let mut pulse = Checkpoints::new(keepalive);
    let deadline_ms = started + budget_ms;
    let meetings = crate::runner_head_rooms::meetings_enabled(state, route)?;
    let mut continuation: Option<Value> = None;
    loop {
        let current = started + monotonic_start.elapsed().as_millis() as i64;
        let finish = budget_ms > 0 && current >= deadline_ms;
        let mut params = json!({
            "harness": route.harness,
            "sessionId": route.session,
            "callerDirectory": caller_directory(route),
            "tool": tool,
            "meetings": meetings,
            "roomId": room_id,
            "nowMs": current,
            "budgetMs": budget_ms,
            "deadlineMs": deadline_ms,
        });
        if let Some(ack) = ack_through {
            params["ackThrough"] = json!(ack);
        }
        if let Some(seq) = since_seq {
            params["sinceSeq"] = json!(seq);
            params["offset"] = json!(offset);
        }
        if budget_ms == 0 {
            params["immediate"] = json!(true);
        }
        if finish {
            params["finish"] = json!(true);
        }
        let reply =
            room_wait_step(state, route, params, &mut continuation).map_err(|mut error| {
                // The step holds only the encoded id, so a title is matched
                // here, against what the caller wrote.
                if tool == "room" && error.code == "not_found" {
                    let caller = prefrontal_core::rooms::types::RoomIdentity::new(
                        &route.harness,
                        &route.session,
                    );
                    let given = args["room_id"].as_str().unwrap_or_default();
                    if let Some(message) =
                        crate::dispatch::room_ids::message(&state.store, &caller, given)
                    {
                        error.message = message;
                    }
                }
                error
            })?;
        if let Some(text) = reply["rendered_text"].as_str() {
            return Ok(ProgramReply::text(text.to_owned()));
        }
        if finish {
            return Err(ErrorBody::new(
                "room_wait_incomplete",
                format!("rooms.wait_step returned no final text for {room_id}"),
            ));
        }
        let wake = reply["wait_until_ms"]
            .as_i64()
            .unwrap_or(current + ROOM_WAIT_POLL_FLOOR_MS)
            .min(current + ROOM_WAIT_POLL_FLOOR_MS)
            .min(deadline_ms);
        pulse
            .checked()
            .await
            .map_err(|_| ErrorBody::new("turn_stopped", "The wait was cancelled."))?;
        let wake = monotonic_start
            + std::time::Duration::from_millis((wake.max(current + 1) - started) as u64);
        tokio::time::sleep_until(pulse.wake_by(wake)).await;
        if let Some(continuation) = continuation.as_mut().and_then(Value::as_object_mut) {
            continuation.insert("hasWaited".into(), json!(true));
        } else {
            continuation = Some(json!({"hasWaited": true}));
        }
    }
}

/// One wait step and its effects: the step names membership effects (ack,
/// rsvp, enter) for the caller to apply before it steps again, at most eight
/// times, as the OpenCode head's tool allows.
fn room_wait_step(
    state: &CoreState,
    route: &RouteContext,
    params: Value,
    continuation: &mut Option<Value>,
) -> Result<Value, ErrorBody> {
    let base = json!({
        "harness": route.harness,
        "sessionId": route.session,
        "callerDirectory": caller_directory(route),
    });
    for _ in 0..8 {
        let mut step = params.clone();
        if let Some(continuation) = continuation.as_ref() {
            step["continuation"] = continuation.clone();
        }
        let reply = room_op(state, route, crate::operations::Op::RoomsWaitStep, step)?;
        if let Some(next) = reply.get("continuation").filter(|value| value.is_object()) {
            *continuation = Some(next.clone());
        }
        let effects = reply["emitted_effects"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if effects.is_empty() {
            return Ok(reply);
        }
        for effect in effects {
            let operation = effect["operation"].as_str().unwrap_or_default();
            let mut params = base.clone();
            params["roomId"] = effect["params"]["roomId"].clone();
            match operation {
                "rooms.ack" => {
                    params["ackSeq"] = effect["params"]["ackSeq"].clone();
                    if let Some(watermark) = effect["params"]
                        .get("watermarkSeq")
                        .filter(|v| !v.is_null())
                    {
                        params["watermarkSeq"] = watermark.clone();
                    }
                    room_op(state, route, crate::operations::Op::RoomsAck, params)?;
                }
                "rooms.rsvp" => {
                    params["rsvp"] = effect["params"]["rsvp"].clone();
                    params["sendId"] = effect["params"]["sendId"].clone();
                    room_op(state, route, crate::operations::Op::RoomsRsvp, params)?;
                }
                _ => match room_op(state, route, crate::operations::Op::RoomsEnter, params) {
                    Ok(_) => {}
                    // Entering a room the member already left or that ended is
                    // not a failure of the wait.
                    Err(error) if matches!(error.code.as_str(), "invalid_state" | "terminal") => {}
                    Err(error) => return Err(error),
                },
            }
        }
    }
    Err(ErrorBody::new(
        "room_wait_incomplete",
        "rooms.wait_step exceeded its bounded effect loop",
    ))
}

#[path = "runner_head_athena.rs"]
pub(crate) mod athena;

/// A refusal whose text the model reads verbatim, with a matching structured error.
fn tool_refusal(text: &str, code: &str) -> ProgramReply {
    ProgramReply::structured(text.to_owned(), json!({"code": code, "message": text}))
}

#[cfg(test)]
#[path = "runner_head_tool_runtime_head_tools_tests.rs"]
mod head_tools_tests;
#[cfg(test)]
#[path = "runner_head_tool_runtime_tests.rs"]
mod tests;

#[cfg(test)]
pub(crate) use tests::attestation::{hold_runner_wire_scope, in_runner_wire_child, RunnerDaemon};

#[cfg(test)]
mod attachment_retry_tests {
    use super::*;

    const NO_LIMIT: u64 = u64::MAX;

    /// A file created shortly after the call starts is attached instead of
    /// refused. Without the wait this fails at once with a not-found error.
    #[tokio::test]
    async fn attachment_appearing_mid_wait_is_attached() {
        let dir = prefrontal_core_store::ScratchDir::new("ask-attachment-race");
        let unresolved = dir.join("note.md");
        let selector = unresolved.to_string_lossy().into_owned();
        let expected = b"hello from the concurrent write".to_vec();
        let writer_path = unresolved.clone();
        let writer_bytes = expected.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            std::fs::write(&writer_path, &writer_bytes).unwrap();
        });
        let (canonical, copy) =
            wait_for_attachment_file(&unresolved, &selector, NO_LIMIT, &Arc::default())
                .await
                .expect("a file created 300 ms after the call starts is attached");
        assert_eq!(contents(&copy), expected);
        assert_eq!(canonical, std::fs::canonicalize(&unresolved).unwrap());
    }

    fn contents(copy: &PrivateCopy) -> Vec<u8> {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut copy.reader().unwrap(), &mut bytes).unwrap();
        bytes
    }

    fn picture() -> Vec<u8> {
        let mut bytes = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(64, 64)
            .write_to(&mut bytes, image::ImageFormat::Png)
            .unwrap();
        bytes.into_inner()
    }

    /// A program that writes a file in pieces leaves its beginning on the disk for
    /// a while, and that must not become the attachment.
    #[tokio::test]
    async fn a_file_still_being_written_is_attached_whole() {
        let dir = prefrontal_core_store::ScratchDir::new("ask-attachment-growing");
        for (name, whole) in [
            ("page.html", b"<p>first</p><p>second</p>".to_vec()),
            ("travel.png", picture()),
        ] {
            let unresolved = dir.join(name);
            let half = whole.len() / 2;
            std::fs::write(&unresolved, &whole[..half]).unwrap();
            let (path, rest) = (unresolved.clone(), whole[half..].to_vec());
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(120)).await;
                let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
                std::io::Write::write_all(&mut file, &rest).unwrap();
            });
            let (_, copy) = wait_for_attachment_file(&unresolved, name, NO_LIMIT, &Arc::default())
                .await
                .unwrap();
            assert_eq!(contents(&copy), whole, "{name}");
        }
    }

    /// A picture that stays cut off is refused, however long ago it was written.
    /// Any other file is attached at once when nothing changes it.
    #[tokio::test(start_paused = true)]
    async fn a_picture_without_its_end_is_refused() {
        let dir = prefrontal_core_store::ScratchDir::new("ask-attachment-cut-off");
        let long_ago = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
        let write = |name: &str, bytes: &[u8]| {
            let path = dir.join(name);
            std::fs::write(&path, bytes).unwrap();
            let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.set_modified(long_ago).unwrap();
            path
        };
        let whole = picture();
        let cut_off = write("travel.png", &whole[..whole.len() - 4]);
        let error = wait_for_attachment_file(&cut_off, "travel.png", NO_LIMIT, &Arc::default())
            .await
            .unwrap_err();
        assert_eq!(error.code, "ask_attachment_cut_off", "{error:?}");
        assert!(error.message.contains("travel.png"), "{error:?}");

        for (name, bytes) in [("note.md", b"a note".to_vec()), ("whole.png", whole)] {
            let path = write(name, &bytes);
            let start = tokio::time::Instant::now();
            let (_, copy) = wait_for_attachment_file(&path, name, NO_LIMIT, &Arc::default())
                .await
                .unwrap();
            assert_eq!(contents(&copy), bytes, "{name}");
            assert!(start.elapsed() < ATTACHMENT_MISSING_POLL, "{name}");
        }
    }

    /// Every look at a large file that is still being written would copy all of
    /// it, so its size and time have to stand still first. A picture that was cut
    /// off isn't copied again either until something changes it.
    #[test]
    fn a_file_is_not_read_before_it_stands_still() {
        let dir = prefrontal_core_store::ScratchDir::new("ask-attachment-settling");
        let path = dir.join("travel.png");
        let whole = picture();
        std::fs::write(&path, &whole[..whole.len() - 4]).unwrap();
        let file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        let long_ago = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
        let look = |look: AttachmentLook| {
            read_attachment_file(&path, NO_LIMIT, look, None, &AtomicBool::new(false)).unwrap()
        };
        let first = AttachmentLook::WhenSettled { cut_off: None };

        assert!(matches!(look(first), AttachmentFile::Changing));
        assert!(matches!(
            look(AttachmentLook::Last),
            AttachmentFile::Copied { cut_off: true, .. }
        ));

        file.set_modified(long_ago).unwrap();
        let AttachmentFile::Copied { cut_off, state, .. } = look(first) else {
            panic!("a file that stands still is read");
        };
        assert!(cut_off);
        let known = AttachmentLook::WhenSettled {
            cut_off: Some(state),
        };
        assert!(matches!(look(known), AttachmentFile::Changing));

        std::io::Write::write_all(&mut &file, &whole[whole.len() - 4..]).unwrap();
        file.set_modified(long_ago).unwrap();
        assert!(matches!(
            look(known),
            AttachmentFile::Copied { cut_off: false, .. }
        ));
    }

    /// Waiting can't make a file fit, so it is refused at once and unread, even
    /// while something writes it.
    #[tokio::test(start_paused = true)]
    async fn a_file_over_the_limit_is_refused_without_waiting() {
        let dir = prefrontal_core_store::ScratchDir::new("ask-attachment-over-limit");
        let path = dir.join("film.mov");
        std::fs::write(&path, b"12345").unwrap();
        let start = tokio::time::Instant::now();
        let error = wait_for_attachment_file(&path, "film.mov", 4, &Arc::default())
            .await
            .unwrap_err();
        assert_eq!(error.code, "artifact_too_large", "{error:?}");
        assert!(error.message.contains("5 bytes"), "{error:?}");
        assert!(start.elapsed() < ATTACHMENT_MISSING_POLL);
    }

    /// A path that never appears keeps today's refusal, raised after the wait
    /// so a concurrent write has a chance to land first. The paused clock
    /// advances through the polls without real sleeps.
    #[tokio::test]
    async fn missing_attachment_refuses_after_two_second_wait() {
        tokio::time::pause();
        let dir = prefrontal_core_store::ScratchDir::new("ask-attachment-missing");
        let unresolved = dir.join("never.md");
        let selector = unresolved.to_string_lossy().into_owned();
        let start = tokio::time::Instant::now();
        let waiting = tokio::spawn(async move {
            wait_for_attachment_file(&unresolved, &selector, NO_LIMIT, &Arc::default()).await
        });
        for _ in 0..25 {
            tokio::time::advance(std::time::Duration::from_millis(100)).await;
            tokio::task::yield_now().await;
        }
        let result = waiting
            .await
            .expect("waiter finishes once the clock passes the wait");
        let error = result.expect_err("a file that never appears is refused");
        assert!(error.message.contains("attachment path"), "{error:?}");
        assert!(error.message.contains("failed"), "{error:?}");
        assert!(
            start.elapsed() >= ATTACHMENT_MISSING_WAIT,
            "refusal waits about 2 s, elapsed {:?}",
            start.elapsed()
        );
    }

    /// A failure that is not a missing path refuses without waiting.
    #[tokio::test]
    async fn other_attachment_error_refuses_without_waiting() {
        let dir = prefrontal_core_store::ScratchDir::new("ask-attachment-other");
        let unresolved = dir.join("subdir");
        std::fs::create_dir(&unresolved).unwrap();
        let selector = unresolved.to_string_lossy().into_owned();
        assert!(attachment_not_found(&std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "missing"
        )));
        assert!(!attachment_not_found(&std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "denied"
        )));
        let start = std::time::Instant::now();
        let result =
            wait_for_attachment_file(&unresolved, &selector, NO_LIMIT, &Arc::default()).await;
        let elapsed = start.elapsed();
        let error = result.expect_err("reading a directory refuses at once");
        assert_eq!(error.code, "ask_attachment_not_regular");
        assert!(
            elapsed < std::time::Duration::from_millis(1000),
            "other errors refuse without the 2 s wait, elapsed {elapsed:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn ask_attachment_reads_accessible_files_in_protected_folders() {
        let dir = prefrontal_core_store::ScratchDir::new("ask-attachment-privacy");
        let home = dir.join("home");
        for folder in ["Downloads", "Desktop", "Documents", "Downloads-old"] {
            let folder = home.join(folder);
            std::fs::create_dir_all(&folder).unwrap();
            std::fs::write(folder.join("capture.ps1"), b"capture").unwrap();
        }
        let protected_read_pending = AtomicBool::new(false);
        for folder in ["Downloads", "Desktop", "Documents"] {
            let link = dir.join(format!("{folder}.xyz"));
            std::os::unix::fs::symlink(home.join(folder).join("capture.ps1"), &link).unwrap();
            assert!(matches!(
                read_attachment_file(
                    &link,
                    NO_LIMIT,
                    AttachmentLook::Last,
                    Some(&home),
                    &protected_read_pending,
                )
                .unwrap(),
                AttachmentFile::Copied { path, copy, .. }
                    if path == home.join(folder).join("capture.ps1").canonicalize().unwrap()
                        && contents(&copy) == b"capture"
            ));
            assert!(protected_read_pending.load(Ordering::Relaxed));
        }
        assert!(matches!(
            read_attachment_file(
                &home.join("Downloads-old/capture.ps1"),
                NO_LIMIT,
                AttachmentLook::Last,
                Some(&home),
                &protected_read_pending,
            ).unwrap(),
            AttachmentFile::Copied { copy, .. } if contents(&copy) == b"capture"
        ));
        assert!(!protected_read_pending.load(Ordering::Relaxed));
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn ask_attachment_deadline_names_a_stalled_protected_read() {
        let dir = prefrontal_core_store::ScratchDir::new("ask-attachment-privacy-wait");
        let home = dir.join("home");
        for (folder, code) in [
            ("Downloads", "ask_attachment_privacy_wait"),
            ("Downloads-old", "ask_attachment_timeout"),
        ] {
            let folder = home.join(folder);
            std::fs::create_dir_all(&folder).unwrap();
            let file = folder.join("capture.ps1");
            std::fs::write(&file, b"capture").unwrap();
            let link = folder.with_extension("xyz");
            std::os::unix::fs::symlink(&file, &link).unwrap();
            let outcome = ask_pre_record::AskPreRecord::new()
                .run(
                    async {
                        let pending = ask_pre_record::pending_protected_read().unwrap();
                        canonical_attachment_read_path(&link, Some(&home), &pending).unwrap();
                        // Simulate an open that has not returned after path resolution.
                        std::future::pending().await
                    },
                    std::future::pending(),
                )
                .await;
            let HandlerOutcome::Response(body) = outcome else {
                panic!("expected a typed tool result");
            };
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["errorCode"], code, "{body}");
        }
    }
}

//! `work prompt`, `wait`, `cancel`, `pause` and `resume`.

use super::*;
use prefrontal_core::ask::{store::AskStore, types::AskPurpose};
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core_module::worktree::{
    hydrate_follow_up_context_checked, task_checkout::launch_files::missing_files_notice,
    task_checkout_is_missing, FollowUpHydrationError, TaskWorktree,
};

/// The longest one `work wait` call waits. The call holds the runner's tool
/// request open while it waits, so it ends inside the reply bound core
/// declares for `work`; the head calls again to keep waiting.
const WAIT_MAX_MS: u64 = prefrontal_core_module::runner_head_tools::WORK_WAIT_MAX_MS;
const PROMPT_CHECKOUT_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

use prefrontal_core_module::parked_ask_prompt::{
    names_option, question_preview, unobserved_question_notice, OpenQuestion,
};

pub(super) async fn worker_control(work: &Work<'_>, action: &str) -> Result<String, ErrorBody> {
    let id = work.id.as_deref().unwrap_or_default();
    if id.starts_with("ct_") {
        let mut params = work.surface(vec![
            ("consultId", json!(id)),
            ("reason", opt(work.arg("reason"))),
        ]);
        params["idempotencyKey"] = json!(work.key);
        params["campaignOnly"] = json!(true);
        let op = if action == "pause" {
            Op::AthenaPause
        } else {
            Op::AthenaResume
        };
        let reply = work.call(op, params).await?;
        return Ok(reply["rendered_text"]
            .as_str()
            .unwrap_or("Core sent no description of the result; check the campaign with work show.")
            .to_owned());
    }
    let target = if id.starts_with("bg_") {
        Some(id.to_owned())
    } else {
        work.executions(id).await?.last().cloned()
    };
    let Some(target) = target else {
        return Err(refused(
            "not_found",
            format!("No execution found for {id}."),
        ));
    };
    let field = if action == "pause" {
        "reason"
    } else {
        "prompt"
    };
    let mut params = work.surface(vec![
        ("backgroundTaskId", json!(target)),
        (field, opt(work.arg(field))),
    ]);
    params["idempotencyKey"] = json!(work.key);
    let op = if action == "pause" {
        Op::ManagerPause
    } else {
        Op::ManagerResume
    };
    let reply = work.call(op, params).await?;
    if reply["ok"] == false {
        let code = reply["code"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or(format!("{action}_refused"));
        let message = reply["error"]
            .as_str()
            .or(reply["code"].as_str())
            .unwrap_or("")
            .to_owned();
        return Err(refused(&code, message));
    }
    Ok(reply["rendered_text"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| {
            format!(
                "{target}: {}.",
                if action == "pause" {
                    "pause requested"
                } else {
                    "resumed"
                }
            )
        }))
}

pub(super) async fn cancel(work: &Work<'_>) -> Result<String, ErrorBody> {
    let id = work.id.clone().unwrap_or_default();
    let session = work.session().to_owned();
    let reason = work
        .arg_str("reason")
        .or_else(|| work.arg_str("notes"))
        .map(str::trim)
        .filter(|reason| !reason.is_empty())
        .unwrap_or("Cancelled via work(cancel).");
    if let Some(research) = research_handle(&id).filter(|research| !research.starts_with("bg_")) {
        let reply = work
            .call(
                Op::GatherCancel,
                work.mutation(vec![
                    ("requestId", json!(format!("sk_{research}"))),
                    ("id", json!(id)),
                    ("callerSession", json!(session)),
                ]),
            )
            .await?;
        return Ok(match reply["state"].as_str() {
            Some("cancelled") => format!(
                "Cancelled research {id}: cancelled by {}.",
                reply["cancelledBy"].as_str().unwrap_or(&session)
            ),
            Some("already_terminal") => format!(
                "No-op: {id} is already terminal ({}).",
                reply["finalState"].as_str().unwrap_or("unknown")
            ),
            Some("not_found") => format!("Error: unknown sidekick research handle {id}."),
            _ => format!("Error: cancellation outcome for {id} is unknown; use work(show, id={id}) to check its final state."),
        });
    }
    let target = research_handle(&id)
        .map(str::to_owned)
        .unwrap_or(id.clone());
    let mut tasks: Vec<String> = Vec::new();
    let add = |tasks: &mut Vec<String>, task: String| {
        if !tasks.contains(&task) {
            tasks.push(task);
        }
    };
    let mut lines: Vec<String> = Vec::new();
    let mut view: Option<Value> = None;
    let mut canonical: Option<String> = None;
    if target.starts_with("bg_") {
        add(&mut tasks, target.clone());
    } else if target.starts_with("ct_") {
        view = work.campaign(&target).await?;
        let Some(campaign) = &view else {
            return Ok(format!("Error: no campaign {target}."));
        };
        canonical = campaign["campaign"]["epicId"].as_str().map(str::to_owned);
        // The controller task and campaign item can be terminal while the
        // consult row is still live; the consult cancellation decides whether
        // the consult itself is terminal and runs its normal teardown.
        match work
            .call(Op::AthenaCancel, work.mutation(vec![("consultId", json!(target))]))
            .await
        {
            Ok(reply) => match reply["state"].as_str() {
                Some("canceled") => {
                    lines.push(
                        prefrontal_base::athena_render::canceled_consult_with_result(&target, &reply)
                            .unwrap_or_else(|| format!("Cancelled consult {target}.")),
                    );
                    // The campaign can have created its work items after the view
                    // above was read. Their workers have to stop as well.
                    if canonical.is_none() {
                        view = work.campaign(&target).await?;
                        canonical = view
                            .as_ref()
                            .and_then(|campaign| campaign["campaign"]["epicId"].as_str())
                            .map(str::to_owned);
                    }
                }
                Some("cancel_recorded") => lines.push(format!("Cancellation recorded for consult {target}.")),
                Some("racing") => lines.push(prefrontal_base::athena_render::consult_not_canceled(&target)),
                Some("already_terminal") => {}
                // Missing workers is normal before mint, not evidence that the
                // consult finished; only an explicit outcome justifies a no-op.
                _ => lines.push(format!("Consult {target} cancellation outcome is unknown (reply: {reply}). Check athena(action=\"show\", consult_id=\"{target}\") before retrying.")),
            },
            Err(error) => lines.push(format!("Error: consult {target}: {}", error.message)),
        }
        let controller = work.task(&target).await?;
        let state = controller["taskState"]
            .as_str()
            .or(controller["statusSnapshot"].as_str())
            .or(controller["state"].as_str())
            .unwrap_or("");
        if controller["found"] != false && !TERMINAL_TASK_STATES.contains(&state) {
            add(&mut tasks, target.clone());
        }
    } else {
        canonical = work
            .item(&target)
            .await?
            .and_then(|item| item["id"].as_str().map(str::to_owned));
        let Some(item_id) = &canonical else {
            return Ok(format!("Error: unknown work item {target}."));
        };
        view = work.campaign(item_id).await?;
    }
    match (&canonical, &view) {
        (Some(item_id), Some(_)) => {
            let closure = work
                .call(
                    Op::WorkCancelCampaignItem,
                    work.mutation(vec![("itemID", json!(item_id))]),
                )
                .await?;
            let cancelled: Vec<String> = closure["cancelled"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|id| id.as_str().map(str::to_owned))
                .collect();
            let downstream_slices: Vec<_> = closure["recoverableDownstreamSlices"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            for item in cancelled.iter().filter(|item| {
                !downstream_slices.contains(&item.as_str())
                    && !item
                        .strip_suffix('v')
                        .is_some_and(|slice| downstream_slices.contains(&slice))
            }) {
                lines.push(format!("Cancelled item {item}."));
            }
            if let Some(line) = cancelled_downstream_slices_line(item_id, &downstream_slices) {
                lines.push(line);
            }
            let terminal = closure["alreadyTerminal"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|id| id.as_str().map(str::to_owned));
            for item in cancelled.clone().into_iter().chain(terminal) {
                if let Some(task) = current_execution(work, &item).await? {
                    add(&mut tasks, task);
                }
            }
        }
        (Some(item_id), None) => {
            if let Some(task) = current_execution(work, item_id).await? {
                add(&mut tasks, task);
            }
        }
        _ => {}
    }
    if tasks.is_empty() && lines.is_empty() {
        return Ok(if view.is_some() {
            format!("No-op: {id} is already terminal; no workers to stop.")
        } else {
            format!("Error: no execution found for {id}.")
        });
    }
    for task in tasks {
        // An item-wide cancel skips finalized executions. An exact execution id
        // can still request cleanup of an older execution of a closed item.
        let snapshot = match work.task(&task).await {
            Ok(snapshot) => snapshot,
            Err(error) => {
                lines.push(format!("Error: {task}: {}", error.message));
                continue;
            }
        };
        if snapshot["found"] == false || (target != task && !snapshot["finalizedAt"].is_null()) {
            lines.push(format!(
                "{task}: noop_already_terminal ({}).",
                snapshot["taskState"]
                    .as_str()
                    .or(snapshot["statusSnapshot"].as_str())
                    .unwrap_or("finalized")
            ));
            continue;
        }
        match work
            .call(
                Op::ManagerCancel,
                work.mutation(vec![
                    ("backgroundTaskId", json!(task)),
                    ("reason", json!(reason)),
                    ("outcome", json!("cancelled")),
                ]),
            )
            .await
        {
            Ok(value) if value["transition"] == "reclaim_scheduled" => {
                lines.push(format!("{task}: its work item is already closed, so its checkout is now scheduled for removal."));
            }
            Ok(value) if value["transition"] == "noop_already_terminal" => lines.push(format!(
                "{task}: noop_already_terminal ({}).",
                value["state"].as_str().unwrap_or("terminal")
            )),
            Ok(value) if value["ok"] == false => lines.push(format!(
                "Error: {task}: {}",
                value["error"]
                    .as_str()
                    .or(value["code"].as_str())
                    .unwrap_or("")
            )),
            Ok(value) if value["commandStop"] == "pending" => {
                lines.push(format!("{task}: cancelled. Its commands aren't confirmed stopped yet, and prefrontal keeps trying to stop them. Don't cancel again."))
            }
            Ok(value) => lines.push(format!(
                "{task}: {}.",
                if value["neverStarted"] == true {
                    "cancelled before starting"
                } else {
                    "stopped"
                }
            )),
            Err(error) => lines.push(format!("Error: {task}: {}", error.message)),
        }
    }
    Ok(lines.join("\n"))
}

fn cancelled_downstream_slices_line(slice: &str, ids: &[&str]) -> Option<String> {
    let count = ids.len();
    let (subject, object) = match count {
        0 => return None,
        1 => ("slice behind it was", "it"),
        _ => ("slices behind it were", "them"),
    };
    let mut list = ids[..count.min(10)].join(", ");
    if count > 10 {
        list.push_str(&format!(" and {} more", count - 10));
    }
    Some(format!("{count} {subject} cancelled with it: {list}. To bring {object} back, run this slice again with work(action=\"run\", id=\"{slice}\"), or, if its work was done elsewhere, settle it with merged_ref and notes. Both restore {object}."))
}

async fn current_execution(work: &Work<'_>, item_id: &str) -> Result<Option<String>, ErrorBody> {
    let value = work
        .call(Op::WorkExecutions, json!({"workItemID": item_id}))
        .await?;
    Ok(value.as_array().and_then(|ids| {
        // The store returns executions in oldest-first order.
        ids.iter()
            .rev()
            .find_map(|id| id.as_str().map(str::to_owned))
    }))
}

/// What a prompt to a parked ask did: answered or refused it (the text), or
/// left the question open for a steer, or named a permission ask it can't answer.
enum Parked {
    Text(String),
    OpenQuestion {
        question: OpenQuestion,
        /// The worker is still inside the call that asked.
        in_call: bool,
    },
    PermissionAsk(String),
    EndedAsk(String),
}

fn task_is_terminal(task: &Value) -> bool {
    task["taskState"]
        .as_str()
        .or_else(|| task["statusSnapshot"].as_str())
        .and_then(prefrontal_core::manager::task_state::parse_state_token)
        .is_some_and(|state| state.is_terminal())
}

fn prompt_after_ended_ask(
    work: &Work<'_>,
    target: &str,
    task: &Value,
    answers_only: bool,
    question: String,
) -> Result<Parked, ErrorBody> {
    // An ended call cannot receive an answer. Prompt text instead takes the
    // ordinary steer/follow-up path, whose admission rules still apply.
    if task_is_terminal(task)
        && (answers_only
            || !work
                .state
                .store
                .get_task(target)
                .map_err(|e| refused("store_error", e.to_string()))?
                .is_some_and(|task| task.can_follow_up()))
    {
        Ok(Parked::Text(
            "Not delivered: the call that asked this has ended, so the worker can't receive this answer. If it still needs it, include the answer when you steer or retry the worker.".into(),
        ))
    } else {
        Ok(Parked::EndedAsk(question))
    }
}

/// Route `prompt` or `answers` to the ask parked on `target`, if any.
///
/// `question_id` is the question's own id when the call named that. Only then
/// is text for a worker its answer: text to the worker's or the item's id is a
/// message, unless it starts with one of the offered options and the caller had
/// received or read the question before sending it.
async fn prompt_parked_ask(
    work: &Work<'_>,
    target: &str,
    question_id: Option<&str>,
    demand: Option<Value>,
) -> Result<Option<Parked>, ErrorBody> {
    let session = work.session().to_owned();
    let prompt = work.arg("prompt");
    let answers = work.arg("answers");
    if answers.is_some() {
        if prompt.is_some() {
            return Ok(Some(Parked::Text(
                "Error: work prompt takes answers or prompt, not both.".into(),
            )));
        }
        if target.starts_with("acc_") || target.starts_with("ct_") {
            return Ok(Some(Parked::Text(
                "Error: answers only applies to a worker form, not a permission ask or campaign."
                    .into(),
            )));
        }
    }
    if target.starts_with("acc_") {
        let answer = prompt
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        let reply = work
            .call(
                Op::ManagerPrompt,
                json!({"backgroundTaskId": target, "prompt": answer, "callerSession": session}),
            )
            .await?;
        return Ok(Some(Parked::Text(if reply["ok"] == true {
            let closed = prefrontal_core_module::session_notice::ENDED_SEAT_PERMISSION_MESSAGE;
            if reply["message"] == closed {
                closed.to_owned()
            } else {
                format!("Answered permission ask {target}.")
            }
        } else {
            format!(
                "Error: [{}] {}",
                reply["code"].as_str().unwrap_or("consent_answer_refused"),
                reply["error"]
                    .as_str()
                    .unwrap_or("Permission answer was refused.")
            )
        })));
    }
    if target.starts_with("ct_")
        || prefrontal_core_module::work_run_state::is_work_item_id(target)
        || is_campaign_question(work.state, target)?
    {
        let mut params = defined(vec![
            ("taskID", json!(target)),
            ("prompt", opt(prompt)),
            ("answers", opt(answers)),
            ("callerSession", json!(session)),
            ("promptReceivedAtMs", json!(work.now)),
        ]);
        if let Some(demand) = demand.as_ref().and_then(Value::as_object) {
            for (name, value) in demand {
                if !value.is_null() {
                    params[name] = value.clone();
                }
            }
        }
        let observed = super::ask_wake::observe_campaign_ask(work, target).await;
        let reply = work
            .call_with_observed_ask(Op::AskPromptCampaign, params, observed.as_ref())
            .await?;
        if reply["handled"] == true {
            if !reply["specStart"].is_null() {
                return Ok(Some(Parked::Text(render_athena_start(&reply["specStart"]))));
            }
            let text = reply["rendered_text"].as_str().ok_or_else(|| {
                refused(
                    "invalid_tool_result",
                    "ask.prompt_campaign omitted rendered_text",
                )
            })?;
            return Ok(Some(Parked::Text(text.to_owned())));
        }
        return Ok(None);
    }
    let ask = work
        .call(Op::AskGetActiveForTask, json!({"taskID": target}))
        .await?;
    let text = prompt
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let answers_question =
        question_id.is_some() || (ask["answerKind"] != "form" && names_option(&ask, &text));
    let ended = if ask.is_null() && (answers_question || answers.is_some()) {
        work.state
            .store
            .latest_ended_held_worker_question(target)
            .map_err(|e| refused("store_error", e.to_string()))?
    } else {
        None
    };
    if let Some(id) = question_id {
        if ask["requestID"] != id
            && ended
                .as_ref()
                .is_none_or(|(request_id, _)| request_id != id)
        {
            return Ok(Some(Parked::Text(format!(
                "Error: question {id} is closed, so nothing was sent. To send the worker a message, use its own id: work(action=\"prompt\", id=\"{target}\", prompt=\"<your message>\")."
            ))));
        }
    }
    if ask.is_null() {
        if !answers_question && answers.is_none() {
            return Ok(None);
        }
        if let Some((_, question)) = ended {
            let task = work.task(target).await?;
            let parked = prompt_after_ended_ask(work, target, &task, answers.is_some(), question)?;
            if answers.is_none() || matches!(parked, Parked::Text(_)) {
                return Ok(Some(parked));
            }
        }
        if answers.is_some() {
            return Ok(Some(Parked::Text(format!(
                "Error: no active worker form for {target}; answers were not sent as steering."
            ))));
        }
        return Ok(None);
    }
    let request_id = ask["requestID"].as_str().unwrap_or_default().to_owned();
    if answers.is_some() && ask["purpose"] == "tool_permission" {
        return Ok(Some(Parked::Text(format!(
            "Error: answers cannot answer tool-permission ask {request_id}; use its acc_ target."
        ))));
    }
    // Messages to a worker are instructions, not consent: permission
    // decisions use the ask's acc_ id, so changing the worker's plan can never
    // silently authorize a tool.
    if ask["purpose"] == "tool_permission" {
        return Ok(Some(Parked::PermissionAsk(request_id)));
    }
    let recipient = if ask["recipientKind"] == "parent_session" {
        ask["parentSessionID"].as_str()
    } else {
        ask["askerSessionID"].as_str()
    };
    // A held call belongs to its original run; seeing its question cannot make
    // it answerable after that run ends.
    let held = work
        .state
        .store
        .is_held_worker_ask(&request_id)
        .map_err(|e| refused("store_error", e.to_string()))?;
    let held_task = if held {
        let task = work.task(target).await?;
        let restarted = ask["askedAt"]
            .as_i64()
            .zip(task["startedAt"].as_i64())
            .is_some_and(|(asked, started)| asked < started);
        (restarted || task_is_terminal(&task)).then_some(task)
    } else {
        None
    };
    if !answers_question && answers.is_none() {
        // The question's call has ended, or it is someone else's to answer.
        if held_task.is_some() || recipient != Some(session.as_str()) {
            return Ok(None);
        }
        let in_call = work
            .state
            .store
            .task_has_unanswered_held_worker_ask(target)
            .map_err(|e| refused("store_error", e.to_string()))?;
        return Ok(Some(Parked::OpenQuestion {
            question: OpenQuestion::new(&ask),
            in_call,
        }));
    }
    if recipient != Some(session.as_str()) {
        return Ok(Some(Parked::Text(format!(
            "Error: ask {request_id} is addressed to session {}, not caller session {session}.",
            recipient.unwrap_or("unknown")
        ))));
    }
    let question = ask["question"].as_str().unwrap_or("");
    let persist = |answer: Value| {
        let mut params = json!({
            "requestID": request_id,
            "answeredBy": session,
            "callerHarness": work.route.harness,
            "callerSession": session,
            "expectedRevision": ask["revision"].as_i64().unwrap_or(1),
        });
        if answer.is_string() {
            params["answer"] = answer;
        } else {
            params["answers"] = answer;
        }
        work.call(Op::AskPersistAnswer, params)
    };
    if ask["answerKind"] == "form" {
        let Some(answers) = answers else {
            let ids: Vec<&str> = ask["rounds"]
                .as_array()
                .into_iter()
                .flatten()
                .flat_map(|round| round["questions"].as_array().into_iter().flatten())
                .filter_map(|question| question["id"].as_str())
                .collect();
            return Ok(Some(Parked::Text(format!("Error: form ask {request_id} requires answers keyed by question id: {}. Do not send prompt text.", ids.join(", ")))));
        };
        let persisted = persist(answers.clone()).await?;
        if persisted["ok"] != true {
            let errors = if persisted["errors"].is_null() {
                String::new()
            } else {
                format!(" {}", persisted["errors"])
            };
            let error = persisted["error"]
                .as_str()
                .map(|error| format!(": {error}"))
                .unwrap_or_default();
            return Ok(Some(Parked::Text(format!(
                "Error: could not answer form ask {request_id}: {}{error}{errors}.",
                persisted["code"].as_str().unwrap_or("")
            ))));
        }
        let title = ask["title"].as_str().unwrap_or(question);
        return Ok(Some(Parked::Text(format!(
            "Answered form ask {request_id}: {}.",
            question_preview(title)
        ))));
    }
    if answers.is_some() {
        return Ok(Some(Parked::Text(format!(
            "Error: ask {request_id} is a one-question ask; send prompt with that id, not answers."
        ))));
    }
    if let Some(task) = held_task {
        return Ok(Some(prompt_after_ended_ask(
            work,
            target,
            &task,
            false,
            question.to_owned(),
        )?));
    }
    if text.is_empty() {
        return Ok(Some(Parked::Text(format!(
            "Error: work prompt requires prompt to answer ask {request_id}: {}.",
            json!(question)
        ))));
    }
    // Only a caller who has read the question knows its id. Words that match an
    // option but went to the worker or its item can be a message written before
    // the question arrived, so they need the same proof as free text.
    if question_id.is_none() || !names_option(&ask, &text) {
        let read_target = work
            .item(target)
            .await?
            .and_then(|item| item["id"].as_str().map(str::to_owned))
            .unwrap_or_else(|| target.to_owned());
        if let Some(refusal) = unobserved_question_notice(&ask, &read_target, work.now) {
            let read_its_notice =
                question_id.is_some() && super::ask_wake::notice_on_its_way(work, &ask);
            if !read_its_notice && !super::ask_wake::observed_during_run(work, &ask).await {
                return Ok(Some(Parked::Text(refusal)));
            }
        }
    }
    let task = work.task(target).await?;
    let hydration_notice = hydrate_prompt_inputs(
        work,
        target,
        prompt_worktree(task["worktreeJson"].as_str())?,
        &text,
    )
    .await?;
    let persisted = persist(json!(text)).await?;
    if persisted["code"] == "held_call_ended" {
        let task = work.task(target).await?;
        return Ok(Some(prompt_after_ended_ask(
            work,
            target,
            &task,
            false,
            question.to_owned(),
        )?));
    }
    if persisted["ok"] != true {
        return Ok(Some(Parked::Text(format!(
            "Error: could not answer parked ask {request_id}: {}.",
            persisted["error"]
                .as_str()
                .or(persisted["code"].as_str())
                .unwrap_or("")
        ))));
    }
    let outcome = persisted["ownerLoopOutcome"]
        .as_str()
        .map(|outcome| format!(" {outcome}"))
        .unwrap_or_default();
    let rendered = format!(
        "Answered parked ask {request_id}: {}.{outcome}",
        question_preview(question)
    );
    let rendered = match hydration_notice {
        Some(notice) => format!("{rendered}\n{notice}"),
        None => rendered,
    };
    Ok(Some(Parked::Text(rendered)))
}

/// The worker whose question has the id `id`, or `None` when `id` names
/// something else. Permission and campaign asks keep their own targets.
pub(super) fn worker_question_task(
    state: &CoreState,
    id: &str,
) -> Result<Option<String>, ErrorBody> {
    if ["bg_", "ct_", "acc_"]
        .iter()
        .any(|prefix| id.starts_with(prefix))
        || prefrontal_core_module::work_run_state::is_work_item_id(id)
    {
        return Ok(None);
    }
    let ask = state
        .store
        .get(id)
        .map_err(|e| refused("store_error", e.to_string()))?;
    Ok(ask
        .filter(|ask| ask.purpose == AskPurpose::General)
        .and_then(|ask| ask.task_id)
        .filter(|task| task.starts_with("bg_")))
}

/// Whether `id` is a question that a campaign asked its owner.
pub(super) fn is_campaign_question(state: &CoreState, id: &str) -> Result<bool, ErrorBody> {
    prefrontal_core_module::manager_runtime::work_delivery_items::campaign_of_question(
        &state.store,
        id,
    )
    .map(|campaign| campaign.is_some())
    .map_err(|error| ErrorBody::new(error.code, error.message))
}

pub(super) async fn prompt(work: &Work<'_>) -> Result<String, ErrorBody> {
    let id = work.id.clone().unwrap_or_default();
    let demand = defined(vec![
        ("iq", opt(work.arg("iq"))),
        ("eq", opt(work.arg("eq"))),
        ("model", opt(work.arg("model"))),
    ]);
    let has_demand = demand.as_object().is_some_and(|demand| !demand.is_empty());
    if let Some(model) = work.arg("model") {
        let valid = model.as_str().is_some_and(|model| {
            model.split_once('/').is_some_and(|(provider, rest)| {
                !provider.is_empty()
                    && !provider.contains(|c: char| c.is_whitespace() || c == ':')
                    && !rest.is_empty()
                    && !rest.contains(char::is_whitespace)
            })
        });
        if !valid {
            return Err(refused(
                "invalid_model_pin",
                "model must be provider/model or provider/model:variant (reasoning tier).",
            ));
        }
    }
    if id.starts_with(prefrontal_core_store::worker_escape::ID_PREFIX) {
        // A worker's sandbox-escape request is answered only by the head its
        // question went to, and only with one of the three prefixed answers.
        if has_demand {
            return Ok(
                "Error: iq, eq and model don't apply to an escape request. Send only id and prompt.".into(),
            );
        }
        let head =
            prefrontal_base::notify::head_agent(&work.state.store, work.route.scope.as_ref()).ok();
        let prompt = work.arg("prompt").and_then(Value::as_str).unwrap_or("");
        return prefrontal_base::worker_escape::head::answer(
            &work.state.store,
            head.as_deref(),
            &id,
            prompt,
            work.now,
        )
        .map_err(|error| refused("store_error", error));
    }
    if has_demand && (id.starts_with("bg_") || id.starts_with("ct_") || id.starts_with("acc_")) {
        return Ok("Error: demand overrides require an unstarted campaign slice id; after dispatch use work(action=\"run\", id=\"<slice id>\") for the existing retry path.".into());
    }
    let campaign_question = is_campaign_question(work.state, &id)?;
    if has_demand && campaign_question {
        return Ok(format!(
            "Error: demand overrides require an unstarted campaign slice; {id} was not amended."
        ));
    }
    if id.starts_with("acc_") || campaign_question {
        return Ok(match prompt_parked_ask(work, &id, None, None).await? {
            Some(Parked::Text(text)) => text,
            _ => String::new(),
        });
    }
    let question_task = worker_question_task(work.state, &id)?;
    let question_id = question_task.is_some().then_some(id.as_str());
    if question_id.is_none() && !id.starts_with("bg_") && !id.starts_with("ct_") {
        if let Some(slice) = work
            .item(&id)
            .await?
            .and_then(|item| item["id"].as_str().map(str::to_owned))
        {
            let held =
                prompt_parked_ask(work, &slice, None, has_demand.then(|| demand.clone())).await?;
            if let Some(Parked::Text(text)) = held {
                return Ok(text);
            }
        }
    }
    if has_demand {
        return Ok(format!(
            "Error: demand overrides require an unstarted campaign slice; {id} was not amended."
        ));
    }
    let target = if question_task.is_some() {
        question_task.clone()
    } else if id.starts_with("bg_") || id.starts_with("ct_") {
        Some(id.clone())
    } else {
        work.executions(&id).await?.last().cloned()
    };
    let Some(target) = target else {
        return Ok(format!("Error: no execution found for {id}."));
    };
    let parked = prompt_parked_ask(work, &target, question_id, None).await?;
    if let Some(Parked::Text(text)) = parked {
        return Ok(text);
    }
    // A dead call stays closed even when its answer is carried in a steer.
    let ended_question = match &parked {
        Some(Parked::EndedAsk(question)) => Some(question.as_str()),
        _ => None,
    };
    let reply = steer(work, &target, ended_question).await?;
    Ok(match parked {
        Some(Parked::PermissionAsk(ask)) if !reply.starts_with("Error:") => {
            format!("{reply}\nPermission ask {ask} remains open; this prompt did not answer it.")
        }
        Some(Parked::OpenQuestion { question, in_call }) => {
            let sent = work
                .arg_str("prompt")
                .is_some_and(|text| !text.trim().is_empty())
                && !reply.starts_with("Error:");
            if sent {
                format!("{}\n{reply}", question.sent(in_call))
            } else {
                format!("{reply}\n{}", question.still_open())
            }
        }
        _ => reply,
    })
}

pub(super) fn keep_named_prompt_execution(
    work: &Work<'_>,
    target: &str,
) -> Result<bool, ErrorBody> {
    let store = &work.state.store;
    let Some(status) = store
        .task_prompt_status(target)
        .map_err(prompt_store_error)?
    else {
        return Ok(false);
    };
    let state = status.task_state.as_deref();
    if !status.finalized && state.is_some_and(|s| !TERMINAL_TASK_STATES.contains(&s)) {
        return Ok(true);
    }
    // An open pause keeps a terminal execution addressable until the owner
    // resumes it or the task is finalized.
    if store.is_task_paused(target).unwrap_or(false) {
        return Ok(true);
    }
    // A live execution already won above. Only the remaining states that can
    // carry an account-limit marker need a progress read.
    if state.is_some_and(prefrontal_base::state_token::is_terminal_stored_state) {
        return Ok(false);
    }
    use prefrontal_base::task_lifecycle::runner_wait::account_limit_from_progress;
    let progress = store.task_progress(target).map_err(prompt_store_error)?;
    Ok(progress.is_some_and(|progress| {
        account_limit_from_progress(state, progress.progress_json.as_deref()).is_some()
    }))
}

fn prompt_store_error(error: prefrontal_core_store::CoreStoreError) -> ErrorBody {
    ErrorBody::new("store_error", error.to_string())
}

async fn prompt_task_input(
    work: &Work<'_>,
    target: &str,
) -> Result<Option<prefrontal_core_store::TaskPromptInput>, ErrorBody> {
    let input = work
        .state
        .store
        .task_prompt_input(target)
        .map_err(prompt_store_error)?;
    if input.is_some() || !target.starts_with("ct_") {
        return Ok(input);
    }
    // A campaign can ask for clarification without launching a background task.
    // Keep the synthetic task view that manager.get_task provides in that case.
    let task = work.task(target).await?;
    Ok((!task.is_null() && task["found"] != false).then(|| {
        prefrontal_core_store::TaskPromptInput {
            parent_session_id: task["parentSessionId"].as_str().map(str::to_owned),
            parent_message_id: task["parentMessageId"].as_str().map(str::to_owned),
            description: task["description"].as_str().map(str::to_owned),
            worktree_json: task["worktreeJson"].as_str().map(str::to_owned),
        }
    }))
}

async fn prompt_receipt(work: &Work<'_>, target: &str) -> (String, bool) {
    match work.state.store.task_prompt_status(target) {
        Ok(Some(status)) => (
            task_status(status.task_state.as_deref(), Some(&status.status_snapshot)).to_owned(),
            status.has_session,
        ),
        Ok(None) if target.starts_with("ct_") => {
            let task = work.task(target).await.unwrap_or(Value::Null);
            (
                task_status(task["taskState"].as_str(), task["statusSnapshot"].as_str()).to_owned(),
                task["sessionId"].as_str().is_some_and(|s| !s.is_empty()),
            )
        }
        _ => ("pending".to_owned(), false),
    }
}

/// Steer, resume or follow up the execution `target` with the prompt text.
async fn steer(
    work: &Work<'_>,
    target: &str,
    ended_question: Option<&str>,
) -> Result<String, ErrorBody> {
    let session = work.session();
    let Some(task) = prompt_task_input(work, target).await? else {
        return Ok(format!(
            "Error: no Fonso background task found for task_id={target}."
        ));
    };
    if task.parent_session_id.as_deref() != Some(session) {
        return Ok(format!(
            "Error: background task {target} is not visible from the current session."
        ));
    }
    let supplied = work
        .arg_str("prompt")
        .filter(|text| !text.trim().is_empty());
    let text = match supplied {
        Some(text) => text.to_owned(),
        None => {
            work.module_text(
                Op::WorkRenderPrompt,
                json!({"view": "continuation", "description": task.description}),
            )
            .await?
        }
    };
    // Named input copy precedes manager.prompt, which normally restores a missing
    // checkout during readiness. Restore it first so that copy has a destination.
    let mut worktree = prompt_worktree(task.worktree_json.as_deref())?;
    if target.starts_with("bg_")
        && worktree
            .as_ref()
            .is_some_and(|tree| !tree.pending_create && task_checkout_is_missing(&tree.path))
    {
        crate::authority::require_work_owner(
            work.state,
            Some(work.route),
            prefrontal_core_store::WorkControlTarget::Task(target),
        )?;
        let restored = prefrontal_core_module::call_keepalive::with_work_sender(
            work.keepalive.clone(),
            heap_future(|| {
                work.state.manager.prepare_missing_prompt_checkout_admitted(
                    target,
                    session,
                    std::time::Instant::now() + PROMPT_CHECKOUT_WAIT,
                )
            }),
        )
        .await
        .map_err(|error| refused(error.code, error.message))?;
        worktree = prompt_worktree(Some(&restored))?;
    }
    let checkout = worktree.clone();
    let hydration_notice = hydrate_prompt_inputs(work, target, worktree, &text).await?;
    // Sending the message takes these files off the task's record.
    let missing_files = checkout.as_ref().and_then(missing_files_notice);
    let framed_answer = ended_question.zip(supplied).map(|(question, answer)| {
        let line = question.trim().lines().next().unwrap_or_default();
        let question = question_preview(line);
        format!("Your head's answer to your question {question}. That question's call ended before the answer came, so it arrives as this message:\n\n{answer}")
    });
    if supplied.is_some() {
        // A retry of this item starts a new session and gets this text from here. The
        // record of the send makes the draft count, so a draft that can't be kept has
        // to stop the prompt: it would reach this worker and be missing from the next.
        work.state
            .store
            .draft_worker_prompt(
                target,
                &work.key,
                framed_answer.as_deref().unwrap_or(&text),
                work.now,
            )
            .map_err(prompt_store_error)?;
    }
    let reply = work
        .call(
            Op::ManagerPrompt,
            defined(vec![
                ("backgroundTaskId", json!(target)),
                ("prompt", json!(framed_answer.as_deref().unwrap_or(&text))),
                ("parentSessionId", json!(session)),
                ("parentMessageId", json!(task.parent_message_id)),
                ("parentToolCallID", json!(work.key)),
                ("idempotencyKey", json!(work.key)),
                ("instructionSupplied", json!(supplied.is_some())),
                // Parked questions are answered through the ask lookup before
                // this runs, so a prompt here only ever steers the task.
                ("steerOnly", json!(true)),
            ]),
        )
        .await?;
    if reply["ok"] == false {
        let code = reply["code"].as_str().unwrap_or("prompt_refused");
        let message = reply["error"]
            .as_str()
            .or(reply["message"].as_str())
            .unwrap_or(code)
            .to_owned();
        if matches!(
            code,
            "execution_never_started" | prefrontal_base::worktree_runtime::CHECKOUT_REMOVED
        ) {
            return Err(refused(code, message));
        }
        if code == "requeue_drops_instruction" {
            return Ok(message);
        }
        return Ok(format!("Error: {message}"));
    }
    let (status, has_session) = prompt_receipt(work, target).await;
    let mut view = json!({
        "view": "prompted",
        "task_id": target,
        "action": reply["action"],
        "status": status,
        "has_session": has_session,
    });
    for field in [
        "state",
        "delivery",
        "runId",
        "deliveryRef",
        "heldCalls",
        "model",
        "position",
        "accountWait",
        // A pending steer's receipt is the note plus the next try; see `work.render_prompt`.
        "note",
        "retryAtMs",
    ] {
        if !reply[field].is_null() {
            view[field] = reply[field].clone();
        }
    }
    let rendered = work.module_text(Op::WorkRenderPrompt, view).await?;
    let mut rendered = match hydration_notice {
        Some(notice) => format!("{rendered}\n{notice}"),
        None => rendered,
    };
    if let Some(notice) = missing_files {
        rendered.push_str(&format!("\n{notice}"));
    }
    if framed_answer.is_some() {
        rendered.push_str("\nThe worker's earlier question ended unanswered: its call is gone. This text was sent as a new message that names the question it answers.");
    }
    Ok(rendered)
}

async fn hydrate_prompt_inputs(
    work: &Work<'_>,
    target: &str,
    worktree: Option<TaskWorktree>,
    text: &str,
) -> Result<Option<String>, ErrorBody> {
    let Some(worktree) = worktree else {
        return Ok(None);
    };
    let result = match copy_prompt_inputs(work, worktree, text).await {
        Err(FollowUpHydrationError::CheckoutPending) => {
            let ready = wait_for_prompt_checkout(work, target).await?;
            copy_prompt_inputs(work, ready, text).await
        }
        result => result,
    };
    result.map_err(|error| match error {
        FollowUpHydrationError::CheckoutPending => prompt_checkout_not_ready(),
        FollowUpHydrationError::Cancelled => refused(
            "turn_stopped",
            "The prompt was cancelled before it was delivered. Nothing was sent.",
        ),
        FollowUpHydrationError::Failed(message) => {
            refused("worktree_hydration_context_failed", message)
        }
    })
}

fn prompt_worktree(raw: Option<&str>) -> Result<Option<TaskWorktree>, ErrorBody> {
    raw.map(serde_json::from_str)
        .transpose()
        .map_err(|error| refused("worktree_hydration_context_failed", error.to_string()))
}

async fn copy_prompt_inputs(
    work: &Work<'_>,
    worktree: TaskWorktree,
    text: &str,
) -> Result<Option<String>, FollowUpHydrationError> {
    let text = text.to_owned();
    let keepalive = work.keepalive.clone();
    let (stop, stopped) = tokio::sync::watch::channel(());
    let runtime = tokio::runtime::Handle::current();
    let result = tokio::task::spawn_blocking(move || {
        let check = prefrontal_core_module::call_keepalive::blocking_checkpoints(
            stopped, runtime, keepalive,
        );
        hydrate_follow_up_context_checked(&worktree, &text, check)
    })
    .await;
    drop(stop);
    result.map_err(|error| FollowUpHydrationError::Failed(error.to_string()))?
}

async fn wait_for_prompt_checkout(
    work: &Work<'_>,
    target: &str,
) -> Result<TaskWorktree, ErrorBody> {
    // Subscribe before re-reading: launch may have committed the checkout while
    // the input selector was running. Only the fresh task's checkout is usable.
    let changed = Arc::new(tokio::sync::Notify::new());
    let commits = work
        .state
        .store
        .change_feed()
        .subscribe(Some(&["manager_task"]));
    let wake = Arc::clone(&changed);
    commits.set_waker(Arc::new(move || wake.notify_one()));
    tokio::time::timeout(PROMPT_CHECKOUT_WAIT, async {
        loop {
            let task = prompt_task_input(work, target)
                .await?
                .filter(|task| task.parent_session_id.as_deref() == Some(work.session()))
                .ok_or_else(prompt_checkout_not_ready)?;
            let worktree = prompt_worktree(task.worktree_json.as_deref())?
                .ok_or_else(prompt_checkout_not_ready)?;
            if !worktree.pending_create {
                return Ok(worktree);
            }
            changed.notified().await;
        }
    })
    .await
    .map_err(|_| prompt_checkout_not_ready())?
}

fn prompt_checkout_not_ready() -> ErrorBody {
    refused(
        "worktree_not_ready",
        "The worker's checkout is still being created, so the files your prompt names couldn't be copied into it yet. Nothing was delivered or stored. Send the prompt again in a few seconds.",
    ).with_detail(json!({
        "retryable": true,
        "delivered": false,
        "stored": false,
    }))
}

pub(super) async fn wait(work: &Work<'_>) -> Result<String, ErrorBody> {
    let timeout = work
        .arg("timeout_ms")
        .and_then(Value::as_f64)
        .map(|ms| ms as u64)
        .map_or(WAIT_MAX_MS, |ms| ms.min(WAIT_MAX_MS));
    let timeout = prefrontal_core_module::tool_wait_budget::remaining(
        std::time::Duration::from_millis(timeout),
    )
    .as_millis() as u64;
    let window = WaitWindow {
        timestamp: now_ms() as i64,
        started: tokio::time::Instant::now(),
        timeout,
        pulse: tokio::sync::Mutex::new(prefrontal_core_module::call_keepalive::Checkpoints::new(
            work.keepalive.as_deref(),
        )),
    };
    if work.ids.is_empty() {
        let value = work
            .call(
                Op::ManagerListTasksForParent,
                json!({"parentSessionId": work.session(), "status": "active"}),
            )
            .await?;
        let list = value.get("tasks").unwrap_or(&value);
        let tasks: Vec<String> = list
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|task| {
                task["backgroundTaskId"]
                    .as_str()
                    .or(task["id"].as_str())
                    .map(str::to_owned)
            })
            .collect();
        if tasks.is_empty() {
            return Ok("Error: no executions found for the provided work IDs.".into());
        }
        return wait_for(work, tasks, &window).await;
    }
    let window = &window;
    let blocks = futures_util::future::try_join_all(work.ids.iter().map(|requested| async move {
        let tasks = match research_handle(requested) {
            // Detached research is read through gather.wait_status; a managed
            // research execution uses the worker task.
            Some(research) if research.starts_with("bg_") => vec![research.to_owned()],
            Some(research) if requested.starts_with("sk_") => vec![format!("wi_sk_{research}")],
            Some(_) => vec![requested.clone()],
            None if requested.starts_with("bg_") => vec![requested.clone()],
            None => work.executions(requested).await?,
        };
        if tasks.is_empty() {
            return Err(refused(
                "work_wait_not_found",
                format!("No execution found for {requested}."),
            ));
        }
        Ok(format!(
            "{requested}:\n{}",
            wait_for(work, tasks, window).await?
        ))
    }))
    .await;
    match blocks {
        Ok(blocks) => Ok(blocks.join("\n\n")),
        Err(error) if error.code == "work_wait_not_found" => {
            Ok(format!("Error: {}", error.message))
        }
        Err(error) => Err(error),
    }
}

struct WaitWindow<'a> {
    timestamp: i64,
    started: tokio::time::Instant,
    timeout: u64,
    pulse: tokio::sync::Mutex<prefrontal_core_module::call_keepalive::Checkpoints<'a>>,
}

/// What an earlier poll learned about one running task: the columns its wait
/// decision reads, and the visibility fact built from its full record.
struct HeldFact {
    token: prefrontal_core_store::TaskWaitToken,
    fact: Value,
}

/// One visibility fact per id, as the wait renderer reads them, and whether
/// any of them was reused from an earlier poll. A running task whose
/// [`prefrontal_core_store::TaskWaitToken`] is unchanged since that poll keeps
/// its earlier fact, because a fresh read would only refresh details such as
/// progress, which no decision to keep waiting reads. `fresh` reads every
/// record again.
async fn visibility(
    work: &Work<'_>,
    ids: &[String],
    held: &mut HashMap<String, HeldFact>,
    fresh: bool,
) -> Result<(Vec<Value>, bool), ErrorBody> {
    let mut facts = Vec::new();
    let mut reused = false;
    for id in ids {
        if let Some(research) = research_handle(id) {
            facts.push(
                work.call(
                    Op::GatherWaitStatus,
                    json!({"requestId": format!("sk_{research}"), "id": id, "callerSession": work.session()}),
                )
                .await?,
            );
            continue;
        }
        // Read the token before the record: a change landing between the two
        // then shows up as a token change on the next poll.
        let token = work.state.store.task_wait_token(id).ok().flatten();
        if let (false, Some(token), Some(earlier)) = (fresh, &token, held.get(id)) {
            if *token == earlier.token {
                facts.push(earlier.fact.clone());
                reused = true;
                continue;
            }
        }
        held.remove(id);
        let task = work.task(id).await?;
        if task.is_null() || task["found"] == false {
            facts.push(json!({"id": id, "kind": "not_found", "message": format!("No Fonso background task found for task_id={id}.")}));
        } else if task["parentSessionId"].as_str() != Some(work.session()) {
            facts.push(json!({"id": id, "kind": "forbidden", "message": format!("Error: background task {id} is not visible from the current session.")}));
        } else {
            let detached = task["taskState"]
                .as_str()
                .is_some_and(|state| state.starts_with("detached"));
            let source = if detached { "detached" } else { "live" };
            let fact =
                json!({"id": id, "kind": "visible", "source": source, "task": task_view(&task)});
            // A detached task's resume decision also reads whether it awaits
            // its parent, which the token doesn't cover, so it is read every poll.
            if let (false, Some(token)) = (detached, token) {
                held.insert(
                    id.clone(),
                    HeldFact {
                        token,
                        fact: fact.clone(),
                    },
                );
            }
            facts.push(fact);
        }
    }
    Ok((facts, reused))
}

async fn render_wait(
    work: &Work<'_>,
    ids: &[String],
    window: &WaitWindow<'_>,
    continuation: Option<&Value>,
    visible: Vec<Value>,
) -> Result<(i64, Value), ErrorBody> {
    let elapsed = window.started.elapsed().as_millis() as i64;
    let mut input = json!({
        "task_ids": ids,
        "timeout_ms": window.timeout,
        "wait_started_at_ms": window.timestamp,
        "now_ms": window.timestamp + elapsed,
        "visible": visible,
    });
    if !work.ids.is_empty() {
        input["result_count"] = json!(work.ids.len());
        input["result_frame_bytes"] =
            json!(work.ids.iter().map(|id| id.len() + 2).sum::<usize>() + 2 * (work.ids.len() - 1));
        input["result_frame_lines"] = json!(
            work.ids
                .iter()
                .map(|id| { prefrontal_base::tool_result_pages::text_lines(&format!("{id}:\n")) })
                .sum::<usize>()
                + 2 * (work.ids.len() - 1)
        );
    }
    if let Some(continuation) = continuation {
        input["continuation"] = continuation.clone();
    }
    Ok((elapsed, work.call(Op::WorkRenderWait, input).await?))
}

async fn wait_for(
    work: &Work<'_>,
    ids: Vec<String>,
    window: &WaitWindow<'_>,
) -> Result<String, ErrorBody> {
    let mut continuation: Option<Value> = None;
    let mut held = HashMap::new();
    loop {
        let (visible, reused) = visibility(work, &ids, &mut held, false).await?;
        let (mut elapsed, mut reply) =
            render_wait(work, &ids, window, continuation.as_ref(), visible).await?;
        if reused && reply["rendered_text"].is_string() {
            // The reply shows each task's details, such as its progress, which
            // a reused fact may hold from an earlier poll. Render it from fresh
            // records instead.
            let (visible, _) = visibility(work, &ids, &mut held, true).await?;
            (elapsed, reply) =
                render_wait(work, &ids, window, continuation.as_ref(), visible).await?;
        }
        if let Some(text) = reply["rendered_text"].as_str() {
            return Ok(text.to_owned());
        }
        if elapsed >= window.timeout as i64 {
            return Err(refused(
                "work_wait_incomplete",
                "The wait reached its deadline before the work finished. It hasn't finished yet; wait again.",
            ));
        }
        let wait_ms = reply["wait_for_ms"]
            .as_f64()
            .filter(|ms| ms.is_finite())
            .map_or(1_000, |ms| ms.max(1.0) as u64);
        if !reply["continuation"].is_null() {
            continuation = Some(reply["continuation"].clone());
        }
        let now = tokio::time::Instant::now();
        let deadline = window.started + std::time::Duration::from_millis(window.timeout);
        let wake = {
            let mut pulse = window.pulse.lock().await;
            pulse
                .checked()
                .await
                .map_err(|_| refused("turn_stopped", "The wait was cancelled."))?;
            pulse.wake_by((now + std::time::Duration::from_millis(wait_ms)).min(deadline))
        };
        tokio::time::sleep_until(wake).await;
    }
}

pub(super) use crate::runner_head_tool_runtime::athena::render_athena_start;

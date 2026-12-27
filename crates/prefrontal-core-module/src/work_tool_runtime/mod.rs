//! The `work` head tool, served by core in full.
//!
//! A head hosted by an llm-runner has no TypeScript plugin, so core runs every
//! `work` action itself: the runner calls core's tool provider under the head's
//! scope, and [`execute`] runs the call as that head's agent and native session.
//! Reads (`show`, `list`) share the executor codemode programs use; every other
//! action is here. Each one calls the same core operations the OpenCode
//! plugin's `work` tool calls, and replies with the same text.

use std::collections::HashMap;
use std::sync::Mutex;

use super::*;
use prefrontal_base::heap_future::heap_future;
use prefrontal_core_module::call_keepalive::Keepalive;
use subc_protocol::ErrorBody;

use crate::codemode_head_runtime::ProgramReply;
use crate::operations::Op;

pub(super) mod ask_wake;
mod control;
mod review;
mod run;
#[cfg(test)]
mod tests;

/// Every `work` action, in the order the tool contract lists them.
pub(super) const ACTIONS: &[&str] = &[
    "run",
    "prompt",
    "wait",
    "cancel",
    "pause",
    "resume",
    "show",
    "list",
    "settle",
    "reject",
    "discard",
    "restamp",
    "rescore",
    "spec",
    "stamp",
    "integrate",
    "unblock",
];

/// The parameters each action accepts, besides `action`.
fn action_parameters(action: &str) -> &'static [&'static str] {
    match action {
        "run" => &[
            "id",
            "prompt",
            "title",
            "iq",
            "eq",
            "model",
            "service_tier",
            "base",
            "root",
            "file_fence",
            "attach",
            "allow_paths",
            "retry_refused_provider",
            "continue_from",
        ],
        "prompt" => &["id", "prompt", "answers", "iq", "eq", "model"],
        "wait" => &["id", "timeout_ms"],
        "cancel" => &["id", "reason", "notes"],
        "pause" => &["id", "reason"],
        "resume" => &["id", "prompt"],
        "show" => &[
            "id",
            "delivery",
            "range",
            "paths",
            "transcript",
            "transcript_filter",
            "transcript_message",
            "offset",
        ],
        "list" => &["id", "waiting", "all", "after"],
        "settle" => &[
            "id",
            "score",
            "merged_ref",
            "notes",
            "replaced_by",
            "left_out",
            "merged_with_changes",
            "comparison",
            "unintegrated",
            "unscored",
        ],
        "reject" => &["id", "score", "notes", "iq", "eq"],
        "discard" => &["id", "notes"],
        "restamp" => &[
            "id",
            "root",
            "commit_map",
            "merged_ref",
            "notes",
            "unintegrated",
            "left_out",
            "merged_with_changes",
            "comparison",
        ],
        "rescore" => &["id", "score", "notes"],
        "stamp" => &["id", "merged_ref"],
        "spec" => &["id", "draft", "prompt", "prompt_file"],
        "integrate" => &["id", "integration_ref"],
        "unblock" => &["id"],
        _ => &[],
    }
}

#[cfg(test)]
mod service_tier_tests {
    use super::*;

    #[test]
    fn service_tier_head_schema_and_runtime_accept_only_run() {
        assert!(action_parameters("run").contains(&"service_tier"));
        assert!(!action_parameters("prompt").contains(&"service_tier"));
        let contracts: Value =
            serde_json::from_str(include_str!("../../generated/head-tool-contracts.json")).unwrap();
        let work = contracts
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "work")
            .unwrap();
        assert_eq!(
            work["wireSchema"]["properties"]["service_tier"]["enum"],
            json!(["standard", "fast", "ultrafast"])
        );
        assert_eq!(work["wireSchema"]["properties"]["service_tier"]["description"], "run: standard, fast or ultrafast, only when the user asks; faster tiers use quota several times faster");
    }
}

/// Actions that resolve their `id` to the canonical work item before running.
const TARGET_RESOLUTION_ACTIONS: &[&str] =
    &["prompt", "run", "show", "settle", "cancel", "unblock"];

#[cfg(test)]
mod restamp_tests {
    #[test]
    fn restamp_accepts_left_out_with_or_without_hand_merged_paths() {
        for merged in [None, Some(serde_json::json!(["shared.rs"]))] {
            let mut args = serde_json::json!({
                "action": "restamp", "id": "wi_item", "merged_ref": "main",
                "notes": "omitted vectors", "left_out": ["fixtures/vectors/"],
            });
            if let Some(merged) = merged {
                args["merged_with_changes"] = merged;
            }
            assert!(
                super::validate(&mut args, "restamp", Some("wi_item"), &["wi_item".into()])
                    .is_none()
            );
            args["left_out"] = serde_json::json!(false);
            assert_eq!(
                super::validate(&mut args, "restamp", Some("wi_item"), &["wi_item".into()])
                    .as_deref(),
                Some("Error: left_out must be a list of strings.")
            );
        }
    }

    #[test]
    fn restamp_accepts_campaign_ids_and_existing_acceptance_parameters() {
        let mut args = serde_json::json!({
            "action": "restamp", "id": "ct_campaign", "merged_ref": "main", "notes": "squashed",
        });
        assert!(super::validate(
            &mut args,
            "restamp",
            Some("ct_campaign"),
            &["ct_campaign".into()]
        )
        .is_none());
        assert_eq!(
            super::action_parameters("restamp"),
            &[
                "id",
                "root",
                "commit_map",
                "merged_ref",
                "notes",
                "unintegrated",
                "left_out",
                "merged_with_changes",
                "comparison"
            ]
        );
    }
}
/// Task states after which an execution can no longer take a prompt of its own.
pub(super) const TERMINAL_TASK_STATES: &[&str] = &[
    "completed",
    "error",
    "cancelled",
    "interrupt",
    "failed",
    "done",
];

#[cfg(test)]
pub(super) type CallStub =
    Box<dyn Fn(&str, Value) -> Option<Result<Value, ErrorBody>> + Send + Sync>;

/// One `work` call: the caller, its arguments and the reads shared between
/// target resolution and the action, so an alias and its canonical id see the
/// same item snapshot within the call.
pub(super) struct Work<'a> {
    pub state: &'a Arc<CoreState>,
    pub route: &'a RouteContext,
    pub args: &'a Value,
    pub id: Option<String>,
    pub ids: Vec<String>,
    /// The mutation idempotency key: stable for one tool call, so a runner's
    /// resend of the same call reaches the same outcome.
    pub key: String,
    pub now: i64,
    ask_wake_probe: Option<ask_wake::Probe<'a>>,
    keepalive: Option<Arc<dyn Keepalive>>,
    items: Mutex<HashMap<String, Option<Value>>>,
    misses: Mutex<HashMap<String, String>>,
    #[cfg(test)]
    call_stub: Option<CallStub>,
}

impl<'a> Work<'a> {
    pub fn session(&self) -> &str {
        &self.route.session
    }

    pub fn directory(&self) -> String {
        self.route
            .caller_project_from_stamp_or_unstamped_route()
            .folder
            .map(|folder| folder.to_string_lossy().into_owned())
            .unwrap_or_default()
    }

    pub fn arg(&self, name: &str) -> Option<&Value> {
        self.args.get(name).filter(|value| !value.is_null())
    }

    pub fn arg_str(&self, name: &str) -> Option<&str> {
        self.arg(name).and_then(Value::as_str)
    }

    /// Call a core operation as this head, on whichever surface serves it.
    pub async fn call(&self, op: Op, params: Value) -> Result<Value, ErrorBody> {
        self.call_with_observed_ask(op, params, None).await
    }

    async fn call_with_observed_ask(
        &self,
        op: Op,
        params: Value,
        observed: Option<&ask_wake::ObservedAskWake>,
    ) -> Result<Value, ErrorBody> {
        #[cfg(test)]
        if let Some(stub) = &self.call_stub {
            if let Some(reply) = stub(op.row().name, params.clone()) {
                return reply;
            }
        }
        #[cfg(test)]
        assert!(
            !self.state.store.writer_is_held_for_test(),
            "work routing call {} ran inside the store writer",
            op.row().name
        );
        // Work actions can have several nested dispatches. Keep their futures
        // out of the stack frames that also poll the keepalive scope.
        let dispatch = heap_future(|| {
            crate::dispatch::core_op_with_observed_ask(self.state, self.route, op, params, observed)
        });
        let result = if matches!(
            op,
            Op::ManagerLaunch
                | Op::ManagerPrompt
                | Op::AthenaConsult
                | Op::WorkSettle
                | Op::WorkRestamp
                | Op::WorkIntegrate
        ) {
            prefrontal_core_module::call_keepalive::with_work_sender(
                self.keepalive.clone(),
                dispatch,
            )
            .await
        } else {
            dispatch.await
        };
        if let Ok(value) = &result {
            prefrontal_core_module::forwarding_provider::tool_display::note_work(value);
        }
        result
    }

    /// `entries` plus the caller's session and directory.
    pub fn surface(&self, entries: Vec<(&str, Value)>) -> Value {
        let mut params = defined(entries);
        params["callerSessionID"] = json!(self.session());
        params["callerDirectory"] = json!(self.directory());
        params
    }

    /// `entries` plus this call's idempotency key.
    pub fn mutation(&self, entries: Vec<(&str, Value)>) -> Value {
        let mut params = defined(entries);
        params["idempotencyKey"] = json!(self.key);
        params
    }

    /// Call an operation that renders its own reply text.
    pub async fn module_text(&self, op: Op, params: Value) -> Result<String, ErrorBody> {
        let reply = self.call(op, params).await?;
        reply["rendered_text"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| {
                ErrorBody::new(
                    "invalid_tool_result",
                    format!("{} did not return rendered_text", op.row().name),
                )
            })
    }

    /// A campaign's view, or `None` when `target` is not a campaign this head owns.
    pub async fn campaign(&self, target: &str) -> Result<Option<Value>, ErrorBody> {
        match self
            .call(
                Op::WorkCampaignView,
                self.surface(vec![("id", json!(target))]),
            )
            .await
        {
            Ok(view) => Ok(Some(view)),
            Err(error) if matches!(error.code.as_str(), "not_campaign_owned" | "not_found") => {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// The work item an id or alias names, or `None` when core reports it unknown.
    pub async fn item(&self, target: &str) -> Result<Option<Value>, ErrorBody> {
        if let Some(cached) = self.items.lock().expect("work items").get(target) {
            return Ok(cached.clone());
        }
        let resolved = match self
            .call(
                Op::WorkResolveAlias,
                self.surface(vec![("id", json!(target))]),
            )
            .await
        {
            Ok(value) => value,
            Err(error) if error.code == "not_found" => {
                self.misses
                    .lock()
                    .expect("work misses")
                    .insert(target.to_owned(), error.message);
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let item = match resolved["workItemId"].as_str() {
            Some(id) => {
                let item = self.call(Op::WorkGet, json!({"id": id})).await?;
                // A successful alias lookup proves the id exists; a missing item
                // read is a backend inconsistency, not an unknown id.
                if item.is_null() {
                    return Err(ErrorBody::new(
                        "host_unavailable",
                        format!("Error: id {target} resolved to work item {id}, but work.get returned no item."),
                    ));
                }
                Some(item)
            }
            None => None,
        };
        let mut items = self.items.lock().expect("work items");
        items.insert(target.to_owned(), item.clone());
        if let Some(id) = item.as_ref().and_then(|item| item["id"].as_str()) {
            items.insert(id.to_owned(), item.clone());
        }
        Ok(item)
    }

    /// Execution ids of the item `target` names, oldest first.
    pub async fn executions(&self, target: &str) -> Result<Vec<String>, ErrorBody> {
        let Some(item) = self.item(target).await? else {
            return Ok(Vec::new());
        };
        let id = item["id"].as_str().unwrap_or(target);
        let value = self
            .call(Op::WorkExecutions, json!({"workItemID": id}))
            .await?;
        Ok(value
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|value| value.as_str().map(str::to_owned))
            .collect())
    }

    pub async fn task(&self, id: &str) -> Result<Value, ErrorBody> {
        self.call(Op::ManagerGetTask, json!({"backgroundTaskId": id}))
            .await
    }

    fn miss(&self, target: &str) -> Option<String> {
        self.misses
            .lock()
            .expect("work misses")
            .get(target)
            .cloned()
    }
}

/// Keep the entries whose value is present.
pub(super) fn defined(entries: Vec<(&str, Value)>) -> Value {
    Value::Object(
        entries
            .into_iter()
            .filter(|(_, value)| !value.is_null())
            .map(|(name, value)| (name.to_owned(), value))
            .collect(),
    )
}

pub(super) fn opt(value: Option<&Value>) -> Value {
    value.cloned().unwrap_or(Value::Null)
}

pub(super) fn refused(code: &str, message: impl Into<String>) -> ErrorBody {
    ErrorBody::new(code, message)
}

/// A score from 0 to 100, given as a number or a numeric string.
pub(super) fn parse_score(value: Option<&Value>) -> Result<Option<u64>, ErrorBody> {
    let Some(value) = value else {
        return Ok(None);
    };
    let text = match value {
        Value::String(text) => text.trim().to_owned(),
        Value::Number(number) => number.to_string(),
        _ => String::new(),
    };
    match text.parse::<u64>() {
        Ok(score) if text.chars().all(|c| c.is_ascii_digit()) && score <= 100 => Ok(Some(score)),
        _ => Err(refused(
            "invalid_argument",
            format!("score must be an integer 0-100, got {value}"),
        )),
    }
}

/// Run one `work` call as a head, directly or through a program.
pub(super) async fn execute(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    key: &str,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    execute_with_keepalive(state, route, args, key, now, None).await
}

pub(super) async fn execute_with_keepalive(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    key: &str,
    now: i64,
    keepalive: Option<Arc<dyn Keepalive>>,
) -> Result<ProgramReply, ErrorBody> {
    execute_with_ask_wake_probe(state, route, args, key, now, None, keepalive).await
}

pub(super) async fn execute_with_ask_wake_probe(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    key: &str,
    now: i64,
    probe: Option<ask_wake::Probe<'_>>,
    keepalive: Option<Arc<dyn Keepalive>>,
) -> Result<ProgramReply, ErrorBody> {
    execute_with_reply_mode(state, route, args, key, now, probe, keepalive, false).await
}

pub(super) async fn execute_program(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    key: &str,
    now: i64,
    probe: Option<ask_wake::Probe<'_>>,
    keepalive: Option<Arc<dyn Keepalive>>,
) -> Result<ProgramReply, ErrorBody> {
    execute_with_reply_mode(state, route, args, key, now, probe, keepalive, true).await
}

async fn execute_with_reply_mode(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    key: &str,
    now: i64,
    probe: Option<ask_wake::Probe<'_>>,
    keepalive: Option<Arc<dyn Keepalive>>,
    program: bool,
) -> Result<ProgramReply, ErrorBody> {
    heap_future(|| {
        execute_inner(
            state,
            route,
            args,
            key,
            now,
            probe,
            keepalive,
            program,
            #[cfg(test)]
            None,
        )
    })
    .await
}

#[cfg(test)]
pub(super) async fn execute_with_call_stub(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    key: &str,
    now: i64,
    call_stub: CallStub,
) -> Result<ProgramReply, ErrorBody> {
    execute_inner(
        state,
        route,
        args,
        key,
        now,
        None,
        None,
        false,
        Some(call_stub),
    )
    .await
}

async fn execute_inner(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    key: &str,
    now: i64,
    ask_wake_probe: Option<ask_wake::Probe<'_>>,
    keepalive: Option<Arc<dyn Keepalive>>,
    program: bool,
    #[cfg(test)] call_stub: Option<CallStub>,
) -> Result<ProgramReply, ErrorBody> {
    let reply = execute_action(
        state,
        route,
        args,
        key,
        now,
        ask_wake_probe,
        keepalive,
        program,
        #[cfg(test)]
        call_stub,
    )
    .await;
    match args["action"].as_str() {
        Some("spec") => review::bound_spec_refusal(route, reply),
        // `show` and `list` page their replies and `wait` changes nothing.
        Some("show" | "list" | "wait") | None => reply,
        Some(action) => bound_write_reply(route, action, reply),
    }
}

/// Refusals of a settle or restamp that come before anything is written.
fn records_nothing(action: &str, code: &str) -> bool {
    matches!(action, "settle" | "restamp")
        && (code.starts_with("partial_")
            || matches!(
                code,
                "comparison_changed"
                    | "not_integrated"
                    | "integration_conflict"
                    | "line_equivalence_search_cut_off"
                    | "merged_ref_local_remote_differ"
                    | "owner_attestation_not_integrated"
                    | "permission_denied"
                    | "restamp_refused"
            ))
}

/// A write whose reply is too long must still say whether it happened, in a program too,
/// where the size limit would otherwise replace the whole reply.
fn bound_write_reply(
    route: &RouteContext,
    action: &str,
    reply: Result<ProgramReply, ErrorBody>,
) -> Result<ProgramReply, ErrorBody> {
    use prefrontal_base::tool_result_pages::result;

    let (payload, text) = match &reply {
        Ok(reply) => (
            result(
                reply.text.clone(),
                reply.error_code(),
                reply.structured.clone(),
            ),
            reply.text.as_str(),
        ),
        Err(error) => (
            crate::codemode_head_runtime::refusal_payload(error),
            error.message.as_str(),
        ),
    };
    if fits_tool_reply(&payload) {
        return reply;
    }
    let root = route.caller_project_from_stamp_or_unstamped_route().folder;
    let saved = saved_work_reply(root, text.as_bytes(), ".md");
    let rest = format!(
        "Its reply is over the tool limit, so only the start is shown.\n{}{saved}",
        work_reply_preview(text)
    );
    match reply {
        // One cancel can stop some executions and fail on others.
        Ok(_) if action == "cancel" => {
            Ok(ProgramReply::text(format!("work cancel finished. {rest}")))
        }
        Ok(reply) if reply.error_code().is_some() => Ok(ProgramReply::text(format!(
            "Error: work {action} was refused. {rest}"
        ))),
        Ok(_) => Ok(ProgramReply::text(format!(
            "work {action} succeeded. {rest}"
        ))),
        Err(error) => {
            let nothing = if records_nothing(action, &error.code) {
                " and nothing was recorded"
            } else {
                ""
            };
            Err(refused(
                &error.code,
                format!(
                    "work {action} was refused ({}){nothing}. {rest}",
                    error.code
                ),
            ))
        }
    }
}

async fn execute_action(
    state: &Arc<CoreState>,
    route: &RouteContext,
    args: &Value,
    key: &str,
    now: i64,
    ask_wake_probe: Option<ask_wake::Probe<'_>>,
    keepalive: Option<Arc<dyn Keepalive>>,
    program: bool,
    #[cfg(test)] call_stub: Option<CallStub>,
) -> Result<ProgramReply, ErrorBody> {
    let mut args = args.clone();
    let action = args["action"].as_str().unwrap_or("").to_owned();
    if !ACTIONS.contains(&action.as_str()) {
        return Ok(ProgramReply::text(format!(
            "Error: unknown work action {}. Actions: {}",
            args["action"],
            ACTIONS.join(", ")
        )));
    }
    let ids: Vec<String> = match &args["id"] {
        Value::Array(list) => list
            .iter()
            .map(|id| id.as_str().map(str::trim).unwrap_or("").to_owned())
            .collect(),
        Value::String(id) => vec![id.trim().to_owned()],
        _ => Vec::new(),
    };
    if args["id"].is_array() && action != "wait" {
        return Ok(ProgramReply::text(format!(
            "Error: work {action} does not accept an array id."
        )));
    }
    if ids.iter().any(String::is_empty)
        || (!args["id"].is_null() && !args["id"].is_string() && !args["id"].is_array())
    {
        return Ok(ProgramReply::text(
            "Error: id must be a non-empty string or list of strings.".into(),
        ));
    }
    let id = args["id"].as_str().map(|id| id.trim().to_owned());
    if let Some(error) = validate(&mut args, &action, id.as_deref(), &ids) {
        prefrontal_core_module::forwarding_provider::tool_display::note_error("invalid_arguments");
        return Ok(ProgramReply::structured(
            error,
            json!({"code":"invalid_arguments"}),
        ));
    }
    prefrontal_core_module::forwarding_provider::tool_display::note_work(&args);
    if matches!(action.as_str(), "run" | "spec") {
        prefrontal_base::task_lifecycle::coding_worker_admission::require_coding_worker_admission(
            &state.store,
            &route.session,
        )
        .map_err(|error| ErrorBody::new(error.code, error.message))?;
    }
    if ids.iter().any(|id| is_research_handle(id))
        && !matches!(action.as_str(), "show" | "cancel" | "wait")
    {
        return Ok(ProgramReply::text(
            "Error: wi_sk_ research handles can only be used with work show, cancel or wait."
                .into(),
        ));
    }
    // Reads share the executor codemode programs use.
    if matches!(action.as_str(), "show" | "list") {
        return crate::codemode_head_runtime::work(state, route, &args, now, program).await;
    }
    let mut work = Work {
        state,
        route,
        args: &args,
        id: id.clone(),
        ids,
        key: format!("work-{action}-{}-{key}", route.session),
        now,
        ask_wake_probe,
        keepalive,
        items: Mutex::new(HashMap::new()),
        misses: Mutex::new(HashMap::new()),
        #[cfg(test)]
        call_stub,
    };

    if let Some(target) = id.as_deref() {
        if TARGET_RESOLUTION_ACTIONS.contains(&action.as_str())
            && !is_research_handle(target)
            && !(action == "prompt"
                && (target.starts_with("acc_")
                    || target.starts_with(prefrontal_core_store::worker_escape::ID_PREFIX)
                    || control::worker_question_task(state, target)?.is_some()
                    || control::is_campaign_question(state, target)?))
        {
            if target.starts_with("ct_") {
                let exists = if action == "prompt" {
                    state
                        .store
                        .campaign_prompt_target_exists(target)
                        .map_err(|error| refused("store_error", error.to_string()))?
                } else {
                    work.campaign(target).await?.is_some()
                };
                if !exists {
                    prefrontal_core_module::forwarding_provider::tool_display::note_error(
                        "not_found",
                    );
                    return Ok(ProgramReply::structured(
                        unknown_id_refusal(target, None),
                        json!({"code":"not_found"}),
                    ));
                }
            } else {
                let Some(item) = work.item(target).await? else {
                    prefrontal_core_module::forwarding_provider::tool_display::note_error(
                        "not_found",
                    );
                    return Ok(ProgramReply::structured(
                        unknown_id_refusal(target, work.miss(target).as_deref()),
                        json!({"code":"not_found"}),
                    ));
                };
                // A worker's question can name a specific execution even when
                // the item also has a newer execution.
                let named_execution = action == "prompt"
                    && target.starts_with("bg_")
                    && control::keep_named_prompt_execution(&work, target)?;
                let closed_discard = action == "discard"
                    && matches!(item["status"].as_str(), Some("done" | "cancelled"));
                let keep_execution = target.starts_with("bg_")
                    && (matches!(action.as_str(), "settle" | "cancel")
                        || named_execution
                        || closed_discard);
                if !keep_execution {
                    work.id = item["id"].as_str().map(str::to_owned);
                }
            }
        }
    }
    let text = match action.as_str() {
        "run" => run::run(&work).await?,
        "prompt" => control::prompt(&work).await?,
        "wait" => control::wait(&work).await?,
        "cancel" => control::cancel(&work).await?,
        "pause" => control::worker_control(&work, "pause").await?,
        "resume" => control::worker_control(&work, "resume").await?,
        "settle" => review::settle(&work).await?,
        "reject" => review::reject(&work).await?,
        "discard" => review::discard(&work).await?,
        "stamp" => review::stamp(&work).await?,
        "restamp" => review::restamp(&work).await?,
        "rescore" => review::rescore(&work).await?,
        "spec" => review::spec(&work).await?,
        "integrate" => review::integrate(&work).await?,
        "unblock" => review::unblock(&work).await?,
        other => return Err(ErrorBody::new("invalid_request", other)),
    };
    Ok(ProgramReply::text(text))
}

fn fits_tool_reply(payload: &Value) -> bool {
    use prefrontal_base::tool_result_pages as pages;
    pages::fits_result(payload, pages::MAX_MODEL_VISIBLE_BYTES)
        && prefrontal_base::delivery_review::serialized_reply_bytes(payload)
            .is_ok_and(|bytes| bytes <= pages::PAGE_BYTES)
}

/// Bound replies from work actions without a paged view, including admission
/// refusals. The complete result stays readable in the saved file.
pub(super) fn bound_runner_work_reply(root: &Path, outcome: HandlerOutcome) -> HandlerOutcome {
    use prefrontal_base::tool_result_pages as pages;

    let HandlerOutcome::Response(body) = outcome else {
        return outcome;
    };
    let mut payload: Value = serde_json::from_slice(&body).unwrap_or_default();
    if pages::fits_result(&payload, pages::MAX_MODEL_VISIBLE_BYTES) {
        if body.len() < cortexkit_role_tool_provider::result::MAX_RESULT_BYTES {
            return HandlerOutcome::Response(body);
        }
        // A model never reads `structuredContent`, so its size alone must not
        // shorten the text. Only the transport limit leaves it out.
        let saved = saved_work_reply(Some(root), &body, ".json");
        if let Some(result) = payload.as_object_mut() {
            result.remove("structuredContent");
        }
        payload["content"]
            .as_array_mut()
            .into_iter()
            .for_each(|content| {
                content.push(json!({"type":"text","text":format!(
                    "This reply's data for programs was over 3 MiB and is left out here.\n{saved}"
                )}))
            });
        return HandlerOutcome::Response(payload.to_string().into_bytes());
    }
    let code = if payload["isError"] == false {
        None
    } else {
        Some(
            payload["errorCode"]
                .as_str()
                .filter(|code| code.len() <= 128)
                .unwrap_or("work_reply_truncated"),
        )
    };
    let preview = work_reply_preview(payload["content"][0]["text"].as_str().unwrap_or(""));
    let saved = saved_work_reply(Some(root), &body, ".json");
    tool_result(
        format!("This reply is over the tool limit (51,200 bytes or 2,000 lines), so only its start is shown.\n{preview}{saved}"),
        code,
        None,
    )
}

fn work_reply_preview(text: &str) -> String {
    // Clip each line independently so one echoed value can't hide the other
    // findings. Count bytes on UTF-8 boundaries and leave room for JSON escaping.
    const LINES: usize = 8;
    const LINE_BYTES: usize = 256;
    let mut lines = text.lines();
    let mut preview = String::new();
    let mut shortened = 0;
    for line in lines.by_ref().take(LINES) {
        preview.push_str(&line[..line.floor_char_boundary(LINE_BYTES)]);
        if line.len() > LINE_BYTES {
            preview.push_str("…");
            shortened += 1;
        }
        preview.push('\n');
    }
    let omitted = lines.count();
    if shortened + omitted > 0 {
        preview.push_str(&format!(
            "{shortened} lines shortened; {omitted} more lines omitted.\n"
        ));
    }
    preview
}

fn saved_work_reply(root: Option<&Path>, bytes: &[u8], suffix: &str) -> String {
    use std::io::Write as _;

    let save = || -> std::io::Result<String> {
        let root = root
            .filter(|path| path.is_absolute() && path.is_dir())
            .ok_or_else(|| {
                std::io::Error::other("head has no existing absolute project directory")
            })?;
        let directory = root.join(prefrontal_base::task_output::OUTPUT_DIR);
        std::fs::create_dir_all(&directory)?;
        let mut file = tempfile::Builder::new()
            .prefix("work-reply-")
            .suffix(suffix)
            .tempfile_in(directory)?;
        file.write_all(bytes)?;
        let (_, path) = file.keep()?;
        // A very long root need not take space away from the preview; the
        // project-relative name still identifies the same saved reply.
        let display = if path.as_os_str().len() > 2_048 {
            path.strip_prefix(root).unwrap_or(&path)
        } else {
            &path
        };
        Ok(display.display().to_string())
    };
    match save() {
        Ok(path) => format!("Full reply saved to {path}"),
        Err(error) => {
            tracing::warn!(%error, "could not save an oversized work reply");
            "The full reply could not be saved.".into()
        }
    }
}

fn unknown_id_refusal(id: &str, reason: Option<&str>) -> String {
    let detail = reason
        .map(|reason| reason.trim().trim_end_matches(['.', ' ']).to_owned())
        .filter(|reason| !reason.is_empty())
        .map(|reason| format!(" (core: {reason})"))
        .unwrap_or_default();
    format!("Error: unknown id {id}{detail}; use the item id (wi:... or wi_...) or bg_ execution id that work show or list prints.")
}

pub(super) fn is_research_handle(id: &str) -> bool {
    research_handle(id).is_some()
}

/// The research suffix of a prefixed sidekick id or legacy managed-worker handle.
pub(super) fn research_handle(id: &str) -> Option<&str> {
    let rest = id
        .strip_prefix("wi_sk_")
        .or_else(|| id.strip_prefix("sk_"))?;
    if id.starts_with("wi_sk_bg_") {
        return Some(rest);
    }
    // Bare hex strings can be item aliases. Only prefixed ids use the shared
    // sidekick parser, which also recognizes worker-issued UUID request ids.
    prefrontal_core_module::manager_runtime::sidekick_detach::sidekick_request_id_from_work_handle(
        id,
    )?;
    Some(rest)
}

/// Refusal for a commit-map restamp whose arguments don't fit that form.
pub(super) const RESTAMP_COMMIT_MAP_ARGS: &str = "Error: work restamp by commit map takes exactly root, commit_map and notes, with no id: root and commit_map as absolute paths, and notes saying why the history was rewritten.";

/// The argument checks every action shares. `allow_paths` is normalized in place.
pub(super) fn validate(
    args: &mut Value,
    action: &str,
    id: Option<&str>,
    ids: &[String],
) -> Option<String> {
    if action == "run" && !args["allow_paths"].is_null() {
        match normalize_allow_paths(&args["allow_paths"]) {
            Ok(paths) => args["allow_paths"] = paths,
            Err(error) => return Some(format!("Error: invalid_allow_paths: {error}")),
        }
    }
    let parameters = action_parameters(action);
    for name in args.as_object().into_iter().flat_map(|args| args.keys()) {
        if name != "action" && !parameters.contains(&name.as_str()) {
            return Some(format!("Error: work {action} does not accept {name}."));
        }
    }
    let present = |name: &str| !args[name].is_null();
    if action == "restamp" && (present("root") || present("commit_map")) {
        if args.as_object().is_none_or(|args| {
            args.keys()
                .any(|name| !matches!(name.as_str(), "action" | "root" | "commit_map" | "notes"))
        }) || ["root", "commit_map"].iter().any(|name| {
            !args[*name]
                .as_str()
                .is_some_and(|path| std::path::Path::new(path).is_absolute())
        }) || !args["notes"]
            .as_str()
            .is_some_and(|notes| !notes.trim().is_empty())
        {
            return Some(RESTAMP_COMMIT_MAP_ARGS.into());
        }
        return None;
    }
    if present("answers") {
        if present("prompt") {
            return Some("Error: work prompt takes answers or prompt, not both.".into());
        }
        if !args["answers"].is_object() {
            return Some("Error: answers must be an object keyed by question id.".into());
        }
        if id.is_some_and(|id| id.starts_with("acc_") || id.starts_with("ct_")) {
            return Some("Error: answers only applies to a worker form on a bg_ or wi_ target, not a permission ask or campaign.".into());
        }
        if id.is_some_and(|id| id.starts_with(prefrontal_core_store::worker_escape::ID_PREFIX)) {
            return Some("Error: answers doesn't apply to an escape request. Answer it with prompt=\"run: <output>\", \"decline: <note>\" or \"forward\".".into());
        }
    }
    for name in [
        "prompt",
        "reason",
        "title",
        "base",
        "range",
        "merged_ref",
        "integration_ref",
        "notes",
        "draft",
        "prompt_file",
        "after",
    ] {
        if present(name) && !args[name].is_string() {
            return Some(format!("Error: {name} must be a string."));
        }
    }
    for name in ["waiting", "all", "unscored", "retry_refused_provider"] {
        if present(name) && !args[name].is_boolean() {
            return Some(format!("Error: {name} must be a boolean."));
        }
    }
    if action == "cancel"
        && present("reason")
        && present("notes")
        && args["reason"].as_str().map(str::trim) != args["notes"].as_str().map(str::trim)
    {
        return Some(
            "Error: reason and notes say different things. Give the reason for the cancel once, in reason."
                .into(),
        );
    }
    if args["retry_refused_provider"] == true {
        if id.is_none() {
            return Some("Error: retry_refused_provider_requires_item: retry_refused_provider requires an existing item id.".into());
        }
        if args["prompt"]
            .as_str()
            .is_none_or(|prompt| prompt.trim().is_empty())
        {
            return Some("Error: retry_refused_provider_requires_prompt: supply a new nonblank prompt to re-allow refused providers for this attempt.".into());
        }
    }
    for name in ["paths", "left_out", "merged_with_changes", "attach"] {
        if present(name)
            && !args[name]
                .as_array()
                .is_some_and(|list| list.iter().all(Value::is_string))
        {
            return Some(format!("Error: {name} must be a list of strings."));
        }
    }
    if let Err(refusal) =
        prefrontal_base::task_lifecycle::comparison_argument::parse(args, action == "restamp")
    {
        return Some(format!("Error: {refusal}"));
    }
    if !matches!(action, "run" | "spec" | "wait" | "list") && id.is_none() {
        return Some(format!("Error: work {action} requires id."));
    }
    if let Some(id) = id {
        if id.starts_with("ct_")
            && !matches!(
                action,
                "prompt"
                    | "cancel"
                    | "pause"
                    | "resume"
                    | "show"
                    | "list"
                    | "spec"
                    | "integrate"
                    | "restamp"
            )
        {
            return Some(format!("Error: work {action} does not accept id {id}."));
        }
        if id.starts_with("bg_")
            && action != "run"
            && !matches!(
                action,
                "prompt" | "cancel" | "pause" | "resume" | "show" | "wait" | "discard" | "settle"
            )
        {
            return Some(format!("Error: work {action} does not accept id {id}."));
        }
    }
    if action == "wait" {
        if let Some(id) = ids.iter().find(|id| id.starts_with("ct_")) {
            return Some(format!("Error: work wait does not accept id {id}."));
        }
    }
    if present("timeout_ms")
        && !args["timeout_ms"]
            .as_f64()
            .is_some_and(|ms| ms.is_finite() && ms >= 0.0)
    {
        return Some("Error: timeout_ms must be non-negative.".into());
    }
    if present("root")
        && !args["root"]
            .as_str()
            .is_some_and(|root| std::path::Path::new(root).is_absolute())
    {
        return Some("Error: work run root must be an absolute path.".into());
    }
    None
}

/// Merge duplicate `allow_paths` entries in caller order. The repository tool
/// provider (AFT) refuses a path by its position in this list, so positions
/// must still match the list the caller sent. An omitted mode reads, so it can
/// never broaden access.
fn normalize_allow_paths(value: &Value) -> Result<Value, String> {
    let entries = value
        .as_array()
        .filter(|entries| entries.len() <= 64)
        .ok_or("allow_paths must be an array of at most 64 entries")?;
    let mut order: Vec<String> = Vec::new();
    let mut paths: HashMap<String, (bool, bool)> = HashMap::new();
    for (index, entry) in entries.iter().enumerate() {
        let invalid = |reason: &str| format!("allow_paths[{index}]: {reason}");
        let object = entry
            .as_object()
            .ok_or_else(|| invalid("expected an object with path and optional mode"))?;
        if object
            .keys()
            .any(|key| !matches!(key.as_str(), "path" | "mode" | "sibling"))
        {
            return Err(invalid("unknown field"));
        }
        let path = object["path"]
            .as_str()
            .ok_or_else(|| invalid("path must be a string"))?;
        if !std::path::Path::new(path).is_absolute() {
            return Err(invalid("path must be absolute"));
        }
        if path.contains(['*', '?', '[', ']', '{', '}', '\0'])
            || path.split(['/', '\\']).any(|part| part == "..")
        {
            return Err(invalid("path must be plain: no globs or .."));
        }
        let write = match object.get("mode").filter(|mode| !mode.is_null()) {
            None => false,
            Some(mode) if mode == "read" => false,
            Some(mode) if mode == "write" => true,
            Some(_) => return Err(invalid("mode must be read or write")),
        };
        let sibling = match object.get("sibling").filter(|value| !value.is_null()) {
            None => false,
            Some(Value::Bool(value)) => *value,
            Some(_) => return Err(invalid("sibling must be a boolean")),
        };
        let previous = paths.get(path).copied();
        if previous.is_none() {
            order.push(path.to_owned());
        }
        let (was_write, was_sibling) = previous.unwrap_or((false, false));
        paths.insert(
            path.to_owned(),
            (was_write || write, was_sibling || sibling),
        );
    }
    Ok(Value::Array(
        order
            .into_iter()
            .map(|path| {
                let (write, sibling) = paths[&path];
                let mut entry = json!({"path": path, "mode": if write { "write" } else { "read" }});
                if sibling {
                    entry["sibling"] = json!(true);
                }
                entry
            })
            .collect(),
    ))
}

fn task_status<'a>(task_state: Option<&'a str>, snapshot: Option<&'a str>) -> &'a str {
    match (task_state, snapshot) {
        (Some("running"), Some("stalled_suspect")) => "stalled_suspect",
        (Some("pending" | "starting" | "detached_pending"), _) => "pending",
        (Some("running" | "completing" | "detached_running"), _) => "running",
        (Some(state @ ("completed" | "error" | "cancelled" | "interrupt")), _) => state,
        (Some(_), _) | (None, None) => "pending",
        (None, Some(snapshot)) => snapshot,
    }
}

/// A core task record in the shape the wait renderer reads: lifecycle status
/// derived from the canonical task state, JSON columns parsed back to objects,
/// timestamps in epoch milliseconds.
pub(super) fn task_view(record: &Value) -> Value {
    let status = task_status(
        record["taskState"].as_str(),
        record["statusSnapshot"].as_str(),
    );
    let parsed = |field: &str| {
        record[field]
            .as_str()
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
            .unwrap_or(Value::Null)
    };
    defined(vec![
        ("id", record["backgroundTaskId"].clone()),
        ("sessionID", record["sessionId"].clone()),
        ("parentSessionID", record["parentSessionId"].clone()),
        ("description", record["description"].clone()),
        ("agent", record["agent"].clone()),
        ("status", json!(status)),
        ("taskState", record["taskState"].clone()),
        ("statusSnapshot", record["statusSnapshot"].clone()),
        ("pausedStatus", record["pausedStatus"].clone()),
        ("spendLimit", record["spendLimit"].clone()),
        ("terminalReason", record["terminalReason"].clone()),
        ("error", record["lastError"].clone()),
        ("resumeAllowed", record["resumeAllowed"].clone()),
        ("queuedAt", record["queuedAt"].clone()),
        ("startedAt", record["startedAt"].clone()),
        ("completedAt", record["completedAt"].clone()),
        ("finalizedAt", record["finalizedAt"].clone()),
        ("createdAt", record["timeCreated"].clone()),
        ("model", parsed("modelJson")),
        ("worktree", parsed("worktreeJson")),
        ("progress", parsed("progressJson")),
        ("outputFilePath", record["outputFilePath"].clone()),
        ("awaitingParent", record["awaitingParent"].clone()),
    ])
}

//! Per-purpose send policy, shared by heads, workers and consult seats.

use cortexkit_role_llm_runner::{capabilities, send::SendRequest};
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::{json, Value};

use super::{
    account_routing, apply_mason_contract, is_single_use_broca_session, msg, send_delivery,
    service_tier, session_class_is_advertised, session_retention, single_use_retention_seconds,
    user_commands, LlmRunnerConsumer, LlmRunnerConsumerError, LlmRunnerRunState, ManagerTaskRecord,
    BROCA_MASON_WORKLOAD,
};

pub(super) const POLICY_KEY: &str = "core_non_broca_send_policy";
const ADMISSION_FIELDS: &[&str] = &[
    "model",
    "plan",
    "cache",
    "generation",
    "structured_output",
    "tools",
    "directives",
];

impl LlmRunnerConsumer {
    /// Fit optional send fields to the runner's role description using the
    /// default session retention settings.
    pub fn project_send_capabilities(
        session: &str,
        params: &mut Value,
        description: Option<Value>,
        opens_session: bool,
    ) -> Result<(), LlmRunnerConsumerError> {
        Self::project_send_capabilities_with_retention(
            session,
            params,
            description,
            opens_session,
            session_retention::WorkflowSessionRetention::default(),
        )
    }

    pub(super) fn project_send_capabilities_with_retention(
        session: &str,
        params: &mut Value,
        description: Option<Value>,
        opens_session: bool,
        retention: session_retention::WorkflowSessionRetention,
    ) -> Result<(), LlmRunnerConsumerError> {
        account_routing::project(params, description.as_ref());
        service_tier::project(params, description.as_ref());
        let requested_class = params
            .get("session_class")
            .and_then(Value::as_str)
            .map(str::to_owned);
        apply_mason_contract(None, params, true);
        let structured_output = params
            .as_object_mut()
            .and_then(|object| object.remove(crate::structured_output::SEND_FIELD));
        if let Some(object) = params.as_object_mut() {
            object.remove("retention");
            object.remove("session_class");
        }
        // A runner declaring `session_retention` gets a per-session policy on the first
        // send instead of the old retention seconds; any other runner gets those seconds
        // exactly as before.
        let retention_group = session_retention::apply(
            session,
            params,
            description.as_ref(),
            opens_session,
            retention,
        );
        let needs_retention = !retention_group && is_single_use_broca_session(session);
        // Disable user commands before journaling the plan for an autonomous session.
        user_commands::apply_non_person_plan(params, description.as_ref(), opens_session);
        send_delivery::apply_delivery_order(
            params,
            !opens_session
                && description
                    .as_ref()
                    .is_some_and(send_delivery::describe_advertises_delivery_order),
        )
        .map_err(msg)?;
        if !needs_retention && requested_class.is_none() && structured_output.is_none() {
            return Ok(());
        }
        // A runner that does not list the group refuses the structured-output
        // field, so send it only when the runner advertises support.
        if let Some(structured_output) = structured_output {
            if description
                .as_ref()
                .is_some_and(crate::structured_output::advertised)
            {
                if let Some(object) = params.as_object_mut() {
                    object.insert(
                        crate::structured_output::SEND_FIELD.to_string(),
                        structured_output,
                    );
                }
            }
        }
        if needs_retention {
            if let Some(seconds) = description.as_ref().and_then(single_use_retention_seconds) {
                if let Some(object) = params.as_object_mut() {
                    object.insert("retention".to_string(), json!(seconds));
                }
            }
        }
        if let (Some(session_class), Some(description)) = (requested_class, description.as_ref()) {
            if session_class_is_advertised(description, &session_class) {
                if let Some(object) = params.as_object_mut() {
                    object.insert("session_class".to_string(), json!(session_class));
                }
            }
        }
        Ok(())
    }
}

pub(super) fn prepare_session_send_policy(
    session: &str,
    request: &mut Value,
    substrate: WorkerSubstrate,
    description: Option<&Value>,
    opens_session: bool,
) -> Result<(), String> {
    remove_model_limits(request);
    if opens_session {
        crate::message_marks::strip_creating_marks(request);
        // A saved empty projection keeps wire preparation from adding a notice
        // and supplies no marked alternative if the runner refuses the send.
        request[crate::message_marks::ALTERNATE] = json!({});
        if substrate != WorkerSubstrate::Broca {
            super::session_retention::apply_legacy_worker_retention(session, request, description);
        }
    }
    prepare_substrate_send_policy(request, substrate, description, opens_session)
}

/// Journal the non-Broca admission decision beside the unmodified request.
/// Replays retain both the selected capability groups and the frozen parameters,
/// even after discovery expires or the task's model pin changes.
pub fn prepare_substrate_send_policy(
    request: &mut Value,
    substrate: WorkerSubstrate,
    description: Option<&Value>,
    admitting: bool,
) -> Result<(), String> {
    if substrate == WorkerSubstrate::Broca {
        return Ok(());
    }
    let mut projected = request.clone();
    apply_substrate_send_policy(&mut projected, substrate, description, admitting)?;
    let parameters: serde_json::Map<String, Value> = ADMISSION_FIELDS
        .iter()
        .filter_map(|field| {
            projected
                .get(*field)
                .map(|value| ((*field).to_owned(), value.clone()))
        })
        .collect();
    request[POLICY_KEY] = json!({
        "admitting": admitting,
        "description": {
            "majors": [{"version": "llm-runner/v1"}],
            "capabilities": description.map(super::advertised_groups_of).unwrap_or_default(),
        },
        "parameters": parameters,
    });
    Ok(())
}

/// Routing records carry placement and account metadata that are not model
/// parameters. Keep only the model members accepted by `session.send`.
pub(crate) fn project_send_model(model: &mut serde_json::Map<String, Value>) {
    model.retain(|key, _| matches!(key.as_str(), "provider" | "model" | "variant"));
}

/// Non-Broca runners accept the role contract plus a small set of advertised
/// parameters, not Broca's open-ended send vocabulary. Keep the full internal
/// request for journals and purpose detection; narrow only at the wire boundary.
/// Later sends omit admission-frozen parameters rather than risking drift.
/// Returns the paths of fields omitted during narrowing.
pub fn apply_substrate_send_policy(
    request: &mut Value,
    substrate: WorkerSubstrate,
    description: Option<&Value>,
    admitting: bool,
) -> Result<Vec<String>, String> {
    remove_model_limits(request);
    if substrate == WorkerSubstrate::Broca {
        remove_legacy_run_limits(request);
        return Ok(Vec::new());
    }

    let mut source = request.clone();
    if !description
        .is_some_and(|reply| super::mode3_capability_advertised(reply, capabilities::CACHE_POLICY))
    {
        source.as_object_mut().map(|object| object.remove("cache"));
    } else {
        crate::cache_policy::project_internal_request(&mut source)?;
    }
    let mut contract: SendRequest = serde_json::from_value(source)
        .map_err(|error| format!("invalid llm-runner send contract: {error}"))?;
    let advertised =
        |group| description.is_some_and(|reply| super::mode3_capability_advertised(reply, group));
    let mut extensions = serde_json::Map::new();
    // Delivery-order metadata and the client message id live in runner_params
    // in the pinned crate. Use the crate's constants for their field names.
    for field in cortexkit_role_llm_runner::delivery_order::MEMBERS
        .iter()
        .copied()
        .chain([cortexkit_role_llm_runner::send::CLIENT_MESSAGE_ID_FIELD])
    {
        if let Some(value) = contract.runner_params.get(field) {
            extensions.insert(field.to_owned(), value.clone());
        }
    }
    if advertised(capabilities::TURN_DIRECTIVES) {
        if let Some(names) = contract.directives()? {
            extensions.insert("directives".into(), json!(names));
        }
    }
    if admitting {
        // SendRequest carries plan as an untyped map, so its serializer cannot
        // remove Broca-only plan fields. Keep the fetch-plan and role extensions;
        // provider item params remain opaque and must pass through unchanged.
        if let Some(plan) = contract.plan.as_mut() {
            plan.retain(|field, _| {
                if field == cortexkit_role_llm_runner::app_readers::PLAN_READERS {
                    return advertised(capabilities::APP_READERS);
                }
                matches!(
                    field.as_str(),
                    "tool_items"
                        | "system_text_items"
                        | "step_transform_items"
                        | crate::fetch_plan::module_hooks::USER_GRANTS
                        | "composition"
                        | "composition_digest"
                        | "compaction_item"
                        | "interactive"
                        | "render_tags"
                        | "senders"
                        | "cache"
                )
            });
        }
        if let Some(model) = request.get("model").and_then(Value::as_object) {
            let mut model = model.clone();
            project_send_model(&mut model);
            extensions.insert("model".into(), Value::Object(model));
        }
        if advertised(capabilities::NO_TOOLS) && contract.no_tools()? == Some(true) {
            extensions.insert("tools".into(), json!([]));
        }
        if advertised(capabilities::STRUCTURED_OUTPUT) {
            if let Some(raw) = contract.runner_params.get_mut("structured_output") {
                if let Some(object) = raw.as_object_mut() {
                    let submit = object.get("mode").and_then(Value::as_str) == Some("submit_tool");
                    object.retain(|key, _| {
                        matches!(key.as_str(), "mode" | "schema") || (submit && key == "name")
                    });
                }
            }
            if let Some(output) = contract.structured_output()? {
                extensions.insert("structured_output".into(), json!(output));
            }
        }
    } else {
        contract.plan = None;
        contract.cache = None;
    }
    // Clearing the flattened map makes the pinned SendRequest serializer the
    // source of truth for the role's own fields, including either delivery form.
    contract.runner_params = extensions;
    let narrowed = serde_json::to_value(contract).map_err(|error| error.to_string())?;
    let mut dropped = Vec::new();
    omitted_fields("", request, &narrowed, &mut dropped);
    *request = narrowed;
    Ok(dropped)
}

/// Remove model limits before a request reaches either runner. Routing supplies
/// the selected model's context window and output cap directly to the runner;
/// a second value here could cap the runner below the limit routing resolved.
pub fn remove_model_limits(request: &mut Value) {
    const LIMIT_FIELDS: &[&str] = &[
        "context_limit",
        "contextLimit",
        "max_output_tokens",
        "maxOutputTokens",
    ];
    let Some(object) = request.as_object_mut() else {
        return;
    };
    for field in LIMIT_FIELDS {
        object.remove(*field);
    }
    let mut drop_generation = false;
    for field in ["generation", "plan"] {
        let Some(nested) = object.get_mut(field).and_then(Value::as_object_mut) else {
            continue;
        };
        let before = nested.len();
        for limit in LIMIT_FIELDS {
            nested.remove(*limit);
        }
        if field == "generation" {
            drop_generation = before > 0 && nested.is_empty();
        }
    }
    if drop_generation {
        object.remove("generation");
    }
}

pub(super) fn remove_legacy_run_limits(request: &mut Value) {
    let Some(object) = request.as_object_mut() else {
        return;
    };
    // Frozen sends can still carry retired limits. Keep other stop conditions,
    // including the loop_finished condition on Broca mason sends.
    object.remove("budget");
    let is_step_limit =
        |stop: &Value| stop["type"] == "step_count" || stop.get("max_steps").is_some();
    if let Some(stop) = object.get_mut("stop_when") {
        let drop_field = if let Some(conditions) = stop.as_array_mut() {
            let before = conditions.len();
            conditions.retain(|condition| !is_step_limit(condition));
            before > 0 && conditions.is_empty()
        } else {
            is_step_limit(stop)
        };
        if drop_field {
            object.remove("stop_when");
        }
    }
}

fn omitted_fields(prefix: &str, before: &Value, after: &Value, dropped: &mut Vec<String>) {
    if let Some(object) = before.as_object() {
        for (key, value) in object {
            if prefix.is_empty() && key == POLICY_KEY {
                continue;
            }
            let path = if prefix.is_empty() {
                key.clone()
            } else {
                format!("{prefix}.{key}")
            };
            match after.get(key) {
                None => dropped.push(path),
                Some(retained) if value.is_object() && retained.is_object() => {
                    omitted_fields(&path, value, retained, dropped);
                }
                _ => {}
            }
        }
    }
}

impl super::LlmRunnerConsumer {
    /// Display attribution belongs to each message, not the session's initial
    /// settings. Apply it after removing unsupported runner parameters so a
    /// strict runner's serializer cannot drop it.
    pub(super) async fn apply_marked_wire_send_policy(
        &self,
        root: &std::path::Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        request: &mut Value,
    ) -> Result<(), subc_client_rs::CallError> {
        let mut marks = serde_json::Map::new();
        for field in [
            crate::message_marks::AUTHOR,
            crate::message_marks::USER_TURN,
            crate::message_marks::ALTERNATE,
            "speaks_for",
            "notice",
        ] {
            if let Some(value) = request.as_object_mut().expect("send params").remove(field) {
                marks.insert(field.to_owned(), value);
            }
        }
        self.apply_wire_send_policy(root, session, scope, request)
            .await?;
        request.as_object_mut().expect("send params").extend(marks);
        crate::message_marks::project(
            request,
            Box::pin(self.role_description(self.connection_epoch()))
                .await
                .as_deref(),
        );
        Ok(())
    }

    /// Enforce the same policy on scoped sends and raw/frozen resends. Old
    /// journals have no policy snapshot; baseline then prevents a resumed session
    /// from being mistaken for a new admission with different frozen settings.
    pub(super) async fn apply_wire_send_policy(
        &self,
        root: &std::path::Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        request: &mut Value,
    ) -> Result<(), subc_client_rs::CallError> {
        let substrate = self.send_substrate();
        super::worker_cache::strip_fallback(request);
        if substrate == WorkerSubstrate::Broca {
            remove_legacy_run_limits(request);
            return Ok(());
        }
        let original = request.clone();
        let snapshot = request.get(POLICY_KEY).cloned();
        let (description, admitting) = if let Some(snapshot) = snapshot {
            for field in ADMISSION_FIELDS {
                request.as_object_mut().expect("send params").remove(*field);
                if let Some(value) = snapshot["parameters"].get(*field) {
                    request[*field] = value.clone();
                }
            }
            (
                Some(std::sync::Arc::new(snapshot["description"].clone())),
                snapshot["admitting"] == true,
            )
        } else {
            let bytes = Box::pin(self.send_call(
                root,
                session,
                scope,
                crate::fetch_plan::admission::OP_SESSION_BASELINE,
                json!({}),
            ))
            .await?;
            let reply: Value =
                super::parse_envelope(crate::fetch_plan::admission::OP_SESSION_BASELINE, &bytes)
                    .map_err(|error| subc_client_rs::CallError::NotSent(Box::new(error)))?;
            let admitting = match reply["state"].as_str() {
                Some("not_yet") => true,
                Some("ready") if reply["baseline"].is_object() => false,
                _ => {
                    return Err(subc_client_rs::CallError::NotSent(Box::new(super::msg(
                        "session.baseline did not establish whether the session has opened",
                    ))))
                }
            };
            (self.cached_role_description(), admitting)
        };
        apply_substrate_send_policy(request, substrate, description.as_deref(), admitting)
            .map_err(|error| subc_client_rs::CallError::NotSent(Box::new(super::msg(error))))?;
        let mut dropped = Vec::new();
        omitted_fields("", &original, request, &mut dropped);
        self.record_send_policy_omissions(session, &dropped)
            .map_err(|error| subc_client_rs::CallError::NotSent(Box::new(super::msg(error))))
    }

    fn record_send_policy_omissions(
        &self,
        session: &str,
        dropped: &[String],
    ) -> Result<(), String> {
        use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
        if dropped.is_empty() {
            return Ok(());
        }
        if let Some(store) = self.worker_store.as_ref() {
            let mut task_found = false;
            for _ in 0..3 {
                let Some(task) = store
                    .get_task_by_session(session)
                    .map_err(|error| error.to_string())?
                else {
                    break;
                };
                task_found = true;
                let mut progress = task
                    .progress_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .filter(Value::is_object)
                    .unwrap_or_else(|| json!({}));
                let previous = progress["nonBrocaSendPolicyOmissions"].as_array();
                let mut fields: std::collections::BTreeSet<String> = previous
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect();
                let first = fields.is_empty();
                let previous_len = fields.len();
                fields.extend(dropped.iter().cloned());
                if fields.len() == previous_len {
                    return Ok(());
                }
                progress["nonBrocaSendPolicyOmissions"] = json!(fields);
                match store
                    .update_task_state(
                        &task.background_task_id,
                        &TaskStateUpdate {
                            progress_json: Some(progress.to_string()),
                            ..Default::default()
                        },
                        task.row_version,
                        super::now_ms(),
                    )
                    .map_err(|error| error.to_string())?
                {
                    TaskCasOutcome::Applied { .. } => {
                        if first {
                            eprintln!("[{PREFRONTAL_MODULE_ID}] non-Broca send policy: task={} session={session} omitted fields={fields:?}; Broca-only behavior is not applied, and later sends inherit admission-frozen parameters", task.background_task_id);
                        }
                        return Ok(());
                    }
                    TaskCasOutcome::Lost => continue,
                }
            }
            if task_found {
                return Err("could not retain non-Broca send policy omissions after concurrent task updates".into());
            }
        }
        if self
            .send_policy_logged
            .lock()
            .expect("send policy log poisoned")
            .insert(session.to_owned())
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] non-Broca send policy: session={session} omitted fields={dropped:?}; Broca-only behavior is not applied, and later sends inherit admission-frozen parameters");
        }
        Ok(())
    }
}

pub(super) fn worker_send_purpose<'a>(
    payload: &'a Value,
    state: &'a LlmRunnerRunState,
) -> Option<&'a str> {
    state
        .session_send_frame
        .as_ref()
        .and_then(|frame| frame.repeated.get("work_class"))
        .or_else(|| payload.get("work_class"))
        .or_else(|| payload.get("workload"))
        .or_else(|| state.last_send.as_ref()?.request.get("work_class"))
        .and_then(Value::as_str)
}

pub(super) fn worker_send_is_mason(
    task: &ManagerTaskRecord,
    payload: &Value,
    state: &LlmRunnerRunState,
) -> bool {
    if let Some(purpose) = worker_send_purpose(payload, state) {
        return purpose == BROCA_MASON_WORKLOAD;
    }
    let initial = task
        .initial_prompt_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    initial
        .as_ref()
        .and_then(|initial| {
            initial
                .get("work_class")
                .or_else(|| initial.get("workload"))
        })
        .and_then(Value::as_str)
        .or(task.agent.as_deref())
        == Some(BROCA_MASON_WORKLOAD)
}

/// A text-only admission on an old task may have neither a send frame nor a
/// workload in its payload. Use the task's identity without adding a wire work class.
pub(super) fn supply_mason_workload(
    task: &ManagerTaskRecord,
    payload: &mut Value,
    state: &LlmRunnerRunState,
) {
    if worker_send_purpose(payload, state).is_none() && worker_send_is_mason(task, payload, state) {
        payload["workload"] = json!(BROCA_MASON_WORKLOAD);
    }
}

/// A fresh send ID can reuse the original warming, model and tool settings,
/// but it must take model limits from routing rather than the frozen request.
pub(super) fn apply_fresh_worker_admission_policy(
    task: &ManagerTaskRecord,
    payload: &Value,
    state: &LlmRunnerRunState,
    request: &mut Value,
) {
    remove_model_limits(request);
    let mason = worker_send_purpose(request, state).map_or_else(
        || worker_send_is_mason(task, payload, state),
        |purpose| purpose == BROCA_MASON_WORKLOAD,
    );
    if mason && payload["one_shot"].as_bool() != Some(true) {
        apply_restart_for_purpose(request, BROCA_MASON_WORKLOAD);
    }
}

/// Neither field inherits across sends. `auto` is the mason's legacy request;
/// capability projection limits warming to tool waits on newer runners.
/// Heads manage warming separately. Broca resumes both because the caller
/// cannot reconstruct an interrupted turn. Consult, spec and sidekick callers
/// have their own recovery and leave the restart option unset.
fn send_policy_for_purpose(purpose: &str) -> (Option<&'static str>, Option<&'static str>) {
    (
        (purpose == BROCA_MASON_WORKLOAD).then_some("auto"),
        matches!(purpose, BROCA_MASON_WORKLOAD | "head").then_some("resume"),
    )
}

/// Opt in to restart recovery without changing any other send option.
pub fn apply_restart_for_purpose(payload: &mut Value, purpose: &str) {
    if payload["one_shot"].as_bool() != Some(true) {
        if let Some(policy) = send_policy_for_purpose(purpose).1 {
            payload["on_restart"] = json!(policy);
        }
    }
}

pub fn apply_keep_warm_for_purpose(payload: &mut Value, purpose: &str) {
    let purpose = if payload["one_shot"].as_bool() == Some(true) {
        "llm.oneshot"
    } else {
        purpose
    };
    let (keep_warm, on_restart) = send_policy_for_purpose(purpose);
    for (field, policy) in [("keep_warm", keep_warm), ("on_restart", on_restart)] {
        match policy {
            Some(policy) => payload[field] = json!(policy),
            None => {
                if let Some(object) = payload.as_object_mut() {
                    object.remove(field);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn send_promote_substrate_wire_policy_is_unchanged() {
        crate::llm_runner_consumer::send_promote_describe_tests::unchanged(|description| {
            let mut results = Vec::new();
            for substrate in [
                prefrontal_core::manager::WorkerSubstrate::Broca,
                prefrontal_core::manager::WorkerSubstrate::Pi,
                prefrontal_core::manager::WorkerSubstrate::ThalamusOpencode,
            ] {
                for admitting in [false, true] {
                    let mut request = serde_json::json!({"send_id":"describe-reader", "prompt":"question",
                        "model":{"provider":"vendor","model":"model"}, "plan":{"interactive":true},
                        "stop_when":{"max_steps":2}, "tools":[], "directives":["wake"],
                        "structured_output":{"mode":"final_text","schema":{"type":"object"}}});
                    let omitted = super::apply_substrate_send_policy(
                        &mut request,
                        substrate,
                        Some(description),
                        admitting,
                    )
                    .unwrap();
                    results.push((request, omitted));
                }
            }
            results
        });
    }

    #[test]
    fn fork_answer_substrate_wire_policy_is_unchanged() {
        crate::llm_runner_consumer::broca_fork_answer_tests::unchanged(|description| {
            let mut results = Vec::new();
            for admitting in [false, true] {
                let mut request = serde_json::json!({"send_id":"fork-reader", "prompt":"question",
                    "model":{"provider":"vendor","model":"model"},
                    "plan":{"interactive":true}, "stop_when":{"max_steps":2},
                    "tools":[], "structured_output":{"mode":"final_text","schema":{"type":"object"}}});
                let omitted = super::apply_substrate_send_policy(
                    &mut request,
                    prefrontal_core::manager::WorkerSubstrate::ThalamusOpencode,
                    Some(description),
                    admitting,
                )
                .unwrap();
                results.push((request, omitted));
            }
            results
        });
    }

    use super::*;

    #[test]
    fn every_send_purpose_has_the_expected_warming_and_restart_policy() {
        for (purpose, expected) in [
            ("mason", Some("auto")),
            ("head", None),
            ("athena.panel_member", None),
            ("spec.reviewer", None),
            ("spec.discuss", None),
            ("spec.merge", None),
            ("athena.classify", None),
            ("reviewer", None),
            ("athena.synthesizer", None),
            ("wake.author", None),
            ("sidekick.reader", None),
            ("sidekick.explore", None),
            ("sidekick.gather", None),
            ("knowhow.search", None),
            ("llm.oneshot", None),
            ("unknown-purpose", None),
            ("", None),
        ] {
            let (warm, restart) = send_policy_for_purpose(purpose);
            assert_eq!(warm, expected, "{purpose}");
            assert_eq!(
                restart,
                matches!(purpose, "mason" | "head").then_some("resume"),
                "{purpose}"
            );
        }
    }

    #[test]
    fn codex_and_anthropic_mason_sends_both_ask_for_warming() {
        // Broca 0.3.188 builds warm headers like real steps, so Codex warms hit the
        // session prefix again and OpenAI sends warm like every other provider.
        for provider in ["openai", "anthropic"] {
            let mut send = json!({"model": {"provider": provider, "model": "m"}});
            apply_keep_warm_for_purpose(&mut send, "mason");
            assert_eq!(send["keep_warm"], "auto", "{send}");
            assert_eq!(send["on_restart"], "resume", "{send}");
        }
    }

    #[test]
    fn substrate_policy_keeps_broca_sends_and_narrows_thalamus_sends() {
        let mut broca_send = json!({
            "send_id": "first",
            "prompt": "work",
            "model": {"provider": "anthropic", "model": "claude-test"},
            "keep_warm": "auto",
            "on_restart": "resume",
            "conversation_key": "seat",
            "work_class": "mason",
        });
        let mut thalamus_send = broca_send.clone();
        apply_substrate_send_policy(&mut broca_send, WorkerSubstrate::Broca, None, true).unwrap();
        assert_eq!(
            broca_send,
            json!({
                "send_id": "first",
                "prompt": "work",
                "model": {"provider": "anthropic", "model": "claude-test"},
                "keep_warm": "auto",
                "on_restart": "resume",
                "conversation_key": "seat",
                "work_class": "mason",
            }),
            "Broca sends keep every field: {broca_send}"
        );
        apply_substrate_send_policy(
            &mut thalamus_send,
            WorkerSubstrate::ThalamusOpencode,
            None,
            true,
        )
        .unwrap();
        assert_eq!(
            thalamus_send,
            json!({
                "send_id": "first",
                "prompt": "work",
                "model": {"provider": "anthropic", "model": "claude-test"},
            }),
            "Thalamus sends carry contract fields only: {thalamus_send}"
        );
    }

    #[test]
    fn broca_first_send_samples_are_byte_identical() {
        for sample in [
            include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/fetch-plan-v1/sends/broca-head-first-send.json"
            )),
            include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/fetch-plan-v1/sends/broca-worker-first-send.json"
            )),
        ] {
            let mut send: Value = serde_json::from_str(sample).unwrap();
            let original = serde_json::to_vec(&send).unwrap();
            prepare_substrate_send_policy(&mut send, WorkerSubstrate::Broca, None, true).unwrap();
            let dropped =
                apply_substrate_send_policy(&mut send, WorkerSubstrate::Broca, None, true).unwrap();
            assert!(dropped.is_empty());
            assert_eq!(serde_json::to_vec(&send).unwrap(), original);
        }
    }

    #[test]
    fn non_broca_plans_keep_contract_members_and_opaque_provider_params() {
        let plan = json!({
            "tool_items": [{"provider": "aft", "preset": "worker", "params": {
                "project_root": "/worker", "provider_option": true
            }}],
            "system_text_items": [],
            "step_transform_items": [],
            "composition": {"workload": "mason"},
            "composition_digest": "digest",
            "compaction_item": {"provider": "magic-context", "preset": "worker", "params": {}},
            "interactive": false,
            "render_tags": true,
            "senders": [],
        });
        let mut request = json!({"send_id": "first", "prompt": "work", "plan": plan});
        request["plan"]["project_root"] = json!("/worker");
        request["plan"]["future_broca_plan_field"] = json!(true);
        request["plan"]["version"] = json!(1);
        let dropped = apply_substrate_send_policy(
            &mut request,
            WorkerSubstrate::ThalamusOpencode,
            Some(&all_groups()),
            true,
        )
        .unwrap();
        assert_eq!(request["plan"], plan);
        assert_eq!(
            dropped,
            [
                "plan.future_broca_plan_field",
                "plan.project_root",
                "plan.version"
            ]
        );
    }

    #[test]
    fn non_broca_plan_readers_require_app_readers() {
        let wanted = json!(["test-chat-views"]);
        let send = json!({"send_id": "first", "prompt": "work", "plan": {"readers": wanted}});
        let description = json!({"majors": [{"version": "llm-runner/v1"}], "capabilities": ["plans", "app_readers"]});
        assert_eq!(
            project(send.clone(), Some(&description), true)["plan"]["readers"],
            wanted
        );
        assert!(project(send.clone(), Some(&all_groups()), true)["plan"]
            .get("readers")
            .is_none());
        assert!(project(send, Some(&description), false)
            .get("plan")
            .is_none());
    }

    fn all_groups() -> Value {
        json!({"majors": [{"version": "llm-runner/v1"}], "capabilities": [
            "no_tools", "max_output_tokens", "max_steps", "structured_output", "turn_directives"
        ]})
    }

    fn project(mut send: Value, description: Option<&Value>, admitting: bool) -> Value {
        apply_substrate_send_policy(
            &mut send,
            WorkerSubstrate::ThalamusOpencode,
            description,
            admitting,
        )
        .unwrap();
        send
    }

    fn project_send_with_model_limits(substrate: WorkerSubstrate) -> Value {
        let mut request = json!({
            "send_id": "s", "prompt": "work", "context_limit": 123,
            "route_decision_id": "selected-route",
            "generation": {"max_output_tokens": 100, "top_p": 0.5},
            "plan": {"composition_digest": "digest", "context_limit": 123}
        });
        apply_substrate_send_policy(&mut request, substrate, Some(&all_groups()), true).unwrap();
        request
    }

    #[test]
    fn broca_send_omits_prefrontal_model_limits() {
        let request = project_send_with_model_limits(WorkerSubstrate::Broca);
        assert_eq!(request["generation"], json!({"top_p": 0.5}));
        assert!(request.get("context_limit").is_none(), "{request}");
        assert_eq!(request["plan"], json!({"composition_digest": "digest"}));
        assert_eq!(request["route_decision_id"], "selected-route");
    }

    #[test]
    fn thalamus_send_omits_prefrontal_model_limits() {
        let request = project_send_with_model_limits(WorkerSubstrate::ThalamusOpencode);
        assert!(request.get("generation").is_none(), "{request}");
        assert!(request.get("context_limit").is_none(), "{request}");
        assert_eq!(request["plan"], json!({"composition_digest": "digest"}));
        assert_eq!(request["route_decision_id"], "selected-route");
    }

    #[test]
    fn non_limit_parameters_require_their_own_declared_group() {
        let request = json!({
            "send_id": "s", "prompt": "work", "tools": [],
            "generation": {"max_output_tokens": 100, "temperature": 0.8},
            "stop_when": {"max_steps": 12, "type": "loop_finished"},
            "structured_output": {"mode": "submit_tool", "name": "answer", "schema": {}, "extra": true},
            "directives": ["wake"], "cache": {"mode": "auto"},
            "budget": {"max_tool_calls": 50}, "tool_choice": "auto", "future_broca_field": true,
        });
        let expected = json!({
            "send_id": "s", "prompt": "work", "tools": [],
            "structured_output": {"mode": "submit_tool", "name": "answer", "schema": {}},
            "directives": ["wake"],
        });
        assert_eq!(
            project(request.clone(), Some(&all_groups()), true),
            expected
        );
        for (group, field) in [
            ("no_tools", "tools"),
            ("structured_output", "structured_output"),
            ("turn_directives", "directives"),
        ] {
            let mut description = all_groups();
            description["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|value| value != group);
            let mut without = expected.clone();
            without.as_object_mut().unwrap().remove(field);
            assert_eq!(
                project(request.clone(), Some(&description), true),
                without,
                "{group}"
            );
        }
        assert_eq!(
            project(request, None, true),
            json!({"send_id": "s", "prompt": "work"})
        );
    }

    #[test]
    fn role_fields_and_template_delivery_survive_without_a_second_field_list() {
        let request = json!({
            "send_id": "s", "content": [], "delivery": ["turn_system", "idle_start"],
            "template": {"name": "reminder", "slots": {}}, "dedupe_key": "reminder",
            "expires_at_ms": 12345, "client_message_id": "msg", "retention": 60,
            "plan": {"composition_digest": "digest"}, "model": {"provider": "p", "model": "m", "variant": "v", "auth": "secret"},
        });
        let mut expected = request.clone();
        expected["model"].as_object_mut().unwrap().remove("auth");
        assert_eq!(project(request.clone(), None, true), expected);
        expected.as_object_mut().unwrap().remove("model");
        expected.as_object_mut().unwrap().remove("plan");
        assert_eq!(project(request, None, false), expected);
    }

    #[test]
    fn nonempty_tools_and_legacy_limits_never_reach_non_broca() {
        for tools in [json!([{"name": "shell"}]), json!([])] {
            let request = json!({"send_id": "s", "prompt": "work", "tools": tools,
                "generation": {"max_output_tokens": 1.5}, "stop_when": [{"type": "loop_finished"}]});
            assert_eq!(
                project(request.clone(), Some(&all_groups()), false),
                json!({"send_id": "s", "prompt": "work"})
            );
            if !tools.as_array().unwrap().is_empty() {
                assert_eq!(
                    project(request, Some(&all_groups()), true),
                    json!({"send_id": "s", "prompt": "work"})
                );
            }
        }
    }

    #[test]
    fn final_text_has_no_name_and_directives_use_the_contract_decoder() {
        assert_eq!(
            project(
                json!({"send_id": "s", "prompt": "work", "structured_output": {
                    "mode": "final_text", "name": "discarded", "schema": {}, "extra": true
                }}),
                Some(&all_groups()),
                true
            ),
            json!({"send_id": "s", "prompt": "work", "structured_output": {
                "mode": "final_text", "schema": {}
            }})
        );
        for directives in [
            json!(["unknown"]),
            json!(["wake", "wake"]),
            json!({"wake": true}),
        ] {
            let mut request = json!({"send_id": "s", "prompt": "work", "directives": directives});
            assert_eq!(
                apply_substrate_send_policy(
                    &mut request,
                    WorkerSubstrate::ThalamusOpencode,
                    Some(&all_groups()),
                    true
                ),
                Err("directives".into())
            );
        }
    }

    #[test]
    fn admission_snapshot_preserves_parameters_and_broca_requests_are_untouched() {
        let mut request = json!({"send_id": "initial", "prompt": "work", "model": {"provider": "p", "model": "m"},
            "generation": {"max_output_tokens": 100}, "stop_when": {"max_steps": 20}, "tools": [],
            "plan": {"composition_digest": "digest"}, "structured_output": {"mode": "submit_tool", "schema": {}}});
        let original = request.clone();
        prepare_substrate_send_policy(
            &mut request,
            WorkerSubstrate::Broca,
            Some(&all_groups()),
            true,
        )
        .unwrap();
        assert_eq!(request, original);
        prepare_substrate_send_policy(
            &mut request,
            WorkerSubstrate::ThalamusOpencode,
            Some(&all_groups()),
            true,
        )
        .unwrap();
        assert!(request[POLICY_KEY]["parameters"]
            .get("generation")
            .is_none());
        assert_eq!(
            request[POLICY_KEY]["parameters"]["model"],
            original["model"]
        );
        assert!(request[POLICY_KEY]["parameters"].get("stop_when").is_none());
        let mut followup = original;
        prepare_substrate_send_policy(
            &mut followup,
            WorkerSubstrate::ThalamusOpencode,
            Some(&all_groups()),
            false,
        )
        .unwrap();
        assert_eq!(followup[POLICY_KEY]["parameters"], json!({}));
    }

    #[test]
    fn omissions_are_retained_once_per_task_across_consumer_restarts() {
        use prefrontal_core::manager::store::ManagerTaskStore;
        let scratch = prefrontal_core_store::ScratchDir::new("non-broca-send-policy");
        let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
        let runner =
            crate::test_support::runner::ScriptedBroca::new(std::sync::Arc::new(|_, _| {
                Box::pin(async { panic!("logging must not call the runner") })
            }));
        let make_consumer = || {
            crate::test_support::runner::consumer_with_raw_call_transport(runner.clone())
                .with_worker_store(store.clone())
        };
        let consumer = make_consumer();
        let mut request = json!({"send_id": "initial", "prompt": "work", "budget": {},
            "generation": {"max_output_tokens": 100, "temperature": 0.5},
            "plan": {"composition_digest": "digest", "project_root": "/worker"}});
        let fields = apply_substrate_send_policy(
            &mut request,
            WorkerSubstrate::ThalamusOpencode,
            Some(&all_groups()),
            true,
        )
        .unwrap();
        consumer
            .record_send_policy_omissions("worker", &fields)
            .unwrap();
        let first = store.get_task_by_session("worker").unwrap().unwrap();
        let evidence: Value =
            serde_json::from_str(first.progress_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            evidence["nonBrocaSendPolicyOmissions"],
            json!(["budget", "generation", "plan.project_root"])
        );
        drop(consumer);
        let restarted = make_consumer();
        restarted
            .record_send_policy_omissions("worker", &fields)
            .unwrap();
        assert_eq!(
            store
                .get_task_by_session("worker")
                .unwrap()
                .unwrap()
                .row_version,
            first.row_version
        );
        restarted
            .record_send_policy_omissions("worker", &["tool_choice".to_owned()])
            .unwrap();
        let updated = store.get_task_by_session("worker").unwrap().unwrap();
        let evidence: Value =
            serde_json::from_str(updated.progress_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            evidence["nonBrocaSendPolicyOmissions"],
            json!(["budget", "generation", "plan.project_root", "tool_choice"])
        );
    }
}

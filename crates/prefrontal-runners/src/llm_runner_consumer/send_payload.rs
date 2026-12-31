use super::*;

/// Build the REAL Broca `session.send` params (`SendParams` in the engine's wire.rs,
/// verified against the live module): `prompt` (required string), `system?`, `send_id`,
/// `model: {provider, model}` (required: NOT the host's `{providerID, modelID}` casing),
/// optional `generation`, and `tools: [{name, description, input_schema, module?}]`.
/// `title` is optional session metadata; core sanitizes it to a nonblank, control-free value
/// of at most 200 Unicode characters before it reaches Broca.
/// The manager's parts-based payload is flattened: text parts concatenate into `prompt`.
/// Normal worker sends declare the ask tool so a worker can park a parent question mid-run;
/// tool-less one-shots pass an empty tool list to keep the model call isolated.
pub fn build_send_payload(
    session: &str,
    send_id: &str,
    payload: Value,
    tool_declarations: Value,
) -> Result<String, LlmRunnerConsumerError> {
    build_send_payload_with_spend_limit(session, send_id, payload, tool_declarations, None)
}

/// Build a seat's send payload with its spend policy in the body saved for retries.
pub fn build_send_payload_with_spend_limit(
    session: &str,
    send_id: &str,
    payload: Value,
    tool_declarations: Value,
    on_spend_limit: Option<spend_limit::OnSpendLimit>,
) -> Result<String, LlmRunnerConsumerError> {
    if !tool_declarations.is_array() {
        return Err(msg("session.send tool declarations must be an array"));
    }
    let mut normalized = send_request(
        session,
        send_id,
        payload,
        SendToolMode::Custom(tool_declarations),
    )?;
    spend_limit::set_send_option(&mut normalized, on_spend_limit);
    serde_json::to_string(&normalized).map_err(|error| {
        msg(format!(
            "could not serialize normalized session.send payload: {error}"
        ))
    })
}

pub fn inherited_send_request(
    session: &str,
    send_id: &str,
    payload: Value,
) -> Result<Value, LlmRunnerConsumerError> {
    send_request(session, send_id, payload, SendToolMode::Inherit)
}

pub(super) fn send_prompt(payload: &Value) -> Result<String, LlmRunnerConsumerError> {
    payload
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::to_string)
        .filter(|p| !p.trim().is_empty())
        .or_else(|| {
            payload
                .get("parts")
                .and_then(Value::as_array)
                .map(|parts| {
                    parts
                        .iter()
                        .filter_map(|p| p.get("text").and_then(Value::as_str))
                        .collect::<Vec<_>>()
                        .join("\n")
                })
                .filter(|p| !p.trim().is_empty())
        })
        .or_else(|| payload.as_str().map(str::to_string))
        .ok_or_else(|| msg("session.send payload has no text parts to form a prompt"))
}

/// Comment reviews repeat this prefix across single-use sessions. A shared key
/// lets those sessions reuse OpenAI-family caches. Broca marks the end of every
/// block before the last as reusable provider input for Anthropic models. Other
/// oneshots have no sibling reader. Leave TTL selection to the provider: some
/// OpenAI-family routes reject an explicit TTL even when they support caching.
pub fn apply_comment_review_cache(payload: &mut Value, prefix: &str, block: &str) {
    use sha2::{Digest, Sha256};
    let digest = format!("{:x}", Sha256::digest(prefix.as_bytes()));
    payload["cache"] = json!({"key": format!("comment-review-{}", &digest[..16])});
    payload["prompt_blocks"] = json!([prefix, block]);
}

pub(super) fn send_model(
    payload: &Value,
) -> Result<(Value, Option<crate::routing_wire::RunnerAuthPin>), LlmRunnerConsumerError> {
    let mut runner = payload
        .get("model")
        .and_then(|m| {
            let provider = m.get("providerID").or_else(|| m.get("provider"))?.as_str()?;
            let model = m.get("modelID").or_else(|| m.get("model"))?.as_str()?;
            // New routing replies carry native identity. Legacy persisted sends and
            // panel seats use the same routing-owned translation as a fallback.
            let mut runner = match m.get("runner") {
                Some(value) => match serde_json::from_value::<crate::routing_wire::RunnerModel>(value.clone()) {
                    Ok(runner) => runner,
                    Err(error) => return Some(Err(msg(format!("session.send for {provider}/{model} carries an invalid routing runner: {error}")))),
                },
                None => {
                    let mut runner = crate::routing_wire::RunnerModel::broca(
                        provider, model, m.get("variant").and_then(Value::as_str),
                    );
                    runner.pool = super::account_routing::pool_provider_of(m);
                    runner
                }
            };
            if let Some(variant) = m.get("variant").and_then(Value::as_str) {
                runner.variant = Some(variant.to_string());
            }
            // Some callers put routing's launch target itself in `model` (panel
            // seats), so its credential pin sits beside provider and model.
            if runner.auth.is_none() {
                runner.auth = m
                    .get("auth")
                    .cloned()
                    .and_then(|value| serde_json::from_value(value).ok());
            }
            Some(Ok(runner))
        })
        .ok_or_else(|| msg("session.send payload carries no resolvable model (provider+model required by the engine)"))??;
    // The pin is a send field, not part of Broca's model object.
    let runner_pin = runner.auth.take();
    // A key-pool target without API-key auth could use the provider's default
    // credentials instead of the selected pool.
    if let Some(pool) = runner.pool.take() {
        if runner_pin.is_none() {
            return Err(msg(format!(
                "This run belongs on the API keys of {pool}, but its send names none, and without one it could use your subscription instead. Nothing was sent."
            )));
        }
        if runner_pin.as_ref().is_some_and(|pin| {
            pin.method != "apikey"
                || pin
                    .account
                    .as_deref()
                    .is_some_and(|account| account.trim().is_empty())
        }) {
            return Err(msg(format!(
                "session.send for key-pool provider {pool} carries no admissible apikey pin"
            )));
        }
    }
    Ok((json!(runner), runner_pin))
}

pub fn send_request(
    session: &str,
    send_id: &str,
    mut payload: Value,
    tools: SendToolMode,
) -> Result<Value, LlmRunnerConsumerError> {
    send_policy::remove_legacy_run_limits(&mut payload);
    send_policy::remove_model_limits(&mut payload);
    let prompt_blocks = payload
        .get("prompt_blocks")
        .filter(|value| !value.is_null());
    if let Some(blocks) = prompt_blocks {
        if blocks.as_array().is_none_or(|blocks| {
            blocks.len() != 2
                || blocks
                    .iter()
                    .any(|block| block.as_str().is_none_or(|text| text.trim().is_empty()))
        }) {
            return Err(msg(
                "comment-review prompt_blocks must contain a prefix and a block",
            ));
        }
    }
    let prompt = if prompt_blocks.is_none() {
        Some(send_prompt(&payload)?)
    } else {
        None
    };
    let (model, runner_pin) = send_model(&payload)?;
    let tools = match tools {
        SendToolMode::Worker => Some(json!(crate::worker_tools::declarations())),
        SendToolMode::Empty => Some(json!([])),
        SendToolMode::Custom(tools) => Some(tools),
        SendToolMode::Inherit => None,
    };
    let mut request = json!({
        "send_id": send_id,
        "model": model,
    });
    if let Some(decision) = payload.get("route_decision_id") {
        request["route_decision_id"] = decision.clone();
    }
    if let Some(tier) = payload
        .get("model")
        .and_then(|model| model.get("service_tier_chosen"))
        .or_else(|| payload.get("service_tier"))
        .and_then(Value::as_str)
        .filter(|tier| matches!(*tier, "fast" | "ultrafast"))
    {
        request["service_tier"] = json!(tier);
    }
    if let Some(blocks) = prompt_blocks {
        request["prompt_blocks"] = blocks.clone();
    } else if let Some(prompt) = prompt {
        request["prompt"] = json!(prompt);
    }
    if let Some(session_class) = payload.get("session_class").and_then(Value::as_str) {
        request["session_class"] = json!(session_class);
    }
    if let Some(tools) = tools {
        request["tools"] = tools;
    }
    if let Some(system) = payload
        .get("system")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        request["system"] = json!(system);
    }
    if let Some(generation) = payload.get("generation").filter(|value| !value.is_null()) {
        if !generation.is_object() {
            return Err(msg("session.send payload generation must be an object"));
        }
        request["generation"] = generation.clone();
    }
    // A title names the run but does not change the caller-supplied send identity.
    if let Some(title) = payload
        .get("title")
        .and_then(Value::as_str)
        .and_then(sanitize_session_send_title)
    {
        request["title"] = json!(title);
    }
    if let Some(stop_when) = payload.get("stop_when").filter(|value| !value.is_null()) {
        if !stop_when.is_array() {
            return Err(msg("session.send payload stop_when must be an array"));
        }
        request["stop_when"] = stop_when.clone();
    }
    // Preserve explicit tool-choice controls for callers that must keep declared tools in
    // the prompt prefix while disabling tool dispatch for a run.
    if let Some(tool_choice) = payload.get("tool_choice").filter(|value| !value.is_null()) {
        if !tool_choice.is_object() {
            return Err(msg("session.send payload tool_choice must be an object"));
        }
        request["tool_choice"] = tool_choice.clone();
    }
    if let Some(cache) = payload.get("cache").filter(|value| !value.is_null()) {
        if !cache.is_object() {
            return Err(msg("session.send payload cache must be an object"));
        }
        request["cache"] = cache.clone();
    }
    // A tool-free contract's JSON Schema. The send path drops it again unless the runner's
    // role.describe lists the structured_output group (apply_session_send_capabilities).
    if let Some(structured_output) = payload
        .get(crate::structured_output::SEND_FIELD)
        .filter(|value| !value.is_null())
    {
        if !structured_output.is_object() {
            return Err(msg(
                "session.send payload structured_output must be an object",
            ));
        }
        request[crate::structured_output::SEND_FIELD] = structured_output.clone();
    }
    if let Some(keep_warm) = payload.get("keep_warm").filter(|value| !value.is_null()) {
        if !matches!(keep_warm.as_str(), Some("auto" | "off")) {
            return Err(msg("session.send payload keep_warm must be auto or off"));
        }
        request["keep_warm"] = keep_warm.clone();
    }
    if let Some(on_restart) = payload.get("on_restart").filter(|value| !value.is_null()) {
        if !matches!(on_restart.as_str(), Some("resume" | "interrupt")) {
            return Err(msg(
                "session.send payload on_restart must be resume or interrupt",
            ));
        }
        request["on_restart"] = on_restart.clone();
    }
    account_routing::prepare(&payload, &mut request, runner_pin)?;
    request["conversation_key"] = session_conversation_key(session, &payload)?;
    if let Some(work_class) = payload.get("work_class").filter(|value| !value.is_null()) {
        let work_class = work_class
            .as_str()
            .ok_or_else(|| msg("session.send payload work_class must be a string"))?;
        request["work_class"] = json!(work_class);
    }
    if let Some(one_shot) = payload.get("one_shot").filter(|value| !value.is_null()) {
        let one_shot = one_shot
            .as_bool()
            .ok_or_else(|| msg("session.send payload one_shot must be a boolean"))?;
        request["one_shot"] = json!(one_shot);
        if one_shot {
            if prompt_blocks.is_none() {
                // Most oneshots are never reopened and have no repeated prefix.
                // Only comment-review sends opt into sibling reuse with blocks
                // and a shared key; keep ordinary oneshots free of cache writes.
                request["cache"] = json!({"mode": "none"});
            }
            apply_keep_warm_for_purpose(&mut request, "");
        }
    }
    for field in [
        "delivery",
        "dedupe_key",
        "expires_at_ms",
        RAW_OPENS_SESSION_KEY,
        crate::message_marks::AUTHOR,
        send_size::REPLACED_PROMPT,
    ] {
        if let Some(value) = payload.get(field) {
            request[field] = value.clone();
        }
    }
    Ok(request)
}

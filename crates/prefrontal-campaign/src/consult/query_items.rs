use std::collections::BTreeMap;

use prefrontal_core::consult::types::LlmAttemptRecord;
use serde::Serialize;
use serde_json::{json, Value};

use prefrontal_base::llm_runner_consumer::{broca_usage_from_value, BrocaUsage};
use prefrontal_base::op_error::ManagerOpError;

pub fn parse_retention_days(raw: Option<&str>, key: &str, default: i64) -> Result<i64, String> {
    let Some(raw) = raw else {
        return Ok(default);
    };
    let value: Value = serde_json::from_str(raw)
        .map_err(|error| format!("{key} must be a JSON integer: {error}"))?;
    let days = value
        .as_i64()
        .ok_or_else(|| format!("{key} must be a JSON integer"))?;
    if !(1..=3650).contains(&days) {
        return Err(format!("{key} must be between 1 and 3650 days"));
    }
    Ok(days)
}

pub fn parse_page_params(
    params: &Value,
    cursor_namespace: &str,
) -> Result<(Option<i64>, usize), ManagerOpError> {
    let limit = match params.get("limit") {
        None | Some(Value::Null) => 50,
        Some(Value::Number(number)) => number
            .as_u64()
            .filter(|limit| *limit > 0)
            .map(|limit| limit.min(200) as usize)
            .ok_or_else(|| ManagerOpError::invalid("limit must be a positive integer"))?,
        Some(_) => return Err(ManagerOpError::invalid("limit must be a positive integer")),
    };
    let before = match params.get("cursor") {
        None | Some(Value::Null) => None,
        Some(Value::String(cursor)) => Some(
            cursor
                .strip_prefix(&format!("{cursor_namespace}:"))
                .and_then(|ordinal| ordinal.parse::<i64>().ok())
                .filter(|ordinal| *ordinal > 0)
                .ok_or_else(|| ManagerOpError::invalid("cursor is invalid for this operation"))?,
        ),
        Some(_) => return Err(ManagerOpError::invalid("cursor must be a string")),
    };
    Ok((before, limit))
}

pub fn parsed_json(raw: &str) -> Value {
    serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.to_string()))
}

pub fn camelize_json_keys(value: Value) -> Value {
    match value {
        Value::Array(values) => Value::Array(values.into_iter().map(camelize_json_keys).collect()),
        Value::Object(values) => Value::Object(
            values
                .into_iter()
                .map(|(key, value)| {
                    let mut upper_next = false;
                    let key = key
                        .chars()
                        .filter_map(|character| {
                            if character == '_' {
                                upper_next = true;
                                None
                            } else if upper_next {
                                upper_next = false;
                                Some(character.to_ascii_uppercase())
                            } else {
                                Some(character)
                            }
                        })
                        .collect();
                    (key, camelize_json_keys(value))
                })
                .collect(),
        ),
        scalar => scalar,
    }
}

pub fn wire_plan_value(value: Value) -> Value {
    let mut value = camelize_json_keys(value);
    fn lower_classes(value: &mut Value) {
        match value {
            Value::Array(values) => values.iter_mut().for_each(lower_classes),
            Value::Object(values) => {
                if let Some(Value::String(class)) = values.get_mut("class") {
                    class.make_ascii_lowercase();
                }
                values.values_mut().for_each(lower_classes);
            }
            _ => {}
        }
    }
    lower_classes(&mut value);
    value
}

pub fn stored_attempt_usage(attempt: &LlmAttemptRecord) -> Option<BrocaUsage> {
    attempt
        .usage_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|usage| broca_usage_from_value(Some(&usage)))
}

/// Reconstructs the public token-usage shape from the immutable compact summary
/// after raw attempts have been removed. A component no attempt reported
/// renders as unknown (`null`), never as a measured zero.
pub fn token_usage_rollup_from_summary(
    summary: &prefrontal_core_store::ConsultUsageSummary,
) -> Value {
    let mut total = TokenUsageTotals::default();
    let models = summary
        .models
        .iter()
        .map(|model| {
            let calls = model.calls.max(0) as u64;
            let unmeasured = model.unmeasured.max(0) as u64;
            let row = TokenUsageByModel {
                model: Value::String(model.model_key.clone()),
                calls,
                unmeasured,
                retries_used: model.retries_used.max(0) as u64,
                input: unknown_u64(model.input_tokens),
                cached_input: unknown_u64(model.cached_input),
                cache_write: unknown_u64(model.cache_write),
                output: unknown_u64(model.output_tokens),
                reasoning: unknown_u64(model.reasoning_tokens),
            };
            total.calls = total.calls.saturating_add(calls);
            total.unmeasured = total.unmeasured.saturating_add(unmeasured);
            total.retries_used = total.retries_used.saturating_add(row.retries_used);
            add_unknown(&mut total.input, row.input);
            add_unknown(&mut total.cached_input, row.cached_input);
            add_unknown(&mut total.cache_write, row.cache_write);
            add_unknown(&mut total.output, row.output);
            add_unknown(&mut total.reasoning, row.reasoning);
            row
        })
        .collect();
    let mut rendered = serde_json::to_value(TokenUsageRollup { models, total })
        .unwrap_or_else(|_| json!({ "models": [], "total": TokenUsageTotals::default() }));
    if let Some(object) = rendered.as_object_mut() {
        object.insert("anomalyRows".into(), json!(summary.anomaly_rows));
        object.insert(
            "aggregationVersion".into(),
            json!(summary.aggregation_version),
        );
    }
    rendered
}

/// Produces a deterministic, pure accounting view over every raw attempt, including
/// attempts for which the provider did not report usage.
pub fn token_usage_rollup(attempts: &[LlmAttemptRecord]) -> Value {
    let mut by_model = BTreeMap::<String, TokenUsageByModel>::new();
    let mut total = TokenUsageTotals::default();
    for attempt in attempts {
        let model = attempt_usage_model(attempt);
        let usage = stored_attempt_usage(attempt);
        total.record(usage.as_ref());
        by_model
            .entry(model.to_string())
            .or_insert_with(|| TokenUsageByModel::new(model))
            .record(usage.as_ref());
    }
    serde_json::to_value(TokenUsageRollup {
        models: by_model.into_values().collect(),
        total,
    })
    .unwrap_or_else(|_| json!({ "models": [], "total": TokenUsageTotals::default() }))
}

pub fn attempt_model_value(attempt: &LlmAttemptRecord) -> Value {
    let metadata = attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    if let Some(route_key) = metadata.as_ref().and_then(|metadata| {
        metadata
            .get("routeKey")
            .or_else(|| metadata.get("route_key"))
            .and_then(Value::as_str)
    }) {
        if let Some((provider, model)) = route_key.split_once('/') {
            return json!({"providerID": provider, "modelID": model});
        }
    }
    serde_json::from_str::<Value>(&attempt.send_payload_json)
        .ok()
        .and_then(|payload| payload.get("model").cloned())
        .unwrap_or(Value::Null)
}

pub fn compact_claim_ref(reference: &str, aliases: &BTreeMap<String, String>) -> String {
    reference
        .split_once("::")
        .and_then(|(member, claim)| aliases.get(member).map(|alias| format!("{alias}.{claim}")))
        .unwrap_or_else(|| reference.to_string())
}

pub fn compact_member_ref(member: &str, aliases: &BTreeMap<String, String>) -> String {
    aliases
        .get(member)
        .cloned()
        .unwrap_or_else(|| member.to_string())
}

pub fn pretty_json(value: Option<&Value>) -> String {
    value
        .map(|value| serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string()))
        .unwrap_or_else(|| "null".to_string())
}

/// Render the consult result as readable markdown: synthesis and member
/// narratives as prose, claims as lists. The mechanical remainder (header,
/// matrix, refs) comes back as the second tuple element for the caller to
/// write to a SIBLING diagnostics file - agents are told to read the
/// markdown, and the appendix dwarfed the prose ~10:1 in live outputs.
/// A recommendation entry should read as prose. Entries are usually plain
/// strings, but aggregators sometimes emit claim OBJECTS (or JSON-stringified
/// objects) shaped `{claim_id, statement}` despite the prompt contract; render
/// the statement text and drop the internal claim id rather than dumping JSON
/// at the reader.
pub fn recommendation_entry_text(entry: &Value) -> String {
    if let Some(text) = entry.as_str() {
        let trimmed = text.trim();
        // A stringified claim object: parse and unwrap the statement.
        if trimmed.starts_with('{') {
            if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                if let Some(statement) = parsed["statement"].as_str() {
                    return statement.trim().to_string();
                }
            }
        }
        return trimmed.to_string();
    }
    if let Some(statement) = entry["statement"].as_str() {
        return statement.trim().to_string();
    }
    entry.to_string()
}

pub fn attempt_error_code(attempt: &LlmAttemptRecord) -> Option<String> {
    attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.get("code").and_then(Value::as_str).map(str::to_owned))
}

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsageTotals {
    pub calls: u64,
    pub unmeasured: u64,
    retries_used: u64,
    pub input: Option<u64>,
    pub cached_input: Option<u64>,
    pub cache_write: Option<u64>,
    pub output: Option<u64>,
    pub reasoning: Option<u64>,
}

/// A stored component sum reads back unknown exactly when no attempt
/// reported that component.
fn unknown_u64(value: Option<i64>) -> Option<u64> {
    value.map(|value| value.max(0) as u64)
}

/// A reported component adds to the total; an unknown one leaves it alone,
/// so a present total is the sum of what was reported (a lower bound when
/// some rows omitted that component) and stays unknown only while nothing
/// reported it.
fn add_unknown(slot: &mut Option<u64>, value: Option<u64>) {
    if let Some(value) = value {
        *slot = Some(slot.unwrap_or(0).saturating_add(value));
    }
}

impl TokenUsageTotals {
    pub fn record(&mut self, usage: Option<&BrocaUsage>) {
        self.calls = self.calls.saturating_add(1);
        let Some(usage) = usage else {
            self.unmeasured = self.unmeasured.saturating_add(1);
            return;
        };
        self.retries_used = self.retries_used.saturating_add(usage.retries_used);
        add_unknown(&mut self.input, Some(usage.input_tokens));
        add_unknown(&mut self.cached_input, Some(usage.cached_input_tokens));
        add_unknown(&mut self.cache_write, Some(usage.cache_write_tokens));
        add_unknown(&mut self.output, Some(usage.output_tokens));
        add_unknown(&mut self.reasoning, usage.reasoning_tokens);
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsageByModel {
    model: Value,
    calls: u64,
    unmeasured: u64,
    retries_used: u64,
    input: Option<u64>,
    cached_input: Option<u64>,
    cache_write: Option<u64>,
    output: Option<u64>,
    reasoning: Option<u64>,
}

impl TokenUsageByModel {
    fn new(model: Value) -> Self {
        Self {
            model,
            calls: 0,
            unmeasured: 0,
            retries_used: 0,
            input: None,
            cached_input: None,
            cache_write: None,
            output: None,
            reasoning: None,
        }
    }

    pub fn record(&mut self, usage: Option<&BrocaUsage>) {
        let mut totals = TokenUsageTotals {
            calls: self.calls,
            unmeasured: self.unmeasured,
            retries_used: self.retries_used,
            input: self.input,
            cached_input: self.cached_input,
            cache_write: self.cache_write,
            output: self.output,
            reasoning: self.reasoning,
        };
        totals.record(usage);
        self.calls = totals.calls;
        self.unmeasured = totals.unmeasured;
        self.retries_used = totals.retries_used;
        self.input = totals.input;
        self.cached_input = totals.cached_input;
        self.cache_write = totals.cache_write;
        self.output = totals.output;
        self.reasoning = totals.reasoning;
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsageRollup {
    models: Vec<TokenUsageByModel>,
    total: TokenUsageTotals,
}

fn attempt_usage_model(attempt: &LlmAttemptRecord) -> Value {
    let route_key = attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|context| {
            context
                .get("route_key")
                .or_else(|| context.get("routeKey"))
                .or_else(|| context.pointer("/member/route_key"))
                .or_else(|| context.pointer("/member/routeKey"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        });
    if let Some(route_key) = route_key {
        return json!(route_key);
    }
    serde_json::from_str::<Value>(&attempt.send_payload_json)
        .ok()
        .and_then(|payload| payload.get("model").cloned())
        .unwrap_or(Value::Null)
}

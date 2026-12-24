//! Structured output for core's JSON reply contracts.
//!
//! Several model calls must answer with exactly one JSON value that core then decodes
//! into a Rust type (the sidekick classifier's lane, the comment reviewer's flags, the wake
//! author's plan, the knowhow re-rank's ids, and the Athena consult and spec campaign
//! replies in the consult reply contracts). Broca (llm-runner
//! 0.2.5) shapes such a reply with a JSON Schema sent as `structured_output` on
//! `session.send`, and reports per run whether the provider enforced the schema
//! (`enforced`) or was only asked to follow it (`best_effort`). A tool-free call uses
//! `final_text` mode (the JSON stays in final text, with a validated value also reported in run
//! status); a panel seat that runs a tool loop uses `submit_tool` mode, where the run ends with
//! one `submit_result` call and the value comes back as `structured_output.value`.
//!
//! A [`OneshotContract`] names one such call, generates its schema from the Rust type the
//! caller already decodes into (so the two cannot drift), and keeps the caller's own decoder
//! as the check of whether a reply parsed. The decoder stays the backstop: a `best_effort`
//! run, or a runner that does not advertise the `structured_output` group, behaves exactly
//! as before.
//!
//! Accounting: every call that carries a contract records, on an `observe_runs` row
//! (`kind = 'oneshot'`; a consult or seat attempt's row is keyed by its run id), a
//! `structuredOutput` object in `detail_json` with the contract id,
//! Broca's `enforcement` (`enforced`, `best_effort`, or `none` when the run reported no
//! structured output: the runner did not advertise the group, or the status could not be
//! read), its `reason` and `validation`, and `replyParses` (whether the caller's decoder
//! accepted the reply; a `false` is the reply the caller retries). Enforcement and retry
//! rates per contract are one query away:
//!
//! ```sql
//! SELECT json_extract(detail_json, '$.structuredOutput.contract')    AS contract,
//!        json_extract(detail_json, '$.structuredOutput.enforcement') AS enforcement,
//!        count(*) AS runs,
//!        sum(json_extract(detail_json, '$.structuredOutput.replyParses') = 0) AS unparsed
//! FROM observe_runs
//! WHERE kind = 'oneshot' AND json_extract(detail_json, '$.structuredOutput') IS NOT NULL
//! GROUP BY 1, 2;
//! ```

use std::fmt;

use cortexkit_role_llm_runner::structured_output::{Mode, StructuredOutput, FIELD};
use serde::Deserialize;
use serde_json::{json, Value};

/// The `session.send` member that carries the request (`structured_output`).
pub const SEND_FIELD: &str = FIELD;

/// The capability group a runner lists in `role.describe` when it accepts
/// `structured_output` on `session.send`.
pub const CAPABILITY: &str = "structured_output";

/// One model call whose reply must be one JSON value: a tool-free one-shot or consult
/// attempt (`final_text` mode), or a tool-loop panel seat that ends its run with one
/// `submit_result` call (`submit_tool` mode).
#[derive(Clone, Copy)]
pub struct OneshotContract {
    /// Stable id used in run accounting; the role or lane that answers.
    pub id: &'static str,
    /// The schema name a provider sees: 1 to 48 of `[a-z0-9_]`.
    pub name: &'static str,
    mode: Mode,
    schema: fn() -> Value,
    reply_parses: fn(&str) -> bool,
}

impl OneshotContract {
    /// A tool-free contract: the JSON stays in the run's final text.
    pub const fn new(
        id: &'static str,
        name: &'static str,
        schema: fn() -> Value,
        reply_parses: fn(&str) -> bool,
    ) -> Self {
        Self {
            id,
            name,
            mode: Mode::FinalText,
            schema,
            reply_parses,
        }
    }

    /// A tool-loop contract: Broca adds the `submit_result` tool, whose input schema is
    /// this contract, and the run ends at the call. The value comes back on `run.status`
    /// and `run.result` as `structured_output.value`, not in the final text.
    pub const fn submit_tool(
        id: &'static str,
        name: &'static str,
        schema: fn() -> Value,
        reply_parses: fn(&str) -> bool,
    ) -> Self {
        Self {
            id,
            name,
            mode: Mode::SubmitTool,
            schema,
            reply_parses,
        }
    }

    pub fn mode(&self) -> Mode {
        self.mode
    }

    /// The JSON Schema (draft 2020-12) generated from the type the caller decodes into.
    pub fn schema(&self) -> Value {
        (self.schema)()
    }

    /// Whether the caller's own decoder accepts `reply`.
    pub fn reply_parses(&self, reply: &str) -> bool {
        (self.reply_parses)(reply)
    }

    /// The `structured_output` member of the send. In `final_text` mode the JSON stays in
    /// the run's final text and the existing text decoders keep working; in `submit_tool`
    /// mode the value arrives as `structured_output.value`.
    pub fn send_member(&self) -> Value {
        serde_json::to_value(self.request()).expect("a structured-output request is plain JSON")
    }

    fn request(&self) -> StructuredOutput {
        StructuredOutput::new(self.mode, self.schema()).with_name(self.name)
    }

    /// SHA-256 (hex) of the schema's RFC 8785 (JCS) bytes: the bytes Broca freezes on the
    /// run. One build sends one schema per contract, so equal digests on two attempts mean
    /// the provider saw the same schema.
    pub fn schema_digest(&self) -> String {
        use sha2::{Digest, Sha256};
        let bytes = self
            .request()
            .schema_jcs()
            .expect("a generated schema has a JCS encoding");
        format!("{:x}", Sha256::digest(bytes))
    }

    /// The record kept on an attempt's frozen send under [`FROZEN_CONTRACT_KEY`].
    pub fn frozen_record(&self) -> Value {
        json!({
            "contract": self.id,
            "mode": self.mode.as_str(),
            "schemaJcsSha256": self.schema_digest(),
        })
    }
}

impl fmt::Debug for OneshotContract {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("OneshotContract")
            .field(&self.id)
            .finish()
    }
}

impl PartialEq for OneshotContract {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for OneshotContract {}

/// The member of a stored attempt send that names the contract the send carries, with its
/// mode and schema digest, so the attempt row records which schema the provider saw. Core
/// keeps it on the frozen send for accounting; [`strip_core_members`] removes it before the
/// send reaches Broca.
pub const FROZEN_CONTRACT_KEY: &str = "structured_output_contract";

/// Core-only admission hint, retained on frozen retries and removed at the final wire boundary.
/// A bounded recovery failure starts a legacy-text run without Broca's reserved submit tool.
pub const LEGACY_MASON_RESULT_KEY: &str = "core_legacy_mason_result";

pub fn strip_legacy_mason_hint(payload: &mut Value) {
    if let Some(object) = payload.as_object_mut() {
        if object
            .remove(LEGACY_MASON_RESULT_KEY)
            .and_then(|value| value.as_bool())
            == Some(true)
        {
            object.remove(SEND_FIELD);
        }
    }
}

/// The tool name Broca reserves for `submit_tool` mode.
pub const SUBMIT_RESULT_TOOL: &str =
    cortexkit_role_llm_runner::structured_output::SUBMIT_RESULT_TOOL;

/// Put `contract` on a stored send: its `structured_output` member (which the send path
/// drops again unless the runner's role.describe lists the [`CAPABILITY`] group) and its [`FROZEN_CONTRACT_KEY`]
/// record. Refused when the send declares a tool named `submit_result`: Broca reserves that
/// name for the contract's own tool, and admitting a provider tool under it would let a
/// model call that tool believing it submitted its answer.
pub fn attach_to_send(contract: &OneshotContract, payload: &mut Value) -> Result<(), String> {
    refuse_reserved_tool(payload.get("tools").unwrap_or(&Value::Null))?;
    payload[SEND_FIELD] = contract.send_member();
    payload[FROZEN_CONTRACT_KEY] = contract.frozen_record();
    Ok(())
}

/// Refuse a tool declaration list that names `submit_result`.
pub fn refuse_reserved_tool(tools: &Value) -> Result<(), String> {
    let reserved = tools.as_array().is_some_and(|tools| {
        tools.iter().any(|tool| {
            tool.get("name").and_then(Value::as_str) == Some(SUBMIT_RESULT_TOOL)
                || tool.as_str() == Some(SUBMIT_RESULT_TOOL)
        })
    });
    if reserved {
        return Err(format!(
            "a provider tool may not be named {SUBMIT_RESULT_TOOL}: Broca reserves that name for structured output"
        ));
    }
    Ok(())
}

/// Remove the members core keeps on a stored send for itself.
pub fn strip_core_members(payload: &mut Value) {
    if let Some(object) = payload.as_object_mut() {
        object.remove(FROZEN_CONTRACT_KEY);
    }
}

/// The contract id a stored send carries, if any.
pub fn frozen_contract_id(payload: &Value) -> Option<&str> {
    payload.get(FROZEN_CONTRACT_KEY)?.get("contract")?.as_str()
}

/// Every one-shot contract core sends a schema for.
pub const WIRED_CONTRACTS: [OneshotContract; 1] = [crate::wake_author::WAKE_AUTHOR_CONTRACT];

/// The JSON Schema of `T` as schemars generates it from the serde attributes the decoder
/// uses (draft 2020-12, with a `$schema` member Broca accepts), closed by [`close_objects`]
/// so a provider can enforce it strictly. Doc comments are dropped: schemars turns them into
/// `description` keywords, which a provider shows the model, and they are written for
/// maintainers. The role's own prompt tells the model what to write. Dropping `default`
/// keywords also keeps the markers some lenient decoders fill an omitted field with ("[spec
/// member summary omitted by producer]") from reaching the model as the value to write.
pub fn schema_for<T: schemars::JsonSchema>() -> Value {
    let mut schema =
        serde_json::to_value(schemars::schema_for!(T)).expect("a generated schema is plain JSON");
    drop_descriptions(&mut schema);
    drop_numeric_bounds(&mut schema);
    close_objects(&mut schema);
    schema
}

/// Bring a generated schema into the subset OpenAI's strict structured outputs accept, the
/// narrowest subset a route enforces: OpenAI refuses a schema outside it with HTTP 400
/// `invalid_json_schema`, and Broca then only asks the model to follow it. Every object that
/// lists `properties` lists all of them in `required` and sets `additionalProperties: false`.
/// A field the decoder treats as optional is an `Option`, which schemars already makes
/// nullable, so requiring it asks the model for an explicit `null` that the decoder reads as
/// absent. The `default` values and the integer `format` hints (`uint`, `int64`) schemars
/// adds are dropped, because strict mode refuses them and every member is required anyway.
/// An object without `properties` (a free-form map) is left open, because no closed shape
/// can be inferred for it. It stays outside the subset: the strict-subset test in
/// `structured_output_tests.rs` names it, and the contract that sends it must replace it
/// with a closed shape in its own schema function (as `wake_plan_schema` does).
fn close_objects(schema: &mut Value) {
    let Value::Object(members) = schema else {
        return;
    };
    members.remove("default");
    collapse_const_choice(members);
    // Strict mode refuses `oneOf`. schemars emits it for an internally tagged enum, whose
    // branches each fix a different tag value and so can never both match: as `anyOf` the
    // schema accepts exactly the same values. A string `const` is written as a one-value
    // `enum`, the form every strict provider documents.
    if let Some(branches) = members.remove("oneOf") {
        members.insert("anyOf".to_string(), branches);
    }
    if let Some(value) = members
        .get("const")
        .filter(|value| value.is_string())
        .cloned()
    {
        members.remove("const");
        members.insert("enum".to_string(), Value::Array(vec![value]));
    }
    let is_string = match members.get("type") {
        Some(Value::String(kind)) => kind == "string",
        Some(Value::Array(kinds)) => kinds.iter().any(|kind| kind == "string"),
        _ => false,
    };
    if !is_string {
        members.remove("format");
    }
    if let Some(Value::Object(properties)) = members.get("properties") {
        let names = properties.keys().cloned().map(Value::String).collect();
        members.insert("required".to_string(), Value::Array(names));
        members.insert("additionalProperties".to_string(), Value::Bool(false));
    }
    for (keyword, value) in members.iter_mut() {
        match (keyword.as_str(), value) {
            ("properties" | "$defs", Value::Object(named)) => {
                named.values_mut().for_each(close_objects);
            }
            ("anyOf" | "oneOf" | "allOf" | "prefixItems", Value::Array(schemas)) => {
                schemas.iter_mut().for_each(close_objects);
            }
            ("items" | "additionalProperties", value) => close_objects(value),
            _ => {}
        }
    }
}

/// Remove the bounds and integer formats schemars derives from Rust number types
/// (`minimum: 0` and `format: "uint32"` for a `u32`), and `maxItems`. Anthropic refuses a
/// strict tool input schema carrying them ("For 'integer' type, property 'minimum' is not
/// supported"), which fails the whole request. The decoder still enforces the Rust type,
/// so an out-of-range value gets the contract's repair re-ask instead.
fn drop_numeric_bounds(schema: &mut Value) {
    for keyword in [
        "minimum",
        "maximum",
        "exclusiveMinimum",
        "exclusiveMaximum",
        "multipleOf",
        "maxItems",
    ] {
        drop_keyword(schema, keyword);
    }
    drop_numeric_formats(schema);
}

/// Remove `format` from integer and number schemas only; a string `format` is left alone.
fn drop_numeric_formats(schema: &mut Value) {
    match schema {
        Value::Object(members) => {
            let numeric = match members.get("type") {
                Some(Value::String(kind)) => kind == "integer" || kind == "number",
                Some(Value::Array(kinds)) => kinds
                    .iter()
                    .any(|kind| kind == "integer" || kind == "number"),
                _ => false,
            };
            if numeric {
                members.remove("format");
            }
            for (member, value) in members.iter_mut() {
                match (member.as_str(), value) {
                    ("properties" | "$defs" | "patternProperties", Value::Object(named)) => {
                        named.values_mut().for_each(drop_numeric_formats);
                    }
                    ("const" | "enum" | "default" | "examples", _) => {}
                    (_, value) => drop_numeric_formats(value),
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(drop_numeric_formats),
        _ => {}
    }
}

/// Remove every `description` keyword, leaving a property that happens to be named
/// `description` (a key of a `properties` map) in place.
fn drop_descriptions(schema: &mut Value) {
    drop_keyword(schema, "description");
}

/// Remove every `keyword` from a schema, leaving a property of that name (a key of a
/// `properties` map) and keyword values that are instance data in place.
fn drop_keyword(schema: &mut Value, keyword: &str) {
    match schema {
        Value::Object(members) => {
            members.remove(keyword);
            for (member, value) in members.iter_mut() {
                match (member.as_str(), value) {
                    ("properties" | "$defs" | "patternProperties", Value::Object(named)) => {
                        named
                            .values_mut()
                            .for_each(|schema| drop_keyword(schema, keyword));
                    }
                    ("const" | "enum" | "default" | "examples", _) => {}
                    (_, value) => drop_keyword(value, keyword),
                }
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|schema| drop_keyword(schema, keyword)),
        _ => {}
    }
}

/// Rewrite a `oneOf` whose every branch is a string `const` or a string `enum` as one string
/// `enum` of all their values. schemars emits that `oneOf` for an enum some of whose variants
/// carry doc comments (the comments became the branches' descriptions, already dropped), and
/// strict mode refuses `oneOf`. Both forms accept exactly the same strings.
fn collapse_const_choice(members: &mut serde_json::Map<String, Value>) {
    let Some(Value::Array(branches)) = members.get("oneOf") else {
        return;
    };
    let values: Option<Vec<Vec<Value>>> = branches
        .iter()
        .map(|branch| {
            let branch = branch.as_object()?;
            let only_choice = branch
                .keys()
                .all(|key| matches!(key.as_str(), "const" | "enum" | "type"));
            let typed_string = branch.get("type").is_none_or(|kind| kind == "string");
            let values = match (branch.get("const"), branch.get("enum")) {
                (Some(value), None) => vec![value.clone()],
                (None, Some(Value::Array(values))) => values.clone(),
                _ => return None,
            };
            (only_choice && typed_string && values.iter().all(Value::is_string)).then_some(values)
        })
        .collect();
    if let Some(values) = values.filter(|values| !values.is_empty()) {
        members.remove("oneOf");
        members.insert("type".to_string(), json!("string"));
        members.insert(
            "enum".to_string(),
            Value::Array(values.into_iter().flatten().collect()),
        );
    }
}

/// Whether a `role.describe` reply lists the `structured_output` group on an llm-runner/v1
/// major that serves `session.send`. Anything less means the runner would refuse the member,
/// so the send goes out exactly as it did before structured output existed.
pub fn advertised(describe: &Value) -> bool {
    let sends = describe
        .get("majors")
        .and_then(Value::as_array)
        .is_some_and(|majors| {
            majors.iter().any(|major| {
                major.get("version").and_then(Value::as_str) == Some("llm-runner/v1")
                    && major
                        .get("ops")
                        .and_then(Value::as_array)
                        .is_some_and(|ops| ops.iter().any(|op| op.as_str() == Some("session.send")))
            })
        });
    sends
        && describe
            .get("capabilities")
            .and_then(Value::as_array)
            .is_some_and(|groups| {
                groups
                    .iter()
                    .any(|group| group.as_str() == Some(CAPABILITY))
            })
}

/// What Broca reported about one run's structured output. Decoded leniently: every member
/// is an open string, as the llm-runner contract asks of consumers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, serde::Serialize)]
pub struct RunReport {
    pub enforcement: String,
    #[serde(default)]
    pub reason: Option<String>,
    pub validation: String,
    /// `final_text` or `submit_tool`, as the run was admitted.
    #[serde(default)]
    pub mode: Option<String>,
    /// The value the model produced: on `passed`, and on `failed` when it parsed as JSON.
    /// A JSON `null` value is kept as `Some(Value::Null)`.
    #[serde(default, deserialize_with = "present")]
    pub value: Option<Value>,
    /// On `submit_tool`: the calls of the submitting step Broca never dispatched.
    #[serde(default)]
    pub skipped_siblings: Option<Vec<SkippedSibling>>,
    /// On `failed`: Broca's messages saying where the value does not match the schema
    /// (`#/answer: 42 is not of type "string"`). Read leniently: a non-string item is kept
    /// as its JSON text, and a member that is not a list is treated as absent.
    #[serde(default, deserialize_with = "error_messages")]
    pub errors: Option<Vec<String>>,
}

/// A call of the submitting step that Broca never dispatched (kept for audit).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, serde::Serialize)]
pub struct SkippedSibling {
    pub tool_call_id: String,
    pub tool: String,
}

/// Decode a member that is present as `Some`, keeping JSON `null`.
fn present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

/// Decode Broca's `errors` list without ever failing the whole report over its shape.
fn error_messages<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error> {
    Ok(match Value::deserialize(deserializer)? {
        Value::Array(items) => Some(
            items
                .into_iter()
                .map(|item| match item {
                    Value::String(message) => message,
                    other => other.to_string(),
                })
                .collect(),
        ),
        _ => None,
    })
}

/// The most validation messages a re-ask or an attempt error quotes; Broca can list one
/// per mismatching member, and the first few already show the model what to fix.
const QUOTED_VALIDATION_ERRORS: usize = 8;

impl RunReport {
    /// Read the `structured_output` member of a `run.status` or `run.result` reply. A
    /// member that does not decode is treated as absent rather than failing the status read.
    pub fn from_status_member(member: Option<&Value>) -> Option<Self> {
        member.and_then(|value| serde_json::from_value(value.clone()).ok())
    }

    /// The reply to decode from this report: the produced value as JSON text, only when
    /// Broca's validation `passed`. `None` when the validation is `absent` (no value came
    /// back: the model never called `submit_result`, or answered in text), and when it
    /// `failed`: a value Broca found outside the schema is never decoded as the reply. A
    /// caller tells the two apart with [`Self::invalid_submission`].
    pub fn submitted_reply(&self) -> Option<String> {
        if self.validation != cortexkit_role_llm_runner::structured_output::validation::PASSED {
            return None;
        }
        self.value
            .as_ref()
            .filter(|value| !value.is_null())
            .map(Value::to_string)
    }

    /// Whether Broca reported that the value the model produced does not match the schema.
    pub fn validation_failed(&self) -> bool {
        self.validation == cortexkit_role_llm_runner::structured_output::validation::FAILED
    }

    /// An explicit no-submission report is different from an unavailable report: a
    /// submit-tool caller can ask for the answer once before trying transcript text.
    pub fn submission_absent(&self, contract_mode: Mode) -> bool {
        self.mode
            .as_deref()
            .map_or(contract_mode == Mode::SubmitTool, |mode| {
                mode == Mode::SubmitTool.as_str()
            })
            && self.validation == cortexkit_role_llm_runner::structured_output::validation::ABSENT
    }

    /// The invalid reply of a `submit_tool` run whose `submit_result` input failed Broca's
    /// validation: in that mode the value is the run's whole answer, so the reply is
    /// refused as invalid (and re-asked) rather than decoded or replaced by the final text.
    /// `None` for any other report, including a `final_text` run whose validation failed,
    /// where the final text stays the reply and the caller's own decoder judges it, as it
    /// does for a run that reported no value.
    pub fn invalid_submission(&self, contract_mode: Mode) -> Option<InvalidSubmission> {
        let submit_tool = match self.mode.as_deref() {
            Some(mode) => mode == Mode::SubmitTool.as_str(),
            None => contract_mode == Mode::SubmitTool,
        };
        if !submit_tool || !self.validation_failed() {
            return None;
        }
        let errors = self.errors.clone().unwrap_or_default();
        let mut detail = "structured output failed validation".to_string();
        if errors.is_empty() {
            detail.push_str(" (Broca listed no errors)");
        } else {
            let quoted = errors
                .iter()
                .take(QUOTED_VALIDATION_ERRORS)
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join("; ");
            detail.push_str(&format!(": {quoted}"));
            if errors.len() > QUOTED_VALIDATION_ERRORS {
                detail.push_str(&format!(
                    "; and {} more",
                    errors.len() - QUOTED_VALIDATION_ERRORS
                ));
            }
        }
        detail.push_str(&format!("; enforcement {}", self.enforcement));
        if let Some(reason) = &self.reason {
            detail.push_str(&format!(" ({reason})"));
        }
        Some(InvalidSubmission {
            detail,
            value_text: self
                .value
                .as_ref()
                .filter(|value| !value.is_null())
                .map(Value::to_string),
            record: json!({
                "validation": self.validation,
                "enforcement": self.enforcement,
                "reason": self.reason,
                "errors": errors,
            }),
        })
    }

    /// The canonical JSON reply when Broca enforced and passed the schema.
    /// This value survives provider envelopes the transcript reader cannot unwrap.
    pub fn enforced_validated_reply(&self) -> Option<String> {
        if self
            .mode
            .as_deref()
            .is_some_and(|mode| mode != "final_text")
            || self.enforcement != "enforced"
            || self.validation != "passed"
        {
            return None;
        }
        self.value
            .as_ref()
            .filter(|value| !value.is_null())
            .map(Value::to_string)
    }
}

/// A `submit_tool` answer Broca reported as failing validation (see
/// [`RunReport::invalid_submission`]).
#[derive(Debug, Clone, PartialEq)]
pub struct InvalidSubmission {
    /// One line naming the failure and Broca's errors, for the attempt error and the re-ask.
    pub detail: String,
    /// The value the model submitted, as JSON text, kept as the rejected reply for audit.
    pub value_text: Option<String>,
    /// What Broca reported, recorded on the attempt error under [`INVALID_SUBMISSION_KEY`].
    pub record: Value,
}

/// Select the answer before reading transcript text. A refused submission must not be
/// replaced by a different answer the model also wrote in its final message.
pub enum ContractReply {
    Submitted(String),
    Invalid(InvalidSubmission),
    Absent,
    Text,
}

impl ContractReply {
    pub fn from_report(report: Option<&RunReport>, mode: Mode) -> Self {
        if let Some(report) = report {
            if let Some(invalid) = report.invalid_submission(mode) {
                return Self::Invalid(invalid);
            }
            if let Some(reply) = report.submitted_reply() {
                return Self::Submitted(reply);
            }
            if report.submission_absent(mode) {
                return Self::Absent;
            }
        }
        Self::Text
    }
}

/// Return `submit_tool` or `text`, using the same labels for worker delivery and
/// the observations that count how contract replies arrived.
pub fn declaration_source(report: Option<&RunReport>, mode: Mode) -> &'static str {
    let submit_tool = report
        .and_then(|report| report.mode.as_deref())
        .map_or(mode == Mode::SubmitTool, |mode| mode == "submit_tool");
    if submit_tool
        && !matches!(
            ContractReply::from_report(report, mode),
            ContractReply::Text | ContractReply::Absent
        )
    {
        "submit_tool"
    } else {
        "text"
    }
}

/// The attempt-error member that marks a reply refused because its structured output
/// failed Broca's validation. A retry of such an attempt shows the model the failure.
pub const INVALID_SUBMISSION_KEY: &str = "structured_output";

impl InvalidSubmission {
    /// The attempt error for this refusal, under the phase's own reply-refusal `code`, so
    /// the phase's retry ladder treats it like any other reply its decoder refused.
    pub fn attempt_error(&self, code: &str) -> Value {
        json!({
            "code": code,
            "detail": self.detail,
            INVALID_SUBMISSION_KEY: self.record,
        })
    }
}

/// The validation failure an attempt error records, when the attempt's reply was refused
/// because its structured output failed Broca's validation.
pub fn recorded_invalid_submission(error_json: Option<&str>) -> Option<String> {
    let error = serde_json::from_str::<Value>(error_json?).ok()?;
    let failed = error
        .get(INVALID_SUBMISSION_KEY)?
        .get("validation")?
        .as_str()?
        == cortexkit_role_llm_runner::structured_output::validation::FAILED;
    failed.then(|| {
        error
            .get("detail")
            .and_then(Value::as_str)
            .unwrap_or("structured output failed validation")
            .to_string()
    })
}

/// The text a retry or in-session re-ask appends after a reply whose `submit_result`
/// input failed validation: what Broca said was wrong, and how to submit again.
pub fn invalid_submission_reask(detail: &str) -> String {
    format!(
        "STRUCTURED OUTPUT REJECTED\nYour last submit_result input was refused: {detail}.\nCall submit_result exactly once. Its input is the reply object itself, with the members the submit_result schema names at its top level (do not wrap it in another object), and every listed error corrected."
    )
}

/// The `structuredOutput` object a one-shot records on its observation row.
pub fn observation_detail(
    contract: &OneshotContract,
    report: Option<&RunReport>,
    reply: Option<&str>,
) -> Value {
    let mut detail = json!({
        "contract": contract.id,
        "enforcement": report.map_or("none", |report| report.enforcement.as_str()),
    });
    if let Some(report) = report {
        if let Some(reason) = &report.reason {
            detail["reason"] = json!(reason);
        }
        detail["validation"] = json!(report.validation);
        if let Some(errors) = report.errors.as_ref().filter(|errors| !errors.is_empty()) {
            detail["validationErrors"] = json!(errors);
        }
        if let Some(skipped) = report
            .skipped_siblings
            .as_ref()
            .filter(|skipped| !skipped.is_empty())
        {
            detail["skippedSiblings"] = skipped
                .iter()
                .map(|sibling| json!({"toolCallId": sibling.tool_call_id, "tool": sibling.tool}))
                .collect();
        }
    }
    if let Some(reply) = reply {
        detail["replyParses"] = json!(contract.reply_parses(reply));
    }
    detail
}

#[cfg(any(test, feature = "test-support"))]
#[path = "structured_output_tests.rs"]
pub mod tests;
#[test]
fn fork_answer_structured_output_advertisement_is_unchanged() {
    crate::llm_runner_consumer::broca_fork_answer_tests::unchanged(|description| {
        let enabled = advertised(description);
        assert!(enabled);
        enabled
    });
}

#[test]
fn send_promote_structured_output_advertisement_is_unchanged() {
    crate::llm_runner_consumer::send_promote_describe_tests::unchanged(|description| {
        let enabled = advertised(description);
        assert!(!enabled);
        enabled
    });
}

#[cfg(test)]
use cortexkit_role_llm_runner::send::SendRequest;
#[cfg(test)]
use serde_json::json;

use super::*;

#[test]
fn submit_tool_absent_is_distinct_from_missing_or_final_text_reports() {
    let absent = RunReport::from_status_member(Some(&json!({
        "enforcement":"enforced", "mode":"submit_tool", "validation":"absent"
    })))
    .unwrap();
    assert!(matches!(
        ContractReply::from_report(Some(&absent), Mode::SubmitTool),
        ContractReply::Absent
    ));
    assert!(matches!(
        ContractReply::from_report(None, Mode::SubmitTool),
        ContractReply::Text
    ));
    assert_eq!(declaration_source(Some(&absent), Mode::SubmitTool), "text");
}

/// The JSON a contract's decoder actually reads from a reply: the reply itself when it is
/// JSON, else the body of one code fence, else the outermost object or array in the prose.
#[cfg(test)]
fn decoded_body(reply: &str) -> Option<Value> {
    let trimmed = reply.trim();
    if let Ok(value) = serde_json::from_str(trimmed) {
        return Some(value);
    }
    if let Some(start) = trimmed.find("```") {
        let rest = &trimmed[start + 3..];
        let rest = rest.split_once('\n').map_or(rest, |(_, body)| body);
        if let Some(end) = rest.find("```") {
            if let Ok(value) = serde_json::from_str(rest[..end].trim()) {
                return Some(value);
            }
        }
    }
    for (open, close) in [('{', '}'), ('[', ']')] {
        if let (Some(start), Some(end)) = (trimmed.find(open), trimmed.rfind(close)) {
            if start < end {
                if let Ok(value) = serde_json::from_str(&trimmed[start..=end]) {
                    return Some(value);
                }
            }
        }
    }
    None
}

/// Replies for each contract. `accepted` replies are in the shape the schema asks for, and
/// both the schema and the decoder accept them. `legacy_accepted` replies are the shapes the
/// decoder accepted before the schemas were closed (bare lists, omitted optional keys, open
/// maps), taken from each contract's existing decoder tests and corpora: the decoder still
/// accepts them, so a route that does not enforce the schema, or a pinned older role
/// revision, keeps working, while the strict schema may refuse them. `shape_refused` replies
/// are refused for their shape, which the schema must refuse too; `decoder_only_refused`
/// replies are refused by the decoder alone, because they hold no JSON for a schema to judge
/// or break a rule a fixed schema does not express (a plan `WakePlan::validate` rejects).
/// Core's decoder stays the backstop for those.
#[cfg(test)]
struct Fixtures {
    accepted: Vec<String>,
    legacy_accepted: Vec<String>,
    shape_refused: Vec<String>,
    decoder_only_refused: Vec<String>,
}

#[cfg(test)]
fn fixtures(contract: &OneshotContract) -> Fixtures {
    match contract.id {
        // crate::wake_author and crate::wake_ops tests.
        "wake.author" => {
            let mut condition_kind = closed_existing_watch_plan();
            condition_kind["plan_kind"] = json!("condition_script");
            let mut condition_source = closed_existing_watch_plan();
            condition_source["policy_row"]["source_kind"] = json!("condition");
            let mut conditional_schedule = closed_schedule_plan();
            conditional_schedule["schedule"]["condition_ref"] = json!("release_watch");
            let mut script = closed_existing_watch_plan();
            script["script"] = json!({"source": "return true;"});
            let mut registration = closed_existing_watch_plan();
            registration["registration"] = json!({"target": "plexus"});
            let mut empty_when = closed_schedule_plan();
            empty_when["schedule"]["when_expr"] = json!("");
            Fixtures {
                accepted: vec![
                    closed_schedule_plan().to_string(),
                    format!("```json\n{}\n```", closed_schedule_plan()),
                    closed_existing_watch_plan().to_string(),
                ],
                legacy_accepted: vec![
                    crate::wake_author::tests::valid_plan_json(),
                    format!(
                        "```json\n{}\n```",
                        crate::wake_author::tests::valid_plan_json()
                    ),
                    crate::wake_ops::tests::lane_reply_schedule_plan(),
                ],
                shape_refused: vec![
                    condition_kind.to_string(),
                    condition_source.to_string(),
                    conditional_schedule.to_string(),
                    script.to_string(),
                    registration.to_string(),
                ],
                decoder_only_refused: vec![empty_when.to_string()],
            }
        }
        other => panic!("wired contract {other} has no fixtures"),
    }
}

/// A policy row in the closed reply shape: every key present, null where it does not apply.
#[cfg(test)]
fn closed_policy_row(source_kind: &str, source_key: &str) -> Value {
    json!({
        "scope": null,
        "source_kind": source_kind,
        "source_key": source_key,
        "urgency_action": "wake",
        "min_interval_ms": null,
        "coalesce_window_ms": null,
        "debounce_ms": null,
        "debounce_cap_ms": null,
        "quiet_window": null,
        "break_through": false,
    })
}

#[cfg(test)]
fn closed_schedule_plan() -> Value {
    let mut plan = json!({
        "intent_prose": "wake me at nine every morning",
        "plan_kind": "schedule",
        "policy_row": closed_policy_row("schedule", ""),
        "schedule": {
            "tz": null,
            "when_kind": "cron",
            "when_expr": "0 9 * * *",
            "payload_kind": "wake_prompt",
            "payload": { "prompt": "morning check", "title": null },
            "mint_work_allowed": false,
            "one_shot": false,
        },
        "explanation": "I will wake you at nine every morning.",
    });
    plan["policy_row"]["scope"] = json!({"kind": "global", "key": ""});
    plan["policy_row"]["quiet_window"] = json!({"start": "22:00", "end": "06:00", "zone": "UTC"});
    plan
}

#[cfg(test)]
fn closed_existing_watch_plan() -> Value {
    json!({
        "intent_prose": "reuse the release watch",
        "plan_kind": "existing_watch",
        "policy_row": closed_policy_row("external_event", "release_watch"),
        "schedule": null,
        "explanation": "I will reuse the release watch.",
    })
}

#[test]
fn every_wired_contract_schema_validates_its_existing_fixtures() {
    for contract in WIRED_CONTRACTS {
        let schema = contract.schema();
        jsonschema::meta::validate(&schema).unwrap_or_else(|error| {
            panic!("{}: schema is not draft 2020-12: {error}", contract.id)
        });
        let validator = jsonschema::validator_for(&schema)
            .unwrap_or_else(|error| panic!("{}: schema does not compile: {error}", contract.id));
        let fixtures = fixtures(&contract);
        assert!(!fixtures.accepted.is_empty(), "{}", contract.id);
        for reply in &fixtures.accepted {
            assert!(
                contract.reply_parses(reply),
                "{}: decoder refuses {reply}",
                contract.id
            );
            let body = decoded_body(reply).unwrap_or_else(|| panic!("{}: {reply}", contract.id));
            let errors: Vec<String> = validator
                .iter_errors(&body)
                .map(|e| e.to_string())
                .collect();
            assert!(
                errors.is_empty(),
                "{}: schema refuses {reply}: {errors:?}",
                contract.id
            );
        }
        for reply in &fixtures.legacy_accepted {
            assert!(
                contract.reply_parses(reply),
                "{}: decoder no longer accepts the earlier reply shape {reply}",
                contract.id
            );
        }
        for reply in &fixtures.shape_refused {
            assert!(
                !contract.reply_parses(reply),
                "{}: decoder accepts {reply}",
                contract.id
            );
            let body = decoded_body(reply).unwrap_or_else(|| panic!("{}: {reply}", contract.id));
            assert!(
                !validator.is_valid(&body),
                "{}: schema accepts {reply}",
                contract.id
            );
        }
        for reply in &fixtures.decoder_only_refused {
            assert!(
                !contract.reply_parses(reply),
                "{}: decoder accepts {reply}",
                contract.id
            );
        }
    }
}

#[test]
fn every_wired_contract_request_passes_the_runners_own_admission_checks() {
    let mut names = std::collections::BTreeSet::new();
    for contract in WIRED_CONTRACTS {
        assert!(
            names.insert(contract.name),
            "{}: duplicate schema name",
            contract.id
        );
        // Decode the member the way llm-runner 0.2.5 does on admission: name shape, schema
        // object, no external references, draft 2020-12 dialect, JCS size cap.
        let request: SendRequest = serde_json::from_value(json!({
            "prompt": "p",
            "send_id": "s1",
            "structured_output": contract.send_member(),
        }))
        .unwrap();
        let typed = request
            .structured_output()
            .unwrap_or_else(|field| panic!("{}: runner refuses {field}", contract.id))
            .unwrap();
        // A tool-free one-shot: final_text with an empty tool set is admitted.
        typed
            .check::<&str>(true, &[])
            .unwrap_or_else(|field| panic!("{}: runner refuses {field}", contract.id));
        assert_eq!(typed.effective_name(), contract.name);
        assert_eq!(typed.schema, contract.schema());
        // Stable bytes: the schema sits in the provider's cached prefix.
        assert_eq!(
            typed.schema_jcs(),
            StructuredOutput::new(Mode::FinalText, contract.schema()).schema_jcs()
        );
    }
}

#[test]
fn describe_gate_needs_the_group_on_an_llm_runner_major_that_sends() {
    let broca_0_3_214: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/broca-role-describe-v1/role_describe.json"
    ))
    .unwrap();
    let broca_0_3_206: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/broca-role-describe-v1/role_describe.0.3.206.json"
    ))
    .unwrap();
    assert!(advertised(&broca_0_3_214));
    assert!(
        !advertised(&broca_0_3_206),
        "0.3.206 predates structured output"
    );
    let mut no_send = broca_0_3_214.clone();
    no_send["majors"][0]["ops"]
        .as_array_mut()
        .unwrap()
        .retain(|op| op != "session.send");
    assert!(!advertised(&no_send));
    assert!(!advertised(&json!({})));
}

#[test]
fn observation_detail_names_the_contract_enforcement_and_parse_outcome() {
    let contract = crate::wake_author::WAKE_AUTHOR_CONTRACT;
    let best_effort = RunReport {
        enforcement: "best_effort".into(),
        reason: Some("schema_outside_subset".into()),
        validation: "failed".into(),
        ..RunReport::default()
    };
    assert_eq!(
        observation_detail(&contract, Some(&best_effort), Some("not json")),
        json!({"contract": "wake.author", "enforcement": "best_effort",
               "reason": "schema_outside_subset", "validation": "failed", "replyParses": false})
    );
    assert_eq!(
        observation_detail(
            &contract,
            None,
            Some(&crate::wake_author::tests::valid_plan_json())
        ),
        json!({"contract": "wake.author", "enforcement": "none", "replyParses": true})
    );
    assert_eq!(
        observation_detail(&contract, None, None),
        json!({"contract": "wake.author", "enforcement": "none"})
    );
}

/// Keywords a strict provider refuses. `default` is listed because strict mode requires
/// every member, so a default can never apply; `const` because the closed schemas write a
/// fixed string as a one-value `enum`, the form strict providers document. The numeric
/// bounds are refused by Anthropic in a tool input schema ("For 'integer' type, property
/// 'minimum' is not supported"), which fails the whole request.
const STRICT_REFUSED_KEYWORDS: &[&str] = &[
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "multipleOf",
    "maxItems",
    "oneOf",
    "allOf",
    "not",
    "if",
    "then",
    "else",
    "patternProperties",
    "propertyNames",
    "minProperties",
    "maxProperties",
    "dependentSchemas",
    "dependentRequired",
    "unevaluatedProperties",
    "unevaluatedItems",
    "default",
    "const",
];

/// Where `schema` leaves the subset OpenAI's strict structured outputs accept, the narrowest
/// subset a route enforces (OpenAI answers a schema outside it with HTTP 400
/// `invalid_json_schema`). The root is `type: "object"`; every object schema sets
/// `additionalProperties: false` and lists every property in `required` (an optional member
/// is nullable instead of omitted); every schema is typed (a free-form `{}` or `true` is not);
/// `format` appears only on strings; and no keyword in [`STRICT_REFUSED_KEYWORDS`] appears.
/// Each violation starts with the JSON Pointer of the schema it names.
pub fn strict_subset_violations(schema: &Value) -> Vec<String> {
    let mut violations = Vec::new();
    if schema.get("type") != Some(&json!("object")) || schema.get("anyOf").is_some() {
        violations.push("/: the root is not a plain `\"type\": \"object\"` schema".to_string());
    }
    walk_strict(schema, "", &mut violations);
    violations
}

fn walk_strict(schema: &Value, pointer: &str, violations: &mut Vec<String>) {
    let at = if pointer.is_empty() { "/" } else { pointer };
    let Value::Object(members) = schema else {
        violations.push(format!("{at}: a boolean schema accepts untyped values"));
        return;
    };
    if !["type", "$ref", "anyOf", "enum", "const"]
        .iter()
        .any(|keyword| members.contains_key(*keyword))
    {
        violations.push(format!("{at}: the schema names no type"));
    }
    for keyword in STRICT_REFUSED_KEYWORDS {
        if members.contains_key(*keyword) {
            violations.push(format!("{at}: strict mode refuses `{keyword}`"));
        }
    }
    let types: Vec<&str> = match members.get("type") {
        Some(Value::String(kind)) => vec![kind.as_str()],
        Some(Value::Array(kinds)) => kinds.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    if members.contains_key("format") && !types.contains(&"string") {
        violations.push(format!("{at}: `format` on a schema that is not a string"));
    }
    if types.contains(&"object") || members.contains_key("properties") {
        if members.get("additionalProperties") != Some(&Value::Bool(false)) {
            violations.push(format!(
                "{at}: an object without `additionalProperties: false`"
            ));
        }
        let properties: std::collections::BTreeSet<&str> = members
            .get("properties")
            .and_then(Value::as_object)
            .map(|properties| properties.keys().map(String::as_str).collect())
            .unwrap_or_default();
        let required: std::collections::BTreeSet<&str> = members
            .get("required")
            .and_then(Value::as_array)
            .map(|required| required.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        if properties != required {
            violations.push(format!(
                "{at}: `required` {required:?} is not every property {properties:?}"
            ));
        }
    }
    for (keyword, value) in members {
        match (keyword.as_str(), value) {
            ("properties" | "$defs", Value::Object(named)) => {
                for (name, subschema) in named {
                    walk_strict(
                        subschema,
                        &format!("{pointer}/{keyword}/{name}"),
                        violations,
                    );
                }
            }
            ("anyOf" | "prefixItems", Value::Array(schemas)) => {
                for (index, subschema) in schemas.iter().enumerate() {
                    walk_strict(
                        subschema,
                        &format!("{pointer}/{keyword}/{index}"),
                        violations,
                    );
                }
            }
            ("items", subschema) => {
                walk_strict(subschema, &format!("{pointer}/items"), violations);
            }
            ("additionalProperties", subschema @ Value::Object(_)) => {
                walk_strict(
                    subschema,
                    &format!("{pointer}/additionalProperties"),
                    violations,
                );
            }
            _ => {}
        }
    }
}

pub const MAX_STRICT_UNION_PARAMETERS: usize = 16;
pub const MAX_STRICT_OPTIONAL_PARAMETERS: usize = 24;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct SchemaParameterBudget {
    pub unions: usize,
    pub optional: usize,
}

pub fn exceeds_strict_parameter_budget(budget: &SchemaParameterBudget) -> bool {
    budget.unions > MAX_STRICT_UNION_PARAMETERS || budget.optional > MAX_STRICT_OPTIONAL_PARAMETERS
}

pub fn schema_parameter_budget(schema: &Value) -> SchemaParameterBudget {
    let mut budget = SchemaParameterBudget::default();
    let mut references = std::collections::BTreeSet::new();
    count_schema_parameters(schema, schema, &mut references, false, &mut budget);
    budget
}

fn count_schema_parameters(
    schema: &Value,
    root: &Value,
    references: &mut std::collections::BTreeSet<String>,
    is_parameter: bool,
    budget: &mut SchemaParameterBudget,
) {
    if is_parameter && schema_is_union_parameter(schema, root) {
        budget.unions += 1;
    }

    let Some(members) = schema.as_object() else {
        return;
    };
    if let Some(properties) = members.get("properties").and_then(Value::as_object) {
        let required: std::collections::BTreeSet<&str> = members
            .get("required")
            .and_then(Value::as_array)
            .map(|required| required.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        budget.optional += properties
            .keys()
            .filter(|name| !required.contains(name.as_str()))
            .count();
        for property in properties.values() {
            count_schema_parameters(property, root, references, true, budget);
        }
    }

    for keyword in ["anyOf", "oneOf", "allOf", "prefixItems"] {
        if let Some(schemas) = members.get(keyword).and_then(Value::as_array) {
            for branch in schemas {
                count_schema_parameters(branch, root, references, false, budget);
            }
        }
    }
    for keyword in ["items", "additionalProperties"] {
        if let Some(subschema) = members.get(keyword).filter(|value| value.is_object()) {
            count_schema_parameters(subschema, root, references, false, budget);
        }
    }

    if let Some(reference) = members.get("$ref").and_then(Value::as_str) {
        if references.insert(reference.to_string()) {
            if let Some(target) = resolve_local_schema_ref(root, reference) {
                count_schema_parameters(target, root, references, false, budget);
            }
            references.remove(reference);
        }
    }
}

fn schema_is_union_parameter(schema: &Value, root: &Value) -> bool {
    let Some(members) = schema.as_object() else {
        return false;
    };
    if members.contains_key("anyOf")
        || members.contains_key("oneOf")
        || members
            .get("type")
            .and_then(Value::as_array)
            .is_some_and(|types| types.iter().any(|kind| kind.as_str() == Some("null")))
    {
        return true;
    }
    let Some(reference) = members.get("$ref").and_then(Value::as_str) else {
        return false;
    };
    let Some(target) = resolve_local_schema_ref(root, reference) else {
        return false;
    };
    let mut references = std::collections::BTreeSet::new();
    references.insert(reference.to_string());
    schema_is_union_parameter_inner(target, root, &mut references)
}

fn schema_is_union_parameter_inner(
    schema: &Value,
    root: &Value,
    references: &mut std::collections::BTreeSet<String>,
) -> bool {
    let Some(members) = schema.as_object() else {
        return false;
    };
    if members.contains_key("anyOf")
        || members.contains_key("oneOf")
        || members
            .get("type")
            .and_then(Value::as_array)
            .is_some_and(|types| types.iter().any(|kind| kind.as_str() == Some("null")))
    {
        return true;
    }
    let Some(reference) = members.get("$ref").and_then(Value::as_str) else {
        return false;
    };
    if !references.insert(reference.to_string()) {
        return false;
    }
    let is_union = resolve_local_schema_ref(root, reference)
        .is_some_and(|target| schema_is_union_parameter_inner(target, root, references));
    references.remove(reference);
    is_union
}

fn resolve_local_schema_ref<'a>(root: &'a Value, reference: &str) -> Option<&'a Value> {
    let pointer = reference.strip_prefix("#/")?;
    pointer.split('/').try_fold(root, |value, token| {
        let token = token.replace("~1", "/").replace("~0", "~");
        value.get(token.as_str())
    })
}

#[test]
fn wake_author_grouped_fields_expand_into_the_existing_plan_shape() {
    let schedule =
        crate::wake_author::parse_wake_author_response(&closed_schedule_plan().to_string())
            .unwrap();
    assert_eq!(
        schedule.policy_row.scope_kind,
        Some(prefrontal_core::wake_plan::WakePlanScopeKind::Global)
    );
    assert_eq!(schedule.policy_row.scope_key.as_deref(), Some(""));
    assert_eq!(
        schedule.policy_row.quiet_start_local.as_deref(),
        Some("22:00")
    );
    assert_eq!(
        schedule.policy_row.quiet_end_local.as_deref(),
        Some("06:00")
    );
    assert_eq!(schedule.policy_row.quiet_zone.as_deref(), Some("UTC"));
}

#[test]
fn strict_schema_parameter_budget_rejects_seventeen_unions() {
    let mut properties: serde_json::Map<String, Value> = (0..13)
        .map(|index| {
            (
                format!("nullable_{index}"),
                json!({"type": ["string", "null"]}),
            )
        })
        .collect();
    properties.insert(
        "direct_any_of".into(),
        json!({"anyOf": [{"type": "string"}, {"type": "integer"}]}),
    );
    properties.insert(
        "direct_one_of".into(),
        json!({"oneOf": [{"type": "string"}, {"type": "integer"}]}),
    );
    properties.insert(
        "referenced_union".into(),
        json!({"$ref": "#/$defs/ReferencedUnion"}),
    );
    properties.insert(
        "referenced_union_second".into(),
        json!({"$ref": "#/$defs/ReferencedUnion"}),
    );
    properties.insert("optional".into(), json!({"type": "string"}));
    let required: Vec<Value> = properties
        .keys()
        .filter(|name| name.as_str() != "optional")
        .cloned()
        .map(Value::String)
        .collect();
    let schema = json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false,
        "$defs": {
            "ReferencedUnion": {
                "anyOf": [{"type": "boolean"}, {"type": "null"}]
            }
        }
    });
    let budget = schema_parameter_budget(&schema);
    assert_eq!(budget.unions, 17);
    assert_eq!(budget.optional, 1);
    assert!(
        exceeds_strict_parameter_budget(&budget),
        "a 17-union schema was incorrectly admitted: {budget:?}"
    );
}

/// The strict-subset check refuses array roots, open maps, omittable properties, `oneOf` and
/// untyped members. Without this, `every_wired_contract_schema_is_inside_the_strict_subset`
/// could pass only because the check never reports anything.
#[test]
fn strict_subset_check_refuses_array_roots_open_objects_and_omittable_properties() {
    #[derive(schemars::JsonSchema)]
    #[allow(dead_code)]
    struct Optional {
        name: String,
        #[serde(default)]
        note: Option<String>,
    }
    let refused = [
        (
            "array root",
            serde_json::to_value(schemars::schema_for!(Vec<String>)).unwrap(),
        ),
        (
            "open map",
            json!({"type": "object", "properties": {"m": {"type": "object", "additionalProperties": true}}, "required": ["m"], "additionalProperties": false}),
        ),
        (
            "omittable property",
            serde_json::to_value(schemars::schema_for!(Optional)).unwrap(),
        ),
        (
            "oneOf",
            json!({"type": "object", "properties": {"k": {"oneOf": [{"type": "string"}, {"type": "null"}]}}, "required": ["k"], "additionalProperties": false}),
        ),
        (
            "untyped member",
            json!({"type": "object", "properties": {"k": {}}, "required": ["k"], "additionalProperties": false}),
        ),
    ];
    for (label, schema) in refused {
        assert!(
            !strict_subset_violations(&schema).is_empty(),
            "{label} passed the strict subset check: {schema}"
        );
    }
    // `schema_for` lists the optional member in `required` with a nullable type, so the
    // same struct passes the check once it goes through `schema_for`.
    assert_eq!(
        strict_subset_violations(&schema_for::<Optional>()),
        Vec::<String>::new()
    );
}

#[test]
fn wake_author_closed_reply_drops_null_schedule_payload_fields() {
    let plan = crate::wake_author::parse_wake_author_response(&closed_schedule_plan().to_string())
        .unwrap();
    assert_eq!(
        Value::Object(plan.schedule.unwrap().payload),
        json!({"prompt": "morning check"}),
        "a null title is dropped, not stored in the payload"
    );
}

#[test]
fn an_enforced_passing_final_text_value_is_canonical_without_assistant_text() {
    let value = json!({
        "parts": [{
            "id": "p1",
            "lane": "comments",
            "root": "/repo/example",
            "revision": "1111111",
            "text": "Review changed comments and prose",
            "after": null,
            "commentScope": {
                "subject": {"kind": "commit", "rev": "1111111"},
                "include": [],
                "exclude": [],
                "content": "both",
                "reason": "The request asks to review the commit.",
                "diff_fallbacks": [],
                "format": "native",
                "guards_prose_paths": [],
                "prioritize": [],
                "prose_paths": []
            }
        }],
        "notes": null
    });
    let report = RunReport {
        enforcement: "enforced".into(),
        validation: "passed".into(),
        mode: Some("final_text".into()),
        value: Some(value.clone()),
        ..RunReport::default()
    };
    let expected = value.to_string();
    assert_eq!(
        report.enforced_validated_reply().as_deref(),
        Some(expected.as_str())
    );

    let mut best_effort = report.clone();
    best_effort.enforcement = "best_effort".into();
    assert_eq!(best_effort.enforced_validated_reply(), None);
    let mut failed_validation = report.clone();
    failed_validation.validation = "failed".into();
    assert_eq!(failed_validation.enforced_validated_reply(), None);
    let mut missing_mode = report.clone();
    missing_mode.mode = None;
    assert_eq!(
        missing_mode.enforced_validated_reply().as_deref(),
        Some(expected.as_str())
    );
    let mut submit_tool = report;
    submit_tool.mode = Some("submit_tool".into());
    assert_eq!(submit_tool.enforced_validated_reply(), None);
}

#[test]
fn mason_contract_schema_and_decoder_share_the_declaration_shape() {
    let contract = crate::finalization_contract::MASON_RESULT_CONTRACT;
    let mut value = json!({
        "status": "completed", "changed_files": ["src/lib.rs"], "commit_sha": "abc123",
        "verified": ["cargo nextest - passed"],
        "notes": [], "confidence": null, "least_confident": [], "mutation_evidence": [],
    });
    let validator = jsonschema::validator_for(&contract.schema()).unwrap();
    assert!(validator.is_valid(&value));
    assert!(contract.reply_parses(&value.to_string()));
    // The schema no longer offers `artifacts` (core records the worktree itself); the decoder
    // still reads a reply that carries one, as older sessions' schemas allowed.
    let mut with_artifacts = value.clone();
    with_artifacts["artifacts"] = json!({"worktree_path": "/work/task", "branch": "task"});
    assert!(!validator.is_valid(&with_artifacts));
    assert!(contract.reply_parses(&with_artifacts.to_string()));
    let mut without_evidence = value.clone();
    without_evidence
        .as_object_mut()
        .unwrap()
        .remove("mutation_evidence");
    // Strict providers need every property required, so the schema asks for an
    // empty list; the decoder still accepts a declaration without the field.
    assert!(!validator.is_valid(&without_evidence));
    assert!(contract.reply_parses(&without_evidence.to_string()));
    for field in ["confidence", "least_confident"] {
        let mut partial = value.clone();
        partial.as_object_mut().unwrap().remove(field);
        assert!(!validator.is_valid(&partial), "{field}");
        assert!(!contract.reply_parses(&partial.to_string()), "{field}");
    }
    value["mutation_evidence"] = json!([{"control": "disabled gate", "expected_red": "gate_test", "captured_output": "gate_test failed", "applied_evidence": "diff", "outcome": "reddened", "proof_id": "", "obligation_id": ""}]);
    value["least_confident"] =
        json!([{"path": "src/lib.rs", "hunk_or_symbol": "gate", "why": "review"}]);
    value["confidence"] = json!(80);
    assert!(validator.is_valid(&value));
    assert!(contract.reply_parses(&value.to_string()));
    let mut legacy_evidence = value.clone();
    legacy_evidence["mutation_evidence"][0]["proof_artifact"] = json!("");
    assert!(!validator.is_valid(&legacy_evidence));
    assert!(contract.reply_parses(&legacy_evidence.to_string()));
    value["status"] = json!("unknown");
    assert!(!validator.is_valid(&value));
    assert!(!contract.reply_parses(&value.to_string()));
    let request: SendRequest = serde_json::from_value(
        json!({"prompt": "p", "send_id": "test", "structured_output": contract.send_member()}),
    )
    .unwrap();
    request
        .structured_output()
        .unwrap()
        .unwrap()
        .check::<&str>(true, &[])
        .unwrap();
}

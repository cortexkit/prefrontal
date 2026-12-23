//! Form definitions, validation and answer rendering shared by every ask surface.
//!
//! Definitions retain their JSON representation so omitted optional fields stay
//! omitted and stored questions from a newer client can still be projected.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FormQuestion(pub Value);

impl FormQuestion {
    pub fn id(&self) -> &str {
        self.0["id"].as_str().unwrap_or_default()
    }

    pub fn kind(&self) -> &str {
        self.0["kind"].as_str().unwrap_or_default()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AnswerSource {
    Person,
    Recommended,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FormAnswer {
    pub value: Value,
    pub source: AnswerSource,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FormRound {
    pub round: i64,
    pub questions: Vec<FormQuestion>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub answers: Option<BTreeMap<String, FormAnswer>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AskForm {
    pub title: String,
    pub revision: i64,
    pub round: i64,
    pub rounds: Vec<FormRound>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FormError {
    pub question_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub option_id: Option<String>,
    pub field: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FormAnswerError {
    pub question_id: String,
    pub reason: String,
}

fn valid_id(value: &str) -> bool {
    (1..=40).contains(&value.len())
        && value.as_bytes()[0].is_ascii_lowercase()
        && value
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

fn string_error(value: Option<&Value>, min: usize, max: usize) -> Option<&'static str> {
    match value {
        None => Some("missing_field"),
        Some(Value::String(s)) if s.chars().count() < min => Some("empty"),
        Some(Value::String(s)) if s.chars().count() > max => Some("too_long"),
        Some(Value::String(_)) => None,
        _ => Some("wrong_type"),
    }
}

/// Validate a replacement round against immutable earlier rounds and the current
/// round's kinds. Call with an empty current round when adding a follow-up.
pub fn validate_questions(
    title: &Value,
    questions: &Value,
    earlier: &[FormQuestion],
    current: &[FormQuestion],
    round_limit: usize,
) -> Result<Vec<FormQuestion>, Vec<FormError>> {
    validate_form(Some(title), questions, earlier, current, round_limit)
}

/// Order errors by question index (form-level errors first), then by field
/// path, so every caller reports one form's errors in the same order.
pub fn sort_form_errors(errors: &mut [FormError]) {
    errors.sort_by_key(|error| {
        let index = error
            .field
            .strip_prefix("questions[")
            .and_then(|s| s.split(']').next())
            .and_then(|s| s.parse::<usize>().ok());
        (index.map(|n| n + 1).unwrap_or(0), error.field.clone())
    });
}

/// The same validation as `validate_questions`, for raw call params where the
/// title may be absent: an absent title is `missing_field`, not `wrong_type`.
pub fn validate_form(
    title: Option<&Value>,
    questions: &Value,
    earlier: &[FormQuestion],
    current: &[FormQuestion],
    round_limit: usize,
) -> Result<Vec<FormQuestion>, Vec<FormError>> {
    let mut errors = Vec::new();
    let mut push = |id: Option<&str>, option: Option<&str>, field: String, reason: &str| {
        errors.push(FormError {
            question_id: id.map(str::to_owned),
            option_id: option.map(str::to_owned),
            field,
            reason: reason.to_owned(),
        });
    };
    if let Some(reason) = string_error(title, 1, 200) {
        push(None, None, "title".into(), reason);
    }
    let Some(questions) = questions.as_array() else {
        push(None, None, "questions".into(), "wrong_type");
        sort_form_errors(&mut errors);
        return Err(errors);
    };
    if questions.is_empty() {
        push(None, None, "questions".into(), "too_few_questions");
    } else if questions.len() > round_limit || earlier.len() + questions.len() > 6 {
        push(None, None, "questions".into(), "too_many_questions");
    }
    let mut ids: BTreeSet<&str> = earlier.iter().map(FormQuestion::id).collect();
    for (i, q) in questions.iter().enumerate() {
        let base = format!("questions[{i}]");
        let id = q["id"].as_str();
        let mut error =
            |field: &str, reason: &str| push(id, None, format!("{base}.{field}"), reason);
        let Some(object) = q.as_object() else {
            push(None, None, base, "wrong_type");
            continue;
        };
        match id {
            None => error(
                "id",
                if q.get("id").is_none() {
                    "missing_id"
                } else {
                    "wrong_type"
                },
            ),
            Some(id) if !valid_id(id) => error("id", "bad_id"),
            Some(id) if !ids.insert(id) => error("id", "duplicate_id"),
            _ => {}
        }
        let kind = q["kind"].as_str().unwrap_or_default();
        if q.get("kind").is_none() {
            error("kind", "missing_field");
        } else if !q["kind"].is_string() {
            error("kind", "wrong_type");
        } else if !["single", "multi", "text", "long_text", "number"].contains(&kind) {
            error("kind", "unknown_kind");
        }
        if current
            .iter()
            .any(|old| Some(old.id()) == id && old.kind() != kind)
        {
            error("kind", "kind_changed");
        }
        for (key, min, max) in [("title", 1, 200), ("subtitle", 0, 500)] {
            if key == "title" || object.contains_key(key) {
                if let Some(reason) = string_error(object.get(key), min, max) {
                    error(key, reason);
                }
            }
        }
        for key in object.keys() {
            if ![
                "id",
                "kind",
                "title",
                "subtitle",
                "options",
                "recommended",
                "min",
                "max",
                "integer",
                "step",
                "unit",
            ]
            .contains(&key.as_str())
            {
                error(key, "field_not_allowed");
            }
        }
        if ["single", "multi"].contains(&kind) {
            match object.get("options") {
                None => error("options", "missing_field"),
                Some(Value::Array(options)) => {
                    if !(2..=8).contains(&options.len()) {
                        error("options", "option_count");
                    }
                }
                _ => error("options", "wrong_type"),
            }
        } else if object.contains_key("options") {
            error("options", "options_not_allowed");
        }
        if kind == "number" {
            for key in ["min", "max"] {
                if !object.contains_key(key) {
                    error(key, "missing_field");
                } else if q[key].as_f64().is_none_or(|n| !n.is_finite()) {
                    error(key, "wrong_type");
                }
            }
            if let (Some(min), Some(max)) = (q["min"].as_f64(), q["max"].as_f64()) {
                if min >= max {
                    error("max", "bad_range");
                }
                if q["integer"] == true && (min.fract() != 0.0 || max.fract() != 0.0) {
                    error("integer", "not_integer");
                }
            }
            if object.contains_key("integer") && !q["integer"].is_boolean() {
                error("integer", "wrong_type");
            }
            if let Some(step) = object.get("step") {
                match step.as_f64() {
                    Some(n) if n.is_finite() && n > 0.0 => {}
                    Some(_) => error("step", "out_of_range"),
                    None => error("step", "wrong_type"),
                }
            }
            if object.contains_key("unit") {
                if let Some(reason) = string_error(object.get("unit"), 0, 16) {
                    error("unit", reason);
                }
            }
        } else {
            for key in ["min", "max", "integer", "step", "unit"] {
                if object.contains_key(key) {
                    error(key, "field_not_allowed");
                }
            }
        }
        if let Some(value) = object.get("recommended") {
            // `recommended` is the asker's default, used when the person never
            // answers, so it may name only offered options: an own answer is
            // text only the person can write.
            let own_default = (kind == "single" && value.is_object())
                || (kind == "multi"
                    && value
                        .as_array()
                        .is_some_and(|values| values.iter().any(Value::is_object)));
            let result = if own_default {
                Err("wrong_type")
            } else {
                canonical_value(&FormQuestion(q.clone()), value)
            };
            if let Err(reason) = result {
                error("recommended", reason);
            }
        } else {
            error("recommended", "missing_recommended");
        }
        if let Some(options) = q["options"].as_array() {
            let mut option_ids = BTreeSet::new();
            for (j, option) in options.iter().enumerate() {
                let field = format!("{base}.options[{j}]");
                let oid = option["id"].as_str();
                let Some(o) = option.as_object() else {
                    push(id, None, field, "wrong_type");
                    continue;
                };
                let mut error =
                    |key: &str, reason: &str| push(id, oid, format!("{field}.{key}"), reason);
                match oid {
                    None => error(
                        "id",
                        if o.contains_key("id") {
                            "wrong_type"
                        } else {
                            "missing_id"
                        },
                    ),
                    Some(oid) if !valid_id(oid) => error("id", "bad_id"),
                    Some(oid) if !option_ids.insert(oid) => error("id", "duplicate_id"),
                    _ => {}
                }
                for (key, min, max) in [("label", 1, 80), ("detail", 0, 200)] {
                    if key == "label" || o.contains_key(key) {
                        if let Some(reason) = string_error(o.get(key), min, max) {
                            error(key, reason);
                        }
                    }
                }
                for key in o.keys() {
                    if !["id", "label", "detail"].contains(&key.as_str()) {
                        error(key, "field_not_allowed");
                    }
                }
            }
        }
    }
    sort_form_errors(&mut errors);
    if errors.is_empty() {
        Ok(questions.iter().cloned().map(FormQuestion).collect())
    } else {
        Err(errors)
    }
}

fn canonical_own_answer(value: &Value) -> Result<Value, &'static str> {
    let object = value.as_object().ok_or("wrong_type")?;
    if object.len() != 1 {
        return Err("wrong_type");
    }
    let text = object
        .get("own")
        .and_then(Value::as_str)
        .ok_or("wrong_type")?
        .trim();
    if text.is_empty() {
        return Err("own_answer_empty");
    }
    if text.chars().count() > 200 {
        return Err("own_answer_too_long");
    }
    Ok(serde_json::json!({"own": text}))
}

/// Validate before canonicalizing: duplicate or unknown multi ids must not turn
/// into a valid retry just because sorting would discard them.
pub fn canonical_value(question: &FormQuestion, value: &Value) -> Result<Value, &'static str> {
    let q = &question.0;
    let options = q["options"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    match question.kind() {
        "single" => {
            if value.is_object() {
                return canonical_own_answer(value);
            }
            let id = value.as_str().ok_or("wrong_type")?;
            if !options.iter().any(|o| o["id"] == id) {
                return Err("not_an_option");
            }
            Ok(value.clone())
        }
        "multi" => {
            let values = value.as_array().ok_or("wrong_type")?;
            let mut ids = BTreeSet::new();
            let mut own = None;
            for value in values {
                if value.is_object() {
                    let value = canonical_own_answer(value)?;
                    if own.replace(value).is_some() {
                        return Err("own_answer_repeated");
                    }
                    continue;
                }
                let id = value.as_str().ok_or("wrong_type")?;
                if !options.iter().any(|o| o["id"] == id) {
                    return Err("not_an_option");
                }
                if !ids.insert(id) {
                    return Err("duplicate_option");
                }
            }
            Ok(Value::Array(
                options
                    .iter()
                    .filter(|o| o["id"].as_str().is_some_and(|id| ids.contains(id)))
                    .map(|o| o["id"].clone())
                    .chain(own)
                    .collect(),
            ))
        }
        "text" | "long_text" => {
            let text = value.as_str().ok_or("wrong_type")?;
            let max = if question.kind() == "text" { 200 } else { 2000 };
            if text.chars().count() > max {
                return Err("too_long");
            }
            Ok(value.clone())
        }
        "number" => {
            let n = value
                .as_f64()
                .filter(|n| n.is_finite())
                .ok_or("wrong_type")?;
            let min = q["min"].as_f64().ok_or("wrong_type")?;
            let max = q["max"].as_f64().ok_or("wrong_type")?;
            if n < min || n > max {
                return Err("out_of_range");
            }
            if q["integer"] == true && n.fract() != 0.0 {
                return Err("not_integer");
            }
            if let Some(step) = q["step"].as_f64() {
                let k = ((n - min) / step).round();
                if (n - (min + k * step)).abs() > 1e-9 {
                    return Err("off_step");
                }
            }
            // A single numeric representation makes 15 and 15.0 equal, including
            // when one came from a stored recommendation and one from a client.
            Ok(serde_json::json!(if n == 0.0 { 0.0 } else { n }))
        }
        _ => Err("wrong_type"),
    }
}

/// Fill omitted open-round values from recommendations and preserve omitted
/// earlier answers, including their source. The caller writes only on success.
pub fn effective_answers(
    form: &AskForm,
    sent: &serde_json::Map<String, Value>,
) -> Result<Vec<FormRound>, Vec<FormAnswerError>> {
    let mut rounds = form.rounds.clone();
    let mut errors = Vec::new();
    let mut known = BTreeSet::new();
    for round in &mut rounds {
        let mut answers = round.answers.clone().unwrap_or_default();
        for question in &round.questions {
            let id = question.id();
            known.insert(id);
            if let Some(value) = sent.get(id) {
                match canonical_value(question, value) {
                    Ok(value) => {
                        answers.insert(
                            id.to_owned(),
                            FormAnswer {
                                value,
                                source: AnswerSource::Person,
                            },
                        );
                    }
                    Err(reason) => errors.push(FormAnswerError {
                        question_id: id.into(),
                        reason: reason.into(),
                    }),
                }
            } else if round.round == form.round {
                // Unknown kinds remain read-only, but their recommendations are
                // preserved verbatim so newer clients do not lose their data.
                let recommended = &question.0["recommended"];
                let value =
                    canonical_value(question, recommended).unwrap_or_else(|_| recommended.clone());
                answers.insert(
                    id.to_owned(),
                    FormAnswer {
                        value,
                        source: AnswerSource::Recommended,
                    },
                );
            }
        }
        round.answers = Some(answers);
    }
    for id in sent
        .keys()
        .filter(|id| !known.contains(id.as_str()))
        .collect::<BTreeSet<_>>()
    {
        errors.push(FormAnswerError {
            question_id: id.clone(),
            reason: "unknown_question".into(),
        });
    }
    if errors.is_empty() {
        Ok(rounds)
    } else {
        Err(errors)
    }
}

fn safe_text(text: &str) -> String {
    let normalized = text.replace("\r\n", "\n").replace('\r', "\n");
    normalized
        .chars()
        .map(|c| {
            if c == '\n' {
                "\n    ".into()
            } else if c.is_control() {
                " ".into()
            } else {
                c.to_string()
            }
        })
        .collect()
}

/// Render one unambiguous agent block; continuation lines cannot forge entries.
pub fn render_answer_block(rounds: &[FormRound]) -> String {
    let mut entries = Vec::new();
    for round in rounds {
        for question in &round.questions {
            let Some(answer) = round.answers.as_ref().and_then(|a| a.get(question.id())) else {
                continue;
            };
            let q = &question.0;
            let label = |id: &Value| {
                if let Some(text) = id.get("own").and_then(Value::as_str) {
                    return format!("own answer: \"{text}\"");
                }
                q["options"]
                    .as_array()
                    .and_then(|options| options.iter().find(|o| o["id"] == *id))
                    .and_then(|o| o["label"].as_str())
                    .unwrap_or_default()
                    .to_owned()
            };
            let rendered = match question.kind() {
                "single" => label(&answer.value),
                "multi" => {
                    let labels = answer
                        .value
                        .as_array()
                        .map(|values| values.iter().map(label).collect::<Vec<_>>())
                        .unwrap_or_default();
                    if labels.is_empty() {
                        "(none)".into()
                    } else {
                        labels.join(", ")
                    }
                }
                "text" | "long_text" => match answer.value.as_str() {
                    Some("") => "(empty)".into(),
                    Some(s) => s.into(),
                    None => answer.value.to_string(),
                },
                "number" => {
                    let mut value = crate::rfc8785::canonical_json(&answer.value)
                        .unwrap_or_else(|_| answer.value.to_string());
                    if let Some(unit) = q["unit"].as_str() {
                        value.push(' ');
                        value.push_str(unit);
                    }
                    value
                }
                _ => answer.value.to_string(),
            };
            let source = match answer.source {
                AnswerSource::Person => "answered",
                AnswerSource::Recommended => "recommended default",
            };
            entries.push(format!(
                "- {} [{}]: {} ({source})",
                safe_text(q["title"].as_str().unwrap_or_default()),
                safe_text(question.id()),
                safe_text(&rendered)
            ));
        }
    }
    entries.join("\n")
}

#[cfg(test)]
mod tests;

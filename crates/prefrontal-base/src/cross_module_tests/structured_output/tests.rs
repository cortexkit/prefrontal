use crate::structured_output::tests::{closed_policy_row, closed_schedule_plan};
use crate::structured_output::*;
use serde_json::{json, Value};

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

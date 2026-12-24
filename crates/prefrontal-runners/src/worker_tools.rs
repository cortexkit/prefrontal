//! Core-owned worker tools. Both legacy sends and fetched catalogs use these
//! declarations; workers cannot select models or override caller identity.

use serde::Deserialize;
use serde_json::{json, Value};

pub const SIDEKICK_CAPABILITY: &str = prefrontal_core::module_name!(":sidekick.research/v1");
pub const KNOWHOW_CAPABILITY: &str = prefrontal_core::module_name!(":knowhow.read/v1");

pub fn declarations() -> Vec<Value> {
    vec![
        crate::llm_runner_consumer::ask_tool_declaration(),
        {
            let definition = crate::notify::worker_definition();
            json!({"name": "notify", "description": definition["description"],
                "input_schema": definition["inputSchema"], "module": prefrontal_core::MODULE_ID})
        },
        json!({
            "name": "knowhow",
            "description": "Retrieve curated how-to skills. Search with query to get ranked ids, then fetch one full skill with id. Supply exactly one of query or id.",
            "input_schema": {
                "type": "object", "additionalProperties": false,
                "properties": {
                    "query": {"type": "string", "minLength": 1},
                    "id": {"type": "string", "minLength": 1},
                    "offset": crate::tool_result_pages::offset_schema()
                }
            },
            "module": prefrontal_core::MODULE_ID
        }),
        sidekick_declaration(),
    ]
}

/// The `sidekick` tool, the same for heads and workers: explicit read-only tasks
/// and optional title and `background` flag. Core waits for the answer for a bounded
/// time and otherwise replies with a request id; see `sidekick_tool`.
pub fn sidekick_declaration() -> Value {
    sidekick_declaration_for(cfg!(windows))
}

pub(crate) fn sidekick_declaration_for(windows: bool) -> Value {
    let root_pattern = if windows {
        r"^(?:[A-Za-z]:[/\\]|[/\\]{2}[^/\\]+[/\\][^/\\]+)"
    } else {
        "^/"
    };
    json!({
        "name": "sidekick",
        "description": "Read-only research in up to six parallel tasks; the answers come back in task order. Each task is one kind. explore answers a question with citations: {explore: \"How are retries bounded?\"}. map returns the code excerpts needed to make a change: {map: \"The retry path in the worker loop\"}. review checks the comments and prose in a change: {review: \"uncommitted\"}. A review names staged, uncommitted, one commit, or a range A..B, meaning the commits after A up to B; files narrows it to repository-relative paths. Every task reads the current checkout; to read a sibling repository instead, set root to that checkout's absolute path. Sidekick cannot edit, run builds or tests, inspect live state, or judge correctness. A call has 30 minutes for all its tasks, and a map task returns about 10,000 tokens of excerpts by default. A task that asks for every place across a large codebase may end without an answer, so split it by directory or file. A call waits up to 100 seconds; after that it replies with a requestId, and the answers arrive later in one notice. Pass background: true to get the requestId at once.",
        "input_schema": {
            "type": "object", "additionalProperties": false, "required": ["tasks"],
            "properties": {
                "tasks": {"type": "array", "minItems": 1, "maxItems": 6, "items": {
                    "oneOf": [
                        {"type": "object", "additionalProperties": false, "required": ["review"], "properties": {
                            "review": {"type": "string", "minLength": 1, "pattern": "\\S"},
                            "files": {"type": "array", "minItems": 1, "items": {"type": "string", "minLength": 1, "pattern": "\\S"}},
                            "root": {"type": "string", "minLength": 1, "pattern": root_pattern}
                        }},
                        {"type": "object", "additionalProperties": false, "required": ["map"], "properties": {
                            "map": {"type": "string", "minLength": 1, "pattern": "\\S"},
                            "root": {"type": "string", "minLength": 1, "pattern": root_pattern}
                        }},
                        {"type": "object", "additionalProperties": false, "required": ["explore"], "properties": {
                            "explore": {"type": "string", "minLength": 1, "pattern": "\\S"},
                            "root": {"type": "string", "minLength": 1, "pattern": root_pattern}
                        }}
                    ]
                }},
                "title": {
                    "type": "string", "minLength": 1, "maxLength": 80,
                    "description": "Optional short label for this request, shown in the apps (at most 80 characters). Without it, the first task supplies the title."
                },
                "background": {"type": "boolean"}
            }
        },
        "module": prefrontal_core::MODULE_ID
    })
}

pub fn capability(name: &str) -> &'static str {
    match name {
        "ask" => crate::forwarding_provider::ASK_CAPABILITY,
        "notify" => crate::notify::CAPABILITY,
        "knowhow" => KNOWHOW_CAPABILITY,
        "sidekick" => SIDEKICK_CAPABILITY,
        _ => unreachable!("only core worker declarations have capabilities here"),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SidekickArgs {
    #[serde(deserialize_with = "sidekick_tasks")]
    pub tasks: Vec<crate::sidekick::lanes::Task>,
    #[serde(default, deserialize_with = "sidekick_title")]
    pub title: Option<String>,
    #[serde(default)]
    pub background: bool,
}

fn sidekick_tasks<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<crate::sidekick::lanes::Task>, D::Error> {
    use serde::de::Error;
    let tasks = Vec::<crate::sidekick::lanes::Task>::deserialize(deserializer)?;
    crate::sidekick::lanes::validate_tasks(&tasks).map_err(D::Error::custom)?;
    Ok(tasks)
}

fn sidekick_title<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    use serde::de::Error;

    let title = String::deserialize(deserializer)
        .map_err(|error| D::Error::custom(format!("sidekick title must be a string: {error}")))?;
    if !(1..=80).contains(&title.chars().count()) {
        return Err(D::Error::custom(
            "sidekick title must contain 1-80 Unicode scalar values",
        ));
    }
    if title.trim() != title {
        return Err(D::Error::custom(
            "sidekick title must not have leading or trailing whitespace",
        ));
    }
    if title.chars().any(char::is_control) {
        return Err(D::Error::custom(
            "sidekick title must not contain control characters",
        ));
    }
    Ok(Some(title))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KnowhowArgs {
    query: Option<String>,
    id: Option<String>,
    offset: Option<usize>,
}

pub fn knowhow_request(arguments: Value) -> Result<(&'static str, Value), String> {
    let args: KnowhowArgs = serde_json::from_value(arguments).map_err(|e| e.to_string())?;
    match (args.query, args.id, args.offset) {
        (Some(query), None, None) if !query.trim().is_empty() => {
            Ok(("search", json!({"query": query})))
        }
        (None, Some(id), offset) if !id.trim().is_empty() => {
            let mut params = json!({"id": id});
            if let Some(offset) = offset {
                params["offset"] = json!(offset);
            }
            Ok(("get", params))
        }
        _ => Err("knowhow requires exactly one non-empty query or id".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_surface_accepts_background_and_rejects_model_and_identity_overrides() {
        let args: SidekickArgs = serde_json::from_value(json!({
            "tasks": [{"explore": "Read src/lib.rs"}], "background": true, "title": "Find retry handling"
        }))
        .unwrap();
        assert!(args.background);
        assert_eq!(args.title.as_deref(), Some("Find retry handling"));
        for extra in ["model", "callerSession", "callerDirectory", "action"] {
            let mut args = json!({"tasks": [{"explore": "Read src/lib.rs"}]});
            args[extra] = json!(true);
            assert!(
                serde_json::from_value::<SidekickArgs>(args).is_err(),
                "{extra}"
            );
        }
        for args in [
            json!({}),
            json!({"query":""}),
            json!({"query":"x","id":"y"}),
            json!({"id":"x", "directory":"/other"}),
        ] {
            assert!(knowhow_request(args).is_err());
        }
        assert_eq!(knowhow_request(json!({"id":"example"})).unwrap().0, "get");
    }

    #[test]
    fn sidekick_titles_count_unicode_scalars_and_preserve_valid_text() {
        for title in [
            "x".into(),
            "🦀".repeat(80),
            "e\u{301}".repeat(40),
            "Find  retry — 日本語".into(),
        ] {
            let args: SidekickArgs = serde_json::from_value(json!({
                "tasks": [{"explore": "Research"}], "title": title
            }))
            .unwrap();
            assert_eq!(args.title.as_deref(), Some(title.as_str()));
        }
        let args: SidekickArgs =
            serde_json::from_value(json!({"tasks": [{"explore": "Research"}]})).unwrap();
        assert!(args.title.is_none());
    }

    #[test]
    fn task_shapes_are_strict_and_whole_call_is_validated() {
        for invalid in [
            json!([]),
            json!(vec![json!({"map": "x"}); 7]),
            json!([{"map": "x", "review": "staged"}]),
            json!([{"map": "x", "extra": 1}]),
            json!([{}]),
            json!([{"review": ""}]),
            json!([{"explore": " \n"}]),
            json!([{"map": ""}]),
            json!([{"review": "staged", "root": "src"}]),
            json!([{"review": "staged", "root": ""}]),
            json!([{"review": "staged", "root": null}]),
            json!([{"review": "staged", "files": ["src/**"], "root": "src"}]),
            json!([{"review": "staged", "files": []}]),
            json!([{"review": "staged", "files": [" "]}]),
            json!([{"review": "staged", "files": [prefrontal_test_support::test_absolute_path!("/outside")]}]),
            json!([{"review": "staged", "files": ["../outside"]}]),
            json!([{"review": "staged", "files": "src"}]),
            json!([{"review": "staged", "files": null}]),
            json!([{"map": "x", "root": ""}]),
            json!([{"explore": "x", "root": "src"}]),
            json!([{"explore": "x", "root": null}]),
            json!([{"map": "valid"}, {"review": " "}]),
        ] {
            assert!(
                serde_json::from_value::<SidekickArgs>(json!({"tasks": invalid})).is_err(),
                "{invalid}"
            );
        }
        let root = prefrontal_test_support::test_absolute_path!("/repo");
        let tasks = json!([
            {"review": "uncommitted", "files": ["src/**", "README.md"], "root": root},
            {"review": "staged"},
            {"map": "retry path", "root": root},
            {"explore": "What calls retry?"}
        ]);
        let args: SidekickArgs = serde_json::from_value(json!({"tasks": tasks})).unwrap();
        assert_eq!(serde_json::to_value(&args.tasks).unwrap(), tasks);
        crate::runner_head_tools::validate("sidekick", &json!({"tasks": tasks})).unwrap();
        let declaration = sidekick_declaration();
        assert_eq!(declaration["input_schema"]["required"], json!(["tasks"]));
        assert_eq!(
            declaration["input_schema"]["properties"]["tasks"]["maxItems"],
            6
        );
        assert!(declaration["input_schema"]["properties"]
            .get("request")
            .is_none());
    }
}

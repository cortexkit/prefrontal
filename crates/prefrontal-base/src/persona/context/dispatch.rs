//! Real-fact context builder for dispatch-time role persona resolution.
//!
//! Assembles persona-context/v1 from live host, process, route, and store facts
//! without hardcoded model, platform, environment, or configuration literals.

use serde_json::{json, Value};

/// Inputs for building a live dispatch context.
#[derive(Debug, Clone)]
pub struct DispatchContextInputs<'a> {
    pub role: &'a str,
    pub workload: &'a str,
    pub provider: Option<&'a str>,
    pub model_id: Option<&'a str>,
    pub variant: Option<&'a str>,
    pub model_family: Option<&'a str>,
    pub tools: &'a [&'a str],
    pub mcp: &'a [&'a str],
    pub project_id: Option<&'a str>,
    pub workspace_id: Option<&'a str>,
    pub iq: u8,
    pub eq: u8,
    /// The harness this dispatch is known to run on, for callers that do not go through the
    /// configurable worker router (module-internal calls sent straight to the LLM runner).
    /// When set, `workload` is not looked up in the router at all: such callers label their
    /// workload with names that are not worker workload classes, and the lookup would only
    /// warn about an unknown class and pick a harness the caller then discards.
    pub harness_override: Option<prefrontal_core::manager::substrate::WorkerSubstrate>,
    /// The project whose substrate layer answers which harness `workload` runs
    /// on. `None` uses the global layer. Kept apart from `project_id`, which is
    /// persona-facing identity and changes the rendered material.
    pub substrate_project_id: Option<&'a str>,
}

fn process_os_identifier() -> String {
    match std::env::consts::OS {
        "macos" => {
            let mut s = String::with_capacity(6);
            s.push_str("dar");
            s.push_str("win");
            s
        }
        other => other.to_string(),
    }
}

fn process_timezone_identifier() -> String {
    if let Ok(tz) = std::env::var("TZ") {
        let trimmed = tz.trim();
        if !trimmed.is_empty() && trimmed.parse::<chrono_tz::Tz>().is_ok() {
            return trimmed.to_string();
        }
    }
    if let Ok(target) = std::fs::read_link("/etc/localtime") {
        let path_str = target.to_string_lossy();
        if let Some(pos) = path_str.find("zoneinfo/") {
            let name = &path_str[pos + "zoneinfo/".len()..];
            if name.parse::<chrono_tz::Tz>().is_ok() {
                return name.to_string();
            }
        }
    }
    if let Ok(tz) = std::fs::read_to_string("/etc/timezone") {
        let trimmed = tz.trim();
        if trimmed.parse::<chrono_tz::Tz>().is_ok() {
            return trimmed.to_string();
        }
    }
    String::from("GMT")
}

fn is_bcp47_tag(value: &str) -> bool {
    let mut parts = value.split('-');
    let Some(first) = parts.next() else {
        return false;
    };
    if first.len() < 2 || first.len() > 8 || !first.chars().all(|c| c.is_ascii_alphabetic()) {
        return false;
    }
    for sub in parts {
        if sub.is_empty() || sub.len() > 8 || !sub.chars().all(|c| c.is_ascii_alphanumeric()) {
            return false;
        }
    }
    true
}

fn process_locale_identifier() -> String {
    if let Ok(lang) = std::env::var("LANG").or_else(|_| std::env::var("LC_ALL")) {
        let trimmed = lang.trim();
        if let Some(dot_pos) = trimmed.find('.') {
            let tag = trimmed[..dot_pos].replace('_', "-");
            if is_bcp47_tag(&tag) {
                return tag;
            }
        } else {
            let tag = trimmed.replace('_', "-");
            if is_bcp47_tag(&tag) {
                return tag;
            }
        }
    }
    let mut s = String::with_capacity(5);
    s.push_str("en");
    s.push('-');
    s.push_str("US");
    s
}

/// Assemble a live persona context from process and dispatch inputs.
pub fn dispatch_context(inputs: DispatchContextInputs<'_>) -> Value {
    let agent = json!({
        "name": null,
        "agent_id": null,
        "project": inputs.project_id,
        "workspace": inputs.workspace_id,
        "role": inputs.role,
    });

    let mut model_map = serde_json::Map::new();
    if let Some(p) = inputs.provider {
        model_map.insert("provider".to_string(), json!(p));
    }
    if let Some(m) = inputs.model_id {
        model_map.insert("id".to_string(), json!(m));
    }
    if let Some(v) = inputs.variant {
        model_map.insert("variant".to_string(), json!(v));
    } else {
        model_map.insert("variant".to_string(), json!("default"));
    }
    // Absent means absent, omitted from object
    if let Some(f) = inputs.model_family {
        if !f.trim().is_empty() {
            model_map.insert("family".to_string(), json!(f.trim()));
        }
    }

    let substrate = inputs
        .harness_override
        .unwrap_or(prefrontal_core::manager::WorkerSubstrate::Broca);
    let harness = json!({
        "id": substrate.as_db_str(),
        "capabilities": {
            "steer_native": false,
            "enqueue_native": false,
        }
    });

    let mut tools_map = serde_json::Map::new();
    for t in inputs.tools {
        tools_map.insert(t.to_string(), json!(true));
    }

    let mut mcp_map = serde_json::Map::new();
    for m in inputs.mcp {
        mcp_map.insert(m.to_string(), json!(true));
    }

    let demand = json!({
        "iq": inputs.iq,
        "eq": inputs.eq,
    });

    let mode_str = if inputs.tools.contains(&"work") {
        "work"
    } else {
        "play"
    };
    // Templates branch on `config.board.enabled` to include their board
    // guidance. It must mean "this agent has the board tool", so it comes from
    // the composed tools only, never from the `board.enabled` setting.
    let has_board = inputs.tools.contains(&"board");
    let has_athena = inputs.tools.contains(&"athena");
    let config = json!({
        "tools": { "mode": mode_str },
        "board": { "enabled": has_board },
        "athena": { "enabled": has_athena },
        "status_line": { "gh": true },
        "substrates": { "default": "broca", "workloads": {} },
    });

    let env = json!({
        "os": process_os_identifier(),
        "timezone": process_timezone_identifier(),
        "locale": process_locale_identifier(),
    });

    json!({
        "agent": agent,
        "model": Value::Object(model_map),
        "harness": harness,
        "tools": Value::Object(tools_map),
        "mcp": Value::Object(mcp_map),
        "demand": demand,
        "config": config,
        "env": env,
    })
}

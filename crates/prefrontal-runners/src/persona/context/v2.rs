//! Published `persona-context/v2` specification and context-extension hook.
//!
//! Adds derived contract text and negotiated submit-tool flags after context parse.
//! For Mason it also defaults `harness.capabilities.remote_runs` to false, since the
//! template reads that flag under strict-undefined rendering.
//! Inbound requests may not supply or override `contract`; core binds the flags
//! from negotiated runner facts and derives roles' contracts from compiled decoders.

use serde_json::Value;

use super::PersonaContext;

pub const PERSONA_CONTEXT_V2: &str = "persona-context/v2";

/// Extension hook: inject the derived `contract` block into a canonical context value
/// for MiniJinja template rendering.
pub fn inject_contract(context: &PersonaContext, contract: Option<&str>) -> Value {
    let mut val = context.canonical_value();
    if let Value::Object(ref mut map) = val {
        if matches!(context.agent.role.as_str(), "mason" | "athena.panel_member") {
            let submit_tool = context.harness.id == "broca"
                && context.harness.capabilities.get("submit_tool") == Some(&true);
            let mut value = serde_json::json!({"submit_tool": submit_tool});
            if let Some(contract) = contract {
                value["text"] = Value::String(contract.into());
            }
            map.insert("contract".to_string(), value);
            if context.agent.role == "mason" {
                // Core binds the flag for live Mason renders; a context that never names it
                // (a fixture, a role check, a pinned resume) offers no remote runs.
                if let Some(capabilities) = map
                    .get_mut("harness")
                    .and_then(|harness| harness.get_mut("capabilities"))
                    .and_then(Value::as_object_mut)
                {
                    capabilities
                        .entry("remote_runs")
                        .or_insert(Value::Bool(false));
                }
            }
        } else if let Some(c) = contract {
            map.insert("contract".to_string(), Value::String(c.to_string()));
        }
    }
    val
}

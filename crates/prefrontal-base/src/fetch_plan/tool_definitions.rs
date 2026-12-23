//! Preflight definitions used by the app's plan comparison, not the runner wire.

use prefrontal_core_store::runner_head_typed::ToolDefinitions;
use serde_json::{json, Value};

use super::head_selection::HeadSelection;

pub fn add(out: &mut ToolDefinitions, module: &str, tools: &[Value]) {
    for tool in tools {
        if let Some(name) = tool["name"].as_str() {
            let mut entry = tool.clone();
            entry["module"] = json!(module);
            out.insert(name.to_owned(), entry);
        }
    }
}

/// A partial catalog is not a snapshot of a plan. Provider retention can put
/// older items back in a plan even when this pass did not fetch those items.
pub fn for_plan(plan: &Value, tools: &ToolDefinitions) -> Option<ToolDefinitions> {
    let mut snapshot = ToolDefinitions::new();
    let mut capture = |module: &str, name: &str| {
        let definition = tools
            .get(name)
            .filter(|definition| definition["module"] == module)?;
        input_schema(definition)?;
        snapshot.insert(name.to_owned(), definition.clone());
        Some(())
    };
    for provider in plan["composition"]["providers"].as_array()? {
        for tool in provider["tools"].as_array()? {
            capture(provider["provider"].as_str()?, tool["name"].as_str()?)?;
        }
    }
    if let Some(selection) = HeadSelection::from_plan(plan).ok()? {
        for capability in selection.capabilities.values() {
            for name in &capability.tools {
                capture(capability.provider.as_deref()?, name)?;
            }
        }
    }
    Some(snapshot)
}

pub fn input_schema(definition: &Value) -> Option<&Value> {
    ["input_schema", "schema", "inputSchema"]
        .iter()
        .map(|key| &definition[*key])
        .find(|schema| schema.is_object())
}

//! Runner head tool policy. The persona's tool groups decide which tools a
//! head gets; no setting removes a tool behind the persona's back. The only
//! setting checked here is `remote_tools.enabled`, which decides whether the
//! `machines` tool may reach another computer at all.

use serde_json::Value;
use subc_protocol::ErrorBody;

use crate::core_config::AppliedSettings;

/// Apply the live configuration gate for one tool call.
pub fn check_call_config(
    settings: &AppliedSettings,
    effective: &Value,
    name: &str,
) -> Result<(), ErrorBody> {
    if name == crate::runner_head_tools::MACHINES && !settings.allows_remote_tools(effective) {
        return Err(ErrorBody::new(
            "unknown_tool",
            "Remote tools are turned off for this project, so machines isn't available here.",
        ));
    }
    if is_removed_tool(name) {
        return Err(ErrorBody::new(
            "unknown_tool",
            format!(
                "The tool '{name}' was removed from this head's configuration, so this call was not run. You may still see it in your tool list until your next context rebuild; don't call it again."
            ),
        ));
    }
    Ok(())
}

/// Tools that no longer exist but can still sit in a saved plan or a stored
/// program grant: the retired `hire_*` tools (hiring goes through `hire`) and
/// the old project-setup tools.
fn is_removed_tool(name: &str) -> bool {
    name.starts_with("hire_") || matches!(name, "init_save" | "available_models")
}

/// The tools a runner head may be offered from `available_tools`, in order.
/// Removed tools are never offered.
pub fn tool_surface(available_tools: Vec<String>) -> Vec<String> {
    available_tools
        .into_iter()
        .filter(|name| !is_removed_tool(name))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn removed_tool_settings_no_longer_filter_tools_or_refuse_calls() {
        let settings = AppliedSettings::new();
        // Each of these settings used to remove tools from a head. Settings
        // files are converted before they reach here, but a stale value in a
        // stored view must not filter anything either.
        let effective = json!({
            "board": {"enabled": false},
            "disabled_tools": {"room": true},
            "disabled_agents": {"athena": true},
            "websearch": "off",
            "experimental": {"max_tools": 1},
        });
        let tools = ["board", "room", "athena", "web_search", "work"];
        for name in tools {
            assert!(
                check_call_config(&settings, &effective, name).is_ok(),
                "{name}"
            );
        }
        assert_eq!(
            tool_surface(tools.iter().map(|name| (*name).to_owned()).collect()),
            tools
        );
    }
}

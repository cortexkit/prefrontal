//! Tool definitions shared by the served provider and persona admission.
use prefrontal_campaign::campaign::CampaignService;
use serde_json::{json, Value};
use subc_protocol::manifest::{ExecutionMode, Tool};

pub fn ask_tool_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "action": {
                "type": "string",
                "enum": ["create", "append"],
                "description": "Defaults to create. append adds clarification context to an existing ask."
            },
            "question": {
                "type": "string",
                "description": "The question for the parent session."
            },
            "context": {
                "type": "string",
                "description": "Optional background or rationale for the decision."
            },
            "why_it_matters": {
                "type": "string",
                "description": "What changes depending on the answer."
            },
            "options": {
                "type": "array",
                "description": "Concrete answer choices, if the decision is a pick.",
                "items": {
                    "oneOf": [
                        { "type": "string" },
                        {
                            "type": "object",
                            "required": ["label"],
                            "additionalProperties": false,
                            "properties": {
                                "label": { "type": "string" },
                                "description": { "type": "string" },
                                "tradeoff": { "type": "string" },
                                "recommended": { "type": "boolean" }
                            }
                        }
                    ]
                }
            },
            "urgency": {
                "type": "string",
                "enum": ["low", "normal", "high"],
                "description": "How aggressively to remind the parent."
            },
            "request_id": {
                "type": "string",
                "description": "append only: the existing ask id."
            },
            "text": {
                "type": "string",
                "description": "append only: clarification context for the ask recipient."
            },
            "artifact_ids": {
                "type": "array",
                "description": "Existing project-readable artifact ids to associate with the ask.",
                "items": { "type": "string", "pattern": "^art_[0-9a-f]{16}$" }
            },
            "attachments": {
                "type": "array",
                "description": "Compatibility inline bytes or committed phone staging rows to convert at first use.",
                "items": {
                    "oneOf": [
                        {
                            "type": "object",
                            "required": ["title", "mime", "content_b64"],
                            "additionalProperties": false,
                            "properties": {
                                "title": { "type": "string" },
                                "mime": { "type": "string" },
                                "content_b64": { "type": "string" }
                            }
                        },
                        {
                            "type": "object",
                            "required": ["title", "mime", "attachment_id"],
                            "additionalProperties": false,
                            "properties": {
                                "title": { "type": "string" },
                                "mime": { "type": "string" },
                                "attachment_id": { "type": "string" }
                            }
                        }
                    ]
                }
            }
        }
    })
}

/// Admit only tools supplied to this dispatch plus this module's served declarations.
pub(super) fn executor_tool_catalog(tools: &[&str]) -> crate::persona::ToolCatalog {
    crate::persona::ToolCatalog {
        version: "broca-dispatch".to_string(),
        tools: tool_provider_tools()
            .into_iter()
            .map(|tool| tool.name)
            .chain(tools.iter().map(|name| (*name).to_string()))
            .collect(),
        mcp_tools: Default::default(),
    }
}

pub fn tool_provider_tools() -> Vec<Tool> {
    use prefrontal_campaign::seat_record::{seat_record_tool_declaration, SeatRecordTool};

    let mut tools = vec![
        Tool {
            name: "ask".to_string(),
            description: Some(
                "Ask the parent session a blocking clarification question. Holds the call and returns the answer text. If the bounded wait ends first, wait for the answer as a message; do not ask again."
                    .to_string(),
            ),
            execution_mode: ExecutionMode::Mutating,
            schema: ask_tool_schema(),
        },
        Tool {
            name: "emit_section".to_string(),
            description: Some(
                "Emit one complete replacement body for a skeleton-selected spec section; final merge replies carry metadata only."
                    .to_string(),
            ),
            execution_mode: ExecutionMode::Mutating,
            schema: CampaignService::spec_emit_section_tool_schema(),
        },
    ];
    tools.extend(
        [SeatRecordTool::Claim, SeatRecordTool::Finding].map(|tool| {
            let declaration = seat_record_tool_declaration(tool);
            Tool {
                name: tool.tool_name().to_owned(),
                description: declaration["description"].as_str().map(str::to_owned),
                execution_mode: ExecutionMode::Mutating,
                schema: declaration["input_schema"].clone(),
            }
        }),
    );
    tools
}

/// The HELLO manifest has one declaration per name, even when separate
/// routes use different schemas. Fetched catalogs and dispatch keep the
/// schema of each route; Basal uses the HELLO schema to prevalidate programs.
pub fn manifest_tools() -> Vec<Tool> {
    let mut tools = tool_provider_tools();
    for tool in crate::codemode_head::manifest_tools() {
        if tool.name == "ask" {
            let worker = tools
                .iter_mut()
                .find(|tool| tool.name == "ask")
                .expect("worker ask declaration");
            worker.schema = json!({"anyOf": [worker.schema, tool.schema]});
        } else {
            tools.push(tool);
        }
    }
    tools.extend(crate::codemode_scope::sidekick_run::manifest_tools());
    tools
}

#[cfg(test)]
mod served_inventory_tests {
    use super::tool_provider_tools;

    /// The served names are a wire contract twice over: Broca sessions call these
    /// exact names, and the internal persona catalog admits role bases against them.
    /// A rename here silently breaks every gather and every internal role dispatch.
    #[test]
    fn served_tool_names_are_the_pinned_internal_catalog() {
        let names: Vec<String> = tool_provider_tools().into_iter().map(|t| t.name).collect();
        assert_eq!(
            names,
            ["ask", "emit_section", "record_claim", "record_finding"]
        );
    }
}

#[cfg(test)]
mod dispatch_inventory_tests {
    use super::*;

    #[test]
    fn persona_executor_inventory_includes_only_dispatch_and_module_declarations() {
        let catalog = executor_tool_catalog(&["read", "search"]);
        let mut expected: std::collections::BTreeSet<_> = tool_provider_tools()
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        expected.extend(["read".to_string(), "search".to_string()]);
        assert_eq!(catalog.tools, expected);
        assert!(!catalog.tools.contains("unrelated_host_tool"));
    }
}

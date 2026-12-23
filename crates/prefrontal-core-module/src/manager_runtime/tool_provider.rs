//! Tool definitions shared by the served provider and persona admission.
use prefrontal_campaign::campaign::CampaignService;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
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

pub fn record_evidence_tool_schema() -> Value {
    json!({
        "type": "object",
        "description": "Record exactly one source-backed Evidence IR unit for the active gather. Anything not recorded with this tool does not exist in the evidence package. Do not write conclusions or hypotheses: there is intentionally no finding, hypothesis, or summary field.",
        "oneOf": [
            {
                "title": "snippet",
                "type": "object",
                "additionalProperties": false,
                "required": ["kind", "path", "lang", "startLine", "endLine", "complete", "contentSha256", "text", "source", "gatheredAtGitHead"],
                "properties": {
                    "kind": { "const": "snippet" },
                    "path": { "type": "string" },
                    "lang": { "type": "string" },
                    "startLine": { "type": "integer", "minimum": 1 },
                    "endLine": { "type": "integer", "minimum": 1 },
                    "complete": { "type": "boolean", "description": "True only when lines 1 through end-of-file are present; false for every excerpt." },
                    "contentSha256": { "type": "string" },
                    "text": { "type": "string", "description": "Exact bytes returned by the read tool; do not paraphrase." },
                    "source": evidence_source_schema(),
                    "gatheredAtGitHead": { "type": "string" },
                    "supersedes": evidence_supersedes_schema()
                }
            },
            {
                "title": "signature",
                "type": "object",
                "additionalProperties": false,
                "required": ["kind", "symbol", "symbolKind", "path", "startLine", "endLine", "containerChain", "text", "source", "gatheredAtGitHead"],
                "properties": {
                    "kind": { "const": "signature" },
                    "symbol": { "type": "string" },
                    "symbolKind": { "type": "string" },
                    "path": { "type": "string" },
                    "startLine": { "type": "integer", "minimum": 1 },
                    "endLine": { "type": "integer", "minimum": 1 },
                    "containerChain": { "type": "array", "items": { "type": "string" } },
                    "text": { "type": "string" },
                    "source": evidence_source_schema(),
                    "gatheredAtGitHead": { "type": "string" },
                    "supersedes": evidence_supersedes_schema()
                }
            },
            {
                "title": "relation",
                "type": "object",
                "additionalProperties": false,
                "required": ["kind", "edge", "from", "to", "resolved", "source", "gatheredAtGitHead"],
                "properties": {
                    "kind": { "const": "relation" },
                    "edge": { "type": "string", "enum": ["calls", "imports", "defines", "reads", "writes"] },
                    "from": evidence_endpoint_schema(),
                    "to": evidence_endpoint_schema(),
                    "resolved": { "type": "boolean" },
                    "source": evidence_source_schema(),
                    "gatheredAtGitHead": { "type": "string" },
                    "supersedes": evidence_supersedes_schema()
                }
            },
            {
                "title": "git_fact",
                "type": "object",
                "additionalProperties": false,
                "required": ["kind", "fact", "ref", "text", "source", "gatheredAtGitHead"],
                "properties": {
                    "kind": { "const": "git_fact" },
                    "fact": { "type": "string", "enum": ["commit", "blame", "diffstat"] },
                    "ref": { "type": "string" },
                    "path": { "type": "string" },
                    "lineRange": evidence_line_range_schema(),
                    "text": { "type": "string", "description": "Raw git output slice, never paraphrased." },
                    "source": evidence_source_schema(),
                    "gatheredAtGitHead": { "type": "string" },
                    "supersedes": evidence_supersedes_schema()
                }
            },
            {
                "title": "search_trace",
                "type": "object",
                "additionalProperties": false,
                "required": ["kind", "query", "lane", "hitCount", "keptIds", "laneStatus", "source", "gatheredAtGitHead"],
                "properties": {
                    "kind": { "const": "search_trace" },
                    "query": { "type": "string" },
                    "lane": { "type": "string", "enum": ["semantic", "lexical", "regex"] },
                    "hitCount": { "type": "integer", "minimum": 0 },
                    "keptIds": { "type": "array", "items": { "type": "string", "pattern": "^ev-[0-9]+$" } },
                    "laneStatus": { "type": "string", "description": "AFT lane status copied verbatim." },
                    "source": evidence_source_schema(),
                    "gatheredAtGitHead": { "type": "string" },
                    "supersedes": evidence_supersedes_schema()
                }
            },
            {
                "title": "omission",
                "type": "object",
                "additionalProperties": false,
                "required": ["kind", "what", "why", "detail", "source", "gatheredAtGitHead"],
                "properties": {
                    "kind": { "const": "omission" },
                    "what": { "type": "string" },
                    "why": { "type": "string", "enum": ["budget", "empty_result", "skipped_candidate", "depth_limit"] },
                    "detail": { "type": "string" },
                    "source": evidence_source_schema(),
                    "gatheredAtGitHead": { "type": "string" },
                    "supersedes": evidence_supersedes_schema()
                }
            },
            {
                "title": "interpretation",
                "type": "object",
                "additionalProperties": false,
                "required": ["kind", "requestAsUnderstood", "scopeResolved", "source", "gatheredAtGitHead"],
                "properties": {
                    "kind": { "const": "interpretation" },
                    "requestAsUnderstood": { "type": "string", "description": "Only the gatherer's reading of the request, not a conclusion about the code." },
                    "scopeResolved": { "type": "array", "items": { "type": "string" } },
                    "source": evidence_source_schema(),
                    "gatheredAtGitHead": { "type": "string" },
                    "supersedes": evidence_supersedes_schema()
                }
            }
        ]
    })
}

pub fn evidence_source_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["tool", "args"],
        "properties": {
            "tool": { "type": "string" },
            "args": { "type": "object", "description": "Canonical JSON arguments of the tool call that produced the evidence." }
        }
    })
}

pub fn evidence_endpoint_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["symbol", "path", "line"],
        "properties": {
            "symbol": { "type": "string" },
            "path": { "type": "string" },
            "line": { "type": "integer", "minimum": 1 }
        }
    })
}

pub fn evidence_line_range_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["startLine", "endLine"],
        "properties": {
            "startLine": { "type": "integer", "minimum": 1 },
            "endLine": { "type": "integer", "minimum": 1 }
        }
    })
}

pub fn evidence_supersedes_schema() -> Value {
    json!({
        "type": "array",
        "items": { "type": "string", "pattern": "^ev-[0-9]+$" },
        "description": "Existing evidence ids this unit corrects or replaces. New ids are assigned by the store, never by the caller."
    })
}

pub fn record_evidence_allowed_fields(kind: &str) -> &'static [&'static str] {
    match kind {
        "snippet" => &[
            "kind",
            "path",
            "lang",
            "startLine",
            "endLine",
            "complete",
            "contentSha256",
            "text",
            "source",
            "gatheredAtGitHead",
            "supersedes",
        ],
        "signature" => &[
            "kind",
            "symbol",
            "symbolKind",
            "path",
            "startLine",
            "endLine",
            "containerChain",
            "text",
            "source",
            "gatheredAtGitHead",
            "supersedes",
        ],
        "relation" => &[
            "kind",
            "edge",
            "from",
            "to",
            "resolved",
            "source",
            "gatheredAtGitHead",
            "supersedes",
        ],
        "git_fact" => &[
            "kind",
            "fact",
            "ref",
            "path",
            "lineRange",
            "text",
            "source",
            "gatheredAtGitHead",
            "supersedes",
        ],
        "search_trace" => &[
            "kind",
            "query",
            "lane",
            "hitCount",
            "keptIds",
            "laneStatus",
            "source",
            "gatheredAtGitHead",
            "supersedes",
        ],
        "omission" => &[
            "kind",
            "what",
            "why",
            "detail",
            "source",
            "gatheredAtGitHead",
            "supersedes",
        ],
        "interpretation" => &[
            "kind",
            "requestAsUnderstood",
            "scopeResolved",
            "source",
            "gatheredAtGitHead",
            "supersedes",
        ],
        _ => &[],
    }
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

/// Resolve a module-served mutation target against the route-bound worktree.
/// Canonicalization makes symlink escapes fail the same containment check.
pub fn resolve_worktree_path(root: &Path, candidate: &str) -> Result<PathBuf, String> {
    let root = std::fs::canonicalize(root)
        .map_err(|error| format!("cannot resolve worktree root {}: {error}", root.display()))?;
    let requested = Path::new(candidate);
    let joined = if requested.is_absolute() {
        requested.to_path_buf()
    } else {
        root.join(requested)
    };
    let canonical = std::fs::canonicalize(&joined)
        .map_err(|error| format!("cannot resolve tool path {}: {error}", joined.display()))?;
    if !canonical.starts_with(&root) {
        return Err(format!(
            "path escapes the worktree root: {} is outside {}",
            canonical.display(),
            root.display()
        ));
    }
    Ok(canonical)
}

pub fn edit_tool_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["filePath", "oldString", "newString"],
        "properties": {
            "filePath": {"type": "string", "minLength": 1},
            "oldString": {"type": "string"},
            "newString": {"type": "string"}
        }
    })
}

pub fn bash_tool_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["command"],
        "properties": {
            "command": {"type": "string", "minLength": 1},
            "workdir": {"type": "string", "minLength": 1},
            "timeout_ms": {
                "type": "integer", "minimum": 1,
                "maximum": crate::module_bash::MAX_TIMEOUT_MS,
                "default": crate::module_bash::DEFAULT_TIMEOUT_MS,
                "description": "Wall-clock limit in milliseconds. Use an explicit bounded override for builds; expiry kills the process group."
            }
        }
    })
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
            name: "edit".to_string(),
            description: Some("Replace one exact string in a file inside the bound worktree root.".to_string()),
            execution_mode: ExecutionMode::Mutating,
            schema: edit_tool_schema(),
        },
        Tool {
            name: "bash".to_string(),
            description: Some("Run one shell command inside the bound worktree root. Defaults to a 120000 ms wall-clock limit; builds may set timeout_ms up to 1800000. Captures at most 256 KiB of raw output as head and tail with CORE_BASH_OUTPUT_TRUNCATED. structuredContent reports timedOut, truncated and exitCode.".to_string()),
            execution_mode: ExecutionMode::Mutating,
            schema: bash_tool_schema(),
        },
        Tool {
            name: "record_evidence".to_string(),
            description: Some(
                "Record one source-backed Evidence IR unit for the active gather. Anything not recorded does not exist in the package; conclusions and hypotheses intentionally have no field."
                    .to_string(),
            ),
            execution_mode: ExecutionMode::Mutating,
            schema: record_evidence_tool_schema(),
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
            [
                "ask",
                "edit",
                "bash",
                "record_evidence",
                "emit_section",
                "record_claim",
                "record_finding"
            ]
        );
    }

    #[test]
    fn bash_schema_declares_a_bounded_build_override() {
        let schema = super::bash_tool_schema();
        assert_eq!(schema["properties"]["timeout_ms"]["minimum"], 1);
        assert_eq!(schema["properties"]["timeout_ms"]["maximum"], 1_800_000);
        assert_eq!(schema["properties"]["timeout_ms"]["default"], 120_000);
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

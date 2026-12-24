//! Frozen module-owned tool registry and harness-core constant.
//!
//! A tool name may appear unconditionally in a non-waived layer ONLY if it is in
//! [`HARNESS_CORE_TOOLS`].
//! All other known tools (union of [`FROZEN_TOOL_REGISTRY`] and host-served tools)
//! MUST be conditionally guarded via `{% if tools.<name> %}`.
//! MCP-served tools must be conditionally guarded via `{% if mcp.<name> %}`.

use std::collections::BTreeSet;

use super::manifest::ToolCatalog;

/// The harness-core tool set: tools served by the harness in EVERY configuration this binary ships into.
/// Pinned module constant with a test asserting its exact membership.
/// No MCP name is in this set.
pub const HARNESS_CORE_TOOLS: &[&str] = &["read", "edit", "todowrite"];

/// The frozen module-owned tool registry.
/// Unioned with the served catalog at check time so names this host does not serve
/// are still recognized and refused if bare.
pub const FROZEN_TOOL_REGISTRY: &[&str] = &[
    // AFT tools
    "aft_conflicts",
    "aft_delete",
    "aft_import",
    "aft_inspect",
    "aft_move",
    "aft_callgraph",
    "aft_outline",
    "aft_safety",
    "aft_search",
    "aft_zoom",
    "ast_grep_search",
    "ast_grep_replace",
    "lsp_diagnostics",
    "ctx_search",
    // Mutating tools
    "edit",
    "write",
    "apply_patch",
    "patch",
    "bash",
    // Read-only filesystem tools
    "read",
    "grep",
    "glob",
    // Alfonso primary / coordination tools
    "ask",
    "athena",
    "board",
    "knowhow",
    "meeting",
    "meeting_wait",
    "peer_inbox",
    "peer_list",
    "peer_send",
    "room",
    "room_wait",
    "sidekick",
    "work",
    "todowrite",
    "todoread",
    "ctx_reduce",
    // Basal's program runner, which core grants to heads. Core renders a
    // Broca head's persona with only the composed tool names that are in this
    // registry (`ManagerRuntime::head_persona_system_text`), so without this
    // entry `tools.codemode` would always be false for those heads.
    "codemode",
    // Spec / Gather tools
    "search",
    "outline",
    "zoom",
    "callgraph",
    "emit_section",
    // External reference tools
    "webfetch",
    "websearch",
    "websearch_web_search_exa",
    "context7_resolve-library-id",
    "context7_query-docs",
    "grep_app_searchGitHub",
];

/// Returns true if `tool` is in the pinned harness-core constant.
pub fn is_harness_core(tool: &str) -> bool {
    HARNESS_CORE_TOOLS.contains(&tool)
}

/// Returns true if `tool` is in the frozen module-owned registry.
pub fn is_frozen_tool(tool: &str) -> bool {
    FROZEN_TOOL_REGISTRY.contains(&tool)
}

/// Returns the full union of frozen module registry and served tools.
pub fn known_tools(served_catalog: Option<&ToolCatalog>) -> BTreeSet<String> {
    let mut set: BTreeSet<String> = FROZEN_TOOL_REGISTRY.iter().map(|s| s.to_string()).collect();
    if let Some(catalog) = served_catalog {
        set.extend(catalog.tools.iter().cloned());
    }
    set
}

/// Returns true if `name` is a known standard/AFT tool name (frozen registry or served tools).
pub fn is_known_tool(name: &str, served_catalog: Option<&ToolCatalog>) -> bool {
    if is_frozen_tool(name) {
        return true;
    }
    if let Some(catalog) = served_catalog {
        if catalog.tools.contains(name) {
            return true;
        }
    }
    false
}

/// Returns true if `name` is a known MCP-served tool name.
pub fn is_mcp_tool(name: &str, served_catalog: Option<&ToolCatalog>) -> bool {
    if let Some(catalog) = served_catalog {
        if catalog.mcp_tools.contains(name) {
            return true;
        }
    }
    false
}

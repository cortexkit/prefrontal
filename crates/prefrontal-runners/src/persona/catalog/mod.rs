//! The host-supplied permission catalog (`host.permission_catalog` wire shape).
//!
//! The TS host bridge is the single authority for which permission identifiers
//! session creation accepts; this module parses its versioned wire catalog
//! into the [`ToolCatalog`](super::manifest::ToolCatalog) the manifest
//! validator consumes plus the grouped effective-tool mapping the load report
//! surfaces. There is deliberately NO handwritten fallback list: a missing or
//! malformed catalog degrades to `tool_catalog_unavailable`, never to a guess.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use super::manifest::ToolCatalog;

/// Why a host catalog payload was rejected. A rejected catalog is treated as
/// unavailable: persona tools cannot be validated against it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogParseError(pub String);

impl std::fmt::Display for CatalogParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid permission catalog: {}", self.0)
    }
}

impl std::error::Error for CatalogParseError {}

/// The parsed authoritative catalog: the version string, the identifier set,
/// and the grouped effective tools per identifier (a plain identifier governs
/// exactly itself; a grouped one such as `edit` governs several concrete
/// tools).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionCatalog {
    pub version: String,
    /// identifier → the concrete host tools it governs, in wire order.
    pub effective_tools: BTreeMap<String, Vec<String>>,
}

impl PermissionCatalog {
    /// The identifier-set view the manifest validator consumes.
    pub fn tool_catalog(&self) -> ToolCatalog {
        ToolCatalog {
            version: self.version.clone(),
            tools: self
                .effective_tools
                .keys()
                .cloned()
                .collect::<BTreeSet<_>>(),
            mcp_tools: BTreeSet::new(),
        }
    }

    /// The concrete tools a list of declared identifiers resolves to, in
    /// declared order, preserving each identifier's grouped expansion. Unknown
    /// identifiers yield `None` (the caller has already failed validation).
    pub fn effective_tools_for(&self, declared: &[String]) -> Option<Vec<String>> {
        let mut out = Vec::new();
        for id in declared {
            out.extend(self.effective_tools.get(id)?.iter().cloned());
        }
        Some(out)
    }
}

fn expect_str<'v>(value: &'v Value, field: &str) -> Result<&'v str, CatalogParseError> {
    value
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or_else(|| CatalogParseError(format!("`{field}` must be a non-empty string")))
}

/// Parse and validate one `host.permission_catalog` response value.
///
/// Rejected shapes: a missing/empty version, missing entries, an entry without
/// an id, an entry whose `effective_tools` is absent/empty/non-string, a
/// DUPLICATE identifier (two entries claiming one id would make grouped
/// resolution ambiguous), and duplicate concrete tools within one entry.
pub fn parse_permission_catalog(value: &Value) -> Result<PermissionCatalog, CatalogParseError> {
    let object = value
        .as_object()
        .ok_or_else(|| CatalogParseError("catalog must be an object".to_string()))?;
    let version = expect_str(
        object
            .get("version")
            .ok_or_else(|| CatalogParseError("missing `version`".to_string()))?,
        "version",
    )?
    .to_string();
    let entries = object
        .get("entries")
        .and_then(Value::as_array)
        .ok_or_else(|| CatalogParseError("`entries` must be an array".to_string()))?;

    let mut effective_tools: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for entry in entries {
        let entry_object = entry
            .as_object()
            .ok_or_else(|| CatalogParseError("catalog entries must be objects".to_string()))?;
        let id = expect_str(
            entry_object
                .get("id")
                .ok_or_else(|| CatalogParseError("entry missing `id`".to_string()))?,
            "id",
        )?
        .to_string();
        let tools_value = entry_object
            .get("effective_tools")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                CatalogParseError(format!(
                    "entry `{id}` must carry an `effective_tools` array"
                ))
            })?;
        if tools_value.is_empty() {
            return Err(CatalogParseError(format!(
                "entry `{id}` has an empty `effective_tools` list"
            )));
        }
        let mut tools = Vec::new();
        let mut seen = BTreeSet::new();
        for tool in tools_value {
            let tool = expect_str(tool, "effective_tools entry")?.to_string();
            if !seen.insert(tool.clone()) {
                return Err(CatalogParseError(format!(
                    "entry `{id}` lists concrete tool `{tool}` twice"
                )));
            }
            tools.push(tool);
        }
        if effective_tools.insert(id.clone(), tools).is_some() {
            return Err(CatalogParseError(format!(
                "duplicate permission identifier `{id}`"
            )));
        }
    }

    Ok(PermissionCatalog {
        version,
        effective_tools,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn wire() -> Value {
        json!({
            "version": "pc-abc123",
            "entries": [
                { "id": "edit", "effective_tools": ["edit", "write", "apply_patch", "patch"] },
                { "id": "read", "effective_tools": ["read"] },
                { "id": "room", "effective_tools": ["room"] },
            ],
        })
    }

    #[test]
    fn a_valid_catalog_parses_with_grouped_tools() {
        let catalog = parse_permission_catalog(&wire()).unwrap();
        assert_eq!(catalog.version, "pc-abc123");
        assert_eq!(
            catalog.effective_tools["edit"],
            vec!["edit", "write", "apply_patch", "patch"]
        );
        let tool_catalog = catalog.tool_catalog();
        assert!(tool_catalog.tools.contains("edit"));
        assert!(tool_catalog.tools.contains("read"));
        assert_eq!(tool_catalog.version, "pc-abc123");
    }

    #[test]
    fn effective_tools_resolve_in_declared_order() {
        let catalog = parse_permission_catalog(&wire()).unwrap();
        assert_eq!(
            catalog
                .effective_tools_for(&["read".to_string(), "edit".to_string()])
                .unwrap(),
            vec!["read", "edit", "write", "apply_patch", "patch"]
        );
        assert!(catalog
            .effective_tools_for(&["unknown".to_string()])
            .is_none());
    }

    #[test]
    fn duplicate_identifiers_are_rejected() {
        let value = json!({
            "version": "v",
            "entries": [
                { "id": "read", "effective_tools": ["read"] },
                { "id": "read", "effective_tools": ["read"] },
            ],
        });
        let err = parse_permission_catalog(&value).unwrap_err();
        assert!(err.0.contains("duplicate permission identifier"));
    }

    #[test]
    fn malformed_shapes_are_rejected_not_guessed() {
        for value in [
            json!({}),
            json!({ "version": "", "entries": [] }),
            json!({ "version": "v" }),
            json!({ "version": "v", "entries": [{ "effective_tools": ["x"] }] }),
            json!({ "version": "v", "entries": [{ "id": "x" }] }),
            json!({ "version": "v", "entries": [{ "id": "x", "effective_tools": [] }] }),
            json!({ "version": "v", "entries": [{ "id": "x", "effective_tools": ["a", "a"] }] }),
        ] {
            assert!(parse_permission_catalog(&value).is_err(), "{value}");
        }
    }
}

pub mod check;
pub mod loader;

pub use crate::core_config::paths::PersonFolders;
pub use check::{CatalogDiagnostic, PersonaCheckReport, PREFLIGHT_DEFERRED};
pub use loader::{
    discover_staged_roles, legacy_origin_tier, load_catalog_role, resolve_catalog_layers,
    CatalogFailure, CatalogLayerRoot, CatalogRootInputs, LoadedCatalogRole, ResolvedCatalogLayer,
};

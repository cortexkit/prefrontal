//! Shrink-only enforcement and baseline rules for the role waiver registry.

use super::RoleWaiverEntry;

/// The immutable baseline for `TOOL_LITERAL` waivers. The list may only shrink.
pub const PINNED_TOOL_LITERAL_BASELINE: &[(&str, &[&str])] = &[
    (
        "spec.gather",
        &[
            "read",
            "glob",
            "grep",
            "search",
            "outline",
            "zoom",
            "callgraph",
        ],
    ),
    (
        "athena.panel_member",
        &["read", "search", "outline", "zoom", "callgraph"],
    ),
    ("spec.aggregator", &["emit_section"]),
    ("mason", &["ask", "notify", "knowhow", "sidekick", "work"]),
];

/// The immutable baseline for `CONTRACT_FROZEN` waivers. The list may only shrink.
pub const PINNED_CONTRACT_FROZEN_BASELINE: &[(&str, &str, &str)] = &[
    (
        "spec.gather",
        "omission.why is exactly one of: budget | empty_result | skipped_candidate | depth_limit.",
        "spec.gather contract prose rewrite",
    ),
    (
        "spec.aggregator",
        "The module provides an emit_section tool. Return one complete JSON object only after calling that tool for every selected section body.",
        "spec.aggregator contract prose rewrite",
    ),
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaiverValidationError {
    ListGrown { kind: &'static str, role_id: String },
    EntryWidened { role_id: String, tool: String },
    LoadabilityNotAWaiver(String),
    PostMigrationEntryRefused(String),
    RecreationRefused(String),
    ToolNotInFixture { role_id: String, tool: String },
}

impl std::fmt::Display for WaiverValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ListGrown { kind, role_id } => {
                write!(
                    f,
                    "{kind} list grew: role `{role_id}` is not in the shrink-only baseline"
                )
            }
            Self::EntryWidened { role_id, tool } => {
                write!(
                    f,
                    "role `{role_id}` widened its waiver with unexpected tool `{tool}`"
                )
            }
            Self::LoadabilityNotAWaiver(role_id) => {
                write!(
                    f,
                    "role `{role_id}`: loadability cannot be registered as a waiver; base-layer loader scope is a rule, not a waiver"
                )
            }
            Self::PostMigrationEntryRefused(role_id) => {
                write!(
                    f,
                    "cannot register waiver for role `{role_id}` after its migration slice has landed"
                )
            }
            Self::RecreationRefused(role_id) => {
                write!(
                    f,
                    "cannot re-create previously deleted waiver for role `{role_id}`"
                )
            }
            Self::ToolNotInFixture { role_id, tool } => {
                write!(
                    f,
                    "role `{role_id}` names tool `{tool}` which is absent from its byte-identity fixture"
                )
            }
        }
    }
}

impl std::error::Error for WaiverValidationError {}

/// Assert that the registered waiver entries strictly conform to the shrink-only baseline.
pub fn validate_shrink_only(entries: &[RoleWaiverEntry]) -> Result<(), WaiverValidationError> {
    for entry in entries {
        if let Some(tool_waiver) = &entry.tool_literal {
            let baseline = PINNED_TOOL_LITERAL_BASELINE
                .iter()
                .find(|(role, _)| *role == tool_waiver.role_id)
                .ok_or_else(|| WaiverValidationError::ListGrown {
                    kind: "TOOL_LITERAL",
                    role_id: tool_waiver.role_id.to_string(),
                })?;

            for tool in tool_waiver.allowed_tools {
                if !baseline.1.contains(tool) {
                    return Err(WaiverValidationError::EntryWidened {
                        role_id: tool_waiver.role_id.to_string(),
                        tool: tool.to_string(),
                    });
                }
            }
        }

        if let Some(contract_waiver) = &entry.contract_frozen {
            let _baseline = PINNED_CONTRACT_FROZEN_BASELINE
                .iter()
                .find(|(role, _, _)| *role == contract_waiver.role_id)
                .ok_or_else(|| WaiverValidationError::ListGrown {
                    kind: "CONTRACT_FROZEN",
                    role_id: contract_waiver.role_id.to_string(),
                })?;
        }
    }
    Ok(())
}

/// Refuse any attempt to register a loadability waiver (base-layer loader scope is a rule, not a waiver).
pub fn refuse_loadability_waiver(role_id: &str) -> Result<(), WaiverValidationError> {
    Err(WaiverValidationError::LoadabilityNotAWaiver(
        role_id.to_string(),
    ))
}

/// Validate baseline waiver creation constraints.
pub fn validate_creation_baseline(
    role_id: &str,
    migration_has_landed: bool,
    is_recreation: bool,
    fixture_tool_names: Option<&[&str]>,
    entry: &RoleWaiverEntry,
) -> Result<(), WaiverValidationError> {
    if migration_has_landed {
        return Err(WaiverValidationError::PostMigrationEntryRefused(
            role_id.to_string(),
        ));
    }
    if is_recreation {
        return Err(WaiverValidationError::RecreationRefused(
            role_id.to_string(),
        ));
    }
    if let (Some(tool_waiver), Some(fixture_tools)) = (&entry.tool_literal, fixture_tool_names) {
        for tool in tool_waiver.allowed_tools {
            if !fixture_tools.contains(tool) {
                return Err(WaiverValidationError::ToolNotInFixture {
                    role_id: role_id.to_string(),
                    tool: tool.to_string(),
                });
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persona::role::waiver::entries;
    use crate::persona::role::waiver::ToolLiteralWaiver;

    #[test]
    fn current_registered_entries_pass_shrink_only_validation() {
        let entries = entries::all_entries();
        assert!(validate_shrink_only(&entries).is_ok());
    }

    #[test]
    fn growing_tool_literal_list_fails() {
        let mut entries = entries::all_entries();
        entries.push(RoleWaiverEntry {
            role_id: "new.role",
            tool_literal: Some(ToolLiteralWaiver {
                role_id: "new.role",
                allowed_tools: &["read"],
            }),
            contract_frozen: None,
        });
        assert!(matches!(
            validate_shrink_only(&entries),
            Err(WaiverValidationError::ListGrown {
                kind: "TOOL_LITERAL",
                ..
            })
        ));
    }

    #[test]
    fn widening_tool_literal_tools_fails() {
        let mut entries = entries::all_entries();
        if let Some(first) = entries
            .iter_mut()
            .find(|e| e.role_id == "spec.gather" && e.tool_literal.is_some())
        {
            first.tool_literal = Some(ToolLiteralWaiver {
                role_id: "spec.gather",
                allowed_tools: &["read", "glob", "unauthorized_extra_tool"],
            });
        }
        assert!(matches!(
            validate_shrink_only(&entries),
            Err(WaiverValidationError::EntryWidened { .. })
        ));
    }

    #[test]
    fn loadability_entry_is_refused() {
        assert!(matches!(
            refuse_loadability_waiver("spec.gather"),
            Err(WaiverValidationError::LoadabilityNotAWaiver(_))
        ));
    }
}

//! The persona check: before a session is
//! admitted, and before any worktree exists, core checks that the session's
//! composition meets what the persona requires. A strict persona missing a
//! requirement fails the launch with a refusal naming it; a lenient one runs
//! without it.
//!
//! A requirement is a persona manifest's `harness_capability` entry. Its
//! name is one of:
//! - a capability tag, unpinned (`code.outline/v1`): met by any provider's
//!   tool carrying that tag, or the tag namespaced by its provider
//!   (`aft:code.outline/v1`);
//! - a capability tag pinned to one module (`aft:code.outline/v1`): met only
//!   by that module's tool carrying the tag, bare or namespaced;
//! - a bare model-facing tool name (`bash`): met by a tool of that name.
//!
//! The other requirement kinds (binaries, OS, credentials, MCP servers,
//! model family) are host facts, not composition facts, and are not checked
//! here.

use crate::persona::manifest::PersonaRequirement;

use super::plan::PlanSpec;

/// Refusal code for a strict persona whose composition misses a requirement.
pub const PERSONA_REQUIREMENT_MISSING: &str = "persona_requirement_missing";

/// Whether a missing requirement fails the launch. Persona manifests carry no
/// strictness field yet, so every persona is strict until one does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Strictness {
    #[default]
    Strict,
    Lenient,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaCheckRefusal {
    /// The requirement names the composition does not meet, in the order the
    /// persona lists them.
    pub missing: Vec<String>,
}

impl PersonaCheckRefusal {
    pub fn code(&self) -> &'static str {
        PERSONA_REQUIREMENT_MISSING
    }
}

impl std::fmt::Display for PersonaCheckRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the persona requires {} and this session's tools provide none of {}",
            self.missing.join(", "),
            if self.missing.len() == 1 {
                "it"
            } else {
                "them"
            }
        )
    }
}

fn met(requirement: &str, spec: &PlanSpec) -> bool {
    let tools = spec.tool_items.iter().flat_map(|item| {
        item.tools
            .iter()
            .map(move |tool| (&item.item.provider, tool))
    });
    let is_tag = requirement.contains('/');
    let pinned = requirement
        .split_once(':')
        .filter(|_| is_tag)
        .map(|(module, tag)| (module.to_owned(), tag.to_owned()));
    for (provider, tool) in tools {
        if !is_tag {
            if tool.name == requirement {
                return true;
            }
            continue;
        }
        for tag in &tool.capabilities {
            let matched = match &pinned {
                Some((module, bare)) => tag == requirement || (provider == module && tag == bare),
                None => {
                    tag == requirement
                        || tag
                            .split_once(':')
                            .is_some_and(|(_, bare)| bare == requirement)
                }
            };
            if matched {
                return true;
            }
        }
    }
    false
}

/// Check `requires` against the session `spec` composes.
pub fn check(
    requires: &[PersonaRequirement],
    spec: &PlanSpec,
    strictness: Strictness,
) -> Result<(), PersonaCheckRefusal> {
    let missing: Vec<String> = requires
        .iter()
        .filter_map(|requirement| match requirement {
            PersonaRequirement::HarnessCapability { name, .. } => Some(name),
            _ => None,
        })
        .filter(|name| !met(name, spec))
        .cloned()
        .collect();
    if missing.is_empty() || strictness == Strictness::Lenient {
        return Ok(());
    }
    Err(PersonaCheckRefusal { missing })
}

//! Deterministic skill-injection material for personas.
//!
//! A persona manifest attaches skills as ordered `{id, injection}` entries.
//! Every attached skill must resolve through the EXISTING knowhow precedence
//! (project > user > shared): persona skill resolution reuses the knowhow
//! catalog lookup, so the two surfaces can never disagree about which bundle
//! an id names. An unresolved skill invalidates the persona.
//!
//! Injection levels:
//! - 0: nothing is injected. The skill stays reachable through the ordinary
//!   knowhow tool, which the seat can only call when the persona's permission
//!   allowlist includes the `knowhow` identifier.
//! - 1: the resolved name and description are injected.
//! - 2: the skill body (without frontmatter) is injected.
//!
//! Injected blocks use deterministic delimiters containing the skill id and
//! appear in manifest order, so identical inputs always produce byte-identical
//! material (the material participates in `persona_revision`).

use std::path::Path;

use crate::knowhow;

use super::manifest::{failure_class, ManifestFailure, PersonaSkillRef};

/// The canonical `knowhow` permission identifier. Level-0 skills are reachable
/// at seat time only when the persona's tool allowlist grants this permission.
pub const KNOWHOW_PERMISSION: &str = "knowhow";

/// Resolved metadata for one attached skill. Part of the canonical
/// `persona_revision` payload, so it captures exactly what resolution decided
///: including for level-0 skills that inject nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSkill {
    pub id: String,
    pub injection: u8,
    /// The resolved skill name (knowhow frontmatter `name`).
    pub name: String,
    /// The resolved one-line description (knowhow frontmatter `description`).
    pub description: String,
}

/// The outcome of resolving a persona's attached skills: per-skill metadata in
/// manifest order plus the injected material string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillMaterial {
    pub resolved: Vec<ResolvedSkill>,
    /// The exact text injected into the seat's initial context (levels 1 and
    /// 2 only). Empty when no attached skill injects anything.
    pub injected: String,
}

/// Whether the persona's declared tool allowlist permits the knowhow surface
/// at all. Level-0 skills rely on this: with `knowhow` absent from `tools`,
/// the seat's permission overlay denies the tool and the skill is unreachable.
pub fn knowhow_allowed(tools: &[String]) -> bool {
    tools.iter().any(|tool| tool == KNOWHOW_PERMISSION)
}

fn injection_block(skill: &ResolvedSkill, body: &str) -> String {
    // The delimiters carry the skill id so a reader (and a test) can attribute
    // every injected byte to its skill without parsing the interior.
    match skill.injection {
        1 => format!(
            "<skill id=\"{id}\" injection=\"1\">\nname: {name}\ndescription: {description}\n</skill>\n",
            id = skill.id,
            name = skill.name,
            description = skill.description,
        ),
        2 => {
            let body = body.strip_suffix('\n').unwrap_or(body);
            format!(
                "<skill id=\"{id}\" injection=\"2\">\n{body}\n</skill>\n",
                id = skill.id,
            )
        }
        _ => String::new(),
    }
}

/// Resolve every attached skill through knowhow precedence and construct the
/// injected material. Deterministic: manifest order in, manifest order out.
///
/// Fails with the `skill_unresolved` class when any skill id does not resolve
///: a persona whose declared skills cannot be honored must be excluded whole
/// rather than seated with silently missing material.
pub fn resolve_skill_material(
    project_root: Option<&Path>,
    skills: &[PersonaSkillRef],
) -> Result<SkillMaterial, ManifestFailure> {
    let mut resolved = Vec::with_capacity(skills.len());
    let mut injected = String::new();
    for skill_ref in skills {
        let Some(skill) = knowhow::find_skill(project_root, &skill_ref.id) else {
            return Err(ManifestFailure::new(
                failure_class::SKILL_UNRESOLVED,
                format!(
                    "attached skill `{}` does not resolve through knowhow precedence",
                    skill_ref.id
                ),
            ));
        };
        let entry = ResolvedSkill {
            id: skill_ref.id.clone(),
            injection: skill_ref.injection,
            name: skill.title.clone(),
            description: skill.oneliner.clone(),
        };
        injected.push_str(&injection_block(&entry, &skill.body));
        resolved.push(entry);
    }
    Ok(SkillMaterial { resolved, injected })
}

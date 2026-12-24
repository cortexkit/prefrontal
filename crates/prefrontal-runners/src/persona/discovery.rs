//! Discovery for staged persona sources across the role and agent namespaces.
//!
//! Mirrors the namespace split and pins the 6 matrix rows:
//! | `persona.check` request | resolves against |
//! | --- | --- |
//! | no selector, `kind` omitted | both namespaces; every entry reported, labelled by its kind |
//! | no selector, `kind = role` | built-in roles |
//! | no selector, `kind = agent` | `personas/` roots only |
//! | selector, `kind` omitted | `personas/` roots only — agent path exactly as shipped, so a role id is an unknown persona |
//! | selector, `kind = role` | built-in roles |
//! | selector, `kind = agent` | `personas/` roots only |
//!
//! An agent persona with the same id as a built-in role does not shadow it.

use std::collections::BTreeSet;
use std::path::Path;

use super::catalog::loader::{discover_staged_roles as discover_agents, CatalogRootInputs};
use super::wire::PersonaKind;

/// A discovered staged item with its namespace kind.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct DiscoveredPersona {
    pub id: String,
    pub kind: PersonaKind,
}

fn embedded_roles() -> BTreeSet<String> {
    super::role::inventory::rows()
        .iter()
        .map(|row| row.role_id.to_owned())
        .collect()
}

/// Discover staged items according to the 6 matrix rows.
pub fn discover_staged_items(
    project_root: Option<&Path>,
    kind: Option<PersonaKind>,
    has_selector: bool,
    target_id: Option<&str>,
) -> Vec<DiscoveredPersona> {
    match (has_selector, kind) {
        // Row 1: no selector, kind omitted -> both namespaces, labelled by kind
        (false, None) => {
            let mut items = Vec::new();
            let agent_inputs = CatalogRootInputs::from_environment(project_root);
            let agents = discover_agents(&agent_inputs);
            let roles = embedded_roles();

            for id in agents {
                items.push(DiscoveredPersona {
                    id,
                    kind: PersonaKind::Agent,
                });
            }
            for id in roles {
                items.push(DiscoveredPersona {
                    id,
                    kind: PersonaKind::Role,
                });
            }
            // Sort deterministically: by kind (agents then roles, or stable order) and then by id
            items.sort_by(|a, b| {
                let kind_order_a = match a.kind {
                    PersonaKind::Role => 0,
                    PersonaKind::Agent => 1,
                };
                let kind_order_b = match b.kind {
                    PersonaKind::Role => 0,
                    PersonaKind::Agent => 1,
                };
                kind_order_a
                    .cmp(&kind_order_b)
                    .then_with(|| a.id.cmp(&b.id))
            });
            items
        }

        // Row 2: no selector, kind = role -> built-in roles
        (false, Some(PersonaKind::Role)) => embedded_roles()
            .into_iter()
            .map(|id| DiscoveredPersona {
                id,
                kind: PersonaKind::Role,
            })
            .collect(),

        // Row 3: no selector, kind = agent -> personas/ roots only
        (false, Some(PersonaKind::Agent)) => {
            let agent_inputs = CatalogRootInputs::from_environment(project_root);
            let agents = discover_agents(&agent_inputs);
            agents
                .into_iter()
                .map(|id| DiscoveredPersona {
                    id,
                    kind: PersonaKind::Agent,
                })
                .collect()
        }

        // Row 4: selector, kind omitted -> personas/ roots only (agent path, role id is unknown)
        (true, None) => {
            if let Some(target) = target_id {
                vec![DiscoveredPersona {
                    id: target.to_string(),
                    kind: PersonaKind::Agent,
                }]
            } else {
                Vec::new()
            }
        }

        // Row 5: selector, kind = role -> built-in roles
        (true, Some(PersonaKind::Role)) => {
            if let Some(target) = target_id {
                vec![DiscoveredPersona {
                    id: target.to_string(),
                    kind: PersonaKind::Role,
                }]
            } else {
                Vec::new()
            }
        }

        // Row 6: selector, kind = agent -> personas/ roots only
        (true, Some(PersonaKind::Agent)) => {
            if let Some(target) = target_id {
                vec![DiscoveredPersona {
                    id: target.to_string(),
                    kind: PersonaKind::Agent,
                }]
            } else {
                Vec::new()
            }
        }
    }
}

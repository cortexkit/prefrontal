use rusqlite::{Connection, OptionalExtension};

use super::{enum_column, AgentConfiguration, ConfigurationActor, ConfigurationItemKind};
use crate::catalog_reconcile::SWE_HEAD_CATALOG_PERSONA;

pub const BASE_HEAD_PERSONA: &str = "@cortexkit/persona-base";
pub const SKILL_ROW_ID_PREFIX: &str = "skill/v1/";

/// Old registry references named a built-in instead of a package.
pub fn head_persona_package(persona_ref: Option<&str>) -> &str {
    match persona_ref {
        Some("base") => BASE_HEAD_PERSONA,
        Some(package) if package.starts_with('@') && package.contains('/') => package,
        _ => SWE_HEAD_CATALOG_PERSONA,
    }
}

impl AgentConfiguration {
    pub fn person_chose_tools(&self, persona_ref: Option<&str>, has_options: bool) -> bool {
        self.tools_chosen.unwrap_or_else(|| {
            legacy_choice(
                &self.persona_id,
                persona_ref,
                self.updated_by,
                has_options,
                self.items
                    .iter()
                    .map(|item| (item.kind, item.item_id.as_str())),
            )
        })
    }
}

impl ConfigurationItemKind {
    /// A row for one skill (its ID starts with `skill/v1/`) or for a plugin's guide says nothing
    /// about tools.
    pub fn chooses_tools(self, id: &str) -> bool {
        match self {
            Self::Plugin => false,
            Self::Skill => !id.starts_with(SKILL_ROW_ID_PREFIX),
            _ => true,
        }
    }
}

fn legacy_choice<'a>(
    persona: &str,
    persona_ref: Option<&str>,
    actor: ConfigurationActor,
    has_options: bool,
    items: impl Iterator<Item = (ConfigurationItemKind, &'a str)>,
) -> bool {
    let mut items = items.peekable();
    let chose_persona = actor == ConfigurationActor::Person
        && (items.peek().is_none() || persona != head_persona_package(persona_ref));
    chose_persona || has_options || items.any(|(kind, id)| kind.chooses_tools(id))
}

/// Preserve the choice before a skill edit changes the saved items used to infer it.
pub(super) fn before_skill_edit(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    let Some((persona, persona_ref, actor, chosen, has_options)) = conn
        .prepare_cached(
            "SELECT persona_id, (SELECT persona_ref FROM agent WHERE agent_id=?1), updated_by,
                tools_chosen, EXISTS(SELECT 1 FROM json_each(options_json))
         FROM agent_configuration WHERE agent_id=?1 AND autonomy_only=0",
        )?
        .query_row([agent], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                enum_column(row, 2)?,
                row.get::<_, Option<bool>>(3)?,
                row.get::<_, bool>(4)?,
            ))
        })
        .optional()?
    else {
        return Ok(false);
    };
    if let Some(chosen) = chosen {
        return Ok(chosen);
    }
    let items = conn
        .prepare_cached("SELECT kind, item_id FROM agent_configuration_item WHERE agent_id=?1")?
        .query_map([agent], |row| {
            Ok((enum_column(row, 0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(legacy_choice(
        &persona,
        persona_ref.as_deref(),
        actor,
        has_options,
        items.iter().map(|(kind, id)| (*kind, id.as_str())),
    ))
}

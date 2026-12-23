use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::Value;

use super::{MovePlanItem, MoveProvider};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Deserialize)]
struct Persona {
    manifest: Manifest,
    catalog_pin: Option<CatalogPin>,
}

#[derive(Deserialize)]
struct Manifest {
    #[serde(default)]
    capabilities: Vec<Capability>,
    #[serde(default)]
    embedded_capability_defaults: BTreeSet<String>,
}

#[derive(Deserialize)]
struct Capability {
    capability: String,
    need: String,
}

#[derive(Deserialize)]
struct CatalogPin {
    builtin: Option<Value>,
    capabilities: CatalogCapabilities,
}

#[derive(Deserialize)]
struct CatalogCapabilities {
    #[serde(default)]
    required: Vec<String>,
}

fn mandatory_tags(persona: Persona) -> Option<BTreeMap<String, String>> {
    let mut tags = BTreeMap::new();
    for item in persona.manifest.capabilities {
        if !matches!(item.need.as_str(), "mandatory" | "recommended" | "optional") {
            return None;
        }
        if item.need == "mandatory"
            && !persona
                .manifest
                .embedded_capability_defaults
                .contains(&item.capability)
        {
            tags.insert(item.capability.clone(), item.capability);
        }
    }
    if let Some(pin) = persona.catalog_pin {
        for token in pin.capabilities.required {
            let tag = if pin.builtin.is_some() {
                let (body, version) = token.strip_prefix("cap/")?.split_once('@')?;
                format!("cap-{}/v{version}", body.replace('.', "-"))
            } else {
                token.clone()
            };
            tags.insert(tag, token);
        }
    }
    Some(tags)
}

fn items(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().into_iter().flatten()
}

pub(super) fn annotate_export(
    conn: &Connection,
    agent: &str,
    plan: &Value,
    providers: &mut Vec<MoveProvider>,
) -> rusqlite::Result<()> {
    let payload: Option<String> = conn
        .query_row(
            "SELECT r.payload_json FROM persona_active_revision a
         JOIN persona_source_revision r USING(source_revision_hash) WHERE a.target = ?1",
            [format!("agent:{agent}")],
            |row| row.get(0),
        )
        .optional()?;
    let tags = payload
        .and_then(|json| serde_json::from_str(&json).ok())
        .and_then(mandatory_tags);
    let selected = items(&plan["system_text_items"])
        .filter(|item| {
            item["provider"]
                .as_str()
                .is_some_and(|module| prefrontal_core::is_self(&module))
        })
        .find_map(|item| item["params"]["head_selection"]["capabilities"].as_object());
    for provider in providers
        .iter_mut()
        .filter(|entry| matches!(entry.item, MovePlanItem::Tool))
    {
        let Some(tags) = &tags else { continue };
        let Some(composed) = items(&plan["composition"]["providers"])
            .find(|item| item["provider"] == provider.module)
        else {
            continue;
        };
        let mut mandatory: BTreeSet<_> = items(&composed["tools"])
            .flat_map(|tool| items(&tool["capabilities"]))
            .filter_map(|tag| tags.get(tag.as_str()?))
            .cloned()
            .collect();
        if let Some(selected) = selected {
            mandatory.extend(selected.iter().filter_map(|(tag, item)| {
                (item["provider"] == provider.module && items(&item["tools"]).next().is_some())
                    .then(|| tags.get(tag).cloned())
                    .flatten()
            }));
        }
        provider.mandatory_capabilities = Some(mandatory.into_iter().collect());
    }
    // The runner's optional flag governs fetching the item, not whether the
    // persona can be composed without it. Preserve mandatory persona dependencies.
    let optional: BTreeSet<_> = items(&plan["tool_items"])
        .filter(|item| item["optional"] == true)
        .filter_map(|item| item["provider"].as_str())
        .collect();
    providers.retain(|entry| {
        !matches!(entry.item, MovePlanItem::Tool)
            || !optional.contains(entry.module.as_str())
            || entry
                .mandatory_capabilities
                .as_ref()
                .is_some_and(|tags| !tags.is_empty())
    });
    let missing = conn
        .prepare_cached(
            "SELECT module_id FROM agent_move_missing_tool WHERE agent_id=?1 ORDER BY module_id",
        )?
        .query_map([agent], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for module in missing {
        if !providers
            .iter()
            .any(|entry| matches!(entry.item, MovePlanItem::Tool) && entry.module == module)
        {
            // Only providers proven not to supply a mandatory capability are recorded here.
            providers.push(MoveProvider {
                module,
                item: MovePlanItem::Tool,
                mandatory_capabilities: Some(Vec::new()),
            });
        }
    }
    Ok(())
}

pub(super) fn record(
    conn: &Connection,
    cut: &str,
    agent: &str,
    modules: &BTreeSet<String>,
    now: i64,
) -> rusqlite::Result<()> {
    let mut insert = conn.prepare_cached(
        "INSERT INTO agent_move_missing_tool(agent_id,module_id,cut_id,recorded_at_ms)
         VALUES (?1,?2,?3,?4)",
    )?;
    for module in modules {
        insert.execute(params![agent, module, cut, now])?;
    }
    Ok(())
}

pub(crate) fn forget(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM agent_move_missing_tool WHERE agent_id=?1",
        [agent],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn clear_admitted_move_tools(&self, agent: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM agent_move_missing_tool WHERE agent_id=?1 AND module_id IN (
                    SELECT json_extract(item.value, '$.provider') FROM runner_head_binding b,
                        json_each(b.plan_json, '$.tool_items') item WHERE b.agent_id=?1
                )",
                [agent],
            )?;
            Ok(())
        })
    }

    pub fn heads_waiting_for_move_tools<'a>(
        &self,
        modules: impl Iterator<Item = &'a str>,
    ) -> Result<BTreeSet<String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT agent_id FROM agent_move_missing_tool WHERE module_id=?1",
            )?;
            let mut heads = BTreeSet::new();
            for module in modules {
                for id in query.query_map([module], |row| row.get::<_, String>(0))? {
                    heads.insert(id?);
                }
            }
            Ok(heads)
        })
    }
}

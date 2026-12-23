use super::*;

fn legacy_ids(c: &Connection) -> rusqlite::Result<BTreeSet<String>> {
    let mut ids = pack_ids(c)?;
    let mut pins = c.prepare_cached(
        "SELECT DISTINCT CASE WHEN pin.type='object' THEN json_extract(pin.value,'$.name') END
         FROM persona_source_revision r, json_each(r.payload_json,'$.catalog_pin.flows') pin",
    )?;
    for pin in pins.query_map([], |r| r.get::<_, Option<String>>(0))? {
        if let Some(id) = pin?.as_deref().and_then(mapped_id) {
            ids.insert(id);
        }
    }
    Ok(ids)
}

fn pack_ids(c: &Connection) -> rusqlite::Result<BTreeSet<String>> {
    let mut packs = c.prepare_cached("SELECT DISTINCT package FROM catalog_flow_pack")?;
    let rows = packs.query_map([], |r| r.get(0))?;
    rows.collect()
}

fn legacy_choices(c: &Connection, agent: &str) -> rusqlite::Result<BTreeSet<String>> {
    let mut stmt = c.prepare_cached(
        "SELECT item_id,legacy_catalog_flow FROM agent_configuration_item
         WHERE agent_id=?1 AND kind='flow' AND item_id NOT LIKE '@%/%'",
    )?;
    let rows = stmt
        .query_map([agent], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if rows.is_empty() {
        return Ok(BTreeSet::new());
    }
    let ids = legacy_ids(c)?;
    Ok(rows
        .into_iter()
        .filter(|(id, hidden)| *hidden || ids.contains(id))
        .map(|(id, _)| id)
        .collect())
}

impl AlfonsoCoreStore {
    pub fn hidden_legacy_flow_choices(
        &self,
        agent: &str,
    ) -> Result<BTreeSet<String>, CoreStoreError> {
        self.with_read(|c| legacy_choices(c, agent))
    }

    /// Old versioned instance rows have no explicit provenance column.
    pub fn catalog_flow_pairs(
        &self,
        agent: Option<&str>,
    ) -> Result<BTreeSet<String>, CoreStoreError> {
        self.with_read(|c| catalog_pairs(c, agent))
    }
}

pub(crate) fn catalog_pairs(
    c: &Connection,
    agent: Option<&str>,
) -> rusqlite::Result<BTreeSet<String>> {
    let mut ids = pack_ids(c)?;
    if let Some(agent) = agent {
        for package in desired(c, agent)?.into_keys() {
            ids.extend(mapped_id(&package));
        }
        // A classified but unrewritten choice must never cause a legacy
        // versioned row to be withdrawn when the persona changes.
        ids.extend(legacy_choices(c, agent)?);
    }
    Ok(ids)
}

pub(super) fn rewrite_recorded(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.prepare_cached("SELECT EXISTS(SELECT 1 FROM agent_legacy_flow_rewrite WHERE agent_id=?1)")?
        .query_row([agent], |r| r.get(0))
}

pub(crate) fn mark_legacy_flow_rewrite_handled(
    c: &Connection,
    agent: &str,
) -> rusqlite::Result<bool> {
    Ok(c.execute(
        "INSERT OR IGNORE INTO agent_legacy_flow_rewrite VALUES (?1)",
        [agent],
    )? != 0)
}

pub(crate) fn rewrite_legacy_flows(
    c: &Connection,
    agent: &str,
    flows: &[(&str, &str)],
) -> rusqlite::Result<bool> {
    if !mark_legacy_flow_rewrite_handled(c, agent)? {
        return Ok(false);
    }
    let mut changed = false;
    for id in legacy_choices(c, agent)? {
        let names: BTreeSet<_> = flows
            .iter()
            .filter(|(mapped, _)| *mapped == id)
            .map(|(_, package)| *package)
            .collect();
        if names.len() == 1 {
            let package = names.first().expect("one package");
            c.execute(
                "UPDATE OR IGNORE agent_configuration_item SET item_id=?3
                 WHERE agent_id=?1 AND kind='flow' AND item_id=?2",
                params![agent, id, package],
            )?;
            // If the update collided, the canonical choice wins.
            c.execute("DELETE FROM agent_configuration_item WHERE agent_id=?1 AND kind='flow' AND item_id=?2",
                      params![agent, id])?;
            changed = true;
        } else {
            c.execute(
                "UPDATE agent_configuration_item SET legacy_catalog_flow=1
                       WHERE agent_id=?1 AND kind='flow' AND item_id=?2",
                params![agent, id],
            )?;
        }
    }
    Ok(changed)
}

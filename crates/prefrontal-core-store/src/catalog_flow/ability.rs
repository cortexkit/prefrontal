//! Automations that come with an ability a person gave a Fonso.
//!
//! The module that holds the ability grants owns this list. The table is a copy
//! of its last complete answer, so an automation keeps running while that
//! module is closed.

use super::*;

/// One automation that must run for one Fonso while an ability is on.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AbilityFlow {
    pub agent_id: String,
    pub ability: String,
    pub package: String,
}

impl AbilityFlow {
    /// An ability may only bring automations from its own scope, so that one
    /// publisher's ability can't start another publisher's automation.
    fn is_valid(&self) -> bool {
        mapped_id(&self.package).is_some()
            && self.package.split_once('/').map(|(scope, _)| scope)
                == self.ability.split_once('/').map(|(scope, _)| scope)
    }
}

/// The packages this Fonso's abilities bring, each with the ability that
/// brings it. If several do, the first by name.
pub(super) fn flows(c: &Connection, agent: &str) -> rusqlite::Result<BTreeMap<String, String>> {
    let mut stmt = c.prepare_cached(
        "SELECT package,min(ability) FROM agent_ability_flow WHERE agent_id=?1 GROUP BY package",
    )?;
    let rows = stmt.query_map([agent], |r| Ok((r.get(0)?, r.get(1)?)))?;
    rows.collect()
}

impl AlfonsoCoreStore {
    pub fn agent_ability_flows(
        &self,
        agent: &str,
    ) -> Result<BTreeMap<String, String>, CoreStoreError> {
        self.with_read(|c| flows(c, agent))
    }

    /// Replace the stored list with a complete one. Returns whether anything
    /// changed; an unchanged list writes nothing and wakes nobody.
    pub fn replace_ability_flows(&self, listed: &[AbilityFlow]) -> Result<bool, CoreStoreError> {
        let (valid, invalid): (Vec<_>, Vec<_>) = listed.iter().partition(|flow| flow.is_valid());
        if let Some(first) = invalid.first() {
            tracing::warn!(
                skipped = invalid.len(),
                package = %first.package,
                ability = %first.ability,
                "skipped ability automations whose package name is invalid or outside the ability's scope"
            );
        }
        self.with_conn_mut(|c| {
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            type Key = (String, String, String);
            let mut wanted = BTreeSet::<Key>::new();
            {
                let mut known = tx.prepare_cached(
                    "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
                )?;
                for flow in &valid {
                    if known.query_row([&flow.agent_id], |r| r.get(0))? {
                        wanted.insert((
                            flow.agent_id.clone(),
                            flow.package.clone(),
                            flow.ability.clone(),
                        ));
                    }
                }
            }
            let stored = tx
                .prepare_cached("SELECT agent_id,package,ability FROM agent_ability_flow")?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect::<rusqlite::Result<BTreeSet<Key>>>()?;
            if stored == wanted {
                return Ok(false);
            }
            for (agent, package, ability) in stored.difference(&wanted) {
                tx.execute(
                    "DELETE FROM agent_ability_flow WHERE agent_id=?1 AND package=?2 AND ability=?3",
                    params![agent, package, ability],
                )?;
            }
            for (agent, package, ability) in wanted.difference(&stored) {
                tx.execute(
                    "INSERT INTO agent_ability_flow(agent_id,package,ability) VALUES (?1,?2,?3)",
                    params![agent, package, ability],
                )?;
            }
            tx.commit()?;
            Ok(true)
        })
    }

    /// Ask again for ability automations that Automations had no package for or
    /// refused, now that `installed` lists this computer's packages.
    ///
    /// A persona's own automations are asked for again when its head plan is
    /// rebuilt. A package that only an ability brings isn't part of any plan,
    /// so installing it rebuilds nothing.
    pub fn retry_ability_flows<'a>(
        &self,
        installed: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|c| {
            let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
            {
                let mut stmt = tx.prepare_cached(
                    "UPDATE agent_catalog_flow_desired AS d SET answered=0
                     WHERE d.package=?1 AND d.answered=1 AND d.pending_request_key IS NULL
                       AND (d.desired='absent' OR
                            (d.desired='on' AND d.attempt>0 AND d.last_error_code IS NOT NULL))
                       AND EXISTS(SELECT 1 FROM agent_ability_flow a
                                  WHERE a.agent_id=d.agent_id AND a.package=d.package)",
                )?;
                for package in installed {
                    stmt.execute([package])?;
                }
            }
            tx.commit()
        })
    }
}

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{types::ValueRef, Connection};

use super::{put_claim, AgentRole, EncodedAgent, IdentityAgent, IdentityClaim, IdentitySnapshot};

pub(super) struct StoredAgent {
    pub(super) live: bool,
    pub(super) supervisor: Option<String>,
    head_project: Option<String>,
}

pub(super) fn read_agents(c: &Connection) -> rusqlite::Result<BTreeMap<String, StoredAgent>> {
    c.prepare(concat!(
        "SELECT agent_id,terminal_reason IS NULL,
                CASE WHEN role='head' AND terminal_reason IS NULL THEN project_id END, ",
        super::team_notice::previous_supervisor_sql!(),
        " FROM agent_identity_replica_agent"
    ))?
    .query_map([], |r| {
        Ok((
            r.get(0)?,
            StoredAgent {
                live: r.get(1)?,
                head_project: r.get(2)?,
                supervisor: r.get(3)?,
            },
        ))
    })?
    .collect()
}

pub(super) fn apply(
    c: &Connection,
    snapshot: &IdentitySnapshot,
    previous_agents: &BTreeMap<String, StoredAgent>,
    agent_ids_json: &str,
    claim_ids: &BTreeSet<i64>,
) -> rusqlite::Result<()> {
    let previous_claims: BTreeMap<_, _> = c.prepare(
        "SELECT claim_id,agent_id,namespace_kind,namespace_key,normalized_name,name_normalization_version,display_name,claimed_at_ms,released_at_ms FROM agent_identity_replica_claim",
    )?
        .query_map([], IdentityClaim::from_row)?
        .map(|r| r.map(|claim| (claim.claim_id, claim)))
        .collect::<rusqlite::Result<_>>()?;
    for id in previous_claims.keys().filter(|id| !claim_ids.contains(id)) {
        c.prepare_cached("DELETE FROM agent_identity_replica_claim WHERE claim_id=?1")?
            .execute([id])?;
    }
    c.execute(
        "DELETE FROM agent_identity_replica_agent WHERE agent_id NOT IN (SELECT value FROM json_each(?1))",
        [agent_ids_json],
    )?;

    write_agents(c, &snapshot.agents, previous_agents)?;
    write_claims(c, &snapshot.claims, &previous_claims)
}

fn write_agents(
    c: &Connection,
    agents: &[IdentityAgent],
    previous: &BTreeMap<String, StoredAgent>,
) -> rusqlite::Result<()> {
    let mut row_query =
        c.prepare_cached("SELECT row_json FROM agent_identity_replica_agent WHERE agent_id=?1")?;
    let mut changed = Vec::new();
    for agent in agents {
        let encoded = EncodedAgent::new(agent);
        let old = previous.get(&agent.agent_id);
        if let Some(old) = old {
            let equal = row_query.query_row([&agent.agent_id], |r| {
                Ok(matches!(r.get_ref(0)?, ValueRef::Text(row) if row == encoded.row.as_bytes()))
            })?;
            if equal {
                continue;
            }
            let head_project = if agent.role == AgentRole::Head && agent.status == "live" {
                agent.project_id.as_ref()
            } else {
                None
            };
            // Vacate changed unique project slots before applying the final rows.
            // A snapshot can swap two live heads' projects in either order.
            if old.head_project.is_some() && old.head_project.as_ref() != head_project {
                c.prepare_cached(
                    "UPDATE agent_identity_replica_agent SET project_id=NULL WHERE agent_id=?1",
                )?
                .execute([&agent.agent_id])?;
            }
        }
        changed.push((agent, encoded, old.is_some()));
    }
    for (agent, encoded, exists) in changed {
        encoded.write(c, agent, exists)?;
    }
    Ok(())
}

fn write_claims(
    c: &Connection,
    claims: &[IdentityClaim],
    previous: &BTreeMap<i64, IdentityClaim>,
) -> rusqlite::Result<()> {
    let mut changed = Vec::new();
    for claim in claims {
        let old = previous.get(&claim.claim_id);
        if old == Some(claim) {
            continue;
        }
        if claim.released_at_ms.is_some() {
            put_claim(c, claim)?;
            continue;
        }
        if let Some(old) = old.filter(|old| old.released_at_ms.is_none()) {
            // Active claims are unique by both owner and name. Make vacated keys
            // available before assigning any final active keys, including swaps.
            if old.agent_id != claim.agent_id
                || old.namespace_kind != claim.namespace_kind
                || old.namespace_key != claim.namespace_key
                || old.name_normalization_version != claim.name_normalization_version
                || old.normalized_name != claim.normalized_name
            {
                c.prepare_cached(
                    "UPDATE agent_identity_replica_claim SET released_at_ms=0 WHERE claim_id=?1",
                )?
                .execute([claim.claim_id])?;
            }
        }
        changed.push(claim);
    }
    for claim in changed {
        put_claim(c, claim)?;
    }
    Ok(())
}

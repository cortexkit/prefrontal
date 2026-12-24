//! Who uses a private persona: Fonsos pinned to one of its versions and
//! quick-session slots that name one of its versions.
//!
//! `persona.delete` refuses a version while anything here uses it, and the
//! persona list shows the same users, so both read them through `persona_uses`.

use std::collections::BTreeMap;

use rusqlite::{params_from_iter, Connection};
use serde::Serialize;

use super::records::{decode_row, private_persona, ROW_QUERY};
use super::LocalPersonaRow;
use crate::{AlfonsoCoreStore, CoreStoreError};

/// Store tables that can change the private persona list or its users.
pub const LIST_INPUT_TABLES: &[&str] = &[
    "private_persona",
    "private_persona_pin",
    "quick_session_personas",
    "agent_identity_replica_agent",
];

/// The Fonsos and quick-session slots that use any version of one private persona.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct PrivatePersonaUsers {
    /// Sorted by name, then agent id.
    pub agents: Vec<PrivatePersonaAgentUse>,
    /// Sorted by slot number.
    pub slots: Vec<PrivatePersonaSlotUse>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PrivatePersonaAgentUse {
    pub agent_id: String,
    /// The Fonso's display name (from the identity replica once the store has
    /// cut over to it); `None` when no agent row exists for that id.
    pub name: Option<String>,
    /// The persona version this Fonso is pinned to.
    pub version: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PrivatePersonaSlotUse {
    pub slot: i64,
    /// The persona version this slot names.
    pub version: i64,
}

/// Which stored versions `persona_uses` reports users for.
pub(super) enum UseScope<'a> {
    /// One version, by digest.
    Version(&'a str),
    /// Every version of one lineage.
    Lineage(&'a str),
    /// Every stored version.
    All,
}

pub(super) enum User {
    Agent {
        agent_id: String,
        name: Option<String>,
    },
    Slot(i64),
}

pub(super) struct PersonaUse {
    pub lineage: Option<String>,
    pub version: Option<i64>,
    pub user: User,
}

/// The one definition of "in use": a Fonso whose pin names the version's
/// digest, or a quick-session slot whose value is `name@digest` for it.
/// Agent names come from the `agent` compatibility view, which reads the
/// identity replica once this store has cut over to it.
///
/// An agent with a terminal reason was retired or merged into another. That is
/// final, and its configuration is already deleted, so its pin is no use. Every
/// Fonso that can come back has none: an archived one, one that is moving or was
/// released, and one whose row is missing from the replica for now.
/// Reads every user in the scope with a single statement, in no particular order.
/// A slot value ends in its 64-character digest, so the slot branch looks the
/// version up by primary key and then compares the whole `name@digest` value.
pub(super) fn persona_uses(
    conn: &Connection,
    scope: UseScope<'_>,
) -> rusqlite::Result<Vec<PersonaUse>> {
    let (filter, arg) = match scope {
        UseScope::Version(digest) => ("p.digest=?1", Some(digest)),
        UseScope::Lineage(lineage) => ("p.lineage=?1", Some(lineage)),
        UseScope::All => ("1", None),
    };
    let mut query = conn.prepare_cached(&format!(
        "SELECT p.lineage,p.version,pin.agent_id,a.name,NULL
         FROM private_persona_pin pin JOIN private_persona p ON p.digest=pin.digest
         LEFT JOIN agent a ON a.agent_id=pin.agent_id
         WHERE {filter} AND a.terminal_reason IS NULL
         UNION ALL
         SELECT p.lineage,p.version,NULL,NULL,s.slot
         FROM (SELECT 0 AS slot,persona_0 AS persona FROM quick_session_personas WHERE singleton=1
               UNION ALL SELECT 1,persona_1 FROM quick_session_personas WHERE singleton=1
               UNION ALL SELECT 2,persona_2 FROM quick_session_personas WHERE singleton=1) s
         JOIN private_persona p
           ON p.digest=substr(s.persona,-64) AND s.persona=p.name||'@'||p.digest
         WHERE {filter}"
    ))?;
    let rows = query.query_map(params_from_iter(arg), |r| {
        let user = match r.get::<_, Option<String>>(2)? {
            Some(agent_id) => User::Agent {
                agent_id,
                name: r.get(3)?,
            },
            None => User::Slot(r.get(4)?),
        };
        Ok(PersonaUse {
            lineage: r.get(0)?,
            version: r.get(1)?,
            user,
        })
    })?;
    rows.collect()
}

/// Removes the pins on one version that `persona_uses` leaves out, so that the
/// version can be deleted.
pub(super) fn drop_final_pins(conn: &Connection, digest: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM private_persona_pin WHERE digest=?1
         AND EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=private_persona_pin.agent_id
                    AND a.terminal_reason IS NOT NULL)",
        [digest],
    )?;
    Ok(())
}

/// Groups uses by lineage. Versions without a lineage are retired and are not
/// listed, so their users are left out.
fn by_lineage(uses: Vec<PersonaUse>) -> BTreeMap<String, PrivatePersonaUsers> {
    let mut grouped = BTreeMap::<String, PrivatePersonaUsers>::new();
    for used in uses {
        let (Some(lineage), Some(version)) = (used.lineage, used.version) else {
            continue;
        };
        let users = grouped.entry(lineage).or_default();
        match used.user {
            User::Agent { agent_id, name } => users.agents.push(PrivatePersonaAgentUse {
                agent_id,
                name,
                version,
            }),
            User::Slot(slot) => users.slots.push(PrivatePersonaSlotUse { slot, version }),
        }
    }
    for users in grouped.values_mut() {
        users
            .agents
            .sort_by(|a, b| (&a.name, &a.agent_id).cmp(&(&b.name, &b.agent_id)));
        users.slots.sort_by_key(|use_| use_.slot);
    }
    grouped
}

impl AlfonsoCoreStore {
    /// Every listed private persona version with the users of its persona (any version).
    pub fn private_personas_with_users(
        &self,
    ) -> Result<Vec<(LocalPersonaRow, PrivatePersonaUsers)>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query =
                conn.prepare_cached(&format!("{ROW_QUERY} ORDER BY p.name,p.digest"))?;
            let rows = query
                .query_map([], decode_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let users = by_lineage(persona_uses(conn, UseScope::All)?);
            Ok(attach(rows, &users))
        })
    }

    /// One private persona version with the users of its persona (any version).
    pub fn private_persona_with_users(
        &self,
        digest: &str,
    ) -> Result<Option<(LocalPersonaRow, PrivatePersonaUsers)>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(row) = private_persona(conn, digest)? else {
                return Ok(None);
            };
            let users = by_lineage(persona_uses(conn, UseScope::Lineage(&row.lineage))?);
            Ok(attach(vec![row], &users).pop())
        })
    }
}

fn attach(
    rows: Vec<LocalPersonaRow>,
    users: &BTreeMap<String, PrivatePersonaUsers>,
) -> Vec<(LocalPersonaRow, PrivatePersonaUsers)> {
    rows.into_iter()
        .map(|row| {
            let used = users.get(&row.lineage).cloned().unwrap_or_default();
            (row, used)
        })
        .collect()
}

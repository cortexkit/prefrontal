use std::convert::Infallible;

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};

use super::records::{import_lineage, next_version, private_persona, snapshot};
use super::requests::{self, RequestReceipt};
use super::users::{drop_final_pins, persona_uses, UseScope, User};
use super::{invalid, LocalPersonaBytes, LocalPersonaOrigin, LocalPersonaRow, MessageToolSnapshot};
use crate::{AlfonsoCoreStore, CoreStoreError, CoreStoreErrorKind, StoreRefusal};

pub enum SavePersona<'a> {
    New {
        name: &'a str,
        from_digest: Option<&'a str>,
    },
    Edit {
        digest: &'a str,
    },
}

pub struct SavedLayer {
    pub bytes: LocalPersonaBytes,
    pub forked_from: Option<LocalPersonaOrigin>,
    pub message_tool_snapshot: Option<MessageToolSnapshot>,
    pub slot_eligible: bool,
}

pub enum AuthoringRefusal<E> {
    RequestKeyConflict,
    Missing(String),
    NameTaken(String),
    Stale {
        digest: String,
        latest_digest: String,
        latest_version: i64,
    },
    VersionExists {
        digest: String,
        version: i64,
    },
    InMove(Vec<String>),
    SlotIneligible(Vec<i64>),
    InUse {
        agents: Vec<String>,
        slots: Vec<i64>,
    },
    Input(E),
}

type Decision<E> = Result<Value, AuthoringRefusal<E>>;

/// What became of a version that an update of its base made.
#[derive(Debug, PartialEq, Eq)]
pub enum Renewal {
    Saved,
    /// A Fonso that uses the persona is moving to another computer. The same
    /// renewal can be saved after the move.
    InMove,
    /// Nothing was saved, and trying the same renewal again would not save it.
    Refused,
}

impl AlfonsoCoreStore {
    #[cfg(feature = "fault-seams")]
    pub fn hold_private_persona_edit_for_test(
        &self,
        agent: &str,
        frozen: bool,
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            let cut = format!("private-persona-edit:{agent}");
            if frozen {
                tx.execute(
                    "INSERT INTO agent_move_cut (cut_id,agent_id,refs_json,step,last_request_at_ms)
                     VALUES (?1,?2,'{}','prepared',1)",
                    params![cut, agent],
                )?;
                tx.execute(
                    "INSERT INTO agent_move_freeze (agent_id,cut_id,inbox_cutoff,entorhinal_epoch)
                     VALUES (?1,?2,0,1)",
                    params![agent, cut],
                )?;
            } else {
                tx.execute("DELETE FROM agent_move_freeze WHERE cut_id=?1", [&cut])?;
                tx.execute("DELETE FROM agent_move_cut WHERE cut_id=?1", [&cut])?;
            }
            tx.commit()
        })
    }

    /// The compiler must not access the store while the authoring transaction is open.
    /// It returns `None` for an edit that changes nothing. An edit of a version
    /// that only updates of its base followed is an edit of the newest of those,
    /// and `compile` receives that row.
    pub fn save_private_persona<E>(
        &self,
        key: &str,
        params_digest: &str,
        intent: Result<SavePersona<'_>, E>,
        compile: impl FnOnce(Option<&LocalPersonaRow>) -> Result<Option<SavedLayer>, E>,
    ) -> Result<Decision<E>, CoreStoreError> {
        self.private_persona_request("persona.save", key, params_digest, |conn| {
            let (name, source, edit) = match intent {
                Err(error) => return Ok(Err(AuthoringRefusal::Input(error))),
                Ok(SavePersona::New { name, from_digest }) => {
                    let source = if let Some(digest) = from_digest {
                        let Some(row) = private_persona(conn, digest)? else {
                            return Ok(Err(AuthoringRefusal::Missing(digest.into())));
                        };
                        Some(row)
                    } else { None };
                    let taken = conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM private_persona WHERE name=?1 AND lineage IS NOT NULL)",
                        [name], |r| r.get::<_, bool>(0),
                    )?;
                    if taken { return Ok(Err(AuthoringRefusal::NameTaken(name.into()))); }
                    (name.to_owned(), source, false)
                }
                Ok(SavePersona::Edit { digest }) => {
                    let Some(mut row) = private_persona(conn, digest)? else {
                        return Ok(Err(AuthoringRefusal::Missing(digest.into())));
                    };
                    match edit_successor(conn, &row)? {
                        None => {}
                        Some(Successor::Edited { latest_digest, latest_version }) => {
                            return Ok(Err(AuthoringRefusal::Stale {
                                digest: digest.into(), latest_digest, latest_version,
                            }));
                        }
                        Some(Successor::Renewed(newest)) => row = *newest,
                    }
                    (row.name.clone(), Some(row), true)
                }
            };
            let predecessor = source.as_ref().filter(|_| edit);
            let saved = match compile(source.as_ref()) {
                Ok(Some(saved)) => saved,
                Ok(None) => {
                    let row = predecessor.ok_or_else(invalid)?;
                    return Ok(Ok(reply(&row.bytes.digest, &row.name, row.version)));
                }
                Err(error) => return Ok(Err(AuthoringRefusal::Input(error))),
            };
            insert(conn, &name, saved, predecessor, false)
        })
    }

    /// Save the same authored content compiled with the updated personas it
    /// builds on. As with an edit, everything that uses `digest` moves along.
    /// Only the latest version of a persona is renewed: the new version becomes
    /// the latest one, and must not hide what a person saved meanwhile.
    pub fn renew_private_persona(
        &self,
        digest: &str,
        saved: SavedLayer,
    ) -> Result<Renewal, CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let Some(row) = private_persona(&tx, digest)?.filter(|row| row.latest) else {
                return Ok(Renewal::Refused);
            };
            match insert::<Infallible>(&tx, &row.name, saved, Some(&row), true)? {
                Ok(_) => {
                    tx.commit()?;
                    Ok(Renewal::Saved)
                }
                Err(AuthoringRefusal::InMove(_)) => Ok(Renewal::InMove),
                Err(_) => Ok(Renewal::Refused),
            }
        })
    }

    pub fn delete_private_persona<E>(
        &self,
        key: &str,
        params_digest: &str,
        digest: Result<&str, E>,
    ) -> Result<Decision<E>, CoreStoreError> {
        self.private_persona_request("persona.delete", key, params_digest, |conn| {
            let digest = match digest {
                Ok(digest) => digest,
                Err(error) => return Ok(Err(AuthoringRefusal::Input(error))),
            };
            let Some(row) = private_persona(conn, digest)? else {
                return Ok(Err(AuthoringRefusal::Missing(digest.into())));
            };
            let uses = Uses::read(conn, &row)?;
            if !uses.agents.is_empty() || !uses.slots.is_empty() {
                return Ok(Err(AuthoringRefusal::InUse {
                    agents: uses.agents,
                    slots: uses.slots,
                }));
            }
            drop_final_pins(conn, digest)?;
            // The predecessor foreign key clears references to the deleted version.
            conn.execute("DELETE FROM private_persona WHERE digest=?1", [digest])?;
            Ok(Ok(json!({"digest":digest})))
        })
    }

    fn private_persona_request<E>(
        &self,
        operation: &str,
        key: &str,
        params_digest: &str,
        apply: impl FnOnce(&Connection) -> rusqlite::Result<Decision<E>>,
    ) -> Result<Decision<E>, CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            match requests::replay(&tx, operation, key, params_digest)? {
                RequestReceipt::Recorded(reply) => return Ok(Ok(reply)),
                RequestReceipt::Conflict => return Ok(Err(AuthoringRefusal::RequestKeyConflict)),
                RequestReceipt::NotRecorded => {}
            }
            let decision = apply(&tx)?;
            if let Ok(reply) = &decision {
                requests::record(&tx, operation, key, params_digest, reply)?;
                tx.commit()?;
            }
            Ok(decision)
        })
    }
}

enum Successor {
    /// A person saved a version after this one.
    Edited {
        latest_digest: String,
        latest_version: i64,
    },
    /// Only updates of its base followed this version. The newest of them has
    /// the same authored content, so an edit of this version applies to it.
    Renewed(Box<LocalPersonaRow>),
}

fn edit_successor(conn: &Connection, row: &LocalPersonaRow) -> rusqlite::Result<Option<Successor>> {
    let newest: Option<(String, bool)> = conn
        .query_row(
            "WITH RECURSIVE successor(digest,version,renewed) AS (
                 SELECT digest,version,renewed FROM private_persona WHERE edited_from=?1
                 UNION
                 SELECT p.digest,p.version,p.renewed FROM private_persona p
                 JOIN successor s ON p.edited_from=s.digest)
             SELECT digest,(SELECT MIN(renewed) FROM successor) FROM successor
             ORDER BY version DESC LIMIT 1",
            [&row.bytes.digest],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((newest, only_renewed)) = newest else {
        return Ok(None);
    };
    if only_renewed {
        let newest = private_persona(conn, &newest)?.ok_or_else(invalid)?;
        return Ok(Some(Successor::Renewed(Box::new(newest))));
    }
    conn.query_row(
        "SELECT digest,version FROM private_persona WHERE lineage=?1
         ORDER BY version DESC LIMIT 1",
        [&row.lineage],
        |r| {
            Ok(Some(Successor::Edited {
                latest_digest: r.get(0)?,
                latest_version: r.get(1)?,
            }))
        },
    )
}

fn insert<E>(
    conn: &Connection,
    name: &str,
    saved: SavedLayer,
    predecessor: Option<&LocalPersonaRow>,
    renewed: bool,
) -> rusqlite::Result<Decision<E>> {
    let package = saved
        .bytes
        .checked_package()
        .filter(|package| package.name == name && !package.extends_retired_head())
        .ok_or_else(invalid)?;
    let digest = &saved.bytes.digest;
    if let Some(existing) = private_persona(conn, digest)? {
        return Ok(Err(AuthoringRefusal::VersionExists {
            digest: digest.clone(),
            version: existing.version,
        }));
    }
    let uses = predecessor.map(|row| Uses::read(conn, row)).transpose()?;
    if let Some(uses) = &uses {
        let moving = uses.moving_agents(conn)?;
        if !moving.is_empty() {
            return Ok(Err(AuthoringRefusal::InMove(moving)));
        }
        if !saved.slot_eligible && !uses.slots.is_empty() {
            return Ok(Err(AuthoringRefusal::SlotIneligible(uses.slots.clone())));
        }
    }
    let lineage = match predecessor {
        Some(row) => row.lineage.clone(),
        None => import_lineage(conn, name)?,
    };
    let version = next_version(conn, &lineage)?;
    let edited_from = predecessor.map(|row| row.bytes.digest.as_str());
    let origin = match predecessor {
        Some(row) => row.forked_from.as_ref(),
        None => saved.forked_from.as_ref(),
    };
    let snapshot = match predecessor {
        Some(row) => row.message_tool_snapshot.clone(),
        None => saved
            .message_tool_snapshot
            .unwrap_or_else(|| snapshot(&package)),
    };
    conn.execute(
        "INSERT INTO private_persona
         (digest,name,package_json,lineage,version,forked_from_json,edited_from,message_tool_snapshot_json,created_at_ms,updated_at_ms,renewed)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?9,?10)",
        params![digest, name, saved.bytes.package_json, lineage, version,
            origin.map(encode).transpose()?, edited_from, encode(&snapshot)?, crate::now_ms(), renewed],
    )?;
    if let (Some(old), Some(uses)) = (edited_from, uses) {
        uses.repoint(conn, name, old, digest)?;
    }
    Ok(Ok(reply(digest, name, version)))
}

fn encode(value: &impl serde::Serialize) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn reply(digest: &str, name: &str, version: i64) -> Value {
    json!({"digest":digest, "name":name, "version":version})
}

struct Uses {
    agents: Vec<String>,
    slots: Vec<i64>,
}

impl Uses {
    /// Uses of this one version, read through the same function as the persona list's users.
    fn read(conn: &Connection, row: &LocalPersonaRow) -> rusqlite::Result<Self> {
        let mut uses = Self {
            agents: Vec::new(),
            slots: Vec::new(),
        };
        for used in persona_uses(conn, UseScope::Version(&row.bytes.digest))? {
            match used.user {
                User::Agent { agent_id, .. } => uses.agents.push(agent_id),
                User::Slot(slot) => uses.slots.push(slot),
            }
        }
        uses.agents.sort();
        uses.slots.sort();
        Ok(uses)
    }

    fn moving_agents(&self, conn: &Connection) -> rusqlite::Result<Vec<String>> {
        let mut moving = Vec::new();
        for agent in &self.agents {
            if let Err(error) = crate::agent_move::agent_write(conn, agent) {
                match CoreStoreErrorKind::of_driver_error(&error) {
                    CoreStoreErrorKind::Refused(
                        StoreRefusal::AgentMoveFrozen | StoreRefusal::AgentMoveReleased,
                    ) => {
                        moving.push(agent.clone());
                    }
                    _ => return Err(error),
                }
            }
        }
        Ok(moving)
    }

    fn repoint(&self, conn: &Connection, name: &str, old: &str, new: &str) -> rusqlite::Result<()> {
        if !self.agents.is_empty() {
            conn.execute(
                "UPDATE private_persona_pin SET digest=?2 WHERE digest=?1",
                params![old, new],
            )?;
        }
        if !self.slots.is_empty() {
            conn.execute(
                "UPDATE quick_session_personas SET
                 persona_0=CASE WHEN persona_0=?1 THEN ?2 ELSE persona_0 END,
                 persona_1=CASE WHEN persona_1=?1 THEN ?2 ELSE persona_1 END,
                 persona_2=CASE WHEN persona_2=?1 THEN ?2 ELSE persona_2 END WHERE singleton=1",
                params![format!("{name}@{old}"), format!("{name}@{new}")],
            )?;
        }
        Ok(())
    }
}

use std::convert::Infallible;

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};

use super::records::{import_lineage, next_version, private_persona, snapshot};
use super::requests::{self, RequestReceipt};
use super::users::{drop_final_pins, persona_uses, UseScope, User};
use super::{invalid, LocalPersonaBytes, LocalPersonaOrigin, LocalPersonaRow, MessageToolSnapshot};
use crate::agent_configuration::AgentConfigurationError;
use crate::catalog_flow::ListedFlow;
use crate::catalog_reconcile::SwitchAgentPersona;
use crate::{catalog_plan, AlfonsoCoreStore, CoreStoreError, CoreStoreErrorKind, StoreRefusal};

/// The operation that saves a private persona and gives it to one Fonso.
pub const SAVE_FOR_AGENT: &str = "persona.save_for_agent";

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
    /// The Fonso can't take the saved persona, so nothing was saved.
    Agent(AgentConfigurationError),
}

/// The Fonso that a saved persona is for. The caller reads all of this before
/// the transaction, and the transaction refuses if it no longer holds.
pub struct SaveForAgent<'a> {
    pub agent_id: &'a str,
    pub expected: &'a catalog_plan::Inputs,
    pub fallback_persona: &'a str,
    pub outgoing_flows: &'a [(&'a str, &'a str)],
    pub projection_version: u64,
    /// The person copies the Catalog persona that the Fonso has now.
    pub copies_current_catalog: bool,
}

/// What a saved persona offers the Fonso that gets it.
pub struct Offer {
    pub flows: Vec<ListedFlow>,
    /// Whether a Fonso with this persona can use an ability that it chose itself.
    pub uses_ability: Box<dyn Fn(&str) -> bool>,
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
            Ok(match save(conn, intent, compile)? {
                Ok(saved) => {
                    saved.repoint(conn)?;
                    Ok(saved.reply())
                }
                Err(refusal) => Err(refusal),
            })
        })
    }

    /// Save a private persona as `save_private_persona` does, and give it to one
    /// Fonso in the same transaction. If either is refused, nothing is written.
    /// `offer` must not access the store either. Its second parameter tells whether
    /// the persona was copied from a Catalog persona.
    pub fn save_private_persona_for_agent<E>(
        &self,
        key: &str,
        params_digest: &str,
        intent: Result<SavePersona<'_>, E>,
        compile: impl FnOnce(Option<&LocalPersonaRow>) -> Result<Option<SavedLayer>, E>,
        target: &SaveForAgent<'_>,
        offer: impl FnOnce(&LocalPersonaBytes, bool) -> Result<Offer, E>,
    ) -> Result<Decision<E>, CoreStoreError> {
        let source = match &intent {
            Ok(SavePersona::New { from_digest, .. }) => *from_digest,
            Ok(SavePersona::Edit { digest }) => Some(*digest),
            Err(_) => None,
        };
        // Held until the commit, so that no newer catalog read gets in between.
        let mut projection = None;
        self.private_persona_request(SAVE_FOR_AGENT, key, params_digest, |conn| {
            let saved = match save(conn, intent, compile)? {
                Ok(saved) => saved,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let offer = match offer(&saved.bytes, saved.copied) {
                Ok(offer) => offer,
                Err(error) => return Ok(Err(AuthoringRefusal::Input(error))),
            };
            // The Fonso keeps the abilities it chose if the saved persona is a changed
            // version or copy of its current one. Any other persona resets them.
            let descends = target.copies_current_catalog
                || match (source, &target.expected.local_digest) {
                    (Some(source), Some(current)) => {
                        renewal_root(conn, source)? == renewal_root(conn, current)?
                    }
                    _ => false,
                };
            let projection = projection.insert(self.read_catalog_projection());
            let switched = self.switch_agent_persona_in(
                conn,
                &SwitchAgentPersona {
                    agent_id: target.agent_id,
                    expected: target.expected,
                    fallback_persona: target.fallback_persona,
                    persona: &saved.name,
                    incarnation: None,
                    local_digest: Some(&saved.bytes.digest),
                    builtin_ref: None,
                    outgoing_flows: target.outgoing_flows,
                    incoming_flows: &offer.flows,
                    projection_version: target.projection_version,
                    now: crate::now_ms(),
                },
                **projection,
                &|ability| descends && (offer.uses_ability)(ability),
            )?;
            if let Err(error) = switched {
                return Ok(Err(AuthoringRefusal::Agent(error)));
            }
            // After the switch, which compares the Fonso's own pin with `expected`.
            saved.repoint(conn)?;
            let mut reply = saved.reply();
            reply["agent"] = json!({
                "agent_id": target.agent_id,
                "persona": {"package": saved.name, "version": saved.bytes.digest},
                "plan_sent": false,
            });
            Ok(Ok(reply))
        })
    }

    /// Replace the recorded reply of a committed `persona.save_for_agent` once it is
    /// known whether the chat got the new persona, so that a repeat answers the same.
    pub fn record_private_persona_plan(
        &self,
        key: &str,
        params_digest: &str,
        reply: &Value,
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            conn.execute(
                "UPDATE private_persona_request SET reply_json=?4
                 WHERE operation=?1 AND request_key=?2 AND params_digest=?3",
                params![SAVE_FOR_AGENT, key, params_digest, reply.to_string()],
            )?;
            Ok(())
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
                Ok(saved) => {
                    saved.repoint(&tx)?;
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
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            match requests::replay(&tx, operation, key, params_digest)? {
                RequestReceipt::Recorded(reply) => return Ok(Ok(reply)),
                RequestReceipt::Conflict => return Ok(Err(AuthoringRefusal::RequestKeyConflict)),
                RequestReceipt::NotRecorded => {}
            }
            let decision = apply(&tx)?;
            if let Ok(reply) = &decision {
                requests::record(&tx, operation, key, params_digest, reply)?;
                tx.commit_input()?;
            }
            Ok(decision)
        })
    }
}

/// A stored version, and the users of the version before it that still have to
/// move along.
struct Saved {
    bytes: LocalPersonaBytes,
    name: String,
    version: i64,
    /// It has a Catalog persona as its origin.
    copied: bool,
    moved: Option<(String, Uses)>,
}

impl Saved {
    fn reply(&self) -> Value {
        json!({"digest":self.bytes.digest, "name":self.name, "version":self.version})
    }

    fn repoint(&self, conn: &Connection) -> rusqlite::Result<()> {
        match &self.moved {
            Some((old, uses)) => uses.repoint(conn, &self.name, old, &self.bytes.digest),
            None => Ok(()),
        }
    }
}

fn save<E>(
    conn: &Connection,
    intent: Result<SavePersona<'_>, E>,
    compile: impl FnOnce(Option<&LocalPersonaRow>) -> Result<Option<SavedLayer>, E>,
) -> rusqlite::Result<Result<Saved, AuthoringRefusal<E>>> {
    let (name, source, edit) = match intent {
        Err(error) => return Ok(Err(AuthoringRefusal::Input(error))),
        Ok(SavePersona::New { name, from_digest }) => {
            let source = if let Some(digest) = from_digest {
                let Some(row) = private_persona(conn, digest)? else {
                    return Ok(Err(AuthoringRefusal::Missing(digest.into())));
                };
                Some(row)
            } else {
                None
            };
            let taken = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM private_persona WHERE name=?1 AND lineage IS NOT NULL)",
                [name],
                |r| r.get::<_, bool>(0),
            )?;
            if taken {
                return Ok(Err(AuthoringRefusal::NameTaken(name.into())));
            }
            (name.to_owned(), source, false)
        }
        Ok(SavePersona::Edit { digest }) => {
            let Some(mut row) = private_persona(conn, digest)? else {
                return Ok(Err(AuthoringRefusal::Missing(digest.into())));
            };
            match edit_successor(conn, &row)? {
                None => {}
                Some(Successor::Edited {
                    latest_digest,
                    latest_version,
                }) => {
                    return Ok(Err(AuthoringRefusal::Stale {
                        digest: digest.into(),
                        latest_digest,
                        latest_version,
                    }));
                }
                Some(Successor::Renewed(newest)) => row = *newest,
            }
            (row.name.clone(), Some(row), true)
        }
    };
    let layer = match compile(source.as_ref()) {
        Ok(layer) => layer,
        Err(error) => return Ok(Err(AuthoringRefusal::Input(error))),
    };
    let predecessor = source.filter(|_| edit);
    match layer {
        Some(layer) => insert(conn, &name, layer, predecessor.as_ref(), false),
        None => {
            let row = predecessor.ok_or_else(invalid)?;
            Ok(Ok(Saved {
                bytes: row.bytes,
                name: row.name,
                version: row.version,
                copied: row.forked_from.is_some(),
                moved: None,
            }))
        }
    }
}

/// The version that a person saved, from which updates of its base made `digest`.
fn renewal_root(conn: &Connection, digest: &str) -> rusqlite::Result<String> {
    conn.query_row(
        "WITH RECURSIVE root(digest,step) AS (
             SELECT ?1,0
             UNION
             SELECT p.edited_from,root.step+1 FROM root JOIN private_persona p USING (digest)
             WHERE p.renewed AND p.edited_from IS NOT NULL)
         SELECT digest FROM root ORDER BY step DESC LIMIT 1",
        [digest],
        |row| row.get(0),
    )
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

/// Store the version. What uses `predecessor` moves along with `Saved::repoint`.
fn insert<E>(
    conn: &Connection,
    name: &str,
    saved: SavedLayer,
    predecessor: Option<&LocalPersonaRow>,
    renewed: bool,
) -> rusqlite::Result<Result<Saved, AuthoringRefusal<E>>> {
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
    Ok(Ok(Saved {
        moved: edited_from.map(str::to_owned).zip(uses),
        name: name.to_owned(),
        copied: origin.is_some(),
        bytes: saved.bytes,
        version,
    }))
}

fn encode(value: &impl serde::Serialize) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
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

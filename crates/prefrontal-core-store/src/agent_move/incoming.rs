use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;

use super::{
    active_cut, json_error, leftover, load_cut, membership, record_reply, rooms, MoveBindingPlan,
    MoveCollision, MoveContent, MoveHeader, MoveIdentity, RoomsToldUse,
};
use crate::runner_head_typed::discard_candidates_conn;
use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(any(test, feature = "test-support"))]
pub(super) mod dry_run;

#[derive(Debug)]
pub enum IncomingRefusal {
    IdentityBehind,
    IdentityChanged,
    FlipInProgress,
    Reserved,
    LiveState,
    Collision(MoveCollision),
    CutChanged,
    PreparedPlan(String),
    ArchiveSource,
}

pub struct MoveImport<'a> {
    pub cut: &'a str,
    pub len: u64,
    pub digest: &'a str,
}

struct ArchiveExport {
    archive_id: String,
    cut: String,
    session_ref: String,
    len: i64,
    digest: String,
}

fn archive_source(c: &Connection, agent: &str) -> rusqlite::Result<Option<ArchiveExport>> {
    c.query_row(
        "SELECT t.archive_id,t.cut_id,json_extract(e.reply_json,'$.items[0].sessionRef'),c.encoded_bytes,c.stream_digest
         FROM agent_move_tombstone t JOIN agent_move_cut c USING(cut_id,agent_id)
         JOIN agent_move_release r USING(cut_id) JOIN agent_move_reply e USING(cut_id)
         WHERE t.agent_id=?1 AND t.archive_id IS NOT NULL AND c.step='exported' AND e.op='agent_data.export'
           AND c.encoded_bytes=json_extract(e.reply_json,'$.items[0].endOffset') AND c.stream_digest IS NOT NULL",
        [agent],
        |r| Ok(ArchiveExport {archive_id:r.get(0)?, cut:r.get(1)?, session_ref:r.get(2)?, len:r.get(3)?, digest:r.get(4)?}),
    ).optional()
}

// The receiver verifies cut identity before staging. A local archive record
// only determines whether retained runner and inbox state can be reused.
fn local_archive_id(
    c: &Connection,
    header: &MoveHeader,
    incoming: &MoveImport<'_>,
) -> rusqlite::Result<Result<Option<String>, IncomingRefusal>> {
    if header.cut_id == incoming.cut {
        return Ok(Ok(None));
    }
    let Some(source) =
        archive_source(c, &header.agent_id)?.filter(|source| source.cut == header.cut_id)
    else {
        return Ok(Ok(None));
    };
    if u64::try_from(source.len).ok() == Some(incoming.len) && source.digest == incoming.digest {
        Ok(Ok(Some(source.archive_id)))
    } else {
        Ok(Err(IncomingRefusal::ArchiveSource))
    }
}

fn supersedes_archived_head(c: &Connection, header: &MoveHeader) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_move_tombstone t JOIN agent_move_cut c USING(cut_id,agent_id)
         WHERE t.agent_id=?1 AND t.archive_id IS NOT NULL
           AND json_extract(c.header_json,'$.entorhinal_epoch')<?2)",
        params![header.agent_id, header.entorhinal_epoch],
        |r| r.get(0),
    )
}

/// Why an import without a matching local archive replaces the head binding
/// this computer already has for the agent.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplacedHead {
    /// The binding belongs to an older archive of the agent.
    Archived,
    /// The binding is a leftover from a departure this store never recorded.
    Leftover,
}

impl ReplacedHead {
    /// Carried tables whose existing local row the import overwrites without
    /// checking it. A leftover's rows are instead removed before its
    /// collision check (see `leftover::with_removed`).
    fn tables(self) -> &'static [&'static str] {
        match self {
            Self::Archived => &["runner_head_binding"],
            Self::Leftover => &[],
        }
    }
}

fn replaced_head(
    c: &Connection,
    header: &MoveHeader,
    cut: &str,
    archive: bool,
) -> rusqlite::Result<Option<ReplacedHead>> {
    if archive {
        return Ok(None);
    }
    if supersedes_archived_head(c, header)? {
        return Ok(Some(ReplacedHead::Archived));
    }
    Ok(leftover::is_leftover(c, &header.agent_id, cut)?.then_some(ReplacedHead::Leftover))
}

/// The import checks that check and stage share. Returns the local archive
/// the import restores, if any. A leftover's collisions are checked as if its
/// rows were already removed; the removal is undone before this returns.
fn admit(
    tx: &Transaction<'_>,
    header: &MoveHeader,
    content: &MoveContent,
    incoming: &MoveImport<'_>,
    now: i64,
) -> rusqlite::Result<Result<Option<String>, IncomingRefusal>> {
    let cut = incoming.cut;
    let archive = match local_archive_id(tx, header, incoming)? {
        Ok(archive) => archive,
        Err(refusal) => return Ok(Err(refusal)),
    };
    let replaced = replaced_head(tx, header, cut, archive.is_some())?;
    if let Err(refusal) = preconditions(
        tx,
        header,
        cut,
        archive.is_some() || replaced.is_some(),
        false,
    )? {
        return Ok(Err(refusal));
    }
    let collision = if replaced == Some(ReplacedHead::Leftover) {
        leftover::with_removed(tx, header, cut, now, |tx| {
            content.check_import_collisions(tx, false, &[])
        })?
    } else {
        content.check_import_collisions(
            tx,
            archive.is_some(),
            replaced.map_or(&[], ReplacedHead::tables),
        )?
    };
    Ok(collision.map_or(Ok(archive), |collision| {
        Err(IncomingRefusal::Collision(collision))
    }))
}

#[derive(Clone, Debug)]
pub struct MoveCheckoutPlan {
    pub project_root: String,
    pub plan: Value,
    pub identity: String,
    pub catalog_guard: Option<crate::catalog_plan::Guard>,
    pub missing_tool_providers: std::collections::BTreeSet<String>,
    pub route_projection: Option<crate::runner_head_typed::RouteProjection>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum IncomingStep {
    Staged,
    Adopting,
    Done,
}

pub struct IncomingStage {
    pub step: IncomingStep,
    pub staged_name: String,
    pub plan: MoveCheckoutPlan,
    pub resume_head: bool,
}

pub(super) fn active(c: &Connection, agent: &str) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT cut_id FROM agent_move_incoming WHERE agent_id=?1 AND phase<>'done'",
        [agent],
        |r| r.get(0),
    )
    .optional()
}

pub(crate) fn reserved(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    Ok(active(c, agent)?.is_some())
}

fn load(c: &Connection, cut: &str) -> rusqlite::Result<Option<IncomingStage>> {
    c.query_row("SELECT phase,staged_name,project_root,plan_json,plan_identity,resume_head FROM agent_move_incoming WHERE cut_id=?1", [cut], |r| {
        let step = match r.get::<_, String>(0)?.as_str() {
            "staged" => IncomingStep::Staged,
            "adopting" => IncomingStep::Adopting,
            "done" => IncomingStep::Done,
            _ => return Err(rusqlite::Error::InvalidQuery),
        };
        Ok(IncomingStage { step, staged_name:r.get(1)?, resume_head:r.get(5)?, plan:MoveCheckoutPlan {
             project_root:r.get(2)?, plan:serde_json::from_str(&r.get::<_,String>(3)?).map_err(json_error)?, identity:r.get(4)?,
             catalog_guard: None,
             missing_tool_providers: Default::default(),
             route_projection: None,
        }})
    }).optional()
}

fn preconditions(
    c: &Connection,
    header: &MoveHeader,
    cut: &str,
    allow_archived_head: bool,
    activating: bool,
) -> rusqlite::Result<Result<(), IncomingRefusal>> {
    use IncomingRefusal::*;
    let agent = &header.agent_id;
    match MoveIdentity::load(c, agent)? {
        Some(identity) if identity.retired => return Ok(Err(IdentityChanged)),
        None if activating => return Ok(Err(IdentityChanged)),
        None => return Ok(Err(IdentityBehind)),
        Some(identity) if !activating && identity.generation < header.generation => {
            return Ok(Err(IdentityBehind))
        }
        Some(identity) if identity.home().is_none() || identity.home() != header.home() => {
            return Ok(Err(IdentityChanged))
        }
        Some(_) => {}
    }
    if crate::runner_head::switch_harness::switch_is_open(c, agent)?
        || active_cut(c, agent)?.is_some()
        || active(c, agent)?.is_some_and(|active| !activating || active != cut)
    {
        return Ok(Err(Reserved));
    }
    if c.query_row("SELECT EXISTS(SELECT 1 FROM residence_flip WHERE agent_id=?1 AND phase NOT IN ('completed','quarantined','failed'))", [agent], |r| r.get::<_, bool>(0))? {
        return Ok(Err(FlipInProgress));
    }
    if c.query_row("SELECT (NOT ?2 AND EXISTS(SELECT 1 FROM runner_head_binding WHERE agent_id=?1))
        OR EXISTS(SELECT 1 FROM agent_residence r JOIN machine_binding m ON m.machine_id=r.residence_machine_id WHERE r.agent_id=?1 AND m.binding_kind='local')",
        params![agent, allow_archived_head], |r| r.get::<_, bool>(0))? {
        return Ok(Err(LiveState));
    }
    let kept = c.prepare_cached("SELECT k.table_name,k.row_key FROM agent_move_tombstone t JOIN agent_move_kept k USING(cut_id) WHERE t.agent_id=?1 ORDER BY k.table_name,k.row_key")?
        .query_map([agent], |r| Ok((r.get::<_, String>(0)?, r.get::<_,String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (table, key) in kept {
        let table = membership::table(&table)?;
        if membership::project(c, table, &key).optional()?.is_some() {
            return Ok(Err(Collision(MoveCollision {
                table: table.name,
                key,
            })));
        }
    }
    Ok(Ok(()))
}

pub(super) fn abort(tx: &Transaction<'_>, cut: &str) -> rusqlite::Result<bool> {
    match load(tx, cut)? {
        None => Ok(true),
        Some(stage) if stage.step == IncomingStep::Staged => {
            queue_stage_removal(tx, &stage.staged_name)?;
            tx.execute("DELETE FROM agent_move_incoming WHERE cut_id=?1", [cut])?;
            Ok(true)
        }
        Some(_) => Ok(false),
    }
}

fn queue_stage_removal(tx: &Connection, name: &str) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO agent_move_stage_garbage VALUES (?1)",
        [name],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn record_move_import_refusal(
        &self,
        agent: &str,
        cut: &str,
        refs: &Value,
        request: &Value,
        reply: &Value,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if load_cut(&tx, cut)?.is_none() {
                tx.execute("INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms) VALUES (?1,?2,?3,'none',?4)", params![cut,agent,refs.to_string(),now])?;
                record_reply(&tx, cut, "agent_data.import", request, reply)?;
            }
            tx.commit()
        })
    }

    pub fn record_move_activate_refusal(
        &self,
        cut: &str,
        request: &Value,
        reply: &Value,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if load(&tx, cut)?.is_some_and(|stage| stage.step == IncomingStep::Staged) {
                record_reply(&tx, cut, "agent_data.activate", request, reply)?;
            }
            tx.commit()
        })
    }

    pub fn agent_move_incoming(&self, cut: &str) -> Result<Option<IncomingStage>, CoreStoreError> {
        self.with_read(|c| load(c, cut))
    }

    pub fn agent_move_reserved(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| reserved(c, agent))
    }

    /// Whether the agent's data is frozen here while it leaves for another computer.
    pub fn agent_move_leaving(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| super::frozen(c, agent))
    }

    pub fn agent_move_archive_export(
        &self,
        agent: &str,
    ) -> Result<Option<(String, String)>, CoreStoreError> {
        self.with_read(|c| {
            Ok(archive_source(c, agent)?.map(|source| (source.cut, source.session_ref)))
        })
    }

    /// Refuse an import early, before its checkout and staging. `now` only
    /// stamps the rows a leftover's trial removal changes, which is undone.
    pub fn check_move_import(
        &self,
        header: &MoveHeader,
        content: &MoveContent,
        incoming: &MoveImport<'_>,
        now: i64,
    ) -> Result<Result<(), IncomingRefusal>, CoreStoreError> {
        // A leftover's collision check removes its rows and undoes that, so
        // it needs the writer. The transaction is never committed.
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            Ok(admit(&tx, header, content, incoming, now)?.map(|_| ()))
        })
    }

    pub fn stage_move_import(
        &self,
        header: &MoveHeader,
        content: &MoveContent,
        stage: &IncomingStage,
        incoming: &MoveImport<'_>,
        refs: &Value,
        request: &Value,
        reply: &Value,
        now: i64,
    ) -> Result<Result<(), IncomingRefusal>, CoreStoreError> {
        let cut = incoming.cut;
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if load_cut(&tx,cut)?.is_some() { return Ok(Err(IncomingRefusal::CutChanged)); }
            if let Err(refusal) = admit(&tx, header, content, incoming, now)? { return Ok(Err(refusal)); }
            tx.execute("INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,header_json,encoded_bytes,stream_digest,last_request_at_ms)
                VALUES(?1,?2,?3,'none',?4,?5,?6,?7)",
                params![cut,header.agent_id,refs.to_string(),serde_json::to_string(header).map_err(json_error)?,crate::sql_int::bind(incoming.len)?,incoming.digest,now])?;
            super::waiting_messages::forget(&tx, cut)?;
            tx.execute("INSERT INTO agent_move_incoming(cut_id,agent_id,phase,plan_json,plan_identity,project_root,staged_name)
                VALUES(?1,?2,'staged',?3,?4,?5,?6)", params![cut,header.agent_id,stage.plan.plan.to_string(),stage.plan.identity,stage.plan.project_root,stage.staged_name])?;
            super::missing_tools::record(&tx, cut, &header.agent_id, &stage.plan.missing_tool_providers, now)?;
            for blob in content.blobs() {
                tx.execute("INSERT INTO agent_move_incoming_blob VALUES (?1,?2)", params![cut,blob.digest])?;
                // Publication can precede the residence transaction's commit.
                // Queue removal now so an abort or crash can collect orphaned bytes.
                tx.execute("INSERT OR IGNORE INTO artifact_blob_garbage(digest) VALUES (?1)", [&blob.digest])?;
            }
            record_reply(&tx,cut,"agent_data.import",request,reply)?;
            tx.commit()?;
            Ok(Ok(()))
        })
    }

    /// Commit the new local residence and its rows before any runner call.
    pub fn install_move_incoming(
        &self,
        header: &MoveHeader,
        content: &MoveContent,
        incoming: &MoveImport<'_>,
        prepared_file: impl FnOnce() -> std::io::Result<Option<String>>,
        now: i64,
    ) -> Result<Result<RoomsToldUse, IncomingRefusal>, CoreStoreError> {
        let cut = incoming.cut;
        let agent = &header.agent_id;
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let Some(stage) = load(&tx,cut)?.filter(|stage| stage.step == IncomingStep::Staged) else {
                return Ok(Err(IncomingRefusal::CutChanged));
            };
            let archive = match local_archive_id(&tx, header, incoming)? {
                Ok(archive) => archive,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let replaced = replaced_head(&tx, header, cut, archive.is_some())?;
            if let Err(refusal) = preconditions(&tx, header, cut, archive.is_some() || replaced.is_some(), true)? { return Ok(Err(refusal)); }
            if let Some(path) = prepared_file().map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))? {
                return Ok(Err(IncomingRefusal::PreparedPlan(path)));
            }
            let machine: String = tx.query_row("SELECT machine_id FROM machine_binding WHERE binding_kind='local'", [], |r| r.get(0))?;
            let epoch = header.residence_epoch.checked_add(1).ok_or(rusqlite::Error::InvalidQuery)?;
            let mut address = header.residence_address.as_object().cloned().ok_or(rusqlite::Error::InvalidQuery)?;
            address.insert("project_root".into(), Value::from(stage.plan.project_root.as_str()));
            let address = prefrontal_core::rfc8785::canonical_json(&Value::Object(address))
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            let plan = stage.plan.plan.to_string();
            let kept_plan: Option<(String, String)> = if archive.is_some() {
                tx.query_row("SELECT plan_json,plan_identity FROM runner_head_binding WHERE agent_id=?1 AND plan_identity<>''",
                    [agent], |r| Ok((r.get(0)?, r.get(1)?))).optional()?
            } else { None };
            let departed = crate::consult::head_session::departed_address(&tx, agent)?;
            let discarded = if let Some(replaced) = replaced {
                let candidates = discard_candidates_conn(&tx, agent)?;
                if replaced == ReplacedHead::Leftover {
                    // The departure from this computer was never recorded:
                    // remove what it would have removed before writing the carried rows.
                    leftover::remove(&tx, header, cut, now)?;
                }
                tx.execute("DELETE FROM runner_head_binding WHERE agent_id=?1", [agent])?;
                Some(candidates)
            } else { None };
            crate::restored::forget_arriving_fonso(&tx, agent, now)?;
            if let Err(collision) = content.apply_import(&tx, &MoveBindingPlan {
                project_root: &stage.plan.project_root, plan_json: &plan, plan_identity: &stage.plan.identity,
            }, now, archive.as_deref())? { return Ok(Err(IncomingRefusal::Collision(collision))); }
            crate::entorhinal_head_registration::clear_revisions(&tx, agent)?;
            crate::runner_head_session_hold::forget(&tx, agent)?;
            crate::runner_head_session_hold::remember_unread_chat(&tx, agent)?;
            super::purpose::clear_left_out(&tx, header)?;
            super::accepted_handoffs::arrive(&tx, header, now)?;
            let rooms_told = rooms::remember_told(&tx, header, cut)?;
            if rooms_told == RoomsToldUse::Archive && archive.is_none() {
                rooms::retire_meeting_notices(&tx, agent, now)?;
            }
            if let Some(candidates) = discarded {
                candidates.collect_unreferenced(&tx)?;
            }
            tx.execute("INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,updated_at_ms)
                VALUES(?1,?2,?3,?4,?5,'migrating',?6) ON CONFLICT(agent_id) DO UPDATE SET
                residence_machine_id=excluded.residence_machine_id,residence_harness=excluded.residence_harness,
                residence_address_json=excluded.residence_address_json,residence_epoch=excluded.residence_epoch,
                residence_state=excluded.residence_state,updated_at_ms=excluded.updated_at_ms",
                params![agent,machine,header.harness,address,epoch,now])?;
            // They are addressed to the session that the row above names.
            super::waiting_messages::arrive(&tx, header)?;
            if let Some(departed) = departed {
                // The head may have changed session while it lived elsewhere.
                crate::consult::head_session::follow_head_residence(&tx, agent, &departed, &header.harness, &address)?;
            }
            tx.execute("DELETE FROM agent_move_tombstone WHERE agent_id=?1", [agent])?;
            // The rows that a departure kept here are gone by now, and the package
            // may have brought the same ones back.
            tx.execute("DELETE FROM agent_move_kept WHERE cut_id IN (SELECT cut_id FROM agent_move_cut WHERE agent_id=?1)", [agent])?;
            tx.execute("INSERT OR REPLACE INTO agent_move_incoming_fence VALUES (?1,?2,?3,?4)", params![agent,cut,machine,epoch])?;
            tx.execute("UPDATE agent_move_incoming SET phase='adopting' WHERE cut_id=?1", [cut])?;
            self.reconcile_catalog_move(&tx, agent, now)?;
            if let Some((plan, identity)) = kept_plan {
                tx.execute("UPDATE agent_move_incoming SET resume_head=1,plan_json=?2,plan_identity=?3 WHERE cut_id=?1", params![cut,plan,identity])?;
            }
            tx.execute("DELETE FROM agent_move_incoming_blob WHERE cut_id=?1", [cut])?;
            queue_stage_removal(&tx, &stage.staged_name)?;
            crate::session_scope::refresh_agent_scope_tx(&tx, agent, now)?;
            if let Some(scope) = &header.head_scope {
                crate::session_scope::continue_head_scope(&tx, agent, scope, now)?;
            }
            // An older source can carry a queued delivery without its inbox
            // item. Try admission after the carried inbox and its holds exist.
            self.repair_moved_peer_deliveries(&tx, agent, now)?;
            tx.commit_at(now)?;
            Ok(Ok(rooms_told))
        })
    }

    pub fn remember_move_adopt_refusal(
        &self,
        cut: &str,
        error: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute("UPDATE agent_move_incoming SET last_adopt_refusal=?2 WHERE cut_id=?1 AND phase='adopting'", params![cut,error])?;
            Ok(())
        })
    }

    /// Reserve a new session before the first runner call, so activation retries use the same id.
    pub fn replace_archived_move_head(
        &self,
        cut: &str,
        session: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let Some(agent) = tx.query_row("SELECT i.agent_id FROM agent_move_incoming i
                JOIN agent_move_incoming_fence f USING(cut_id,agent_id) JOIN agent_residence r USING(agent_id)
                JOIN runner_head_binding b USING(agent_id)
                WHERE i.cut_id=?1 AND i.phase='adopting' AND i.resume_head=1 AND b.adopted_at_ms IS NULL
                    AND b.plan_identity=i.plan_identity AND b.native_session<>?2
                    AND b.native_session=json_extract(r.residence_address_json,'$.session')
                    AND r.residence_state='migrating' AND r.residence_epoch=f.residence_epoch AND r.residence_machine_id=f.machine_id",
                params![cut,session], |r| r.get::<_, String>(0)).optional()? else { return Ok(false); };
            let candidates = discard_candidates_conn(&tx, &agent)?;
            let (runner, harness, model, probe, system, auth, threads, root, previous) = tx.query_row(
                "DELETE FROM runner_head_binding WHERE agent_id=?1
                 RETURNING runner_module,harness,model_json,probe,system_append,auth_json,threads,project_root,native_session",
                [&agent], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?,
                    r.get::<_, bool>(3)?, r.get::<_, Option<String>>(4)?, r.get::<_, Option<String>>(5)?,
                    r.get::<_, bool>(6)?, r.get::<_, String>(7)?, r.get::<_, String>(8)?)),
            )?;
            tx.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,model_json,
                probe,system_append,auth_json,threads,project_root,plan_json,plan_identity,created_at_ms,updated_at_ms)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,'null','',?11,?11)",
                params![agent,runner,harness,session,model,probe,system,auth,threads,root,now])?;
            candidates.collect_unreferenced(&tx)?;
            crate::consult::head_session::follow_head_session(&tx, &agent, &previous, &harness, session)?;
            let address: String = tx.query_row("SELECT json_set(residence_address_json,'$.session',?2)
                FROM agent_residence WHERE agent_id=?1", params![agent,session], |r| r.get(0))?;
            let address = prefrontal_core::rfc8785::canonical_json(&serde_json::from_str::<Value>(&address).map_err(json_error)?)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            tx.execute("UPDATE agent_residence SET residence_address_json=?2,updated_at_ms=?3 WHERE agent_id=?1", params![agent,address,now])?;
            tx.execute("UPDATE agent_move_incoming SET resume_head=0,plan_json='null',plan_identity='' WHERE cut_id=?1", [cut])?;
            crate::session_scope::refresh_agent_scope_tx(&tx, &agent, now)?;
            tx.commit_at(now)?;
            Ok(true)
        })
    }

    /// Whether the Fonso is coming back from an archive of this computer with the plan its
    /// chat had here. That plan was in use before, although nothing has adopted it again yet.
    pub fn resumes_archived_plan(
        &self,
        agent: &str,
        identity: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent_move_incoming
                    WHERE agent_id=?1 AND phase='adopting' AND resume_head=1 AND plan_identity=?2)",
                params![agent, identity],
                |r| r.get(0),
            )
        })
    }

    /// Drop the pinned plan after the runner refused it as stale, so that a new
    /// one can be composed. For a restored archive that is the plan its chat had,
    /// and the runner has confirmed the chat by then: from here on it gets a new
    /// plan like any moved chat, and isn't resumed with the old one again.
    pub fn unpin_move_runner_plan(
        &self,
        cut: &str,
        identity: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let changed = tx.execute(
                "UPDATE runner_head_binding SET plan_json='null',plan_identity=''
                 WHERE agent_id=(SELECT agent_id FROM agent_move_incoming
                     WHERE cut_id=?1 AND phase='adopting' AND plan_identity=?2)
                   AND plan_identity=?2 AND host_started_at_ms IS NULL AND adopted_at_ms IS NULL",
                params![cut, identity],
            )? == 1;
            if changed {
                tx.execute("UPDATE agent_move_incoming SET resume_head=0,plan_json='null',plan_identity='' WHERE cut_id=?1", [cut])?;
            }
            tx.commit()?;
            Ok(changed)
        })
    }

    pub fn pin_rechecked_move_runner_plan(
        &self,
        cut: &str,
        plan: &Value,
        identity: &str,
        guard: Option<&crate::catalog_plan::Guard>,
        now: i64,
        routes: Option<crate::runner_head_typed::RouteProjection>,
    ) -> Result<bool, CoreStoreError> {
        let prepared = crate::runner_head_typed::PreparedPlan::new(identity, plan)?
            .with_route_projection(routes);
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let projection = self.read_catalog_projection();
            let checked = if let Some(guard) = guard {
                let agent: String = tx.query_row("SELECT agent_id FROM agent_move_incoming WHERE cut_id=?1 AND phase='adopting'", [cut], |r| r.get(0))?;
                if !self.check_catalog_plan(&tx, &agent, guard, *projection)? { return Ok(false); }
                Some((agent, guard))
            } else { None };
            let changed = tx.execute("UPDATE runner_head_binding SET plan_json=?2,plan_identity=?3
                WHERE agent_id=(SELECT agent_id FROM agent_move_incoming WHERE cut_id=?1 AND phase='adopting' AND plan_identity='')
                AND plan_identity='' AND host_started_at_ms IS NULL AND adopted_at_ms IS NULL", params![cut,plan.to_string(),identity])? == 1;
            if changed {
                tx.execute("UPDATE agent_move_incoming SET plan_json=?2,plan_identity=?3 WHERE cut_id=?1", params![cut,plan.to_string(),identity])?;
                let agent: String = tx.query_row("SELECT agent_id FROM agent_move_incoming WHERE cut_id=?1", [cut], |r| r.get(0))?;
                // Start a new journal in place of any plan the runner refused as stale.
                crate::runner_head_typed::initialize_admission_conn(&tx, &agent, Some(false), &prepared)?;
                if let Some((agent, guard)) = checked {
                    crate::catalog_plan::apply(&tx, &agent, 0, 0, guard, now)?;
                }
            }
            tx.commit()?;
            Ok(changed)
        })
    }

    pub fn confirm_move_adopt(
        &self,
        cut: &str,
        identity: &str,
        runner_generation: i64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        // A runner that already held the moved head took the plan at a
        // generation carried over from the source computer. Raising the local
        // refresh counter to it makes the next reserved refresh go out above
        // it; the runner refuses any generation it has already accepted.
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let changed = tx.execute("UPDATE runner_head_binding SET host_started_at_ms=COALESCE(host_started_at_ms,?3),adopted_at_ms=COALESCE(adopted_at_ms,?3),
                refresh_generation=MAX(refresh_generation,?4)
                WHERE agent_id=(SELECT agent_id FROM agent_move_incoming WHERE cut_id=?1 AND phase='adopting' AND plan_identity=?2)
                AND plan_identity=?2 AND length(?2)>0", params![cut,identity,now,runner_generation])? == 1;
            tx.commit()?;
            Ok(changed)
        })
    }

    pub fn finish_move_activation(
        &self,
        cut: &str,
        request: &Value,
        reply: &Value,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let ready = tx.query_row("SELECT i.agent_id, f.residence_epoch, f.machine_id
                FROM agent_move_incoming i JOIN agent_move_incoming_fence f USING(cut_id,agent_id)
                JOIN agent_residence r USING(agent_id) JOIN runner_head_binding b USING(agent_id)
                WHERE i.cut_id=?1 AND i.phase='adopting' AND b.plan_identity=i.plan_identity AND b.adopted_at_ms IS NOT NULL
                  AND b.native_session=json_extract(r.residence_address_json,'$.session')",
                [cut], |r| Ok((r.get::<_,String>(0)?, r.get::<_,i64>(1)?, r.get::<_, String>(2)?)),
            ).optional()?;
            let Some((agent,epoch,machine)) = ready else { return Ok(false); };
            if tx.execute("UPDATE agent_residence SET residence_state='live',updated_at_ms=?4
                WHERE agent_id=?1 AND residence_epoch=?2 AND residence_machine_id=?3 AND residence_state='migrating'",
                params![agent,epoch,machine,now])? != 1 { return Ok(false); }
            crate::released_here::clear_on_local_live(&tx, &agent)?;
            crate::attribution::record_head(&tx, &agent, now)?;
            crate::restored::restored_move_chat_recovered(&tx, cut, &agent, now)?;
            tx.execute("UPDATE agent_move_incoming SET phase='done',last_adopt_refusal=NULL WHERE cut_id=?1", [cut])?;
            crate::session_scope::refresh_agent_scope_tx(&tx, &agent, now)?;
            record_reply(&tx,cut,"agent_data.activate",request,reply)?;
            tx.commit_at(now)?;
            Ok(true)
        })
    }

    pub fn agent_move_stage_garbage(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare("SELECT staged_name FROM agent_move_stage_garbage")?
                .query_map([], |r| r.get(0))?
                .collect()
        })
    }

    pub fn agent_move_stage_removed(&self, name: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "DELETE FROM agent_move_stage_garbage WHERE staged_name=?1",
                [name],
            )?;
            Ok(())
        })
    }
}

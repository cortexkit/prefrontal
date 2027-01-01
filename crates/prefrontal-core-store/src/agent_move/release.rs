use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;

use super::{active_cut, json_error, record_reply, remove, rooms, MoveHeader, RemovedMoveContent};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub enum MoveRelease {
    Committed(RemovedMoveContent),
    AlreadyReleased,
    CutChanged,
}

pub enum MoveReleaseTarget<'a> {
    Holder(Option<&'a str>),
    Archive(&'a str),
}

pub(super) fn released(c: &Connection, cut: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_move_release WHERE cut_id=?1)",
        [cut],
        |r| r.get(0),
    )
}

fn queue_uploads(
    c: &Transaction<'_>,
    header: &MoveHeader,
    references: &mut remove::SurvivingReferences,
) -> rusqlite::Result<()> {
    let agent = &header.agent_id;
    let uploads = c
        .prepare_cached(
            "SELECT artifact_id,project_id FROM artifact WHERE owner_agent_id=?1 AND sealed=0",
        )?
        .query_map([agent], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if uploads.is_empty() {
        return Ok(());
    }
    let refs = references.read(c)?;
    for (id, project_id) in uploads.into_iter().filter(|(id, _)| !refs.contains(id)) {
        c.execute("DELETE FROM artifact WHERE artifact_id=?1", [&id])?;
        c.execute(
            "INSERT INTO agent_move_removed_upload(artifact_id,cut_id,project_id) VALUES(?1,?2,?3)",
            params![id, header.cut_id, project_id],
        )?;
    }
    Ok(())
}

fn queue_archived_registration_end(
    c: &Connection,
    header: &MoveHeader,
    now: i64,
) -> rusqlite::Result<()> {
    // The whereabouts watcher may already have ended this Entorhinal registration.
    // Preserve its receipt, and never enqueue a release of the runner session.
    c.execute(
        "INSERT INTO entorhinal_head_session_end
            (agent_id,residence_epoch,harness,native_session,runner,queued_at_ms)
         SELECT agent_id,residence_epoch,harness,native_session,COALESCE(runner,''),?5
         FROM entorhinal_head_registration
         WHERE agent_id=?1 AND residence_epoch=?2 AND harness=?3 AND native_session=?4 AND may_have_registered=1
         ON CONFLICT DO UPDATE SET release_only=0 WHERE release_only=1 AND outcome IS NULL",
        params![header.agent_id,header.residence_epoch,header.harness,header.native_session,now],
    )?;
    c.execute(
        "UPDATE entorhinal_head_registration SET registered_at_ms=NULL,retry_due_at_ms=NULL,
             registration_revision=NULL,changed_revision=NULL
        WHERE agent_id=?1 AND residence_epoch=?2 AND harness=?3 AND native_session=?4",
        params![
            header.agent_id,
            header.residence_epoch,
            header.harness,
            header.native_session
        ],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn release_agent_move(
        &self,
        cut: &str,
        target: MoveReleaseTarget<'_>,
        request: &Value,
        reply: &Value,
        now: i64,
    ) -> Result<MoveRelease, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            if released(&tx, cut)? {
                return Ok(MoveRelease::AlreadyReleased);
            }
            let header: Option<MoveHeader> = tx.query_row(
                "SELECT header_json FROM agent_move_cut WHERE cut_id=?1 AND step='exported'",
                [cut], |r| serde_json::from_str(&r.get::<_, String>(0)?).map_err(json_error),
            ).optional()?;
            let Some(header) = header else { return Ok(MoveRelease::CutChanged) };
            let agent = &header.agent_id;
            if active_cut(&tx, agent)?.as_deref() != Some(cut) || !super::source_scope::can_release(&tx, cut)? {
                return Ok(MoveRelease::CutChanged);
            }

            let (destination, archive) = match target {
                MoveReleaseTarget::Holder(holder) => (holder.unwrap_or_default(), None),
                MoveReleaseTarget::Archive(id) => ("", Some(id)),
            };
            tx.execute("UPDATE agent_move_private_files
                SET journal_json=json_set(journal_json,'$.Source.archived',json(?2))
                WHERE cut_id=?1 AND json_type(journal_json,'$.Source')='object'",
                params![cut, if archive.is_some() { "true" } else { "false" }])?;
            if archive.is_some() {
                queue_archived_registration_end(&tx, &header, now)?;
            } else {
                crate::released_here::record_current_residence_release(&tx, agent, "moved", now)?;
            }
            crate::inbox::head_catalog::retire_head(&tx, agent, now)?;
            crate::runner_head_session_hold::forget(&tx, agent)?;
            crate::inbox::restart_cut::retire_head(&tx, agent, now)?;
            crate::restored::forget_head_folder(&tx, agent)?;
            let mut references = remove::SurvivingReferences::default();
            let removed = remove::remove_carried_content_for_release(&tx, &header, now, archive.is_some(), &mut references)?;
            crate::catalog_use::release_agent(&tx, agent)?;
            tx.execute("DELETE FROM catalog_plan_applied WHERE agent_id=?1", [agent])?;
            tx.execute("DELETE FROM catalog_plan_pending WHERE agent_id=?1", [agent])?;
            tx.execute("DELETE FROM catalog_plan_reservation WHERE agent_id=?1", [agent])?;
            for digest in &removed.unreferenced_blobs {
                // Restore the entries before commit; the collector checks that no
                // unfinished incoming move still needs the blob before unlinking it.
                tx.execute("INSERT OR IGNORE INTO artifact_blob_garbage(digest) VALUES(?1)", [digest])?;
            }
            tx.execute("INSERT INTO agent_move_release VALUES(?1,?2,?3)",
                params![cut, crate::sql_int::bind(removed.kept_changed)?, crate::sql_int::bind(removed.kept_for_child)?])?;
            queue_uploads(&tx, &header, &mut references)?;
            let reason = if archive.is_some() { "agent_archived" } else { "head_moved" };
            crate::ask::supervisor::escalate_all(&tx, agent, now)?;
            crate::head_reader::forget_head(&tx, agent, reason, now)?;
            // An archive keeps the chat's session here so that it can be brought
            // back, and that session still reads its parts.
            if archive.is_none() {
                super::chat_switches::release_left(&tx, &header, now)?;
                let resolution = "This Fonso moved to another computer.";
                crate::user_notice::system::close_head_alerts(&tx, agent, resolution, now)?;
            }
            tx.execute("DELETE FROM runner_head_probe_retry WHERE agent_id=?1", [agent])?;
            super::forget_missing_tools(&tx, agent)?;
            tx.execute("UPDATE inbox_dnd_interval SET ended_at_ms=?2 WHERE agent_id=?1 AND ended_at_ms IS NULL",
                params![agent, now])?;
            tx.execute("UPDATE agent_residence SET residence_machine_id=NULL,residence_harness=NULL,
                residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL,updated_at_ms=?2 WHERE agent_id=?1",
                params![agent, now])?;
            rooms::record_tombstone(&tx, agent, cut, destination, archive)?;
            if archive.is_some() {
                crate::session_scope::refresh_agent_scope_tx(&tx, agent, now)?;
            }
            super::clear_source_staging(&tx, agent, cut, now)?;
            record_reply(&tx, cut, "agent_data.release", request, reply)?;
            if archive.is_none() {
                crate::user_notice::system::resolve_stalled_move(&tx, cut, now)?;
            }
            tx.commit_at(now)?;
            Ok(MoveRelease::Committed(removed))
        })
    }

    pub fn agent_move_upload_garbage(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare("SELECT artifact_id FROM agent_move_removed_upload WHERE unlink_pending=1 ORDER BY artifact_id")?
                .query_map([], |r| r.get(0))?.collect()
        })
    }

    pub fn removed_upload_owner(
        &self,
        id: &str,
    ) -> Result<Option<(String, Option<String>)>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT t.agent_id,u.project_id FROM agent_move_removed_upload u
             JOIN agent_move_tombstone t USING(cut_id) WHERE u.artifact_id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
        })
    }

    pub fn unlink_agent_move_upload(
        &self,
        id: &str,
        unlink: impl FnOnce() -> std::io::Result<()>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if tx.execute("UPDATE agent_move_removed_upload SET unlink_pending=0 WHERE artifact_id=?1 AND unlink_pending=1",
                [id])? != 0 && !tx.query_row("SELECT EXISTS(SELECT 1 FROM artifact WHERE artifact_id=?1)", [id], |r| r.get::<_,bool>(0))? {
                unlink().map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))?;
            }
            tx.commit()
        })
    }
}

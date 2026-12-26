use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use sha2::{Digest, Sha256};

use super::{
    board,
    membership::{self, Row, Table, NOTICE_MUTE},
    rooms, MoveHeader,
};

#[derive(Debug, Default, PartialEq, Eq)]
pub struct RemovedMoveContent {
    pub kept_changed: usize,
    pub kept_for_child: usize,
    pub retired_room_items: usize,
    /// Register these digests in the file-removal ledger before committing.
    pub unreferenced_blobs: Vec<String>,
}

/// Remove source rows still matching the cut's membership. This lifts the
/// cut's freeze inside the release transaction, but leaves the membership for
/// fencing kept inbox items. The caller records the release and tombstone in
/// this same transaction and must roll back on error.
pub fn remove_carried_content(
    tx: &Transaction<'_>,
    header: &MoveHeader,
    now: i64,
) -> rusqlite::Result<RemovedMoveContent> {
    remove_carried_content_for_release(tx, header, now, false, &mut SurvivingReferences::default())
}

pub(super) fn remove_carried_content_for_release(
    tx: &Transaction<'_>,
    header: &MoveHeader,
    now: i64,
    archive: bool,
    references: &mut SurvivingReferences,
) -> rusqlite::Result<RemovedMoveContent> {
    let cut = &header.cut_id;
    let agent = &header.agent_id;
    let mut stmt = tx.prepare("SELECT table_name,row_key,digest FROM agent_move_member WHERE cut_id=?1 ORDER BY ordinal DESC")?;
    let members = stmt
        .query_map([cut], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                Some(r.get::<_, String>(2)?),
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if members.is_empty()
        || tx.execute(
            "DELETE FROM agent_move_freeze WHERE agent_id=?1 AND cut_id=?2",
            params![agent, cut],
        )? != 1
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    remove_members(tx, agent, cut, members, now, archive, references)
}

/// Remove the agent's local `members`, given as (table, row key, exported
/// digest) in removal order: children before their parents. `cut` must have
/// these rows in `agent_move_member` while this runs, because board history
/// may only be deleted for a cut's members.
///
/// A member with an exported digest stays, and is recorded as kept for `cut`,
/// when its row no longer matches that digest or a local row outside the
/// members still depends on it. A member without a digest was never exported
/// (a leftover agent's rows, see `leftover::remove`): it stays only when a
/// local row depends on it, and nothing is recorded.
pub(super) fn remove_members(
    tx: &Transaction<'_>,
    agent: &str,
    cut: &str,
    members: Vec<(String, String, Option<String>)>,
    now: i64,
    archive: bool,
    references: &mut SurvivingReferences,
) -> rusqlite::Result<RemovedMoveContent> {
    let mut removed = RemovedMoveContent::default();
    let mut artifacts = Vec::new();
    let carries_history = members
        .iter()
        .any(|(table, _, _)| table == "board_change_log");
    if carries_history {
        board::history_release(tx, agent, cut, true)?;
    }
    for (table, key, digest) in members {
        let table = membership::table(&table)?;
        if table.name == "agent_purpose" {
            // Its supervisor may live here and still read what the Fonso is for.
            // When the Fonso comes back, the purpose it brings replaces this one.
            continue;
        }
        let Some(row) = membership::project(tx, table, &key).optional()? else {
            removed.kept_changed += 1;
            continue;
        };
        let exported = digest.is_some();
        if let Some(digest) = digest {
            let actual = Sha256::digest(membership::encode_row(table.name, row.clone())?);
            if format!("{actual:x}") != digest {
                // The id of a mute can be given out again, so another row under it may
                // be another sender's. A kept row also refuses the head's return, which
                // a mute must not do.
                if table.name != NOTICE_MUTE.name {
                    record_kept(tx, cut, table, &key)?;
                }
                removed.kept_changed += 1;
                continue;
            }
        }
        if table.name == "persona_source_revision" {
            // The immutable revision may be shared and remains in the local audit history.
            continue;
        }
        if archive && table.name == "runner_head_binding" {
            // The archive keeps the local runner session readable until a restore reuses it.
            continue;
        }
        if table.name == "artifact" {
            artifacts.push((table, key, row));
            continue;
        }
        if table.name == "inbox_dnd_interval" {
            tx.execute("UPDATE inbox_dnd_interval SET ended_at_ms=?2 WHERE episode_id=json_extract(?1,'$[0]')", params![key, now])?;
            continue;
        }
        if kept_child(tx, table.name, &row)? {
            if exported {
                record_kept(tx, cut, table, &key)?;
            }
            removed.kept_for_child += 1;
            continue;
        }
        clear_local_dependents(tx, table.name, &row, now)?;
        if table.name == "inbox_item"
            && row["family"].as_str() == Some(crate::awaited_work::delivery::AWAITED_WORK_RESULT)
        {
            let id = row["item_id"]
                .as_str()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            if let Some(item) = crate::inbox::load_item(tx, id)? {
                crate::awaited_work::delivery::landed(tx, &item, now)?;
            }
        }
        if table.name == "review_round" {
            // The ordinary round-delete trigger can delete the snapshot. Release
            // must instead check ownership and all surviving references below.
            tx.execute(
                &format!("UPDATE review_round SET snapshot_artifact_id=NULL WHERE {} AND snapshot_artifact_id IS NOT NULL", table.key_predicate()),
                [&key],
            )?;
        }
        delete(tx, table, &key)?;
    }
    if carries_history {
        board::history_release(tx, agent, cut, false)?;
    }
    super::clear_move_claim(tx, agent, now)?;
    if !archive {
        removed.retired_room_items = rooms::retire_pending(tx, agent, now)?;
    }
    if !artifacts.is_empty() {
        let refs = references.read(tx)?;
        for (table, key, row) in artifacts {
            let artifact_id = row["artifact_id"]
                .as_str()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            // Keep artifacts the moving agent does not own or that local rows still reference.
            if row["owner_agent_id"].as_str() != Some(agent) || refs.contains(artifact_id) {
                continue;
            }
            delete(tx, table, &key)?;
            if let Some(digest) = row["digest"].as_str() {
                // The artifact DELETE trigger updates the refcount and queues
                // ordinary garbage collection. Move release hands those files
                // to its own ledger, which also protects other cuts' staging.
                if tx.execute(
                    "DELETE FROM artifact_blob_garbage WHERE digest=?1
                     AND NOT EXISTS (SELECT 1 FROM artifact_blob WHERE digest=?1)",
                    [digest],
                )? == 1
                {
                    removed.unreferenced_blobs.push(digest.to_owned());
                }
            }
        }
    }
    Ok(removed)
}

fn record_kept(tx: &Transaction<'_>, cut: &str, table: &Table, key: &str) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO agent_move_kept VALUES (?1,?2,?3)",
        params![cut, table.name, key],
    )?;
    Ok(())
}

fn delete(tx: &Transaction<'_>, table: &Table, key: &str) -> rusqlite::Result<()> {
    tx.execute(
        &format!(
            "DELETE FROM {} WHERE {}",
            table.sql_name(),
            table.key_predicate()
        ),
        [key],
    )?;
    Ok(())
}

fn kept_child(c: &Connection, table: &str, row: &Row) -> rusqlite::Result<bool> {
    if board::is_table(table) {
        return board::kept_child(c, table, row);
    }
    let (sql, id) = match table {
        "inbox_item" => (
            "SELECT EXISTS(SELECT 1 FROM inbox_receipt WHERE item_id=?1)",
            "item_id",
        ),
        "runner_head_binding" => (
            "SELECT EXISTS(SELECT 1 FROM runner_head_observation WHERE agent_id=?1)",
            "agent_id",
        ),
        "ask_requests" => (
            "SELECT EXISTS(SELECT 1 FROM ask_artifact WHERE request_id=?1
           UNION ALL SELECT 1 FROM ask_artifact_replacement WHERE request_id=?1
           UNION ALL SELECT 1 FROM ask_photo_response WHERE request_id=?1
           UNION ALL SELECT 1 FROM ask_tool_completion WHERE request_id=?1
           UNION ALL SELECT 1 FROM policy_parked_ask WHERE ask_id=?1
           UNION ALL SELECT 1 FROM review WHERE ask_request_id=?1)",
            "request_id",
        ),
        "review" => (
            "SELECT EXISTS(SELECT 1 FROM review_round WHERE review_id=?1
            UNION ALL SELECT 1 FROM review_note WHERE review_id=?1
            UNION ALL SELECT 1 FROM review_reply WHERE review_id=?1
            UNION ALL SELECT 1 FROM review_send WHERE review_id=?1
            UNION ALL SELECT 1 FROM review_event WHERE review_id=?1)",
            "review_id",
        ),
        "review_round" => {
            return c.query_row(
                "SELECT EXISTS(SELECT 1 FROM review_note WHERE review_id=?1 AND round=?2)",
                params![row["review_id"].as_str(), row["number"].as_i64()],
                |r| r.get(0),
            )
        }
        "review_note" => {
            return c.query_row(
                "SELECT EXISTS(SELECT 1 FROM review_reply WHERE review_id=?1 AND note_id=?2)",
                params![row["review_id"].as_str(), row["note_id"].as_str()],
                |r| r.get(0),
            )
        }
        _ => return Ok(false),
    };
    c.query_row(
        sql,
        [row[id].as_str().ok_or(rusqlite::Error::InvalidQuery)?],
        |r| r.get(0),
    )
}

pub(super) fn clear_local_dependents(
    tx: &Transaction<'_>,
    table: &str,
    row: &Row,
    now: i64,
) -> rusqlite::Result<()> {
    match table {
        "agent_delivery" => {
            // The body moved; its source-side announcement no longer has a row to publish.
            tx.execute("DELETE FROM bus_outbox WHERE family='peer' AND object_kind='agent_delivery' AND object_key=?1 AND object_key2=?2",
                params![row["agent_id"].as_str(), row["delivery_id"].as_str()])?;
        }
        "inbox_item" => {
            let item = row["item_id"]
                .as_str()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            for table in [
                "inbox_attempt_member",
                "inbox_attempt_notice",
                "inbox_claim_block",
                "inbox_release_member",
                "inbox_target_refusal",
            ] {
                tx.execute(&format!("DELETE FROM {table} WHERE item_id=?1"), [item])?;
            }
        }
        "ask_requests" => {
            let ask = row["request_id"]
                .as_str()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            let open = ["answered_at", "canceled_at", "auto_proceeded_at"]
                .iter()
                .all(|column| row[*column].is_null());
            if open {
                crate::ask::owe_departed_ask_withdrawals(tx, ask, now)?;
            } else {
                tx.execute("DELETE FROM ask_push_delivery WHERE ask_id=?1", [ask])?;
            }
        }
        _ => (),
    }
    Ok(())
}

/// The artifacts that the rows staying on this computer name. A release needs them
/// for the carried files and for the unfinished uploads, and reads them only once.
/// Use it within one write transaction, after the carried rows are gone.
#[derive(Default)]
pub(super) struct SurvivingReferences(Option<BTreeSet<String>>);

impl SurvivingReferences {
    pub(super) fn read(&mut self, tx: &Transaction<'_>) -> rusqlite::Result<&BTreeSet<String>> {
        if self.0.is_none() {
            self.0 = Some(artifact_references(tx)?);
        }
        Ok(self.0.get_or_insert_default())
    }
}

/// Every artifact that any question, inbox item or review names.
pub(super) fn artifact_references(c: &Connection) -> rusqlite::Result<BTreeSet<String>> {
    let mut refs = BTreeSet::new();
    membership::all_ask_refs(c, &mut refs)?;
    let mut stmt = membership::inbox_sources_with_files(c)?;
    for source in stmt.query_map([], |r| r.get::<_, String>(0))? {
        membership::inbox_refs(&source?, &mut refs)?;
    }
    membership::all_review_refs(c, &mut refs)?;
    #[cfg(test)]
    tests::REFERENCE_READS.set(tests::REFERENCE_READS.get() + 1);
    Ok(refs)
}

#[cfg(test)]
pub(super) mod tests;

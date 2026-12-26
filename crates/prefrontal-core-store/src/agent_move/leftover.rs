//! A leftover agent: data this computer still holds for a Fonso that left
//! without this store recording its departure (no tombstone, no source cut).
//! Entorhinal already records the Fonso as held on another computer, and live
//! runner-head queries skip heads held elsewhere, so nothing here has used the
//! rows since it left. When the Fonso moves back, the import treats the
//! departure as recorded: it removes every local row an export of the Fonso
//! from this computer would select, the way a release removes them, and then
//! writes the carried rows.

use rusqlite::{params, Connection, Transaction};

use super::{active_cut, membership, remove, MoveHeader, RemovedMoveContent, WRITE_FORMAT};

/// Runner bookkeeping keyed by the binding that no export selects. The moved
/// head starts a new plan journal at generation 0, so the leftover's journal
/// and state must go with its binding.
const BINDING_CHILDREN: [&str; 6] = [
    "runner_head_first_send",
    "runner_head_journal",
    "runner_head_state",
    "runner_head_plan_persona",
    "runner_head_provider_absence",
    "runner_head_app_server",
];

/// Whether the agent's runner head binding is a leftover that the move with
/// `cut` may replace. The binding is a leftover when no move is freezing the
/// agent here, no other incoming move is in progress, no local residence
/// exists, and Entorhinal records the agent as held elsewhere.
///
/// Entorhinal may record the agent as held here just before it activates the
/// move. An import of `cut` already staged here passed this check at import,
/// and the staged import's reservation keeps the runner from adopting the head
/// until activation, so the staged import stands in for the Entorhinal status.
pub(super) fn is_leftover(c: &Connection, agent: &str, cut: &str) -> rusqlite::Result<bool> {
    if active_cut(c, agent)?.is_some() {
        return Ok(false);
    }
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_head_binding WHERE agent_id=?1)
            AND NOT EXISTS(SELECT 1 FROM agent_residence r JOIN machine_binding m ON m.machine_id=r.residence_machine_id
                WHERE r.agent_id=?1 AND m.binding_kind='local')
            AND NOT EXISTS(SELECT 1 FROM agent_move_incoming WHERE agent_id=?1 AND phase<>'done' AND cut_id<>?2)
            AND (EXISTS(SELECT 1 FROM entorhinal_residence WHERE agent_id=?1 AND status='held_elsewhere')
                OR EXISTS(SELECT 1 FROM agent_move_incoming WHERE agent_id=?1 AND cut_id=?2 AND phase='staged'))",
        params![agent, cut],
        |r| r.get(0),
    )
}

/// Remove the leftover agent's local rows so the carried rows of the incoming
/// move `cut` can be written. The rows are those an export of the agent from
/// this computer would select now, removed as a release removes them
/// (`remove::remove_members`), including their local dependents and any
/// artifact file no remaining row references, which is queued for removal.
/// A row a local non-member still depends on stays, so a carried row with its
/// key still collides.
///
/// `cut` needs its `agent_move_cut` row: board history may only be deleted
/// for rows listed as a cut's members, so the selection is listed under the
/// incoming cut while the removal runs. The caller has already collected the
/// binding's plan content candidates.
pub(super) fn remove(
    tx: &Transaction<'_>,
    header: &MoveHeader,
    cut: &str,
    now: i64,
) -> rusqlite::Result<RemovedMoveContent> {
    let agent = &header.agent_id;
    for table in BINDING_CHILDREN {
        tx.execute(&format!("DELETE FROM {table} WHERE agent_id=?1"), [agent])?;
    }
    // An export from this computer writes the current format and takes every
    // pending inbox item.
    let selection = MoveHeader {
        format: WRITE_FORMAT.into(),
        inbox_cutoff: i64::MAX,
        ..header.clone()
    };
    let members = membership::select_leftover(tx, &selection)?;
    for (ordinal, (table, key)) in members.iter().enumerate() {
        tx.execute(
            "INSERT INTO agent_move_member(cut_id,table_name,row_key,ordinal) VALUES(?1,?2,?3,?4)",
            params![cut, table, key, crate::sql_int::bind(ordinal)?],
        )?;
    }
    let members = members
        .into_iter()
        .rev()
        .map(|(table, key)| (table.to_owned(), key, None))
        .collect();
    let mut references = remove::SurvivingReferences::default();
    let removed = remove::remove_members(tx, agent, cut, members, now, false, &mut references)?;
    tx.execute("DELETE FROM agent_move_member WHERE cut_id=?1", [cut])?;
    for digest in &removed.unreferenced_blobs {
        // As in a release, the collector checks that no unfinished incoming
        // move still needs the blob before unlinking it.
        tx.execute(
            "INSERT OR IGNORE INTO artifact_blob_garbage(digest) VALUES(?1)",
            [digest],
        )?;
    }
    Ok(removed)
}

/// Run `check` on the store as it would be after `remove`, then undo the
/// removal; whatever the caller's transaction did before stays. Collision
/// checks use this so that a carried row may take the place of a leftover
/// row, whether they share the primary key or another unique key, while a
/// clash with a row that is not the leftover agent's still refuses.
pub(super) fn with_removed<T>(
    tx: &Transaction<'_>,
    header: &MoveHeader,
    cut: &str,
    now: i64,
    check: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    tx.execute_batch("SAVEPOINT agent_move_leftover")?;
    // Check and stage run before the import records its cut.
    let result = tx
        .execute(
            "INSERT OR IGNORE INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
                VALUES(?1,?2,'[]','none',?3)",
            params![cut, header.agent_id, now],
        )
        .and_then(|_| remove(tx, header, cut, now))
        .and_then(|_| check(tx));
    tx.execute_batch("ROLLBACK TO agent_move_leftover; RELEASE agent_move_leftover")?;
    result
}

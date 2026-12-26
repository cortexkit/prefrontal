use rusqlite::{params, Connection, OptionalExtension};

use crate::StoreRefusal;

impl crate::AlfonsoCoreStore {
    pub fn agent_move_destination(
        &self,
        agent: &str,
    ) -> Result<Option<String>, crate::CoreStoreError> {
        self.with_read(|c| destination(c, agent))
    }
}

pub(crate) fn destination(c: &Connection, agent: &str) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT coalesce('archive:' || archive_id, destination_machine_id) FROM agent_move_tombstone WHERE agent_id=?1",
        [agent],
        |r| r.get(0),
    )
    .optional()
}

pub(crate) fn refuse_released(c: &Connection, agent: &str) -> rusqlite::Result<()> {
    if let Some(holder) = destination(c, agent)? {
        return Err(StoreRefusal::AgentMoveReleased.error_with(holder));
    }
    Ok(())
}

/// Where the Fonso went whose departure kept this row here. Its copy went along,
/// so the row stays closed even after the Fonso was taken back to this computer.
/// The answer is empty then, because it is nowhere else.
fn kept_destination(c: &Connection, table: &str, key: &str) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT coalesce((SELECT coalesce('archive:' || t.archive_id, t.destination_machine_id)
                FROM agent_move_cut c JOIN agent_move_tombstone t ON t.agent_id=c.agent_id
                WHERE c.cut_id=k.cut_id), '')
         FROM agent_move_kept k WHERE k.table_name=?1 AND k.row_key=json_array(?2)",
        params![table, key],
        |r| r.get(0),
    )
    .optional()
}

pub(crate) fn kept_item(c: &Connection, item: &str) -> rusqlite::Result<bool> {
    Ok(kept_destination(c, "inbox_item", item)?.is_some())
}

pub(crate) fn refuse_kept_item(c: &Connection, item: &str) -> rusqlite::Result<()> {
    if let Some(holder) = kept_destination(c, "inbox_item", item)? {
        return Err(StoreRefusal::AgentMoveReleased.error_with(holder));
    }
    Ok(())
}

pub(crate) fn frozen(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_move_freeze WHERE agent_id=?1)",
        [agent],
        |r| r.get(0),
    )
}

pub(crate) fn agent_write(c: &Connection, agent: &str) -> rusqlite::Result<()> {
    if frozen(c, agent)? || super::reserved(c, agent)? {
        return Err(StoreRefusal::AgentMoveFrozen.error());
    }
    refuse_released(c, agent)
}

pub(crate) fn protected_item(c: &Connection, item: &str) -> rusqlite::Result<bool> {
    protected(c, "inbox_item", item)
}

/// Refuse to change a mute that is leaving with its sender. A head takes the mutes
/// of its own notices along, and those of its flows.
pub(crate) fn mute_write(c: &Connection, kind: &str, sender: &str) -> rusqlite::Result<()> {
    let agent: Option<String> = match kind {
        "agent" => Some(sender.to_owned()),
        "flow" => c
            .query_row(
                "SELECT agent_id FROM flow_instance WHERE flow_id=?1",
                [sender],
                |r| r.get(0),
            )
            .optional()?,
        _ => None,
    };
    if let Some(agent) = agent {
        if frozen(c, &agent)? {
            return Err(StoreRefusal::AgentMoveFrozen.error());
        }
    }
    Ok(())
}

fn protected(c: &Connection, table: &str, key: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_move_freeze f JOIN agent_move_member m USING(cut_id)
        WHERE m.table_name=?1 AND m.row_key=json_array(?2))",
        params![table, key],
        |r| r.get(0),
    )
}

pub(crate) fn ask_write(c: &Connection, ask: &str) -> rusqlite::Result<()> {
    if let Some(holder) = kept_destination(c, "ask_requests", ask)? {
        return Err(StoreRefusal::AgentMoveReleased.error_with(holder));
    }
    if protected(c, "ask_requests", ask)? {
        return Err(StoreRefusal::AgentMoveFrozen.error());
    }
    Ok(())
}

pub(crate) fn refuse_new_released_ask(c: &Connection, ask: &str) -> rusqlite::Result<()> {
    if let Some(agent) = super::membership::answering_agent(c, ask)? {
        refuse_released(c, &agent)?;
    }
    Ok(())
}

pub(crate) fn review_write(c: &Connection, agent: &str, ask: Option<&str>) -> rusqlite::Result<()> {
    if frozen(c, agent)? {
        return Err(StoreRefusal::AgentMoveFrozen.error());
    }
    if let Some(holder) = destination(c, agent)? {
        // The origin still owns a review attached to an ask that stayed.
        if let Some(ask) = ask {
            let exists: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1)",
                [ask],
                |r| r.get(0),
            )?;
            if exists && super::membership::answering_agent(c, ask)?.as_deref() != Some(agent) {
                return Ok(());
            }
        }
        return Err(StoreRefusal::AgentMoveReleased.error_with(holder));
    }
    Ok(())
}

pub(crate) fn artifact_write(c: &Connection, artifact: &str) -> rusqlite::Result<()> {
    if protected(c, "artifact", artifact)? {
        return Err(StoreRefusal::AgentMoveFrozen.error());
    }
    let state = c
        .query_row(
            "SELECT owner_agent_id,sealed FROM artifact WHERE artifact_id=?1",
            [artifact],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)),
        )
        .optional()?;
    if let Some((owner, sealed)) = state {
        if let Some(holder) = destination(c, &owner)? {
            if sealed || !super::remove::artifact_references(c)?.contains(artifact) {
                return Err(StoreRefusal::AgentMoveReleased.error_with(holder));
            }
        }
        if frozen(c, &owner)? && (sealed || !super::membership::staying_reference(c, artifact)?) {
            return Err(StoreRefusal::AgentMoveFrozen.error());
        }
    } else {
        let holder: Option<String> = c
            .query_row(
                "SELECT coalesce('archive:' || t.archive_id, t.destination_machine_id) FROM agent_move_removed_upload u
             JOIN agent_move_tombstone t USING(cut_id) WHERE u.artifact_id=?1",
                [artifact],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(holder) = holder {
            return Err(StoreRefusal::AgentMoveReleased.error_with(holder));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {}

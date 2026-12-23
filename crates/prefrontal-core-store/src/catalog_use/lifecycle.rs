use super::*;

pub(crate) fn freezing(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_use_freezing WHERE agent_id=?1)",
        [agent],
        |r| r.get(0),
    )
}

pub(crate) fn freezing_cut(c: &Connection, agent: &str) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT cut_id FROM catalog_use_freezing WHERE agent_id=?1",
        [agent],
        |r| r.get(0),
    )
    .optional()
}

// Freeze and dispatch share the same writer. Discard unsent recomputed reports,
// but wait for an answer to every request already sent for the agent.
pub(crate) fn drain_for_freeze(
    c: &Connection,
    agent: &str,
    cut: &str,
    epoch: i64,
    now: i64,
) -> rusqlite::Result<bool> {
    plan::drop_unsent(c, agent)?;
    let pending = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_use_open WHERE agent_id=?1
         UNION ALL SELECT 1 FROM catalog_detach_clear WHERE agent_id=?1
           AND NOT EXISTS(SELECT 1 FROM catalog_use_state WHERE agent_id=?1 AND after_residence))",
        [agent],
        |r| r.get::<_, bool>(0),
    )?;
    catalog_reconcile::mark_sync_due(c, agent)?;
    if pending {
        c.execute(
            "INSERT INTO catalog_use_freezing VALUES(?1,?2,?3,?4)
             ON CONFLICT(agent_id) DO UPDATE SET last_request_at_ms=excluded.last_request_at_ms",
            params![agent, cut, epoch, now],
        )?;
    } else {
        c.execute("DELETE FROM catalog_use_freezing WHERE cut_id=?1", [cut])?;
    }
    Ok(!pending)
}

pub(crate) fn mark_move_sync(c: &Connection, agent: &str) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO catalog_use_state(agent_id,move_sync) VALUES(?1,1)
         ON CONFLICT(agent_id) DO UPDATE SET move_sync=1,blocked_input=NULL",
        [agent],
    )?;
    catalog_reconcile::mark_sync_due(c, agent)
}

pub(crate) fn await_abort_residence(c: &Connection, agent: &str) -> rusqlite::Result<()> {
    // The local abort may finish before Entorhinal closes the transfer.
    // Wait until the residence watcher confirms the agent is no longer moving.
    settle::hold_for_residence(c, agent)
}

pub(crate) fn move_sync_due(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    Ok(c.query_row(
        "SELECT move_sync FROM catalog_use_state WHERE agent_id=?1",
        [agent],
        |r| r.get(0),
    )
    .optional()?
    .unwrap_or(false))
}

pub(crate) fn detach(
    c: &Connection,
    agent: &str,
    package: &str,
    incarnation: &str,
) -> rusqlite::Result<()> {
    if move_sync_due(c, agent)? {
        // The full sync after activation or abort replaces all of the agent's
        // catalog uses, so no separate clear is needed for this package.
        return Ok(());
    }
    c.execute(
        "INSERT INTO catalog_detach_clear(agent_id,package,incarnation,request_key) VALUES (?1,?2,?3,?4)",
        params![agent, package, incarnation, new_key(c)?],
    )?;
    Ok(())
}

pub(crate) fn release_agent(c: &Connection, agent: &str) -> rusqlite::Result<()> {
    // The source freeze waits for answers to every in-flight request that
    // includes the agent, even when the request also reports other agents.
    c.execute(
        "DELETE FROM catalog_detach_clear WHERE agent_id=?1",
        [agent],
    )?;
    c.execute(
        "DELETE FROM catalog_use_sync_due WHERE agent_id=?1",
        [agent],
    )?;
    c.execute("DELETE FROM catalog_use_state WHERE agent_id=?1", [agent])?;
    Ok(())
}

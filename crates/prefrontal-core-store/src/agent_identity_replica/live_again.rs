use rusqlite::{params, Transaction};

/// A live identity supersedes the local terminal verdict, not the outcomes of
/// any work or messages that were already ended under that verdict.
pub(super) fn repair(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
    let returned = tx
        .prepare_cached(
            "SELECT r.agent_id,r.recorded_at_ms FROM agent_identity_terminal_receipt r
         CROSS JOIN agent_identity_replica_agent a ON a.agent_id=r.agent_id
         WHERE a.terminal_reason IS NULL",
        )?
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (agent, ended_at) in returned {
        stop_chat_releases(tx, &agent, ended_at)?;
        tx.execute(
            "DELETE FROM retired_agent_cleanup_done WHERE agent_id=?1",
            [&agent],
        )?;
        tx.execute(
            "DELETE FROM agent_identity_terminal_receipt WHERE agent_id=?1",
            [&agent],
        )?;
        crate::restored::forget_confirmed_residence_deletion(tx, &agent, now)?;
        crate::released_here::clear_on_local_live(tx, &agent)?;
        // Do not reopen an old scope without a session. Registration of a
        // session will publish a new epoch when it writes the residence.
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM agent_residence WHERE agent_id=?1
                           AND residence_state='live' AND residence_address_json IS NOT NULL)",
            [&agent],
            |row| row.get::<_, bool>(0),
        )? {
            crate::session_scope::refresh_agent_scope_tx(tx, &agent, now)?;
        }
    }
    Ok(())
}

fn stop_chat_releases(tx: &Transaction<'_>, agent: &str, ended_at: i64) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM runner_history_part_release WHERE agent_id=?1 AND finished_at_ms IS NULL",
        [agent],
    )?;
    tx.execute(
        "DELETE FROM runner_session_release AS r
         WHERE r.finished_at_ms IS NULL AND r.run_id=''
           AND r.reason IN ('agent_terminal','left_session','hidden_copy') AND r.history_agent_id=?1",
        [agent],
    )?;
    // Older intents for a current or hidden chat did not always name its
    // owner. Match a session retained for this agent and the terminal commit
    // that queued the intent, not some unrelated release of the same session.
    tx.execute(
        "WITH previous(harness,session) AS (
           SELECT harness,native_session FROM entorhinal_head_session_end
            WHERE agent_id=?1 AND released_at_ms=?2
           UNION SELECT harness,native_session FROM runner_head_binding WHERE agent_id=?1
           UNION SELECT c.header_json->>'$.harness',c.header_json->>'$.native_session'
              FROM agent_move_tombstone t JOIN agent_move_cut c USING(cut_id,agent_id) WHERE t.agent_id=?1
           UNION SELECT binding_json->>'$.harness',binding_json->>'$.native_session'
              FROM import_run_row WHERE agent_id=?1
         ) DELETE FROM runner_session_release AS r
         WHERE r.finished_at_ms IS NULL AND r.run_id='' AND r.history_agent_id IS NULL
           AND r.requested_at_ms=?2 AND r.reason IN ('agent_terminal','left_session','hidden_copy')
           AND (r.harness,r.session_id) IN (SELECT harness,session FROM previous)",
        params![agent, ended_at],
    )?;
    Ok(())
}

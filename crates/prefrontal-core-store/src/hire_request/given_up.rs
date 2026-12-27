//! Hires that nobody goes on with and that never asked for their agent. Such a hire can be
//! cut off between claiming the project's place for a head and sending its create request.
//! There is no agent to retire then, so the place has to come back by itself.

use super::*;

pub(crate) const CODE: &str = "hire_abandoned";

/// End the hire that holds `claim_key` if it certainly created nothing: it has no agent, no
/// create request was ever written down for it, and nothing happened to it for a day. A hire
/// keeps its place while something still retries it: the recovery of catalog hires, or an
/// approval that has no outcome yet.
pub(super) fn end_unsent(conn: &Connection, claim_key: &str, now: i64) -> rusqlite::Result<()> {
    const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
    let key: Option<String> = conn
        .query_row(
            &format!(
                "SELECT h.request_key FROM hire_requests h
                 WHERE h.claim_key=?1 AND h.claim_released_at_ms IS NULL
                   AND h.state IN ('pending','failed') AND h.last_completed_step='a'
                   AND h.agent_id IS NULL AND h.updated_at_ms<?2
                   AND NOT EXISTS (SELECT 1 FROM agent_identity_relay r
                       WHERE r.request_key='hire:'||h.request_key)
                   AND NOT EXISTS (SELECT 1 FROM hire_decisions d WHERE d.outcome IS NULL
                       AND (d.edited_request_key=h.request_key
                            OR 'hire-ask:'||d.ask_id=h.request_key))
                   AND NOT EXISTS (SELECT 1 WHERE {CATALOG_HIRE_RECOVERY_PENDING})"
            ),
            params![claim_key, now.saturating_sub(DAY_MS)],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(key) = key {
        update_reply(conn, &key, &HireReply::refused(CODE), now)?;
        catalog::cancel(conn, &key)?;
    }
    Ok(())
}

/// Whether the create request `relay_key` is one of a hire that has ended. Its process can
/// have slept in the middle of the hire, and must not create the agent after all.
pub(crate) fn ended(conn: &Connection, relay_key: &str) -> rusqlite::Result<bool> {
    let Some(key) = relay_key.strip_prefix("hire:") else {
        return Ok(false);
    };
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM hire_requests
         WHERE request_key=?1 AND (state IN ('refused','abandoned') OR json_extract(reply_json,'$.code')=?2))",
        params![key, COMPUTER_REPLACED],
        |row| row.get(0),
    )
}

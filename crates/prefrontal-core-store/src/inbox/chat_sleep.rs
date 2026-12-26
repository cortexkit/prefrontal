//! Whether the person has put the agent of a chat to sleep.

use rusqlite::{params, Connection, OptionalExtension};

use crate::{agent_registry::head_roles_sql, AlfonsoCoreStore, CoreStoreError};

/// Starts at the sleeping agents, which are few, and looks for the chat among
/// what is recorded of each: its present chat, then the ones it had before. The
/// other direction would have to search the history of every agent for a session
/// that no index covers. While nobody sleeps, the read ends at once.
/// The changes of harness have no index by agent, so for a sleeping agent that
/// table is read whole; it holds one row for each change ever made.
///
/// `person` is the claim that the apps' Sleep makes, the one `fleet.status` names
/// in `held_by`. A move and a restart have claims of their own, and
/// do-not-disturb has none.
const SLEEPING_SINCE_SQL: &str = concat!(
    "SELECT c.created_at_ms FROM inbox_move_hold_claim c JOIN agent a ON a.agent_id=c.agent_id
      WHERE c.claim='person' AND (c.until_ms IS NULL OR c.until_ms>?4)
        AND a.terminal_reason IS NULL AND a.role IN ",
    head_roles_sql!(),
    " AND ((a.residence_harness=?2 AND json_extract(a.residence_address_json,'$.session')=?3)
          OR EXISTS(SELECT 1 FROM runner_head_binding b WHERE b.agent_id=c.agent_id
                AND b.runner_module=?1 AND b.harness=?2 AND b.native_session=?3)
          OR EXISTS(SELECT 1 FROM entorhinal_head_session_end e WHERE e.agent_id=c.agent_id
                AND e.harness=?2 AND e.native_session=?3 AND e.runner IN ('',?1))
          OR EXISTS(SELECT 1 FROM runner_head_harness_switch s WHERE s.agent_id=c.agent_id
                AND s.source_binding_json->>'$.runner_module'=?1
                AND s.source_binding_json->>'$.harness'=?2
                AND s.source_binding_json->>'$.native_session'=?3))
      ORDER BY c.created_at_ms LIMIT 1"
);

fn sleeping_since(
    conn: &Connection,
    runner: &str,
    harness: &str,
    session: &str,
    now: i64,
) -> rusqlite::Result<Option<i64>> {
    conn.prepare_cached(SLEEPING_SINCE_SQL)?
        .query_row(params![runner, harness, session, now], |row| row.get(0))
        .optional()
}

impl AlfonsoCoreStore {
    /// Since when the person's Sleep holds the agent that this chat belongs to,
    /// or belonged to before the agent got another one. `None` for a chat
    /// without an agent and while its agent is awake.
    pub fn chat_agent_sleeping_since(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
        now: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|conn| sleeping_since(conn, runner, harness, session, now))
    }
}

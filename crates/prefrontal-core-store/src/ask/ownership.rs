use super::{err, AlfonsoCoreStore, AskStoreError};
use rusqlite::{params, Connection};

impl AlfonsoCoreStore {
    /// A head's own user ask follows its agent, but placement under a head is
    /// not ownership of a worker's ask. The caller id must come from the route.
    pub fn head_owns_user_ask(
        &self,
        id: &str,
        caller_head_agent: Option<&str>,
    ) -> Result<bool, AskStoreError> {
        if caller_head_agent.is_none() {
            return Ok(false);
        }
        self.with_read(|conn| head_owns_user_ask_in(conn, id, caller_head_agent))
            .map_err(err)
    }
}

pub(super) fn head_owns_user_ask_in(
    conn: &Connection,
    id: &str,
    caller_head_agent: Option<&str>,
) -> rusqlite::Result<bool> {
    let Some(agent) = caller_head_agent.filter(|agent| !agent.is_empty()) else {
        return Ok(false);
    };
    // Older rows can lack stored attribution. Use the creator session only if
    // its saved bindings all name the same agent; a task's head is not its creator.
    conn.prepare_cached(&head_ownership_sql("?1", "?2"))?
        .query_row(params![id, agent], |r| r.get(0))
}

/// Whether a head reading its board could open this ask with its ask tool,
/// applying the same rule as the ask tool's `get`: the head's own session filed
/// it, it is a parent-session ask addressed to that session, or the head agent
/// owns it as a user ask. `None` when the ask row no longer exists.
pub(crate) fn ask_visible_to_head(
    conn: &Connection,
    id: &str,
    session: &str,
    agent: &str,
) -> rusqlite::Result<Option<bool>> {
    let Some(ask) = super::get_ask_conn(conn, id)? else {
        return Ok(None);
    };
    // Some rows store the session with an `alfonso:` prefix (see the ownership
    // query below). Compare without it so a spelling difference never marks an
    // ask unreadable.
    let native = |value: &str| value.strip_prefix("alfonso:").unwrap_or(value).to_owned();
    let session = native(session);
    if native(&ask.asker_session_id) == session
        || (ask.recipient_kind == prefrontal_core::ask::types::AskRecipientKind::ParentSession
            && ask.parent_session_id.as_deref().map(native) == Some(session))
    {
        return Ok(Some(true));
    }
    head_owns_user_ask_in(conn, id, Some(agent)).map(Some)
}

// Both individual access and list selection must apply the same ownership rule.
pub(super) fn head_ownership_sql(id: &str, agent: &str) -> String {
    format!(
        "WITH creator AS (
           SELECT a.request_id, a.asker_session_id, a.asker_agent_id,
              CASE WHEN substr(a.asker_session_id,1,8)='alfonso:'
                THEN substr(a.asker_session_id,9) ELSE a.asker_session_id END AS native
           FROM ask_requests a WHERE a.request_id={id} AND a.recipient_kind='user' AND a.task_id IS NULL
         )
         SELECT EXISTS(SELECT 1 FROM creator a
           WHERE NOT EXISTS (SELECT 1 FROM manager_task t WHERE t.session_id IN (a.asker_session_id,a.native)
               OR t.background_task_id IN (a.asker_session_id,a.native))
             AND NOT EXISTS (SELECT 1 FROM session_scope s WHERE s.kind='worker'
               AND (s.bound_session IN (a.asker_session_id,a.native) OR s.scope_ref IN (a.asker_session_id,a.native)))
             AND NOT EXISTS (SELECT 1 FROM agent_sidekick_work w WHERE w.session_id IN (a.asker_session_id,a.native))
             AND NOT EXISTS (SELECT 1 FROM policy_parked_ask p WHERE p.ask_id=a.request_id)
             AND COALESCE(a.asker_agent_id, (SELECT MIN(b.agent_id) FROM ask_session_agent b
               WHERE b.session IN (a.asker_session_id,a.native) AND b.agent_id <> ''
                HAVING COUNT(DISTINCT b.agent_id)=1))={agent})",
    )
}

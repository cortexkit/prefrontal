use super::{err, AlfonsoCoreStore, AskStoreError};
use rusqlite::{Connection, OptionalExtension};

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

    /// Whether this head decides, or decided, the ask of a Fonso that reports to it. It
    /// may read such an ask with its files, also after it passed it on to the user.
    pub fn ask_routed_to_head(
        &self,
        id: &str,
        caller_head_agent: Option<&str>,
    ) -> Result<bool, AskStoreError> {
        self.with_read(|conn| ask_routed_to_head_in(conn, id, caller_head_agent))
            .map_err(err)
    }

    /// The head whose own user ask this is, by the rule of `head_owns_user_ask`.
    /// `None` for a worker's ask, and when the records don't name one agent.
    pub fn head_of_user_ask(&self, id: &str) -> Result<Option<String>, AskStoreError> {
        self.with_read(|conn| head_of_user_ask_in(conn, id))
            .map_err(err)
    }
}

fn head_of_user_ask_in(conn: &Connection, id: &str) -> rusqlite::Result<Option<String>> {
    let filed: Option<(String, Option<String>)> = conn
        .prepare_cached(
            "SELECT asker_session_id, asker_agent_id FROM ask_requests WHERE request_id=?1",
        )?
        .query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    let Some((session, stored)) = filed else {
        return Ok(None);
    };
    let agent = match stored {
        Some(agent) => Some(agent),
        None => session_agent(conn, session_names(&session))?,
    };
    Ok(match agent {
        Some(agent) if head_owns_user_ask_in(conn, id, Some(&agent))? => Some(agent),
        _ => None,
    })
}

pub(crate) fn head_owns_user_ask_in(
    conn: &Connection,
    id: &str,
    caller_head_agent: Option<&str>,
) -> rusqlite::Result<bool> {
    let Some(agent) = caller_head_agent.filter(|agent| !agent.is_empty()) else {
        return Ok(false);
    };
    let filed: Option<(String, Option<String>)> = conn
        .prepare_cached(&format!(
            "SELECT asker_session_id, asker_agent_id FROM ask_requests
             WHERE request_id=?1 AND recipient_kind='user' AND task_id IS NULL
               AND {NOT_PARKED_SQL}"
        ))?
        .query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    match filed {
        Some((session, stored)) => head_owns_session_asks(conn, &session, stored.as_deref(), agent),
        None => Ok(false),
    }
}

fn ask_routed_to_head_in(
    conn: &Connection,
    id: &str,
    caller_head_agent: Option<&str>,
) -> rusqlite::Result<bool> {
    let Some(agent) = caller_head_agent.filter(|agent| !agent.is_empty()) else {
        return Ok(false);
    };
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1 AND supervisor_agent_id=?2)",
    )?
    .query_row([id, agent], |row| row.get(0))
}

/// Whether a head reading its board could open this ask with its ask tool,
/// applying the same rule as the ask tool's `get`: the head's own session filed
/// it, it is a parent-session ask addressed to that session, the head agent
/// owns it as a user ask, or a Fonso that reports to the head asked it.
/// `None` when the ask row no longer exists.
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
    // rule below). Compare without it so a spelling difference never marks an
    // ask unreadable.
    let native = |value: &str| value.strip_prefix("alfonso:").unwrap_or(value).to_owned();
    let session = native(session);
    if native(&ask.asker_session_id) == session
        || (ask.recipient_kind == prefrontal_core::ask::types::AskRecipientKind::ParentSession
            && ask.parent_session_id.as_deref().map(native) == Some(session))
    {
        return Ok(Some(true));
    }
    Ok(Some(
        head_owns_user_ask_in(conn, id, Some(agent))?
            || ask_routed_to_head_in(conn, id, Some(agent))?,
    ))
}

/// An ask that waits for a policy decision belongs to that policy, not to a head.
/// The condition is written for a query over `ask_requests`.
pub(super) const NOT_PARKED_SQL: &str = "NOT EXISTS (SELECT 1 FROM policy_parked_ask p
    WHERE p.ask_id=ask_requests.request_id)";

const HEAD_SESSION_SQL: &str = "SELECT
    NOT EXISTS (SELECT 1 FROM manager_task t WHERE t.session_id IN (?1,?2)
        OR t.background_task_id IN (?1,?2))
    AND NOT EXISTS (SELECT 1 FROM session_scope s WHERE s.kind='worker'
        AND (s.bound_session IN (?1,?2) OR s.scope_ref IN (?1,?2)))
    AND NOT EXISTS (SELECT 1 FROM agent_sidekick_work w WHERE w.session_id IN (?1,?2))";

const SESSION_AGENT_SQL: &str = "SELECT MIN(agent_id) FROM ask_session_agent
    WHERE session IN (?1,?2) AND agent_id <> '' HAVING COUNT(DISTINCT agent_id)=1";

/// Whether the user asks filed from `session` with this stored agent are `agent`'s
/// own. Reading one ask and listing asks both decide by this rule. The answer is the
/// same for all asks of one session, so a list decides once per session.
///
/// A worker's or sidekick's ask can carry its head's agent, but it isn't the head's
/// ask. Older asks have no stored agent; they count only if every record of which
/// agent used their session names the same agent.
pub(super) fn head_owns_session_asks(
    conn: &Connection,
    session: &str,
    stored_agent: Option<&str>,
    agent: &str,
) -> rusqlite::Result<bool> {
    if stored_agent.is_some_and(|stored| stored != agent) {
        return Ok(false);
    }
    let names = session_names(session);
    if !conn
        .prepare_cached(HEAD_SESSION_SQL)?
        .query_row(names, |row| row.get::<_, bool>(0))?
    {
        return Ok(false);
    }
    if stored_agent.is_some() {
        return Ok(true);
    }
    Ok(session_agent(conn, names)?.as_deref() == Some(agent))
}

/// Some rows store the session with an `alfonso:` prefix.
fn session_names(session: &str) -> [&str; 2] {
    [session, session.strip_prefix("alfonso:").unwrap_or(session)]
}

/// The one agent that every record of the session names.
fn session_agent(conn: &Connection, names: [&str; 2]) -> rusqlite::Result<Option<String>> {
    // The session is bound as a parameter, so SQLite looks it up in every part of
    // the view. Joined to another table's column, it would read the whole view.
    conn.prepare_cached(SESSION_AGENT_SQL)?
        .query_row(names, |row| row.get(0))
        .optional()
}

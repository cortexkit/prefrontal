use rusqlite::OptionalExtension;

use super::review_execution_conn;

fn restamp_owner_conn(
    connection: &rusqlite::Connection,
    item_id: &str,
) -> rusqlite::Result<Option<String>> {
    let campaign: Option<String> = connection.query_row(
        "SELECT campaign_id FROM work_items WHERE id=?1",
        [item_id],
        |row| row.get(0),
    )?;
    if let Some(campaign) = campaign {
        connection
            .query_row(
                "SELECT caller_session FROM consult WHERE consult_id=?1",
                [campaign],
                |row| row.get(0),
            )
            .optional()
            .map(Option::flatten)
    } else if let Some(task) = review_execution_conn(connection, item_id, None)? {
        connection.query_row("SELECT evaluator_session_id FROM manager_task_evaluation WHERE background_task_id=?1", [task], |row| row.get(0)).optional().map(Option::flatten)
    } else {
        Ok(None)
    }
}

/// Who may correct how an item was settled: the session [`restamp_owner_conn`]
/// names, or for an item without a campaign, the agent `work_owner` records.
/// Such an item is otherwise owned by the session that evaluated it, and that
/// record of who judged isn't rewritten when the agent gets a new session.
pub(super) struct SettlementCorrector<'a> {
    session: &'a str,
    agent: Option<String>,
}

impl<'a> SettlementCorrector<'a> {
    pub(super) fn for_session(
        connection: &rusqlite::Connection,
        session: &'a str,
    ) -> rusqlite::Result<Self> {
        let agents = connection
            .prepare_cached(crate::agent_registry::resolve_live_agent_by_session_sql(
                true,
            ))?
            .query_map([session], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        // A session two agents claim proves nothing about either.
        let agent = match agents.as_slice() {
            [agent] => Some(agent.clone()),
            _ => None,
        };
        Ok(Self { session, agent })
    }

    pub(super) fn owns(
        &self,
        connection: &rusqlite::Connection,
        item_id: &str,
    ) -> rusqlite::Result<bool> {
        let owner = restamp_owner_conn(connection, item_id)?;
        if self.session.trim().is_empty() {
            return Ok(false);
        }
        if owner.as_deref() == Some(self.session) {
            return Ok(true);
        }
        let Some(agent) = &self.agent else {
            return Ok(false);
        };
        let in_campaign: bool = connection.query_row(
            "SELECT campaign_id IS NOT NULL FROM work_items WHERE id=?1",
            [item_id],
            |row| row.get(0),
        )?;
        if in_campaign {
            return Ok(false);
        }
        if crate::ownership::owns_work(connection, agent, "item", item_id)? {
            return Ok(true);
        }
        match review_execution_conn(connection, item_id, None)? {
            Some(task) => crate::ownership::owns_work(connection, agent, "task", &task),
            None => Ok(false),
        }
    }
}

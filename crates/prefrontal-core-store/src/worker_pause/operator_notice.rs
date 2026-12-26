use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{OptionalExtension, Transaction};
use serde_json::json;

use crate::inbox::{insert_for_session_tx, CoreNotice};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub(crate) const FAMILY: &str = "delegated_worker_control";

impl AlfonsoCoreStore {
    pub fn worker_control_campaign(&self, id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT campaign_id FROM work_dispatch_intent WHERE bg_task_id=?1
             UNION ALL
             SELECT w.campaign_id FROM work_items w JOIN work_item_executions x ON x.work_item_id=w.id
             WHERE x.background_task_id=?1 AND x.adoption_state IS NULL AND w.campaign_id IS NOT NULL
             LIMIT 1",
            [id], |r| r.get(0),
        ).optional())
    }
}

pub(super) fn post(tx: &Transaction<'_>, id: &str, action: &str, now: i64) -> rusqlite::Result<()> {
    let subject: Option<(String, String, i64)> = tx.query_row(
        "SELECT t.parent_session_id,
           COALESCE((SELECT w.title FROM work_item_executions x JOIN work_items w ON w.id=x.work_item_id
               WHERE x.background_task_id=t.background_task_id ORDER BY x.created_at DESC LIMIT 1),
               t.description,t.background_task_id),
           (SELECT MAX(seq) FROM manager_task_pause_event WHERE background_task_id=?1 AND kind='paused')
         FROM manager_task t WHERE t.background_task_id=?1 AND t.parent_session_id IS NOT NULL",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).optional()?;
    let Some((head, title, episode)) = subject else {
        return Ok(());
    };
    let instruction = if action == "paused" {
        "It stopped at a safe point and keeps its work. Don't resume or cancel it unless they ask you to."
    } else {
        "It goes on where it stopped."
    };
    let notice = CoreNotice {
        family: FAMILY,
        idempotency_key: format!("worker-control:{id}:{episode}:{action}"),
        text: format!(
            "The user {action} your worker {} ({id}). {instruction}",
            json!(title)
        ),
        read_more: format!("work(action=\"show\", id={})", json!(id)),
        source: json!({"task_id":id,"actor":"operator","action":action,"title":title}),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    };
    insert_for_session_tx(tx, Some(id), &head, &notice, now)?;
    Ok(())
}

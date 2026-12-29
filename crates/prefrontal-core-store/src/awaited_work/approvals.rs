use std::collections::BTreeMap;

use rusqlite::OptionalExtension;

use crate::{AlfonsoCoreStore, CoreStoreError};

pub struct Approval {
    pub module: String,
    pub key: String,
    pub label: String,
    pub card_id: String,
    pub opened_at_ms: i64,
    pub agent_id: String,
    pub chat: Option<(String, String)>,
    pub worker: Option<ApprovalWorker>,
}

pub struct ApprovalWorker {
    pub task_id: String,
    pub work_item_id: Option<String>,
}

pub fn input_tables() -> Vec<&'static str> {
    vec![
        "agent",
        "agent_identity_cutover",
        "agent_identity_replica_agent",
        "agent_residence",
        "awaited_work",
        "session_scope",
        "work_item_executions",
        "work_owner",
    ]
}

// A chat requires a residence row anyway. Starting from that row keeps a
// dormant agent eligible for a card without loading the rest of the fleet.
const REPLICA_CHAT: &str = "SELECT d.residence_harness,d.residence_address_json
    FROM agent_residence d LEFT JOIN agent_identity_replica_agent a ON a.agent_id=d.agent_id
    WHERE d.agent_id=?1 AND a.terminal_reason IS NULL";

#[cfg(any(test, feature = "fault-seams"))]
const LEGACY_CHAT: &str = "SELECT residence_harness,residence_address_json
    FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL";

impl AlfonsoCoreStore {
    pub fn awaited_work_approvals(&self) -> Result<Vec<Approval>, CoreStoreError> {
        let _cut = self.fleet_status_cut();
        self.with_read(|conn| {
            // A linked worker follows the work item's owner. Without an item
            // owner, use the task owner or the head scope recorded at launch.
            // None of these identities depends on the worker's current session.
            let mut rows = conn
                .prepare_cached(
                    "SELECT w.module_id,w.work_key,w.label,w.card_id,w.opened_at_ms,
                            COALESCE(h.agent_id,i.agent_id,t.agent_id,p.agent_id) AS owner_agent,
                            CASE WHEN w.owner_kind='worker' THEN w.owner_id END,x.work_item_id
                     FROM awaited_work w
                     LEFT JOIN session_scope h ON w.owner_kind='head' AND h.scope_ref=w.owner_id
                     LEFT JOIN work_item_executions x ON w.owner_kind='worker'
                       AND x.background_task_id=w.owner_id AND x.adoption_state IS NULL
                     LEFT JOIN work_owner i ON i.kind='item' AND i.id=x.work_item_id
                     LEFT JOIN work_owner t ON t.kind='task' AND w.owner_kind='worker' AND t.id=w.owner_id
                     LEFT JOIN session_scope s ON w.owner_kind='worker' AND s.task_id=w.owner_id
                     LEFT JOIN session_scope p ON p.scope_ref=s.parent_ref AND p.kind='head'
                     WHERE w.state='open' AND w.card_id IS NOT NULL
                       AND COALESCE(h.agent_id,i.agent_id,t.agent_id,p.agent_id) IS NOT NULL
                     ORDER BY w.opened_at_ms,w.module_id,w.work_key",
                )?
                .query_map([], |row| {
                    let task_id = row.get::<_, Option<String>>(6)?;
                    let work_item_id = row.get(7)?;
                    Ok(Approval {
                        module: row.get(0)?,
                        key: row.get(1)?,
                        label: row.get(2)?,
                        card_id: row.get(3)?,
                        opened_at_ms: row.get(4)?,
                        agent_id: row.get(5)?,
                        chat: None,
                        worker: task_id.map(|task_id| ApprovalWorker {
                            task_id,
                            work_item_id,
                        }),
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if !rows.is_empty() {
                let query = REPLICA_CHAT;
                #[cfg(any(test, feature = "fault-seams"))]
                let query = if _cut { query } else { LEGACY_CHAT };
                let mut stmt = conn.prepare_cached(query)?;
                let mut chats = BTreeMap::new();
                for row in &mut rows {
                    if !chats.contains_key(&row.agent_id) {
                        let chat = stmt.query_row([&row.agent_id], |r| {
                            let harness: Option<String> = r.get(0)?;
                            let address: Option<String> = r.get(1)?;
                            Ok(harness.zip(address.as_deref().and_then(crate::residence_session::address_session_text)))
                        }).optional()?.flatten();
                        chats.insert(row.agent_id.clone(), chat);
                    }
                    row.chat = chats[&row.agent_id].clone();
                }
            }
            Ok(rows)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn awaited_approval_chat_queries_seek_by_agent() {
        let scratch = crate::ScratchDir::new("awaited-approval-chat-plan");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "awaited-approval-chat-plan",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_read(|conn| {
                for sql in [REPLICA_CHAT, LEGACY_CHAT] {
                    let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let plan = stmt
                        .query_map(["agent-a"], |r| r.get::<_, String>(3))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    assert!(
                        !plan.is_empty()
                            && plan
                                .iter()
                                .all(|line| line.starts_with("SEARCH ")
                                    && line.contains("(agent_id=?)")),
                        "{plan:?}"
                    );
                }
                Ok(())
            })
            .unwrap();
    }
}

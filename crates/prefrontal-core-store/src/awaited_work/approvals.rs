use std::collections::BTreeMap;

use crate::fleet_status::{residence_in, FleetGroup};
use crate::hire_request::START_STATUS_INPUTS;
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
    let mut tables = FleetGroup::Residence.input_tables().to_vec();
    // `residence_in` doesn't read the hires.
    tables.retain(|table| !START_STATUS_INPUTS.contains(table));
    tables.extend([
        "awaited_work",
        "session_scope",
        "work_item_executions",
        "work_owner",
    ]);
    tables
}

impl AlfonsoCoreStore {
    pub fn awaited_work_approvals(&self) -> Result<Vec<Approval>, CoreStoreError> {
        let cut = self.fleet_status_cut();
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
                let chats: BTreeMap<_, _> = residence_in(conn, cut, self.is_read_only())?
                    .into_iter()
                    .filter_map(|agent| Some((agent.agent_id, agent.harness.zip(agent.session)?)))
                    .collect();
                for row in &mut rows {
                    row.chat = chats.get(&row.agent_id).cloned();
                }
            }
            Ok(rows)
        })
    }
}

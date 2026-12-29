use rusqlite::{OptionalExtension, Row};

use crate::{AlfonsoCoreStore, CoreStoreError};

/// The routing identities one task's stored routing record names: its
/// selection's project and the decisions that project applies to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskRoutingDecisions {
    pub task_id: String,
    pub project_id: Option<String>,
    pub decision_id: Option<String>,
    pub selection_decision_id: Option<String>,
}

impl AlfonsoCoreStore {
    /// Project ID saved with this task's route, without restoring archived routing data.
    pub fn task_routing_project(&self, task_id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT CASE WHEN json_valid(routing)
                  THEN json_extract(routing, '$.project_id') END
                  FROM (SELECT COALESCE(routing_json,routing_scan_json) AS routing
                        FROM manager_task WHERE background_task_id=?1)",
            )?
            .query_row([task_id], |row| projected_text(row, 0))
            .optional()
            .map(Option::flatten)
        })
    }

    /// Every task's routing project and decision ids, read on a read
    /// connection with SQLite extracting the three fields. Routing records
    /// total hundreds of megabytes, so loading whole task rows to read these
    /// would hold the writer and allocate all of it at once.
    pub fn task_routing_decisions(&self) -> Result<Vec<TaskRoutingDecisions>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT background_task_id,
                        json_extract(routing_json, '$.project_id'),
                        json_extract(routing_json, '$.decisionID'),
                        json_extract(routing_json, '$.selectionDecisionID')
                   FROM (SELECT background_task_id, COALESCE(routing_json,routing_scan_json) AS routing_json FROM manager_task
                          WHERE COALESCE(routing_json,routing_scan_json) IS NOT NULL AND json_valid(COALESCE(routing_json,routing_scan_json)))",
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(TaskRoutingDecisions {
                        task_id: row.get(0)?,
                        project_id: projected_text(row, 1)?,
                        decision_id: projected_text(row, 2)?,
                        selection_decision_id: projected_text(row, 3)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
    }
}

fn projected_text(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<String>> {
    Ok(match row.get_ref(index)? {
        rusqlite::types::ValueRef::Text(text) => Some(String::from_utf8_lossy(text).into_owned()),
        _ => None,
    })
}

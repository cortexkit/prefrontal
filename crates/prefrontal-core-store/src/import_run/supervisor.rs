use rusqlite::TransactionBehavior;

use super::*;

pub const HEAD_SLOT_TAKEN: &str = "agent_project_taken";

pub enum ImportHeadCreate {
    Proceed,
    WaitForHead,
    Reload,
}

pub(super) fn hire_snapshots(
    c: &Connection,
    row: &ImportRow,
) -> rusqlite::Result<Vec<ImportRowSnapshot>> {
    c.prepare("SELECT * FROM import_run_row WHERE import_id=?1 AND project_id=?2 AND role='hire' ORDER BY ordinal")?
        .query_map(params![row.import_id, row.project_id], |r| {
            Ok(ImportRowSnapshot::from(&read_row(r)?))
        })?
        .collect()
}

impl AlfonsoCoreStore {
    /// Convert a planned head and all its reports in one commit. A frozen relay
    /// key can only be replaced after Entorhinal's head-slot refusal is recorded.
    pub fn replan_import_head(
        &self,
        row: &ImportRow,
        relay_key: &str,
        now_ms: i64,
    ) -> Result<ImportHeadCreate, CoreStoreError> {
        use ImportHeadCreate::*;
        if !self.is_agent_identity_cut() {
            return Ok(Proceed);
        }
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let current: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM import_run_row
                 WHERE import_id=?1 AND row_id=?2 AND revision=?3 AND role='head'
                   AND state='running' AND step='create' AND agent_id IS NULL)",
                params![row.import_id, row.row_id, row.revision], |r| r.get(0),
            )?;
            if !current {
                return Ok(Reload);
            }
            let refused: Option<bool> = tx.query_row(
                "SELECT coalesce(op='agent.create' AND in_flight=0 AND outcome_kind='refusal'
                                 AND json_extract(outcome_json, '$.code')=?2, 0)
                 FROM agent_identity_relay WHERE request_key=?1",
                params![relay_key, HEAD_SLOT_TAKEN], |r| r.get(0),
            ).optional()?;
            if refused == Some(false) {
                return Ok(Proceed);
            }
            let Some(head) = start::live_project_head(&tx, &row.project_id)? else {
                return Ok(if refused == Some(true) { WaitForHead } else { Proceed });
            };

            // A refused key is bound to the old head body. Keep it as a
            // receipt and clear the call mark so the hire gets its own key.
            tx.execute("UPDATE import_run_row SET role='hire', supervisor_agent_id=?3, revision=revision+1,
                    attempt=attempt+(row_id=?4 AND ?5),
                    calls_json=CASE WHEN row_id=?4 AND ?5 THEN json_remove(calls_json, '$.\"agent.create\"') ELSE calls_json END
                    WHERE import_id=?1 AND project_id=?2 AND role IS NOT NULL",
                params![row.import_id, row.project_id, head, row.row_id, refused == Some(true)])?;
            let changes = if self.import_feed.has_subscribers(&row.import_id) {
                hire_snapshots(&tx, row)?
            } else {
                Vec::new()
            };
            tx.commit_at(now_ms)?;
            for change in changes {
                self.import_feed.publish(&row.import_id, ImportChange::Row(change));
            }
            Ok(Reload)
        })
    }
}

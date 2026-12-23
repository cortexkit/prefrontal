use std::collections::HashMap;

use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::work_graph::store::WorkGraphStoreError;
use prefrontal_core::work_graph::types::{CampaignWorkItem, WorkItemStatus};
use rusqlite::{Connection, Row};
use serde_json::Value;

use super::{
    err, infrastructure_failure_rearmable, row_to_item, row_to_settlement_outcome,
    CampaignViewItem, CampaignViewSnapshot, SpecVerificationLeaf, CAMPAIGN_VIEW_SCOPE_SQL,
    SETTLEMENT_OUTCOME_COLUMNS,
};
use crate::AlfonsoCoreStore;

pub(crate) fn campaign_view_settlements_sql() -> String {
    // Drive the join from campaign membership, not the store-wide status index of done items.
    format!(
        "{CAMPAIGN_VIEW_SCOPE_SQL}
         SELECT {SETTLEMENT_OUTCOME_COLUMNS},item.id
         FROM attached a CROSS JOIN work_items item ON item.id=a.id
         JOIN work_settlement_saga saga ON saga.rowid=(
           SELECT latest.rowid FROM work_settlement_saga latest
           WHERE latest.item_id=item.id AND latest.outcome='settled'
           ORDER BY latest.created_at DESC,latest.rowid DESC LIMIT 1)
         WHERE item.status='done'"
    )
}

fn campaign_view_execution_task(row: &Row<'_>) -> rusqlite::Result<ManagerTaskRecord> {
    Ok(ManagerTaskRecord {
        background_task_id: row.get("background_task_id")?,
        task_state: row.get("task_state")?,
        status_snapshot: row.get("status_snapshot")?,
        finalized_at: row.get("finalized_at")?,
        session_id: row.get("session_id")?,
        model_json: row.get("model_json")?,
        routing_json: row.get("routing_json")?,
        progress_json: row.get("progress_json")?,
        ..Default::default()
    })
}

fn hydrate_campaign_view_execution(
    connection: &Connection,
    mut task: ManagerTaskRecord,
) -> rusqlite::Result<ManagerTaskRecord> {
    // The run document matters only when a wait might replace the idle label.
    // Heartbeats and report retries do not change state, routing, or the progress
    // keys the label and follow-up display use, so other rows need no hydration.
    if task.task_state.as_deref() == Some("running")
        && task.finalized_at.is_none()
        && task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .is_some_and(|p| {
                p["idleWait"]["since"].as_i64().is_some() && p.get("substrateWait").is_some()
            })
    {
        task.substrate_run_json = connection
            .prepare_cached(
                "SELECT CASE WHEN substrate_run_archive_sha256 IS NOT NULL
                          THEN substrate_run_scan_json ELSE substrate_run_json END
                 FROM manager_task WHERE background_task_id=?1",
            )?
            .query_row([&task.background_task_id], |row| row.get(0))?;
        return crate::task_run_heartbeat::hydrate(connection, task);
    }
    Ok(task)
}

impl AlfonsoCoreStore {
    /// Validate a prompt target without loading the graph. A consult alone is
    /// sufficient before the graph is created; an existing graph needs its campaign record.
    pub fn campaign_prompt_target_exists(
        &self,
        campaign_id: &str,
    ) -> Result<bool, WorkGraphStoreError> {
        self.with_read(|connection| {
            connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM campaign WHERE campaign_id=?1)
                    OR (EXISTS(SELECT 1 FROM consult WHERE consult_id=?1)
                        AND NOT EXISTS(SELECT 1 FROM work_items
                            WHERE campaign_id=?1 AND campaign_revision IS NOT NULL))",
                [campaign_id],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    /// Read campaign row data in four set-based queries, including dependencies
    /// outside the campaign and descendants included through parent links despite
    /// having no campaign ownership.
    pub fn campaign_view_snapshot(
        &self,
        campaign_id: &str,
    ) -> Result<CampaignViewSnapshot, WorkGraphStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(&format!(
                "{CAMPAIGN_VIEW_SCOPE_SQL}
                 SELECT wi.*,
                   EXISTS(SELECT 1 FROM work_dispatch_intent strike
                     WHERE strike.item_id=wi.id AND strike.campaign_revision=wi.campaign_revision
                       AND wi.status='cancelled' AND strike.state='failed'
                       AND strike.superseded_at IS NULL) AS strike_cancelled,
                   d.state AS dispatch_state,d.failure_reason,
                   t.task_state AS dispatch_task_state,t.last_error,t.terminal_reason,
                   (d.state IN ('failed','launched')
                     AND (d.failure_reason IS NULL OR d.failure_reason!='delivery_rejected')
                     AND COALESCE(t.task_state,t.status_snapshot) IN ('error','interrupt')
                     AND NOT EXISTS(SELECT 1 FROM manager_task_result result
                       WHERE result.background_task_id=d.bg_task_id)) AS failed_execution_rearmable
                 FROM work_items wi JOIN attached a ON a.id=wi.id
                 LEFT JOIN work_dispatch_intent d ON d.intent_id=(
                   SELECT latest.intent_id FROM work_dispatch_intent latest
                   WHERE latest.item_id=wi.id AND latest.campaign_revision=wi.campaign_revision
                     AND latest.superseded_at IS NULL ORDER BY latest.ordinal DESC LIMIT 1)
                 LEFT JOIN manager_task t ON t.background_task_id=d.bg_task_id
                 ORDER BY wi.campaign_id IS NULL,wi.campaign_role,wi.created_at,wi.id"
            ))?;
            let mut items = Vec::new();
            let mut rows = statement
                .query_map([campaign_id], |row| {
                    let item = row_to_item(row)?;
                    let campaign_id: Option<String> = row.get("campaign_id")?;
                    if let Some(campaign_id) = campaign_id.as_ref() {
                        items.push(CampaignWorkItem {
                            item: item.clone(),
                            campaign_id: Some(campaign_id.clone()),
                            campaign_revision: row.get("campaign_revision")?,
                            campaign_role: row.get("campaign_role")?,
                        });
                    }
                    let state: Option<String> = row.get("dispatch_state")?;
                    let failure: Option<String> = row.get("failure_reason")?;
                    let task_state: Option<String> = row.get("dispatch_task_state")?;
                    let error: Option<String> = row.get("last_error")?;
                    let terminal: Option<String> = row.get("terminal_reason")?;
                    let infrastructure_failed = item.status != WorkItemStatus::Done
                        && state.as_deref().is_some_and(|state| {
                            infrastructure_failure_rearmable(
                                state,
                                failure.as_deref(),
                                task_state.as_deref(),
                                error.as_deref(),
                                terminal.as_deref(),
                            )
                        });
                    let verification =
                        if campaign_id.is_some() && row.get::<_, bool>("requires_merged_ref")? {
                            Some(SpecVerificationLeaf {
                                id: item.id.clone(),
                                merged_ref: row.get("merged_ref")?,
                            })
                        } else {
                            None
                        };
                    Ok(CampaignViewItem {
                        item,
                        legacy_parent_only: campaign_id.is_none(),
                        blocked_on: Vec::new(),
                        newest_execution: None,
                        strike_cancelled: row.get("strike_cancelled")?,
                        infrastructure_failed,
                        failed_execution_rearmable: row
                            .get::<_, Option<bool>>("failed_execution_rearmable")?
                            .unwrap_or(false),
                        settlement: None,
                        verification,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let indices: HashMap<String, usize> = rows
                .iter()
                .enumerate()
                .map(|(index, row)| (row.item.id.clone(), index))
                .collect();

            let mut statement = connection.prepare(&format!(
                "{CAMPAIGN_VIEW_SCOPE_SQL}
                 SELECT dep.to_id,dep.from_id FROM attached a
                 JOIN work_item_deps dep ON dep.to_id=a.id
                 LEFT JOIN work_items source ON source.id=dep.from_id
                 WHERE dep.type='blocks' AND (source.status IS NULL OR source.status!='done')
                 ORDER BY dep.created_at,dep.rowid"
            ))?;
            for dep in statement.query_map([campaign_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })? {
                let (to_id, from_id) = dep?;
                rows[indices[&to_id]].blocked_on.push(from_id);
            }

            let mut statement = connection.prepare(&format!(
                "{CAMPAIGN_VIEW_SCOPE_SQL}
                 SELECT e.work_item_id,e.background_task_id AS execution_id,
                        t.background_task_id,t.task_state,t.status_snapshot,t.finalized_at,
                        t.session_id,t.model_json,t.progress_json,
                        COALESCE(t.routing_json,t.routing_scan_json) AS routing_json
                 FROM attached a JOIN work_item_executions e ON e.rowid=(
                   SELECT latest.rowid FROM work_item_executions latest
                   WHERE latest.work_item_id=a.id AND latest.adoption_state IS NULL
                   ORDER BY latest.created_at DESC,latest.id DESC LIMIT 1)
                 LEFT JOIN manager_task t ON t.background_task_id=e.background_task_id"
            ))?;
            for execution in statement.query_map([campaign_id], |row| {
                let item_id: String = row.get("work_item_id")?;
                let execution_id: String = row.get("execution_id")?;
                let task = row
                    .get::<_, Option<String>>("background_task_id")?
                    .map(|_| campaign_view_execution_task(row))
                    .transpose()?;
                Ok((item_id, execution_id, task))
            })? {
                let (item_id, execution_id, task) = execution?;
                let task = task
                    .map(|task| hydrate_campaign_view_execution(connection, task))
                    .transpose()?;
                rows[indices[&item_id]].newest_execution = Some((execution_id, task));
            }

            let mut statement = connection.prepare(&campaign_view_settlements_sql())?;
            for settlement in statement.query_map([campaign_id], |row| {
                Ok((row.get::<_, String>(16)?, row_to_settlement_outcome(row)?))
            })? {
                let (item_id, settlement) = settlement?;
                rows[indices[&item_id]].settlement = Some(settlement);
            }
            Ok(CampaignViewSnapshot { items, rows })
        })
        .map_err(err)
    }
}

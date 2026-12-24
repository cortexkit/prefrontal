//! Read-side rows for spec status.

use prefrontal_core::campaign::{CampaignPhase, SpecHoldingReason};
use prefrontal_core::consult::{ConsultPlanView, ConsultRecord};
use rusqlite::OptionalExtension;

use crate::{AlfonsoCoreStore, CoreStoreError};

pub struct SpecStatusCampaign {
    pub phase: CampaignPhase,
    pub round_cursor: i64,
    pub spec_draft_path: Option<String>,
    pub spec_rounds_used: i64,
    pub holding_reason: Option<SpecHoldingReason>,
    pub terminal_outcome: Option<String>,
}

impl SpecStatusCampaign {
    pub fn is_escalation_parked(&self) -> bool {
        self.phase.is_escalation_parked(self.holding_reason)
    }
}

pub struct SpecStatusPanel {
    pub panel_json: String,
    pub shortfall_json: Option<String>,
    pub selection_meta_json: Option<String>,
    pub plan_view: Option<ConsultPlanView>,
}

pub struct SpecStatusItem {
    pub id: String,
    pub role: String,
    pub title: String,
    pub status: String,
    pub updated_at: i64,
    pub verify_leaf: Option<(String, String)>,
    pub dispatch: Option<SpecStatusDispatch>,
}

pub struct SpecStatusDispatch {
    pub task_id: String,
    pub session_id: Option<String>,
    pub public_state: String,
    pub updated_at: i64,
    pub last_error: Option<String>,
    pub outcome: Option<String>,
    pub notes: Option<String>,
    pub work_quality: Option<i64>,
}

impl AlfonsoCoreStore {
    /// Seating in spec status describes the initial admission, not delivery.
    pub fn spec_status_panel(
        &self,
        consult: &ConsultRecord,
    ) -> Result<Option<SpecStatusPanel>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(mut panel) = conn
                .prepare_cached(
                    "SELECT panel_json,shortfall_json,selection_meta_json FROM panel_round
                 WHERE consult_id=?1 AND round=0",
                )?
                .query_row([&consult.consult_id], |row| {
                    Ok(SpecStatusPanel {
                        panel_json: row.get(0)?,
                        shortfall_json: row.get(1)?,
                        selection_meta_json: row.get(2)?,
                        plan_view: None,
                    })
                })
                .optional()?
            else {
                return Ok(None);
            };
            panel.plan_view = crate::consult::consult_plan_view_conn(conn, consult)?;
            Ok(Some(panel))
        })
    }

    /// Fetch the epic and slices for the latest revision with work items. The
    /// consult's round does not identify that revision. Only the current dispatch
    /// and its displayed task facts belong here, not the persisted task bodies.
    pub fn spec_status_items(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<SpecStatusItem>, CoreStoreError> {
        self.with_read(|conn| {
            // The full task reader folds in the heartbeat clock and, when there
            // is a run document, the Mason report retry clock. Read just the clocks.
            let mut stmt = conn.prepare_cached(
                "SELECT w.id, w.campaign_role, w.title, w.status, w.updated_at, v.id, v.status,
                        t.background_task_id, t.session_id,
                        CASE WHEN t.task_state='running' AND t.status_snapshot='stalled_suspect'
                            THEN t.status_snapshot ELSE COALESCE(t.task_state,t.status_snapshot) END,
                        MAX(t.time_updated, COALESCE(h.time_updated,t.time_updated),
                            CASE WHEN t.substrate_run_json IS NOT NULL OR t.substrate_run_archive_sha256 IS NOT NULL
                                    OR t.substrate_run_scan_json IS NOT NULL
                                THEN COALESCE((SELECT MAX(r.time_updated) FROM manager_task_mason_report_retry r
                                    WHERE r.background_task_id=t.background_task_id),0)
                                ELSE t.time_updated END),
                        t.last_error, e.outcome, e.notes,
                        COALESCE(e.work_quality,e.code_quality)
                 FROM work_items w
                 LEFT JOIN work_items v ON v.campaign_id=w.campaign_id
                     AND v.campaign_revision=w.campaign_revision AND v.campaign_role=w.campaign_role||'v'
                 LEFT JOIN work_dispatch_intent d ON w.campaign_role<>'e' AND d.intent_id=(
                     SELECT current.intent_id FROM work_dispatch_intent current
                     WHERE current.item_id=w.id AND current.superseded_at IS NULL
                     ORDER BY current.campaign_revision DESC,current.ordinal DESC,current.created_at DESC
                     LIMIT 1)
                 LEFT JOIN manager_task t ON t.background_task_id=d.bg_task_id
                 LEFT JOIN manager_task_run_heartbeat h ON h.background_task_id=t.background_task_id
                 LEFT JOIN manager_task_evaluation e ON e.background_task_id=t.background_task_id
                     AND COALESCE(t.task_state,t.status_snapshot)
                         IN ('completed','error','cancelled','interrupt','rejected')
                 WHERE w.campaign_id=?1
                   AND w.campaign_revision=(SELECT MAX(campaign_revision) FROM work_items WHERE campaign_id=?1)
                   AND (w.campaign_role='e' OR (substr(w.campaign_role,1,1)='s'
                       AND substr(w.campaign_role,-1)<>'v'))
                 ORDER BY w.campaign_role",
            )?;
            let rows = stmt.query_map([campaign_id], |row| {
                let verify_leaf = match row.get::<_, Option<String>>(5)? {
                    Some(id) => Some((id, row.get(6)?)),
                    None => None,
                };
                let dispatch = match row.get(7)? {
                    Some(task_id) => Some(SpecStatusDispatch {
                        task_id,
                        session_id: row.get(8)?,
                        public_state: row.get(9)?,
                        updated_at: row.get(10)?,
                        last_error: row.get(11)?,
                        outcome: row.get(12)?,
                        notes: row.get(13)?,
                        work_quality: row.get(14)?,
                    }),
                    None => None,
                };
                Ok(SpecStatusItem {
                    id: row.get(0)?,
                    role: row.get(1)?,
                    title: row.get(2)?,
                    status: row.get(3)?,
                    updated_at: row.get(4)?,
                    verify_leaf,
                    dispatch,
                })
            })?;
            rows.collect()
        })
    }
}

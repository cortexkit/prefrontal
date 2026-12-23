use super::{err, parse_intent_state, row_to_item, DISPATCH_ACCEPTED_TASK_SQL, READY_PREDICATE};
use crate::AlfonsoCoreStore;
use prefrontal_core::work_graph::{
    store::WorkGraphStoreError,
    types::{DispatchIntentState, WorkDispatchIntent, WorkItemRecord},
};
use rusqlite::{params, OptionalExtension, Row};

/// Worker status without its run document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchTaskStatus {
    pub session_id: Option<String>,
    pub task_state: Option<String>,
    pub status_snapshot: String,
    pub terminal_reason: Option<String>,
    pub last_error: Option<String>,
    pub finalized_at: Option<i64>,
}

fn task_status(row: &Row<'_>, offset: usize) -> rusqlite::Result<DispatchTaskStatus> {
    Ok(DispatchTaskStatus {
        session_id: row.get(offset)?,
        task_state: row.get(offset + 1)?,
        status_snapshot: row.get(offset + 2)?,
        terminal_reason: row.get(offset + 3)?,
        last_error: row.get(offset + 4)?,
        finalized_at: row.get(offset + 5)?,
    })
}

/// Unsettled intent identity and the information needed to decide whether to
/// attempt settlement. The frozen launch payload is not part of this read.
pub struct DispatchReconcileIntent {
    pub intent_id: String,
    pub item_id: String,
    pub campaign_id: String,
    pub bg_task_id: String,
    pub state: DispatchIntentState,
    pub task: Option<DispatchTaskStatus>,
    pub acceptance_candidate: bool,
    pub rejection_reason: Option<String>,
}

/// Dispatch identity and retry inputs, without the frozen launch document.
pub struct DispatchRetryHeader<'a> {
    pub intent_id: &'a str,
    pub item_id: &'a str,
    pub campaign_revision: i64,
    pub ordinal: i64,
    pub state: &'a DispatchIntentState,
    pub failure_reason: Option<&'a str>,
}

impl<'a> From<&'a WorkDispatchIntent> for DispatchRetryHeader<'a> {
    fn from(intent: &'a WorkDispatchIntent) -> Self {
        Self {
            intent_id: &intent.intent_id,
            item_id: &intent.item_id,
            campaign_revision: intent.campaign_revision,
            ordinal: intent.ordinal,
            state: &intent.state,
            failure_reason: intent.failure_reason.as_deref(),
        }
    }
}

pub struct DispatchReprobeCandidate {
    pub intent_id: String,
    pub item_id: String,
    pub campaign_id: String,
    campaign_revision: i64,
    ordinal: i64,
    state: DispatchIntentState,
    failure_reason: Option<String>,
}

impl DispatchReprobeCandidate {
    pub fn retry_header(&self) -> DispatchRetryHeader<'_> {
        DispatchRetryHeader {
            intent_id: &self.intent_id,
            item_id: &self.item_id,
            campaign_revision: self.campaign_revision,
            ordinal: self.ordinal,
            state: &self.state,
            failure_reason: self.failure_reason.as_deref(),
        }
    }
}

const REPROBE_COLUMNS: &str =
    "intent_id,item_id,campaign_id,campaign_revision,ordinal,state,failure_reason";

fn reprobe_candidate(row: &Row<'_>) -> rusqlite::Result<DispatchReprobeCandidate> {
    Ok(DispatchReprobeCandidate {
        intent_id: row.get(0)?,
        item_id: row.get(1)?,
        campaign_id: row.get(2)?,
        campaign_revision: row.get(3)?,
        ordinal: row.get(4)?,
        state: parse_intent_state(&row.get::<_, String>(5)?)?,
        failure_reason: row.get(6)?,
    })
}

pub struct CampaignSiblingDeclaration {
    pub item_id: String,
    pub description: Option<String>,
    pub acceptance_criteria: Option<String>,
    pub file_fence: Vec<String>,
}

impl AlfonsoCoreStore {
    pub fn list_dispatch_reprobe_candidates(
        &self,
        campaign_id: Option<&str>,
    ) -> Result<Vec<DispatchReprobeCandidate>, WorkGraphStoreError> {
        self.with_read(|conn| {
            let campaign_filter = if campaign_id.is_some() {
                "AND campaign_id=?1"
            } else {
                ""
            };
            let mut statement = conn.prepare_cached(&format!(
                "SELECT {REPROBE_COLUMNS} FROM work_dispatch_intent
                 WHERE state IN ('pending','failed') AND superseded_at IS NULL {campaign_filter}
                 ORDER BY created_at,intent_id"
            ))?;
            let ids = campaign_id.as_slice();
            let rows = statement
                .query_map(rusqlite::params_from_iter(ids), reprobe_candidate)?
                .collect();
            rows
        })
        .map_err(err)
    }

    pub fn get_dispatch_reprobe_candidate(
        &self,
        intent_id: &str,
    ) -> Result<Option<DispatchReprobeCandidate>, WorkGraphStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT {REPROBE_COLUMNS} FROM work_dispatch_intent WHERE intent_id=?1"
            ))?
            .query_row([intent_id], reprobe_candidate)
            .optional()
        })
        .map_err(err)
    }

    pub fn dispatch_intent_is_pending(&self, intent_id: &str) -> Result<bool, WorkGraphStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_dispatch_intent
             WHERE intent_id=?1 AND state='pending' AND superseded_at IS NULL)",
                [intent_id],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    /// Read worker status or `None` when the task was not recorded.
    pub fn dispatch_task_status(
        &self,
        background_task_id: &str,
    ) -> Result<Option<DispatchTaskStatus>, WorkGraphStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT session_id,task_state,status_snapshot,terminal_reason,last_error,finalized_at
                 FROM manager_task WHERE background_task_id=?1",
                [background_task_id],
                |row| task_status(row, 0),
            )
            .optional()
        })
        .map_err(err)
    }

    pub fn list_dispatch_reconciliation(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<DispatchReconcileIntent>, WorkGraphStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT i.intent_id,i.item_id,i.campaign_id,i.bg_task_id,i.state,
                        task.background_task_id IS NOT NULL,
                        task.session_id,task.task_state,task.status_snapshot,
                        task.terminal_reason,task.last_error,task.finalized_at,
                        COALESCE(({DISPATCH_ACCEPTED_TASK_SQL}),0),
                        rejection.background_task_id IS NOT NULL,rejection.notes
                 FROM work_dispatch_intent i
                 LEFT JOIN manager_task task ON task.background_task_id=i.bg_task_id AND i.state='launched'
                 LEFT JOIN manager_task_evaluation rejection ON rejection.background_task_id=task.background_task_id
                   AND task.finalized_at IS NOT NULL AND rejection.outcome='rejected'
                 WHERE i.campaign_id=?1 AND i.state IN ('pending','launched')
                   AND i.superseded_at IS NULL ORDER BY i.created_at,i.intent_id"
            ))?;
            let rows = statement.query_map([campaign_id], |row| {
                Ok(DispatchReconcileIntent {
                    intent_id: row.get(0)?,
                    item_id: row.get(1)?,
                    campaign_id: row.get(2)?,
                    bg_task_id: row.get(3)?,
                    state: parse_intent_state(&row.get::<_, String>(4)?)?,
                    task: row.get::<_, bool>(5)?.then(|| task_status(row, 6)).transpose()?,
                    acceptance_candidate: row.get(12)?,
                    rejection_reason: if row.get::<_, bool>(13)? {
                        Some(row.get::<_, Option<String>>(14)?.unwrap_or_else(|| "recovered rejected dispatch delivery".into()))
                    } else {
                        None
                    },
                })
            })?.collect();
            rows
        }).map_err(err)
    }

    /// Newest minted graph, without descriptions, fences or run defaults.
    pub fn campaign_slice_identities(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<(String, String)>, WorkGraphStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT id,campaign_role FROM work_items WHERE campaign_id=?1
                   AND campaign_revision=(SELECT MAX(campaign_revision) FROM work_items WHERE campaign_id=?1)
                   AND campaign_role GLOB 's*' AND campaign_role NOT GLOB '*v' ORDER BY campaign_role",
            )?
            .query_map([campaign_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
        .map_err(err)
    }

    /// Only implementation slices can reach a dispatch brief. Even when the
    /// epic is open, a visit with no ready slice does not hydrate any items.
    pub fn list_ready_spec_slices(
        &self,
        campaign_id: &str,
        revision: i64,
        prefix: &str,
    ) -> Result<Vec<WorkItemRecord>, WorkGraphStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(&format!(
                "SELECT wi.* FROM work_items wi
                 WHERE wi.campaign_id=?1 AND wi.campaign_revision=?2
                   AND wi.type='task' AND substr(wi.id,1,length(?3))=?3 AND substr(wi.id,-1)<>'v'
                   AND {READY_PREDICATE}
                 ORDER BY wi.created_at"
            ))?;
            let rows = statement
                .query_map(params![campaign_id, revision, prefix], row_to_item)?
                .collect();
            rows
        })
        .map_err(err)
    }

    /// Read only the fields used to build the sibling references for a brief check.
    pub fn campaign_sibling_declarations(
        &self,
        campaign_id: &str,
        prefix: &str,
    ) -> Result<Vec<CampaignSiblingDeclaration>, WorkGraphStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT id,description,acceptance_criteria,file_fence_json FROM work_items
                 WHERE campaign_id=?1
                   AND campaign_revision=(SELECT MAX(campaign_revision) FROM work_items WHERE campaign_id=?1)
                   AND substr(id,1,length(?2))=?2 AND substr(id,-1)<>'v' ORDER BY campaign_role",
            )?
            .query_map([campaign_id, prefix], |row| {
                let raw: Option<String> = row.get(3)?;
                let file_fence = raw.as_deref().map(serde_json::from_str).transpose()
                    .map_err(|error| rusqlite::Error::FromSqlConversionFailure(
                        3, rusqlite::types::Type::Text, Box::new(error)))?
                    .unwrap_or_default();
                Ok(CampaignSiblingDeclaration {
                    item_id: row.get(0)?, description: row.get(1)?,
                    acceptance_criteria: row.get(2)?, file_fence,
                })
            })?
            .collect()
        })
        .map_err(err)
    }
}

#[cfg(feature = "test-support")]
pub fn work_item_decodes_on_this_thread() -> usize {
    super::ITEM_DECODES.with(std::cell::Cell::get)
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    pub(super) static DISPATCH_INTENT_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "test-support")]
pub fn dispatch_intent_decodes_on_this_thread() -> usize {
    DISPATCH_INTENT_DECODES.with(std::cell::Cell::get)
}

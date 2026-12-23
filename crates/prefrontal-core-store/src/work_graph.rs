//! The `work_graph` domain's SQLite implementation over the shared
//! `AlfonsoCoreStore` handle.

use prefrontal_core::ask::{AskRequest, RecordAskInput};
use prefrontal_core::campaign::{CampaignFence, CampaignPhase};
use prefrontal_core::directory_key;
use prefrontal_core::manager::store::{
    ManagerStoreError, UnreviewedDelivery, UnreviewedDeliveryStore,
};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::work_graph::store::{ChildRollup, WorkGraphStore, WorkGraphStoreError};
use prefrontal_core::work_graph::types::{
    dispatch_intent_id_for_rearm, dispatch_task_id, CampaignDeliveryRejectionOutcome,
    CampaignWorkItem, ClaimDispatchInput, ClaimDispatchSuccessorInput, ClaimResult,
    CreateWorkItemInput, DispatchFailureOutcome, DispatchIntentState, FenceWaitRecord,
    MintFenceWait, MintGraphInput, MintGraphResult, RearmContinuation, RearmSliceInput,
    RearmSliceOutcome, RescoreWorkItemInput, RestampWorkItemInput, RestampWorkItemOutcome,
    RigorLevel, SettleWorkItemInput, SettleWorkItemOutcome, StampMergedInput, WorkDispatchIntent,
    WorkEpicFailure, WorkItemDepRecord, WorkItemDepType, WorkItemRecord, WorkItemStatus,
    WorkItemType, WorkScoreCorrection, WorkSettlementContext, WorkStampCorrection,
    MAX_DISPATCH_ATTEMPTS,
};
use rusqlite::{params, Connection, OptionalExtension, Row};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashSet};

use crate::effects::settle_moot_task_intents_tx;
use crate::{mint_id, now_ms, AlfonsoCoreStore};

mod captured_delivery;
use captured_delivery::{captured_delivery_repo_path, captured_delivery_was_observed};
mod board_summary;
pub(crate) use board_summary::board_work_summary_conn;
#[cfg(test)]
pub(crate) use board_summary::board_work_summary_sql;
mod campaign_restamp;
mod campaign_retry;
pub(crate) mod campaign_view;
pub(crate) mod dispatch_discard;
use dispatch_discard::{dispatch_budget_offsets_tx, DISCARDED};
mod dispatch_reads;
#[cfg(feature = "test-support")]
pub use dispatch_reads::{
    dispatch_intent_decodes_on_this_thread, work_item_decodes_on_this_thread,
};
pub use dispatch_reads::{
    CampaignSiblingDeclaration, DispatchReconcileIntent, DispatchRetryHeader, DispatchTaskStatus,
};
mod execution_origins;
pub(crate) use execution_origins::backfill_work_execution_origins;
mod owner_notices;
use owner_notices::{
    ensure_awaiting_verification_wake_tx, ensure_spec_owner_notice_tx, spec_owner_notice_exists,
};
mod commit_map_restamp;
mod score_correction;
mod settlement_corrector;
pub use commit_map_restamp::{CommitMapRestampCandidate, CommitMapRestampStamp};
use settlement_corrector::SettlementCorrector;
mod spec_close;
mod spec_mint;
mod spec_state;
mod unsettled;
pub use campaign_restamp::*;
pub use spec_close::SpecPartialClosePlan;
use spec_close::{settle_closable_spec_graph_tx, CheckedSavedWork};
pub(crate) use spec_state::operational_spec_notice_current;
use spec_state::spec_graph_state_conn;
#[cfg(test)]
pub(crate) use unsettled::unsettled_executions_sql_variants;
pub(crate) use unsettled::BoardReviewCache;
pub use unsettled::{BoardReviewContext, BoardReviewExecution, BoardReviewPage};

pub(crate) fn work_item_for_execution_conn(
    conn: &Connection,
    background_task_id: &str,
) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT work_item_id FROM work_item_executions
         WHERE background_task_id = ?1 AND adoption_state IS NULL
         ORDER BY created_at, id LIMIT 1",
        params![background_task_id],
        |row| row.get(0),
    )
    .optional()
}

/// Only recorded infrastructure codes qualify for owner rearm. Do not search
/// arbitrary worker prose: mentioning an outage is not an infrastructure failure.
fn infrastructure_rearm_reason(reason: &str) -> Option<&'static str> {
    let reason = reason.trim();
    let reason = [
        "initial_prompt_failed: ",
        "prompt_delivery_refused: ",
        "session_error: ",
    ]
    .iter()
    .find_map(|prefix| reason.strip_prefix(prefix))
    .unwrap_or(reason);
    let code = reason.split_once(':').map_or(reason, |(code, _)| code);
    match code {
        "plan_unavailable" => Some("plan_unavailable"),
        "plans_unadvertised" => Some("plans_unadvertised"),
        "fetch_unavailable" => Some("fetch_unavailable"),
        "broca_unreachable" => Some("broca_unreachable"),
        "runner_unreachable" => Some("runner_unreachable"),
        "host_unreachable" => Some("host_unreachable"),
        "provider_unavailable" => Some("provider_unavailable"),
        "broca_provider_outage" => Some("broca_provider_outage"),
        "provider_unreadable" => Some("provider_unreadable"),
        // Broca could not read a live session's history for hours: an
        // infrastructure fault, and the task branch holds the work.
        "broca_history_unreachable" => Some("broca_history_unreachable"),
        "host_crash" => Some("host_crash"),
        "crashed" => Some("crashed"),
        "scope_owner_mismatch" => Some("scope_owner_mismatch"),
        _ => match reason {
            "create_failed: host unreachable"
            | "session creation did not complete (host unreachable, reconcile gave up)" => Some("host_unreachable"),
            "session vanished without assistant output (crashed)" => Some("crashed"),
            "the session's provider was continuously unreadable past the deadline"
            | "the session's provider was continuously unreadable past the deadline: no live host served the session's directory for 4 hours" => Some("provider_unreadable"),
            _ => None,
        },
    }
}

fn infrastructure_failed_slice(
    connection: &rusqlite::Connection,
    item_id: &str,
) -> rusqlite::Result<bool> {
    let latest = connection
        .query_row(
            "SELECT d.state,d.failure_reason,t.task_state,t.last_error,t.terminal_reason
         FROM work_dispatch_intent d JOIN work_items wi ON wi.id=d.item_id
         LEFT JOIN manager_task t ON t.background_task_id=d.bg_task_id
         WHERE wi.id=?1 AND wi.status IN ('open','in_progress','blocked','cancelled')
           AND d.campaign_revision=wi.campaign_revision AND d.superseded_at IS NULL
         ORDER BY d.ordinal DESC LIMIT 1",
            params![item_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                ))
            },
        )
        .optional()?;
    Ok(
        latest.is_some_and(|(state, failure, task_state, error, terminal)| {
            infrastructure_failure_rearmable(
                &state,
                failure.as_deref(),
                task_state.as_deref(),
                error.as_deref(),
                terminal.as_deref(),
            )
        }),
    )
}

fn infrastructure_failure_rearmable(
    state: &str,
    failure: Option<&str>,
    task_state: Option<&str>,
    error: Option<&str>,
    terminal: Option<&str>,
) -> bool {
    let terminal_task = matches!(task_state, Some("error" | "interrupt" | "cancelled"));
    // A refused follow-up can fail an execution after its earlier dispatch
    // settled. The current execution's error then supersedes the old era's
    // failure reason; a pending or live execution must never qualify.
    let reason = if terminal_task {
        error.or(terminal).or(failure)
    } else {
        failure
    };
    ((state == "failed" && (terminal_task || task_state.is_none()))
        || (matches!(state, "launched" | "settled") && terminal_task))
        && reason.and_then(infrastructure_rearm_reason).is_some()
}

/// Whether a live slice may re-arm off its latest execution: that execution
/// is terminal in `error` or `interrupt` and captured no delivery. The rule
/// is structural — it never reads the failure text, so a runner that words
/// its error differently still qualifies. A rejected delivery
/// (`delivery_rejected`) is reviewed output, not a poisoned session, so it
/// never qualifies. Superseded attempts belong to a retired era and never
/// qualify. (Infrastructure-classified failures can satisfy this rule but
/// are re-armed without a continuation, so their successors still start
/// fresh; see the re-arm below.)
fn failed_execution_rearmable_conn(
    connection: &rusqlite::Connection,
    item_id: &str,
    revision: i64,
) -> rusqlite::Result<bool> {
    let latest: Option<(String, Option<String>, String)> = connection
        .query_row(
            "SELECT state,failure_reason,bg_task_id FROM work_dispatch_intent
             WHERE item_id=?1 AND campaign_revision=?2 AND superseded_at IS NULL
             ORDER BY ordinal DESC LIMIT 1",
            params![item_id, revision],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((state, failure_reason, bg_task_id)) = latest else {
        return Ok(false);
    };
    if state != DispatchIntentState::Failed.as_str()
        && state != DispatchIntentState::Launched.as_str()
    {
        return Ok(false);
    }
    if failure_reason.as_deref() == Some("delivery_rejected") {
        return Ok(false);
    }
    // The execution itself must be terminally failed: any other task state
    // still has a live or delivered worker behind it.
    let terminal: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM manager_task
                        WHERE background_task_id=?1
                          AND COALESCE(task_state,status_snapshot) IN ('error','interrupt'))",
        params![bg_task_id],
        |row| row.get(0),
    )?;
    if !terminal {
        return Ok(false);
    }
    // No snapshotted result means no delivery to review: a failed attempt
    // that captured output stays on the settlement path, not this one.
    connection.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM manager_task_result WHERE background_task_id=?1)",
        params![bg_task_id],
        |row| row.get(0),
    )
}

/// The current era's checked base and drift, without the frozen worker brief.
pub fn spec_dispatch_check_view(item: &WorkItemRecord) -> Option<serde_json::Value> {
    let metadata: serde_json::Value = serde_json::from_str(item.description.as_deref()?).ok()?;
    let check = metadata.get("dispatch_check")?;
    (check["rearm_at"] == serde_json::json!(item.rearm_at)).then(|| {
        serde_json::json!({
            "base": check["base"], "offending": check.get("offending"),
        })
    })
}

/// Query-time state for a minted spec graph. This is deliberately not persisted:
/// the state is a projection of the current leaf rows, so a human stamp or a
/// newly opened implementation leaf is visible immediately without a migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpecGraphState {
    DispatchPending,
    AwaitingVerification,
    /// No leaf can run, and a cancelled slice stopped on exhausted attempts or
    /// an infrastructure failure: the campaign waits for its owner to re-arm or
    /// cancel that slice.
    AwaitingOwnerRearm,
    Closable,
}

impl SpecGraphState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DispatchPending => "dispatch_pending",
            Self::AwaitingVerification => "awaiting_verification",
            Self::AwaitingOwnerRearm => "awaiting_owner_rearm",
            Self::Closable => "closable",
        }
    }
}

/// One verification leaf that is currently open. `merged_ref` is the recorded
/// merge ref from its implementation leaf when available; it is the ref a
/// human must supply to `work(action="stamp")`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecVerificationLeaf {
    pub id: String,
    pub merged_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecGraphProjection {
    pub state: SpecGraphState,
    pub verify_leaves: Vec<SpecVerificationLeaf>,
}

/// The newest campaign revision and descendants not assigned to a campaign,
/// loaded together so rendering a larger graph does not acquire more store reads.
pub struct CampaignViewSnapshot {
    pub items: Vec<CampaignWorkItem>,
    pub rows: Vec<CampaignViewItem>,
}

pub struct CampaignViewItem {
    pub item: WorkItemRecord,
    pub legacy_parent_only: bool,
    pub blocked_on: Vec<String>,
    /// Only task fields used by the campaign renderer are populated.
    pub newest_execution: Option<(String, Option<ManagerTaskRecord>)>,
    pub strike_cancelled: bool,
    pub infrastructure_failed: bool,
    pub failed_execution_rearmable: bool,
    pub settlement: Option<SettleWorkItemOutcome>,
    pub verification: Option<SpecVerificationLeaf>,
}

// Keep the same membership as list_campaign_items plus list_legacy_campaign_children:
// newest campaign revision first, then only descendants with no campaign ownership.
// Seek by parent so each step visits its own children, not every standalone item.
pub(crate) const CAMPAIGN_VIEW_SCOPE_SQL: &str = "WITH RECURSIVE attached(id) AS (
       SELECT id FROM work_items WHERE campaign_id=?1
         AND campaign_revision=(SELECT MAX(campaign_revision) FROM work_items WHERE campaign_id=?1)
       UNION
       SELECT child.id FROM work_items child INDEXED BY work_items_parent_idx
         JOIN attached p ON child.parent_id=p.id
         WHERE child.campaign_id IS NULL
     )";

/// The closure `cancel_campaign_item_closure` walked: the members it cancelled and the
/// members that were already `done` or `cancelled` when it ran, each sorted by id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CampaignItemCancellation {
    pub cancelled: Vec<String>,
    pub already_terminal: Vec<String>,
}

/// One candidate returned by the campaign-local alias projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkAliasCandidate {
    pub campaign_id: String,
    pub campaign_revision: i64,
    pub role: String,
    pub work_item_id: String,
    pub epic_title: String,
}

/// An execution whose delivery can change an in-progress campaign item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchDeliveryRepair {
    pub work_item_id: String,
    pub background_task_id: String,
    pub rejected: bool,
    pub notes: Option<String>,
}

// Keep the read-side candidate filter identical to the settlement fence. The
// write still checks this predicate again: a task can change after the read.
const DISPATCH_ACCEPTED_TASK_SQL: &str = "task.finalized_at IS NOT NULL
    AND task.task_state='completed' AND task.status_snapshot='completed'
    AND NOT EXISTS (SELECT 1 FROM manager_task_evaluation e
      WHERE e.background_task_id=task.background_task_id AND e.outcome IN ('rejected','discarded'))
    AND NOT EXISTS (SELECT 1 FROM work_dispatch_intent i
      WHERE i.bg_task_id=task.background_task_id AND i.superseded_at IS NOT NULL)";

const UNSETTLED_DISPATCH_INTENTS_SQL: &str = "SELECT * FROM work_dispatch_intent
    WHERE campaign_id=?1 AND state IN ('pending','launched')
      AND superseded_at IS NULL ORDER BY created_at,intent_id";

/// A terminal execution that still needs operator settlement. This carries only
/// the newest result text plus its declaration count so the list projection can
/// identify a revised delivery without loading the full manager task row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsettledWorkExecution {
    pub work_item_id: String,
    pub background_task_id: String,
    pub task_state: String,
    pub session_id: Option<String>,
    pub completed_at: Option<i64>,
    pub finalized_at: Option<i64>,
    pub terminal_at: i64,
    pub work_item_created_at: i64,
    pub terminal_reason: Option<String>,
    pub worktree_json: Option<String>,
    /// Whether a result was ever snapshotted for this task. The only durable proof
    /// that the worker produced something to review: a worker whose harness refuses
    /// at boot still binds a session and still terminalizes, so neither a session id
    /// nor a terminal state distinguishes delivery from a dead launch.
    pub has_result: bool,
    pub latest_result_text: Option<String>,
    pub declaration_count: i64,
    /// The ordinal settlement will fence against: the live dispatch intent's, with
    /// superseded strike rows excluded, exactly as `execution_generation` and
    /// `settlement_context` resolve it. `None` for ordinary non-dispatch work,
    /// which has no dispatch ordinal at all and must not be given a fabricated
    /// one. Carried here because every review projection needs it and the two
    /// that invented `1` were wrong for any second dispatch.
    pub settlement_generation: Option<i64>,
    pub follow_up_failure: Option<String>,
}

/// The owner and dependents of one unsettled execution, for readers that nudge
/// the head who must settle it. The owning head is the session that launched
/// the background task; its agent is resolved by the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsettledWorkContext {
    pub title: String,
    pub campaign_id: Option<String>,
    pub parent_session_id: Option<String>,
    /// Campaign items with a `blocks` edge from this item that are neither done
    /// nor cancelled, as `(item_id, title)` ordered by item id. A cancelled
    /// dependent no longer waits; a done one has already moved past the edge.
    pub blocks: Vec<(String, String)>,
    /// Pending slices released by settling this slice, including transitive
    /// followers whose other dependencies are already done or released with it.
    pub unblocks: usize,
    /// At most four campaign-local aliases, ordered lexically.
    pub unblocks_aliases: Vec<String>,
}

/// Maximum number of stale work executions normalized in one recovery pass.
///
/// The manager cadence runs this pass repeatedly, so a fixed batch repairs an
/// incident backlog without turning one tick into an unbounded write transaction.
pub const WORK_EXECUTION_RECONCILE_LIMIT: usize = 32;

/// A delivery that has not advanced its manager row for this long is no longer a
/// live completion race. The settlement path still refuses a recent running row,
/// even when a result has already been captured.
const CAPTURED_DELIVERY_STALE_AFTER_MS: i64 = 5 * 60 * 1000;

pub const LIST_WORK_ITEMS_SQL: &str =
    "SELECT * FROM work_items INDEXED BY work_items_created_at_idx ORDER BY created_at";
pub const LIST_WORK_ITEMS_BY_STATUS_SQL: &str =
    "SELECT * FROM work_items INDEXED BY work_items_status_idx WHERE status = ?1 ORDER BY created_at";
pub const LIST_CHILD_WORK_ITEMS_SQL: &str =
    "SELECT * FROM work_items INDEXED BY work_items_parent_created_at_idx WHERE parent_id = ?1 ORDER BY created_at";

/// The board scope is keyed by the owning session, not by the full work table.
/// Claimed items render directly; a parent epic renders only
/// while one of that session's claimed or created children is live.
pub const BOARD_WORK_ITEMS_SQL: &str =
    "SELECT wi.* FROM work_items AS wi INDEXED BY work_items_claimed_scope_idx
      WHERE wi.claimed_by = ?1
     UNION
     SELECT epic.*
       FROM work_items AS child INDEXED BY work_items_claimed_scope_idx
       JOIN work_items AS epic ON epic.id = child.parent_id
      WHERE child.claimed_by = ?1
        AND child.status NOT IN ('done','cancelled')
        AND epic.type = 'epic'
     UNION
     SELECT epic.*
       FROM work_items AS child INDEXED BY work_items_created_scope_idx
       JOIN work_items AS epic ON epic.id = child.parent_id
      WHERE child.created_by = ?1
        AND child.status NOT IN ('done','cancelled')
        AND epic.type = 'epic'";

pub(crate) const WORK_LANE_RECENCY_COUNT: usize = 5;

// UNION orders candidates by id. Keep that tie-break when terminal timestamps
// match, as the stable in-memory recency sort did before filtering in SQL.
pub(crate) static BOARD_VISIBLE_WORK_ITEMS_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| {
        format!("WITH candidates AS ({BOARD_WORK_ITEMS_SQL}), recent AS (
        SELECT id FROM candidates WHERE status IN ('done','cancelled')
        ORDER BY coalesce(completed_at,updated_at) DESC,id LIMIT {WORK_LANE_RECENCY_COUNT}
    ) SELECT * FROM candidates WHERE status NOT IN ('done','cancelled') OR id IN (SELECT id FROM recent)
    ORDER BY id")
    });

pub(crate) fn board_work_items_conn(
    conn: &Connection,
    session: &str,
    include_retired: bool,
) -> rusqlite::Result<Vec<WorkItemRecord>> {
    let sql = if include_retired {
        BOARD_WORK_ITEMS_SQL
    } else {
        &BOARD_VISIBLE_WORK_ITEMS_SQL
    };
    conn.prepare(sql)?
        .query_map(params![session], row_to_item)?
        .collect()
}

pub(crate) fn work_ready_conn(conn: &Connection, item_id: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM work_items wi WHERE wi.id=?1 AND {READY_PREDICATE})"),
        params![item_id],
        |row| row.get(0),
    )
}

const UNSETTLED_EXECUTION_PREDICATE: &str = "
    x.terminal_state IS NULL AND x.adoption_state IS NULL
    AND wi.status NOT IN ('done','cancelled')
    AND COALESCE(t.task_state,t.status_snapshot) IN
        ('completed','error','cancelled','interrupt')
    AND (t.finalized_at IS NULL OR NOT EXISTS (
        SELECT 1 FROM manager_task_evaluation e WHERE e.background_task_id=t.background_task_id))";

pub(crate) fn work_item_delivery_wait_terminal_at_conn(
    conn: &Connection,
    item_id: &str,
) -> rusqlite::Result<Option<i64>> {
    // A captured delivery ends an item wait so its owner can review it, but an
    // earlier attempt cannot end the wait while a successor is queued or running.
    conn.query_row(
        &format!(
            "SELECT MAX(r.snapshotted_at)
             FROM work_items wi
             JOIN work_item_executions x ON x.work_item_id=wi.id
             JOIN manager_task t ON t.background_task_id=x.background_task_id
             JOIN manager_task_result r ON r.background_task_id=t.background_task_id
             WHERE wi.id=?1 AND {UNSETTLED_EXECUTION_PREDICATE}
               AND t.finalized_at IS NULL
               AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created)
               AND NOT EXISTS (
                   SELECT 1 FROM work_item_executions active
                   LEFT JOIN manager_task task ON task.background_task_id=active.background_task_id
                   WHERE active.work_item_id=wi.id
                     AND active.terminal_state IS NULL AND active.adoption_state IS NULL
                     AND COALESCE(task.task_state,task.status_snapshot,'pending')
                         NOT IN ('completed','error','cancelled','interrupt'))
               AND NOT EXISTS (
                   SELECT 1 FROM work_dispatch_intent dispatch
                   LEFT JOIN manager_task task ON task.background_task_id=dispatch.bg_task_id
                   WHERE dispatch.item_id=wi.id AND dispatch.superseded_at IS NULL
                     AND dispatch.state IN ('pending','launched')
                     AND COALESCE(task.task_state,task.status_snapshot,'pending')
                         NOT IN ('completed','error','cancelled','interrupt'))"
        ),
        params![item_id],
        |row| row.get(0),
    )
}

// Bound unsettled executions by directory or consult ownership before looking
// up work. CROSS JOIN checks execution state before reading wide work rows
// and keeps parent lookups keyed by candidate id. Include undisplayed work:
// task finalization can still change the board's awaiting-settlement summary.
pub(crate) const BOARD_SUMMARY_WORK_SQL: &str = "
    WITH candidates(id) AS (
        SELECT wi.id FROM work_items wi WHERE wi.status='in_progress' AND wi.type IN ('task','decision') AND (
            (wi.parent_id IS NULL AND wi.campaign_id IS NULL AND (
                EXISTS (SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id AND x.adoption_state IS NULL AND x.origin_directory=?1)
                OR (wi.origin_directory=?1 AND NOT EXISTS (SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id))))
            OR (wi.campaign_role GLOB 's[0-9]*' AND wi.campaign_role NOT LIKE '%v'
                AND EXISTS (SELECT 1 FROM consult c WHERE c.consult_id=wi.campaign_id AND c.caller_directory=?1)))
        UNION SELECT wi.id FROM (
            SELECT work_item_id AS id FROM work_item_executions INDEXED BY board_version_unsettled_directory_idx
                WHERE origin_directory=?1 AND terminal_state IS NULL AND adoption_state IS NULL
            UNION SELECT wi.id FROM consult c JOIN work_items wi ON wi.campaign_id=c.consult_id
                WHERE c.caller_directory=?1
        ) scoped CROSS JOIN work_item_executions x INDEXED BY work_item_executions_reviewable_idx ON x.work_item_id=scoped.id
            CROSS JOIN work_items wi ON wi.id=scoped.id
            WHERE x.terminal_state IS NULL AND x.adoption_state IS NULL
            AND wi.status NOT IN ('done','cancelled')
            AND CASE WHEN wi.campaign_id IS NULL THEN x.origin_directory=?1
                ELSE EXISTS (SELECT 1 FROM consult c WHERE c.consult_id=wi.campaign_id AND c.caller_directory=?1) END
    ) SELECT id FROM candidates
    UNION SELECT wi.parent_id FROM candidates c CROSS JOIN work_items wi ON wi.id=c.id
        WHERE wi.campaign_role GLOB 's[0-9]*' AND wi.parent_id IS NOT NULL";

/// Older completions may have used legacy notice IDs or had their notices pruned.
/// Replaying them would send obsolete completions to their parents again.
pub const FINALIZED_NOTICE_REPAIR_WINDOW_MS: i64 = 48 * 60 * 60 * 1000;

/// Parameters: stale-delivery cutoff, batch limit, task ID cursor, earliest repairable finalization.
pub const STRANDED_EXECUTION_CANDIDATES_SQL: &str =
    include_str!("stranded_execution_candidates.sql");

pub const LIST_UNREVIEWED_DELIVERIES_SQL: &str = "
WITH candidates AS MATERIALIZED (
  SELECT item.id AS item_id,
         item.title AS title,
         task.background_task_id AS task_id,
         task.session_id AS session_id,
         task.worktree_json AS worktree_json,
         MAX(
           CASE WHEN instr(COALESCE(task.terminal_reason,''),'completed_with_delivery') > 0
                THEN COALESCE(task.completed_at,task.time_updated) ELSE -1 END,
           COALESCE((
             SELECT MAX(result.snapshotted_at)
             FROM manager_task_result AS result INDEXED BY manager_task_result_newest_declaration_idx
             WHERE result.background_task_id=task.background_task_id
               AND result.snapshotted_at>=COALESCE(task.started_at,task.time_created)
               AND instr(result.result_text,'<alfonso_background_result>') > 0
               AND instr(result.result_text,'</alfonso_background_result>') > 0
               AND CASE WHEN json_valid(trim(substr(
                     result.result_text,
                     instr(result.result_text,'<alfonso_background_result>') + length('<alfonso_background_result>'),
                     instr(result.result_text,'</alfonso_background_result>')
                       - instr(result.result_text,'<alfonso_background_result>')
                       - length('<alfonso_background_result>')
                   )))
                   THEN json_extract(trim(substr(
                     result.result_text,
                     instr(result.result_text,'<alfonso_background_result>') + length('<alfonso_background_result>'),
                     instr(result.result_text,'</alfonso_background_result>')
                       - instr(result.result_text,'<alfonso_background_result>')
                       - length('<alfonso_background_result>')
                   )), '$.status')='completed'
                   ELSE 0 END
           ),-1),
           COALESCE((
             SELECT MAX(snapshot.built_at_ms)
             FROM delivery_snapshot AS snapshot
             WHERE snapshot.work_item_id=execution.work_item_id
               AND snapshot.execution_generation=COALESCE(intent.ordinal,1)
               AND snapshot.built_at_ms>=execution.created_at
               AND snapshot.built_at_ms>=COALESCE(task.started_at,task.time_created)
           ),-1)
         ) AS delivered_at,
         -- A failed run can leave commits on its task branch without declaring a delivery.
         -- It still awaits review: the runtime keeps the row only when that branch holds
         -- unmerged commits, and drops it otherwise.
         CASE WHEN COALESCE(task.task_state,task.status_snapshot) IN ('error','interrupt')
              THEN COALESCE(task.completed_at,task.time_updated) ELSE -1 END AS failed_at
  FROM work_item_executions AS execution INDEXED BY work_item_executions_reviewable_idx
  JOIN work_items AS item ON item.id=execution.work_item_id
  JOIN manager_task AS task ON task.background_task_id=execution.background_task_id
  LEFT JOIN work_dispatch_intent AS intent ON intent.bg_task_id=execution.background_task_id
  WHERE execution.terminal_state IS NULL
    AND execution.adoption_state IS NULL
    AND item.status NOT IN ('done','cancelled')
    AND task.finalized_at IS NULL
    AND COALESCE(task.task_state,task.status_snapshot) IN
        ('completed','error','cancelled','interrupt')
    AND CASE WHEN item.campaign_id IS NULL
      THEN execution.origin_directory=?1
      ELSE EXISTS (
        SELECT 1 FROM consult AS owner
        WHERE owner.consult_id=item.campaign_id AND owner.caller_directory=?1
      )
    END
    AND NOT EXISTS (
      SELECT 1 FROM work_item_executions AS newer INDEXED BY work_item_executions_item_idx
      WHERE newer.work_item_id=execution.work_item_id
        AND newer.adoption_state IS NULL
        AND (newer.created_at>execution.created_at
          OR (newer.created_at=execution.created_at AND newer.id>execution.id))
    )
)
SELECT candidate.item_id,
       candidate.title,
       MAX(candidate.delivered_at,candidate.failed_at) AS review_at,
       MAX(?3-MAX(candidate.delivered_at,candidate.failed_at),0) AS age_ms,
       candidate.worktree_json,
       candidate.delivered_at<0 AS failed_undeclared
FROM candidates AS candidate
WHERE MAX(candidate.delivered_at,candidate.failed_at)>=0
  AND MAX(candidate.delivered_at,candidate.failed_at)<=?3-MAX(?2,0)
  AND NOT EXISTS (
    SELECT 1 FROM effect_intent AS prompt INDEXED BY effect_intent_target_type_status_idx
    WHERE prompt.target_session=candidate.session_id
      AND prompt.task_id=candidate.task_id
      AND prompt.effect_type='prompt_session'
      AND prompt.created_at>MAX(candidate.delivered_at,candidate.failed_at)
  )
ORDER BY review_at,candidate.item_id";

// A work item is ready when it is open, unclaimed, every `blocks`-blocker is done,
// and NONE of its ancestors are cancelled. The outer row MUST be aliased `wi`:
// the subqueries select from `work_items` themselves, and an unaliased outer
// reference would be shadowed by the inner aliased instance. SQLite binds a bare
// table name to the nearest scope, so the outer row must stay aliased `wi`.
pub(crate) const READY_PREDICATE: &str = "
  wi.status = 'open' AND wi.claimed_by IS NULL
  AND NOT EXISTS (
    SELECT 1 FROM work_item_deps d JOIN work_items b ON b.id = d.from_id
    WHERE d.to_id = wi.id AND d.type = 'blocks' AND b.status != 'done'
  )
  AND NOT EXISTS (
    WITH RECURSIVE ancestors(id) AS (
      SELECT wi.parent_id
      UNION
      SELECT p.parent_id
      FROM work_items p
      JOIN ancestors a ON p.id = a.id
    )
    SELECT 1
    FROM ancestors
    JOIN work_items p ON p.id = ancestors.id
    WHERE p.status = 'cancelled'
  )
";

fn campaign_ready_sql() -> String {
    format!(
        "SELECT wi.* FROM work_items wi
         WHERE wi.campaign_id=?1 AND wi.campaign_revision=?2
           AND {READY_PREDICATE}
         ORDER BY wi.created_at"
    )
}

fn err(e: impl std::fmt::Display) -> WorkGraphStoreError {
    WorkGraphStoreError(e.to_string())
}

/// The reason text that ends an `ExecutionNotDelivering` message. `decode`
/// matches the message's whole shape, so changing this text keeps both in step.
const EXECUTION_NOT_DELIVERING_REASON: &str = "it declared no completed work, and core recorded no commits past its base for its current run. Settle the work item itself to use the execution that delivered; work show names it.";

/// A named work-graph refusal: the request was understood and refused, so the
/// caller gets a caller-error reply code rather than a store failure.
///
/// A closure run on the shared connection can only return a
/// `rusqlite::Error`, so a refusal raised inside a transaction travels as
/// `rusqlite::Error::InvalidParameterName` carrying the exact text below (the
/// same carrier [`crate::StoreRefusal`] and [`crate::StoreFailure`] use). Raise sites build
/// that carrier with [`Self::error`]; sites that refuse without touching the
/// database build the bare text with [`Self::direct`]. Dispatch decodes with
/// [`Self::decode`], which matches exact shapes only: a database failure that
/// merely mentions a word such as "dispatch" never decodes as a refusal.
/// Existing refusal spellings retain their wire text; new refusals name a
/// domain code rather than surfacing as storage failures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkGraphRefusal {
    /// A follow-up created under an approved campaign graph must be minted.
    CampaignParentRequiresMint(String),
    /// Discard refused: the item is not an unclaimed standalone leaf.
    UnexecutedDiscardRefused(String),
    /// A dependency edge would close a cycle.
    DependencyCycle,
    /// No work item has this id.
    UnknownWorkItem(String),
    /// No background task has this id.
    UnknownBackgroundTask(String),
    /// The named historical execution has no captured delivery evidence.
    ExecutionNotDelivering {
        execution_id: String,
        item_id: String,
    },
    /// No dispatch intent has this id.
    UnknownDispatchIntent(String),
    /// The launch-refusal streak names an intent that is not pending.
    PendingDispatchIntentUnavailable(String),
    /// Campaign items are driven by dispatch and settlement, not direct writes.
    CampaignOwned(String),
    /// A caller-supplied settlement generation lost a compare-and-swap.
    SettlementGenerationConflict(String),
    /// The epic still has open leaves.
    CloseEpicBlocked(String),
    /// A recorded dispatch payload no longer hashes to the launch payload.
    DispatchPayloadCorruption(String),
    /// The launch payload names a different background task than the intent.
    DispatchPayloadTaskMismatch(String),
    /// A replayed mint names a campaign and revision whose payload differs.
    MintPayloadCorruption(String),
    /// The same waiver was listed twice.
    DuplicateCancellationWaiver,
    /// A waiver names a leaf that is not cancelled.
    InvalidCancellationWaiver(String),
    /// A waiver names an id outside the epic.
    WaiverOutsideEpic(String),
    /// A verifier leaf cannot launch without its recorded merged ref.
    RequiresMergedRef(String),
    /// The stamp target is not a campaign verifier leaf.
    StampMergedNotVerifier(String),
    /// The verifier inventory for this campaign is spent.
    EnvelopeExhausted,
    /// The item is not a ready campaign task that dispatch may claim.
    DispatchItemNotReady(String),
    /// Only a campaign-owned task can back a dispatch intent.
    DispatchRequiresCampaignTask(String),
    /// The intent's revision does not match the campaign revision.
    DispatchRevisionMismatch,
    /// The intent ordinal is outside the retry window.
    DispatchOrdinalRange(String),
    /// The frozen dispatch check changed while it was pinned.
    DispatchCheckEraChanged,
    /// The frozen dispatch check changed before the refresh arrived.
    DispatchCheckChanged,
    /// The unmatched answer the reask retires is already gone.
    DispatchCheckReaskLost,
    /// A reask names an answer the check never recorded.
    InvalidDispatchCheckReask,
    /// Ordinal 2+ needs a recorded preceding attempt.
    MissingPrecedingDispatchAttempt(String),
    /// A retry needs the preceding attempt to be failed.
    PrecedingDispatchNotFailed(String),
    /// A dispatch intent row carries an unknown state.
    InvalidWorkDispatchState(String),
    /// A mint slice needs a title and acceptance criteria.
    SliceRequiresTitleAndCriteria(String),
    /// The epic left the dispatch/close phase before it could close.
    CloseEpicPhase(String),
    /// A dispatch intent has no epic parent.
    DispatchItemHasNoEpicParent(String),
    /// A mint names a campaign id outside the work identity.
    InvalidCampaignId,
    /// A mint names an empty revision, title, or spec reference.
    InvalidMintGraphHeader,
    /// A mint names no slices.
    MintGraphRequiresSlice,
}

impl WorkGraphRefusal {
    /// The refusal as the error a transaction closure returns.
    pub fn error(self) -> rusqlite::Error {
        rusqlite::Error::InvalidParameterName(self.text())
    }

    /// The refusal as a store error built without touching the database.
    pub fn direct(self) -> WorkGraphStoreError {
        WorkGraphStoreError(self.text())
    }

    /// The exact text this refusal has always been raised with.
    pub fn text(&self) -> String {
        match self {
            Self::CampaignParentRequiresMint(suffix) => {
                format!("campaign_parent_requires_mint:{suffix}")
            }
            Self::UnexecutedDiscardRefused(suffix) => {
                format!("unexecuted_discard_refused:{suffix}")
            }
            Self::DependencyCycle => "dependency cycle".to_owned(),
            Self::UnknownWorkItem(item_id) => format!("unknown work item {item_id}"),
            Self::UnknownBackgroundTask(task_id) => {
                format!("unknown background task {task_id}")
            }
            Self::ExecutionNotDelivering { execution_id, item_id } => {
                format!(
                    "execution {execution_id} has nothing to settle for work item {item_id}: {EXECUTION_NOT_DELIVERING_REASON}"
                )
            }
            Self::UnknownDispatchIntent(intent_id) => {
                format!("unknown dispatch intent {intent_id}")
            }
            Self::PendingDispatchIntentUnavailable(intent_id) => {
                format!("pending dispatch intent {intent_id} is unavailable")
            }
            Self::CampaignOwned(suffix) => format!("campaign_owned:{suffix}"),
            Self::SettlementGenerationConflict(suffix) => {
                format!("settlement execution generation conflict{suffix}")
            }
            Self::CloseEpicBlocked(suffix) => format!("close_epic blocked by {suffix}"),
            Self::DispatchPayloadCorruption(intent_id) => {
                format!("dispatch payload corruption for {intent_id}")
            }
            Self::DispatchPayloadTaskMismatch(intent_id) => {
                format!("dispatch payload task id differs from {intent_id}")
            }
            Self::MintPayloadCorruption(suffix) => {
                format!("mint payload corruption for {suffix}")
            }
            Self::DuplicateCancellationWaiver => "duplicate cancellation waiver".to_owned(),
            Self::InvalidCancellationWaiver(waiver) => {
                format!("invalid cancellation waiver {waiver}")
            }
            Self::WaiverOutsideEpic(waiver) => format!("waiver outside epic {waiver}"),
            Self::RequiresMergedRef(item_id) => format!("requires_merged_ref:{item_id}"),
            Self::StampMergedNotVerifier(item_id) => format!(
                "stamp_merged refused {item_id}: not a campaign verifier leaf (unknown id or requires_merged_ref=0)"
            ),
            Self::EnvelopeExhausted => "envelope_exhausted".to_owned(),
            Self::DispatchItemNotReady(item_id) => {
                format!("dispatch item is not ready: {item_id}")
            }
            Self::DispatchRequiresCampaignTask(item_id) => {
                format!("dispatch requires a campaign-owned task {item_id}")
            }
            Self::DispatchRevisionMismatch => "dispatch revision mismatch".to_owned(),
            Self::DispatchOrdinalRange(suffix) => {
                format!("dispatch ordinal must be between {suffix}")
            }
            Self::DispatchCheckEraChanged => "dispatch check rearm era changed".to_owned(),
            Self::DispatchCheckChanged => "dispatch check changed before refresh".to_owned(),
            Self::DispatchCheckReaskLost => {
                "dispatch check reask lost the unmatched answer".to_owned()
            }
            Self::InvalidDispatchCheckReask => {
                "invalid dispatch check reask identity".to_owned()
            }
            Self::MissingPrecedingDispatchAttempt(intent_id) => {
                format!("missing preceding dispatch attempt for {intent_id}")
            }
            Self::PrecedingDispatchNotFailed(intent_id) => {
                format!("preceding dispatch attempt is not failed for {intent_id}")
            }
            Self::InvalidWorkDispatchState(state) => {
                format!("invalid work dispatch state {state}")
            }
            Self::SliceRequiresTitleAndCriteria(index) => {
                format!("slice {index} requires a title and acceptance criteria")
            }
            Self::CloseEpicPhase(suffix) => {
                format!("close_epic campaign phase is not dispatch/close: {suffix}")
            }
            Self::DispatchItemHasNoEpicParent(item_id) => {
                format!("dispatch item has no epic parent: {item_id}")
            }
            Self::InvalidCampaignId => "invalid campaign id for work identity".to_owned(),
            Self::InvalidMintGraphHeader => "invalid mint graph header".to_owned(),
            Self::MintGraphRequiresSlice => "mint graph requires at least one slice".to_owned(),
        }
    }

    /// A follow-up created under an approved campaign graph must be minted.
    pub fn campaign_parent_requires_mint(parent: &str) -> Self {
        Self::CampaignParentRequiresMint(format!(
            " parent {parent} belongs to an approved campaign graph; create the follow-up standalone or revise and mint the campaign graph"
        ))
    }

    /// Discard refused: the item is not an unclaimed standalone leaf.
    pub fn unexecuted_discard_refused(item_id: &str) -> Self {
        Self::UnexecutedDiscardRefused(format!(
            " {item_id} must be an unclaimed standalone leaf with no execution history"
        ))
    }

    /// Campaign items are driven by dispatch and settlement: direct claim refused.
    pub fn campaign_owned_claim(campaign_id: &str) -> Self {
        Self::CampaignOwned(format!(
            "{campaign_id}: slices dispatch automatically when ready; inspect readiness with work(action=\"list\", id=\"{campaign_id}\")"
        ))
    }

    /// Campaign items are driven by dispatch and settlement: direct status refused.
    pub fn campaign_owned_status(campaign_id: &str) -> Self {
        Self::CampaignOwned(format!(
            "{campaign_id}: dispatch and settlement control this item's state; inspect readiness with work(action=\"list\", id=\"{campaign_id}\")"
        ))
    }

    /// A caller-supplied settlement generation lost a compare-and-swap.
    pub fn settlement_generation_conflict(expected: &Option<i64>, current: &Option<i64>) -> Self {
        Self::SettlementGenerationConflict(format!(
            ": expected {expected:?}, current {current:?} (omit generation to settle the live execution)"
        ))
    }

    /// The epic still has open leaves.
    pub fn close_epic_blocked(blockers: &[String]) -> Self {
        Self::CloseEpicBlocked(blockers.join(","))
    }

    /// The stamp target is not a campaign verifier leaf.
    pub fn stamp_merged_not_verifier(item_id: &str) -> Self {
        Self::StampMergedNotVerifier(item_id.to_owned())
    }

    /// The wire reply code for this refusal.
    pub fn reply_code(&self) -> &'static str {
        match self {
            Self::CampaignParentRequiresMint(_) => "campaign_parent_requires_mint",
            Self::UnexecutedDiscardRefused(_) => "unexecuted_discard_refused",
            Self::ExecutionNotDelivering { .. } => "execution_not_delivering",
            _ => "invalid_request",
        }
    }

    /// Recovers a refusal from its text: the bare text a direct raise site
    /// built, or the payload after the refusal carrier is stripped. Only
    /// exact shapes match, so a failure that merely mentions one of these
    /// words is not a refusal.
    pub fn decode(text: &str) -> Option<Self> {
        if let Some(rest) = text.strip_prefix("execution ").and_then(|text| {
            text.strip_suffix(EXECUTION_NOT_DELIVERING_REASON)
                .and_then(|text| text.strip_suffix(": "))
        }) {
            if let Some((execution_id, item_id)) =
                rest.split_once(" has nothing to settle for work item ")
            {
                if !execution_id.is_empty() && !item_id.is_empty() {
                    return Some(Self::ExecutionNotDelivering {
                        execution_id: execution_id.into(),
                        item_id: item_id.into(),
                    });
                }
            }
            return None;
        }
        if let Some(suffix) = text.strip_prefix("campaign_parent_requires_mint:") {
            return Some(Self::CampaignParentRequiresMint(suffix.to_owned()));
        }
        if let Some(suffix) = text.strip_prefix("unexecuted_discard_refused:") {
            return Some(Self::UnexecutedDiscardRefused(suffix.to_owned()));
        }
        if text == "dependency cycle" {
            return Some(Self::DependencyCycle);
        }
        if let Some(item_id) = text.strip_prefix("unknown work item ") {
            return Some(Self::UnknownWorkItem(item_id.to_owned()));
        }
        if let Some(task_id) = text.strip_prefix("unknown background task ") {
            return Some(Self::UnknownBackgroundTask(task_id.to_owned()));
        }
        if let Some(intent_id) = text.strip_prefix("unknown dispatch intent ") {
            return Some(Self::UnknownDispatchIntent(intent_id.to_owned()));
        }
        if let Some(rest) = text.strip_prefix("pending dispatch intent ") {
            if let Some(intent_id) = rest.strip_suffix(" is unavailable") {
                if !intent_id.is_empty() {
                    return Some(Self::PendingDispatchIntentUnavailable(intent_id.to_owned()));
                }
            }
            return None;
        }
        if let Some(suffix) = text.strip_prefix("campaign_owned:") {
            return Some(Self::CampaignOwned(suffix.to_owned()));
        }
        if let Some(suffix) = text.strip_prefix("settlement execution generation conflict") {
            return Some(Self::SettlementGenerationConflict(suffix.to_owned()));
        }
        if let Some(suffix) = text.strip_prefix("close_epic blocked by ") {
            return Some(Self::CloseEpicBlocked(suffix.to_owned()));
        }
        if let Some(intent_id) = text.strip_prefix("dispatch payload corruption for ") {
            return Some(Self::DispatchPayloadCorruption(intent_id.to_owned()));
        }
        if let Some(intent_id) = text.strip_prefix("dispatch payload task id differs from ") {
            return Some(Self::DispatchPayloadTaskMismatch(intent_id.to_owned()));
        }
        if let Some(suffix) = text.strip_prefix("mint payload corruption for ") {
            return Some(Self::MintPayloadCorruption(suffix.to_owned()));
        }
        if text == "duplicate cancellation waiver" {
            return Some(Self::DuplicateCancellationWaiver);
        }
        if let Some(waiver) = text.strip_prefix("invalid cancellation waiver ") {
            return Some(Self::InvalidCancellationWaiver(waiver.to_owned()));
        }
        if let Some(waiver) = text.strip_prefix("waiver outside epic ") {
            return Some(Self::WaiverOutsideEpic(waiver.to_owned()));
        }
        if let Some(item_id) = text.strip_prefix("requires_merged_ref:") {
            return Some(Self::RequiresMergedRef(item_id.to_owned()));
        }
        if let Some(rest) = text.strip_prefix("stamp_merged refused ") {
            if let Some((item_id, tail)) = rest.split_once(": ") {
                if !item_id.is_empty()
                    && tail == "not a campaign verifier leaf (unknown id or requires_merged_ref=0)"
                {
                    return Some(Self::StampMergedNotVerifier(item_id.to_owned()));
                }
            }
            return None;
        }
        if text == "envelope_exhausted" {
            return Some(Self::EnvelopeExhausted);
        }
        if let Some(item_id) = text.strip_prefix("dispatch item is not ready: ") {
            return Some(Self::DispatchItemNotReady(item_id.to_owned()));
        }
        if let Some(item_id) = text.strip_prefix("dispatch requires a campaign-owned task ") {
            return Some(Self::DispatchRequiresCampaignTask(item_id.to_owned()));
        }
        if text == "dispatch revision mismatch" {
            return Some(Self::DispatchRevisionMismatch);
        }
        if let Some(suffix) = text.strip_prefix("dispatch ordinal must be between ") {
            return Some(Self::DispatchOrdinalRange(suffix.to_owned()));
        }
        if text == "dispatch check rearm era changed" {
            return Some(Self::DispatchCheckEraChanged);
        }
        if text == "dispatch check changed before refresh" {
            return Some(Self::DispatchCheckChanged);
        }
        if text == "dispatch check reask lost the unmatched answer" {
            return Some(Self::DispatchCheckReaskLost);
        }
        if text == "invalid dispatch check reask identity" {
            return Some(Self::InvalidDispatchCheckReask);
        }
        if let Some(intent_id) = text.strip_prefix("missing preceding dispatch attempt for ") {
            return Some(Self::MissingPrecedingDispatchAttempt(intent_id.to_owned()));
        }
        if let Some(intent_id) = text.strip_prefix("preceding dispatch attempt is not failed for ")
        {
            return Some(Self::PrecedingDispatchNotFailed(intent_id.to_owned()));
        }
        if let Some(state) = text.strip_prefix("invalid work dispatch state ") {
            return Some(Self::InvalidWorkDispatchState(state.to_owned()));
        }
        if let Some(rest) = text.strip_prefix("slice ") {
            if let Some(index) = rest.strip_suffix(" requires a title and acceptance criteria") {
                if !index.is_empty() && index.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Some(Self::SliceRequiresTitleAndCriteria(index.to_owned()));
                }
            }
            return None;
        }
        if let Some(suffix) = text.strip_prefix("close_epic campaign phase is not dispatch/close: ")
        {
            return Some(Self::CloseEpicPhase(suffix.to_owned()));
        }
        if let Some(item_id) = text.strip_prefix("dispatch item has no epic parent: ") {
            return Some(Self::DispatchItemHasNoEpicParent(item_id.to_owned()));
        }
        if text == "invalid campaign id for work identity" {
            return Some(Self::InvalidCampaignId);
        }
        if text == "invalid mint graph header" {
            return Some(Self::InvalidMintGraphHeader);
        }
        if text == "mint graph requires at least one slice" {
            return Some(Self::MintGraphRequiresSlice);
        }
        None
    }
}

fn parse_type(s: &str) -> rusqlite::Result<WorkItemType> {
    WorkItemType::parse(s)
        .ok_or_else(|| rusqlite::Error::InvalidParameterName(format!("bad work item type: {s}")))
}

fn parse_status(s: &str) -> rusqlite::Result<WorkItemStatus> {
    WorkItemStatus::parse(s)
        .ok_or_else(|| rusqlite::Error::InvalidParameterName(format!("bad work item status: {s}")))
}

fn parse_dep_type(s: &str) -> rusqlite::Result<WorkItemDepType> {
    WorkItemDepType::parse(s)
        .ok_or_else(|| rusqlite::Error::InvalidParameterName(format!("bad dep type: {s}")))
}

fn row_to_item(row: &Row<'_>) -> rusqlite::Result<WorkItemRecord> {
    #[cfg(any(test, feature = "test-support"))]
    ITEM_DECODES.with(|n| n.set(n.get() + 1));
    Ok(WorkItemRecord {
        id: row.get("id")?,
        item_type: parse_type(&row.get::<_, String>("type")?)?,
        title: row.get("title")?,
        description: row.get("description")?,
        acceptance_criteria: row.get("acceptance_criteria")?,
        file_fence: row
            .get::<_, Option<String>>("file_fence_json")?
            .map(|raw| {
                serde_json::from_str(&raw).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })
            })
            .transpose()?,
        status: parse_status(&row.get::<_, String>("status")?)?,
        parent_id: row.get("parent_id")?,
        assignee: row.get("assignee")?,
        claimed_by: row.get("claimed_by")?,
        claimed_at: row.get("claimed_at")?,
        created_by: row.get("created_by")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        completed_at: row.get("completed_at")?,
        rearm_at: row.get("rearm_at")?,
        cancellation_reason: row.get("cancellation_reason")?,
        model_pin: row.get("model_pin")?,
        run_defaults: row
            .get::<_, Option<String>>("run_defaults_json")?
            .map(|raw| {
                serde_json::from_str(&raw).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })
            })
            .transpose()?,
    })
}

fn row_to_dep(row: &Row<'_>) -> rusqlite::Result<WorkItemDepRecord> {
    Ok(WorkItemDepRecord {
        id: row.get("id")?,
        from_id: row.get("from_id")?,
        to_id: row.get("to_id")?,
        dep_type: parse_dep_type(&row.get::<_, String>("type")?)?,
        created_at: row.get("created_at")?,
    })
}

const STAMP_CORRECTION_COLUMNS: &str =
    "correction_id,item_id,old_ref,new_ref,reason,restamped_at,corrected_by,merged_with_changes_json,left_out_json,accepted_ref,
     COALESCE((SELECT prior.new_ref IS NOT NULL FROM work_stamp_correction AS prior
         WHERE prior.item_id=work_stamp_correction.item_id AND prior.correction_id<work_stamp_correction.correction_id
         ORDER BY prior.correction_id DESC LIMIT 1),
         (SELECT saga.integrated FROM work_settlement_saga AS saga
          WHERE saga.item_id=work_stamp_correction.item_id AND saga.outcome='settled'
          ORDER BY saga.created_at DESC,saga.rowid DESC LIMIT 1)) AS old_integrated";

fn row_to_stamp_correction(row: &Row<'_>) -> rusqlite::Result<WorkStampCorrection> {
    Ok(WorkStampCorrection {
        correction_id: row.get("correction_id")?,
        item_id: row.get("item_id")?,
        old_ref: row.get("old_ref")?,
        old_integrated: row
            .as_ref()
            .column_index("old_integrated")
            .ok()
            .map(|index| row.get(index))
            .transpose()?
            .flatten(),
        new_ref: row.get("new_ref")?,
        reason: row.get("reason")?,
        restamped_at: row.get("restamped_at")?,
        corrected_by: row.get("corrected_by")?,
        merged_with_changes: row
            .get::<_, Option<String>>("merged_with_changes_json")?
            .map(|raw| {
                serde_json::from_str(&raw)
                    .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))
            })
            .transpose()?,
        left_out: row
            .get::<_, Option<String>>("left_out_json")?
            .map(|raw| {
                serde_json::from_str(&raw)
                    .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))
            })
            .transpose()?,
        accepted_ref: row.get("accepted_ref")?,
    })
}

fn delivery_result_value(result_text: &str) -> Option<serde_json::Value> {
    let open = result_text.rfind("<alfonso_background_result>")?;
    let start = open + "<alfonso_background_result>".len();
    let close = result_text[start..].find("</alfonso_background_result>")?;
    serde_json::from_str(result_text[start..start + close].trim()).ok()
}

fn current_run_provenance(
    connection: &rusqlite::Connection,
    task_id: &str,
) -> rusqlite::Result<Option<String>> {
    let task = connection.query_row(
        "SELECT progress_json,COALESCE(started_at,time_created),worktree_json FROM manager_task WHERE background_task_id=?1",
        params![task_id], |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, i64>(1)?, row.get::<_, Option<String>>(2)?)),
    ).optional()?;
    let Some((progress, run_started_at, worktree)) = task else {
        return Ok(None);
    };
    // Cleanup observes Git facts without declaring worker output. Its tip is
    // authoritative for this run even if the earlier cancellation observation
    // was taken before the runner's final commit landed.
    if let Some(worktree) = worktree
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
        .filter(|value| {
            value["tipRunStartedAt"].as_i64() == Some(run_started_at)
                && value["tipRecordedAt"]
                    .as_i64()
                    .is_some_and(|at| at >= run_started_at)
                && value["tipSha"]
                    .as_str()
                    .is_some_and(|sha| !sha.trim().is_empty())
        })
    {
        let observation = serde_json::json!({
            "status": "cancelled",
            "delivery_source": "system_cleanup",
            "commit_sha": worktree["tipSha"],
            "delivery_observed": worktree["tipSha"] != worktree["baseSha"],
            "artifacts": {
                "repo_path": worktree["repoRoot"],
                "worktree_path": worktree["path"],
                "branch": worktree["branch"],
                "base_sha": worktree["baseSha"],
            },
        });
        return Ok(Some(format!(
            "<alfonso_background_result>{observation}</alfonso_background_result>"
        )));
    }
    if let Some(observation) = progress
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
        .and_then(|value| value.get("cancellationObservation").cloned())
        .filter(|value| {
            value["delivery_source"] == "system_cancellation"
                && value["runStartedAt"].as_i64() == Some(run_started_at)
                && value["snapshotted_at"]
                    .as_i64()
                    .is_some_and(|at| at >= run_started_at)
        })
    {
        return Ok(Some(format!(
            "<alfonso_background_result>{observation}</alfonso_background_result>"
        )));
    }
    connection.query_row(
        "SELECT result_text FROM manager_task_result WHERE background_task_id=?1 AND snapshotted_at>=?2 ORDER BY declaration_ordinal DESC LIMIT 1",
        params![task_id, run_started_at], |row| row.get::<_, Option<String>>(0),
    ).optional().map(Option::flatten)
}

fn manager_state_is_terminal(state: Option<&str>) -> bool {
    matches!(
        state,
        Some("completed" | "error" | "cancelled" | "interrupt")
    )
}

/// The prefix core gives the parent ask it records when a worker stops without a
/// delivery declaration after repeated finalization reminders.
const CONTRACT_STALL_ASK_PREFIX: &str = "contract-stall-";

/// Withdraw an execution's open contract-stall asks once settlement has ended the
/// execution. Each asks the parent whether a worker may continue; after settlement
/// there is no worker left to answer for, and an open ask keeps re-waking the parent
/// with its reminder.
fn withdraw_contract_stall_asks_tx(
    tx: &rusqlite::Transaction<'_>,
    task_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let open_asks = "task_id=?1 AND substr(request_id,1,length(?2))=?2
                     AND consumed_at IS NULL AND canceled_at IS NULL";
    let request_ids = {
        let mut query = tx.prepare(&format!(
            "SELECT request_id FROM ask_requests WHERE {open_asks} ORDER BY request_id"
        ))?;
        let rows = query.query_map(params![task_id, CONTRACT_STALL_ASK_PREFIX], |row| {
            row.get::<_, String>(0)
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    crate::ask::withdraw_asks_conn(tx, &request_ids, now)
}

fn captured_delivery_exists_tx(
    tx: &rusqlite::Transaction<'_>,
    item_id: &str,
    task_id: &str,
    execution_generation: Option<i64>,
) -> rusqlite::Result<bool> {
    let has_result: bool = tx.query_row(
        "SELECT EXISTS(
           SELECT 1 FROM manager_task_result WHERE background_task_id=?1
         )",
        params![task_id],
        |row| row.get(0),
    )?;
    if has_result {
        return Ok(true);
    }

    // A frozen delivery snapshot is the other durable provenance source used when
    // a worktree or branch has already been reaped. It belongs to a generation, so
    // never let one attempt authorize settlement of a later live attempt.
    //
    // The generation alone cannot carry that rule: a rearm restarts dispatch
    // ordinals at one, so a rearmed slice's first attempt shares (item,
    // generation) with the pre-rearm attempt that failed, and a snapshot frozen
    // in the earlier era must never answer for the later one. The time fence is
    // the same pair the unreviewed-delivery query already applies: evidence must
    // post-date the attempt it is offered for.
    tx.query_row(
        "SELECT EXISTS(
           SELECT 1 FROM delivery_snapshot AS snapshot
           JOIN manager_task AS task ON task.background_task_id=?3
           WHERE snapshot.work_item_id=?1
             AND snapshot.execution_generation=?2
             AND snapshot.built_at_ms>=COALESCE(task.started_at,task.time_created)
         )",
        params![item_id, execution_generation.unwrap_or(1), task_id],
        |row| row.get(0),
    )
}

/// Resolve the task and stamp target once so the git verifier and the transaction
/// operate on the same work-item relationship. A slice stamps its required verifier
/// leaf, while an explicit verifier settlement stamps that leaf directly.
/// The merged ref and delivery tip recorded by an item's newest settlement.
/// A plain task (one that is not a merge-stamp row) keeps these only in its
/// settlement record.
/// Restamp includes unintegrated records to audit their original ref, while
/// settlement context must not present a withdrawn integration claim as merged.
fn settled_saga_stamp_conn(
    connection: &rusqlite::Connection,
    item_id: &str,
    include_unintegrated: bool,
) -> rusqlite::Result<Option<(String, String)>> {
    connection
        .query_row(
            "SELECT resolved_merged_ref,provenance_ref FROM work_settlement_saga
             WHERE item_id=?1 AND outcome='settled'
                AND (?2 OR COALESCE((SELECT new_ref IS NOT NULL FROM work_stamp_correction
                    WHERE item_id=?1 ORDER BY correction_id DESC LIMIT 1),1)=1)
             ORDER BY created_at DESC, rowid DESC LIMIT 1",
            params![item_id, include_unintegrated],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
}

/// The saga columns that make up a `SettleWorkItemOutcome`, in the order
/// `settlement_outcome_at` reads them. Queries alias the saga table as `saga`.
const SETTLEMENT_OUTCOME_COLUMNS: &str =
    "saga.operation_id,saga.outcome,saga.phase,saga.state_version,
      saga.resolved_merged_ref,saga.provenance_ref,saga.git_receipt,saga.affected_items_json,
       COALESCE((SELECT new_ref IS NOT NULL FROM work_stamp_correction WHERE item_id=saga.item_id ORDER BY correction_id DESC LIMIT 1),saga.integrated),
       COALESCE((SELECT accepted_ref FROM work_stamp_correction WHERE item_id=saga.item_id AND accepted_ref IS NOT NULL ORDER BY correction_id DESC LIMIT 1),saga.accepted_ref),
       COALESCE((SELECT left_out_json FROM work_stamp_correction WHERE item_id=saga.item_id AND left_out_json IS NOT NULL ORDER BY correction_id DESC LIMIT 1),saga.left_out_json),
       COALESCE((SELECT merged_with_changes_json FROM work_stamp_correction WHERE item_id=saga.item_id AND merged_with_changes_json IS NOT NULL ORDER BY correction_id DESC LIMIT 1),saga.merged_with_changes_json),
      saga.replaced_by,saga.owner_attested,saga.notes,saga.unscored";

fn row_to_settlement_outcome(row: &rusqlite::Row<'_>) -> rusqlite::Result<SettleWorkItemOutcome> {
    settlement_outcome_at(row, 0)
}

/// Read `SETTLEMENT_OUTCOME_COLUMNS` starting at column `first`.
fn settlement_outcome_at(
    row: &rusqlite::Row<'_>,
    first: usize,
) -> rusqlite::Result<SettleWorkItemOutcome> {
    let affected: String = row.get(first + 7)?;
    Ok(SettleWorkItemOutcome {
        operation_id: row.get(first)?,
        outcome: row.get(first + 1)?,
        phase: row.get(first + 2)?,
        new_state_version: row.get(first + 3)?,
        resolved_merged_ref: row.get(first + 4)?,
        provenance_ref: row.get(first + 5)?,
        replaced_by: row.get(first + 12)?,
        owner_attested: row.get(first + 13)?,
        notes: row.get(first + 14)?,
        unscored: row.get(first + 15)?,
        git_receipt: row.get(first + 6)?,
        affected_item_ids: serde_json::from_str(&affected).map_err(|error| {
            rusqlite::Error::InvalidParameterName(format!("corrupt settlement saga: {error}"))
        })?,
        integrated: row.get(first + 8)?,
        accepted_ref: row.get(first + 9)?,
        merged_with_changes: serde_json::from_str(&row.get::<_, String>(first + 11)?).map_err(
            |error| {
                rusqlite::Error::FromSqlConversionFailure(
                    first + 11,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            },
        )?,
        left_out: serde_json::from_str(&row.get::<_, String>(first + 10)?).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                first + 10,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?,
    })
}

/// A read can report competing deliveries without choosing one for settlement.
#[derive(Debug)]
pub enum WorkDeliverySelection {
    Execution(Option<String>),
    Ambiguous {
        latest_execution_id: String,
        delivering_execution_ids: Vec<String>,
    },
}

fn review_execution_conn(
    connection: &rusqlite::Connection,
    item_id: &str,
    explicit: Option<&str>,
) -> rusqlite::Result<Option<String>> {
    match delivery_selection_conn(connection, item_id, explicit)? {
        WorkDeliverySelection::Execution(execution) => Ok(execution),
        WorkDeliverySelection::Ambiguous {
            latest_execution_id,
            delivering_execution_ids,
        } => Err(rusqlite::Error::InvalidParameterName(format!(
            "latest execution {latest_execution_id} has no delivery; multiple earlier executions delivered commits for {item_id}: {}. Name one with work(action=\"settle\", id=\"<execution id>\", score=..., merged_ref=...) (or work show with that execution id to review it)",
            delivering_execution_ids.join(", ")
        ))),
    }
}

/// A tip observed by core belongs only to the run that recorded it. Missing or
/// stale cleanup metadata must not turn an empty retry into a delivery.
fn recorded_execution_has_commits(
    connection: &rusqlite::Connection,
    id: &str,
) -> rusqlite::Result<bool> {
    let record: Option<(Option<String>, i64)> = connection.query_row(
        "SELECT worktree_json,COALESCE(started_at,time_created) FROM manager_task WHERE background_task_id=?1",
        params![id], |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    let Some((Some(raw), started_at)) = record else {
        return Ok(false);
    };
    let Ok(value) = serde_json::from_str::<serde_json::Value>(&raw) else {
        return Ok(false);
    };
    let tip = value["tipSha"]
        .as_str()
        .map(str::trim)
        .filter(|tip| !tip.is_empty());
    let base = value["baseSha"]
        .as_str()
        .map(str::trim)
        .filter(|base| !base.is_empty());
    Ok(tip.is_some()
        && base.is_some()
        && tip != base
        && value["tipRunStartedAt"].as_i64() == Some(started_at)
        && value["tipRecordedAt"]
            .as_i64()
            .is_some_and(|at| at >= started_at))
}

pub(super) const DELIVERY_CANDIDATES_SQL: &str = include_str!("work_delivery_candidates.sql");

/// Settlement and show share delivery evidence, but only settlement requires a
/// unique choice. Creation time orders live attempts; attempts retired by an
/// owner rearm are not candidates.
pub(super) fn delivery_selection_conn(
    connection: &rusqlite::Connection,
    item_id: &str,
    explicit: Option<&str>,
) -> rusqlite::Result<WorkDeliverySelection> {
    let cursor: Option<String> = connection
        .query_row(
            "SELECT delivery_execution_id FROM work_items WHERE id=?1",
            params![item_id],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    if let Some(cursor) = cursor {
        if explicit.is_some_and(|id| id != cursor) {
            return Err(rusqlite::Error::InvalidParameterName(format!(
                "work item {item_id} already selected delivery {cursor}"
            )));
        }
        return Ok(WorkDeliverySelection::Execution(Some(cursor)));
    }
    // Dispatch and manually linked attempts share one timeline. A superseded
    // dispatch intent retires launch authority, not a worker's captured delivery.
    // Keep that delivery reviewable until owner disposition, but never revive an
    // execution retired by cancellation, adoption, settlement, or an earlier rearm.
    let mut statement = connection.prepare(&format!(
        "SELECT task_id,superseded_link FROM ({DELIVERY_CANDIDATES_SQL}) ORDER BY created_at,candidate_rowid"
    ))?;
    let candidates = statement
        .query_map(params![item_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut executions = Vec::new();
    for (id, superseded_link) in candidates {
        if superseded_link
            && !current_run_provenance(connection, &id)?
                .as_deref()
                .and_then(delivery_result_value)
                .is_some_and(|declaration| declaration["status"] == "completed")
            && !recorded_execution_has_commits(connection, &id)?
        {
            continue;
        }
        executions.push(id);
    }
    let latest = executions.last().cloned();
    let mut latest_delivered = false;
    let mut delivering = Vec::new();
    for id in &executions {
        if recorded_execution_has_commits(connection, id)? {
            delivering.push(id.clone());
            if latest.as_deref() == Some(id) {
                latest_delivered = true;
            }
        }
        let declaration = current_run_provenance(connection, id)?
            .as_deref()
            .and_then(delivery_result_value);
        let worktree: Option<String> = connection
            .query_row(
                "SELECT worktree_json FROM manager_task WHERE background_task_id=?1",
                params![id],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        let worktree =
            worktree.and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok());
        if let Some(declaration) = declaration {
            let sha = declaration["commit_sha"]
                .as_str()
                .map(str::trim)
                .filter(|sha| !sha.is_empty());
            let base = worktree
                .as_ref()
                .and_then(|value| value["baseSha"].as_str())
                .or_else(|| {
                    declaration
                        .pointer("/artifacts/base_sha")
                        .and_then(serde_json::Value::as_str)
                });
            let has_commits = sha.is_some()
                && sha != base
                && (declaration["status"] == "completed"
                    || declaration["delivery_observed"] == true
                    || declaration["changed_files"]
                        .as_array()
                        .is_some_and(|files| !files.is_empty()));
            if has_commits && !delivering.contains(id) {
                delivering.push(id.clone());
            }
            if latest.as_deref() == Some(id)
                && (has_commits || declaration["status"] == "completed")
            {
                latest_delivered = true;
            }
        }
    }
    if let Some(id) = explicit {
        // The latest execution remains reviewable for legacy declarations and
        // zero-change deliveries. An older execution needs captured commit evidence.
        if delivering.iter().any(|candidate| candidate == id) || latest.as_deref() == Some(id) {
            return Ok(WorkDeliverySelection::Execution(Some(id.to_string())));
        }
        return Err(WorkGraphRefusal::ExecutionNotDelivering {
            execution_id: id.to_string(),
            item_id: item_id.to_string(),
        }
        .error());
    }
    // A normal retry can inherit previous commits, leaving multiple declarations
    // in history. Only an empty failed latest attempt requires looking back.
    if latest_delivered {
        return Ok(WorkDeliverySelection::Execution(latest));
    }
    let Some(latest_id) = latest.as_deref() else {
        return Ok(WorkDeliverySelection::Execution(None));
    };
    let state: Option<String> = connection.query_row(
        "SELECT COALESCE(task_state,status_snapshot) FROM manager_task WHERE background_task_id=?1",
        params![latest_id], |row| row.get(0),
    ).optional()?;
    if !matches!(state.as_deref(), Some("cancelled" | "error" | "interrupt")) {
        return Ok(WorkDeliverySelection::Execution(latest));
    }
    if delivering.len() > 1 {
        return Ok(WorkDeliverySelection::Ambiguous {
            latest_execution_id: latest_id.to_string(),
            delivering_execution_ids: delivering,
        });
    }
    if let Some(delivery) = delivering.first() {
        return Ok(WorkDeliverySelection::Execution(Some(delivery.clone())));
    }
    Ok(WorkDeliverySelection::Execution(latest))
}

fn row_to_score_correction(row: &Row<'_>) -> rusqlite::Result<WorkScoreCorrection> {
    Ok(WorkScoreCorrection {
        correction_id: row.get(0)?,
        item_id: row.get(1)?,
        background_task_id: row.get(2)?,
        old_score: row.get(3)?,
        new_score: row.get(4)?,
        reason: row.get(5)?,
        corrected_by: row.get(6)?,
        corrected_at: row.get(7)?,
    })
}

fn settlement_context_conn(
    connection: &rusqlite::Connection,
    item_id: &str,
) -> rusqlite::Result<WorkSettlementContext> {
    settlement_context_with_directory_check_conn(connection, item_id, |left, right| {
        Ok(same_directory(left, right))
    })
}

fn settlement_context_with_directory_check_conn(
    connection: &rusqlite::Connection,
    item_id: &str,
    mut directory_matches: impl FnMut(&str, &str) -> rusqlite::Result<bool>,
) -> rusqlite::Result<WorkSettlementContext> {
    let explicit = item_id.starts_with("bg_").then_some(item_id);
    let owning_item: Option<String> = if let Some(execution) = explicit {
        connection.query_row(
            "SELECT work_item_id FROM work_item_executions WHERE background_task_id=?1 AND adoption_state IS NULL ORDER BY created_at,id LIMIT 1",
            params![execution], |row| row.get(0),
        ).optional()?
    } else {
        None
    };
    let item_id = owning_item.as_deref().unwrap_or(item_id);
    #[allow(clippy::type_complexity)]
    let row: Option<(
        String,
        String,
        i64,
        Option<String>,
        Option<String>,
        bool,
        Option<String>,
        Option<String>,
    )> = connection
        .query_row(
            "SELECT id,status,state_version,campaign_id,campaign_role,requires_merged_ref,merged_ref,provenance_ref
             FROM work_items WHERE id=?1",
            params![item_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                ))
            },
        )
        .optional()?;
    let Some((
        stored_item_id,
        status,
        state_version,
        campaign_id,
        role,
        requires_merged_ref,
        own_merged_ref,
        own_provenance_ref,
    )) = row
    else {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "unknown work item {item_id}"
        )));
    };
    let execution_task_id = review_execution_conn(connection, item_id, explicit)?;
    let execution_generation = if let Some(task_id) = execution_task_id.as_deref() {
        connection
            .query_row(
                "SELECT i.ordinal FROM work_dispatch_intent i
              WHERE i.item_id=?1 AND i.bg_task_id=?2
             ORDER BY i.created_at DESC LIMIT 1",
                params![item_id, task_id],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
    } else {
        None
    };

    let (stamp_item_id, existing_merged_ref, existing_provenance_ref) = if requires_merged_ref {
        (
            Some(stored_item_id.clone()),
            own_merged_ref,
            own_provenance_ref,
        )
    } else if let (Some(campaign_id), Some(role)) = (campaign_id.as_deref(), role.as_deref()) {
        let verifier_role = format!("{role}v");
        connection
            .query_row(
                "SELECT id,merged_ref,provenance_ref FROM work_items
                 WHERE campaign_id=?1 AND campaign_role=?2 AND requires_merged_ref=1",
                params![campaign_id, verifier_role],
                |row| Ok((Some(row.get::<_, String>(0)?), row.get(1)?, row.get(2)?)),
            )
            .optional()?
            .unwrap_or((None, None, None))
    } else {
        // No merge-stamp row: a settled plain task's stamp is its own row once a
        // restamp has written it there, and its settlement record before that.
        match own_merged_ref {
            Some(reference) => (None, Some(reference), own_provenance_ref),
            None => match settled_saga_stamp_conn(connection, &stored_item_id, false)? {
                Some((reference, provenance)) => (None, Some(reference), Some(provenance)),
                None => (None, None, connection.query_row(
                    "SELECT provenance_ref FROM work_settlement_saga WHERE item_id=?1 AND outcome='settled' ORDER BY created_at DESC,rowid DESC LIMIT 1",
                    [&stored_item_id], |row| row.get(0),
                ).optional()?),
            },
        }
    };

    // A campaign that runs on an integration branch settles its slices against that
    // branch, not against whatever the repository has checked out: the slices land
    // on the campaign branch one after another and only the epic close merges main.
    let integration_ref = if let Some(campaign_id) = campaign_id.as_deref() {
        connection
            .query_row(
                "SELECT integration_ref FROM campaign WHERE campaign_id=?1",
                params![campaign_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten()
            .filter(|reference| !reference.trim().is_empty())
    } else {
        None
    };
    let settled_worktree: Option<String> = connection.query_row(
        "SELECT execution_worktree_json FROM work_settlement_saga WHERE item_id=?1 ORDER BY created_at DESC LIMIT 1",
        params![item_id], |row| row.get(0)).optional()?.flatten();
    let live_worktree: Option<String> = if let Some(task_id) = execution_task_id.as_deref() {
        connection
            .query_row(
                "SELECT worktree_json FROM manager_task WHERE background_task_id=?1",
                params![task_id],
                |row| row.get(0),
            )
            .optional()?
            .flatten()
    } else {
        None
    };
    let snapshotted_worktree: Option<String> = if let Some(task_id) = execution_task_id.as_deref() {
        connection.query_row("SELECT r.execution_worktree_json FROM manager_task_result r JOIN manager_task t ON t.background_task_id=r.background_task_id WHERE r.background_task_id=?1 AND r.snapshotted_at>=COALESCE(t.started_at,t.time_created) ORDER BY r.declaration_ordinal DESC LIMIT 1", params![task_id], |row| row.get(0)).optional()?.flatten()
    } else {
        None
    };
    let captured_worktree = if let Some(task_id) = execution_task_id.as_deref() {
        let trusted_cancellation: Option<String> = connection.query_row("SELECT json_extract(progress_json,'$.cancellationObservation') FROM manager_task WHERE background_task_id=?1 AND json_valid(progress_json) AND json_extract(progress_json,'$.cancellationObservation.runStartedAt')=COALESCE(started_at,time_created) AND json_extract(progress_json,'$.cancellationObservation.snapshotted_at')>=COALESCE(started_at,time_created)", params![task_id], |row| row.get(0)).optional()?.flatten();
        let trusted_binding = trusted_cancellation
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
            .and_then(|value| value.pointer("/artifacts/executionBinding").cloned());
        current_run_provenance(connection, task_id)?
            .as_deref()
            .and_then(|text| {
                let value = delivery_result_value(text)?;
                let artifacts = value.get("artifacts")?;
                Some(
                    serde_json::json!({
                        "path": artifacts.get("worktree_path")?,
                        "branch": artifacts.get("branch")?,
                        "baseSha": artifacts.get("base_sha")?,
                        "repoRoot": artifacts.get("repo_path")?,
                        "executionBinding": trusted_binding,
                    })
                    .to_string(),
                )
            })
    } else {
        None
    };
    let execution_worktree_json = settled_worktree
        .or(live_worktree)
        .or(snapshotted_worktree)
        .or(captured_worktree);
    let execution_repo = execution_worktree_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .and_then(|value| {
            value
                .get("repoRoot")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        });
    if execution_worktree_json.is_some() && execution_repo.is_none() {
        return Err(rusqlite::Error::InvalidParameterName(
            "execution_repository_missing".into(),
        ));
    }
    let captured_repo = if let Some(task_id) = execution_task_id.as_deref() {
        current_run_provenance(connection, task_id)?
            .as_deref()
            .and_then(captured_delivery_repo_path)
    } else {
        None
    };
    // A campaign settles in its own root. That is the caller's directory unless
    // the spec draft named another root of the same project; the spec fire
    // stores the chosen root as `root` in the consult row's resolved_scope_json.
    let campaign_scope = if let Some(campaign_id) = campaign_id.as_deref() {
        connection
            .query_row(
                "SELECT caller_directory,resolved_scope_json FROM consult WHERE consult_id=?1",
                params![campaign_id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?
    } else {
        None
    };
    let campaign_root = campaign_scope.as_ref().map(|(caller_directory, scope)| {
        (
            caller_directory.clone(),
            prefrontal_core::consult::consult_repository_root(caller_directory, scope),
        )
    });
    // A slice of a campaign that named its own root must have been cut (its
    // worktree created) from that root. Settling a delivery recorded from any
    // other repository would verify and apply Git effects in that repository,
    // resolving the campaign's integration branch there. Campaigns that
    // run in the caller's directory are not compared: their slices may be cut
    // from the repository enclosing that directory, which need not equal it.
    if let (Some(repo), Some((caller_directory, root))) = (
        execution_repo.as_deref().or(captured_repo.as_deref()),
        campaign_root.as_ref(),
    ) {
        if directory_key(root) != *caller_directory && !directory_matches(repo, root)? {
            return Err(rusqlite::Error::InvalidParameterName(format!(
                "execution_repository_mismatch: work item {item_id} was delivered from {repo}, but its campaign runs in {root}"
            )));
        }
    }
    let mut repo_path = if let Some(repo) = execution_repo.or(captured_repo) {
        Some(repo)
    } else if campaign_id.is_some() {
        campaign_root.map(|(_, root)| root)
    } else if let Some(task_id) = execution_task_id.as_deref() {
        connection
            .query_row(
                "SELECT parent_directory FROM manager_task WHERE background_task_id=?1",
                params![task_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten()
    } else {
        None
    }
    .filter(|path| !path.trim().is_empty());
    if repo_path.is_none() {
        if let Some(task_id) = execution_task_id.as_deref() {
            repo_path = current_run_provenance(connection, task_id)?
                .as_deref()
                .and_then(captured_delivery_repo_path);
        }
    }
    let repo_path = repo_path.ok_or_else(|| {
        rusqlite::Error::InvalidParameterName(format!(
            "work item {item_id} has no repository directory for settlement"
        ))
    })?;

    Ok(WorkSettlementContext {
        item_id: stored_item_id,
        campaign_id,
        status: parse_status(&status)?,
        state_version,
        repo_path,
        execution_worktree_json,
        integration_ref,
        execution_task_id,
        execution_generation,
        stamp_item_id,
        existing_merged_ref,
        existing_provenance_ref,
    })
}

/// Whether two paths name the same directory, comparing canonical forms when both
/// exist so a symlinked spelling of the same checkout still matches.
fn same_directory(left: &str, right: &str) -> bool {
    #[cfg(test)]
    SETTLEMENT_DIRECTORY_CHECK_HOOK.with(|hook| {
        if let Some(hook) = hook.borrow().as_ref() {
            hook();
        }
    });
    match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => left.trim_end_matches('/') == right.trim_end_matches('/'),
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static ITEM_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
thread_local! {
    static SETTLEMENT_DIRECTORY_CHECK_HOOK: std::cell::RefCell<Option<Box<dyn Fn()>>> = const { std::cell::RefCell::new(None) };
}

fn has_blocks_path(
    tx: &rusqlite::Transaction<'_>,
    from_id: &str,
    target_id: &str,
) -> rusqlite::Result<bool> {
    tx.query_row(
        "WITH RECURSIVE reachable(id) AS (             SELECT ?1             UNION             SELECT d.to_id             FROM work_item_deps d             JOIN reachable r ON d.from_id = r.id             WHERE d.type = 'blocks'         )         SELECT EXISTS(SELECT 1 FROM reachable WHERE id = ?2)",
        params![from_id, target_id],
        |r| r.get::<_, bool>(0),
    )
}

fn restamp_downstream_tx(
    tx: &rusqlite::Transaction<'_>,
    item_id: &str,
) -> rusqlite::Result<(Vec<String>, bool)> {
    let mut statement = tx.prepare(
        "WITH RECURSIVE roots(id) AS (
             SELECT ?1
             UNION
             SELECT to_id FROM work_item_deps
             WHERE from_id=?1 AND type='validates'
         ),
         downstream(id) AS (
             SELECT dep.to_id
             FROM work_item_deps dep
             JOIN roots root ON dep.from_id=root.id
             WHERE dep.type='blocks'
             UNION
             SELECT dep.to_id
             FROM work_item_deps dep
             JOIN downstream prior ON dep.from_id=prior.id
             WHERE dep.type='blocks'
         )
         SELECT downstream.id,
                EXISTS(SELECT 1 FROM work_dispatch_intent intent
                       WHERE intent.item_id=downstream.id
                         AND intent.state IN ('launched','settled'))
         FROM downstream
         WHERE downstream.id<>?1
         ORDER BY downstream.id",
    )?;
    let rows = statement.query_map(params![item_id], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
    })?;
    let mut affected_item_ids = vec![item_id.to_string()];
    let mut has_downstream_effects = false;
    for row in rows {
        let (downstream_id, has_effects) = row?;
        affected_item_ids.push(downstream_id);
        has_downstream_effects |= has_effects;
    }
    Ok((affected_item_ids, has_downstream_effects))
}

enum AddDepOutcome {
    Cycle,
    Row(WorkItemDepRecord),
}

enum SetStatusOutcome {
    NotFound,
    Ok,
}

enum LinkExecutionOutcome {
    UnknownWorkItem,
    UnknownBackgroundTask,
    OwnedBy(String),
    Ok,
}

pub(crate) fn payload_hash(payload: &str) -> String {
    format!("{:x}", Sha256::digest(payload.as_bytes()))
}

fn campaign_item_id(campaign_id: &str, revision: i64, role: &str) -> String {
    format!("wi:{campaign_id}:{revision}:{role}")
}

fn spec_graph_projection_conn(
    connection: &rusqlite::Connection,
    campaign_id: &str,
    revision: i64,
) -> rusqlite::Result<Option<SpecGraphProjection>> {
    #[cfg(feature = "test-support")]
    spec_state::count_full_projection();
    let Some(state) = spec_graph_state_conn(connection, campaign_id, revision)? else {
        return Ok(None);
    };

    let mut statement = connection.prepare(
        "SELECT id,campaign_role,merged_ref
         FROM work_items
          WHERE campaign_id=?1
            AND parent_id=(SELECT epic_id FROM work_graph_mint WHERE campaign_id=?1 AND revision=?2)
            AND type IN ('task','decision') AND requires_merged_ref=1
           AND status NOT IN ('done','cancelled')
         ORDER BY campaign_role,id",
    )?;
    let rows = statement
        .query_map(params![campaign_id, revision], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(statement);

    let mut verify_leaves = Vec::with_capacity(rows.len());
    for (id, role, own_ref) in rows {
        let source_ref = role
            .as_deref()
            .and_then(|role| role.strip_suffix('v'))
            .map(|source_role| {
                connection
                    .query_row(
                        "SELECT merged_ref FROM work_items
                          WHERE campaign_id=?1 AND campaign_role=?3
                            AND parent_id=(SELECT epic_id FROM work_graph_mint WHERE campaign_id=?1 AND revision=?2)",
                        params![campaign_id, revision, source_role],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .optional()
            })
            .transpose()?
            .flatten()
            .flatten();
        verify_leaves.push(SpecVerificationLeaf {
            id,
            merged_ref: source_ref.or(own_ref),
        });
    }

    Ok(Some(SpecGraphProjection {
        state,
        verify_leaves,
    }))
}

pub(crate) fn is_full_object_sha(value: &str) -> bool {
    value.len() == 40 && value.chars().all(|character| character.is_ascii_hexdigit())
}

fn valid_merge_ref(value: Option<&str>) -> &str {
    value
        .filter(|value| is_full_object_sha(value))
        .unwrap_or("<40-hex sha>")
}

impl SpecVerificationLeaf {
    pub fn next_invocation(&self) -> String {
        format!(
            "work(action=\"stamp\", id=\"{}\", merged_ref=\"{}\")",
            self.id,
            valid_merge_ref(self.merged_ref.as_deref())
        )
    }

    pub fn waiting_message(&self) -> String {
        format!(
            "verify leaf {} needs {} after the merged diff is audited and every finding is durably triaged",
            self.id, self.next_invocation()
        )
    }
}

/// Finish only the current, successful graph. Cancelled leaves still require
/// explicit cancellation waivers; recovery must never turn them into success.
fn complete_spec_graph_tx(
    tx: &rusqlite::Transaction<'_>,
    campaign_id: &str,
    revision: i64,
    now: i64,
) -> rusqlite::Result<bool> {
    let epic: Option<String> = tx
        .query_row(
            "SELECT mint.epic_id FROM work_graph_mint mint
         JOIN campaign p ON p.campaign_id=mint.campaign_id AND p.spec_rounds_used=mint.revision
         JOIN consult c ON c.consult_id=p.campaign_id
         WHERE mint.campaign_id=?1 AND mint.revision=?2
           AND c.consult_kind='spec' AND c.phase IN ('dispatch','close')
           AND p.phase=c.phase
            AND EXISTS (
              SELECT 1 FROM work_items
              WHERE parent_id=mint.epic_id AND campaign_id=mint.campaign_id
            )
            AND NOT EXISTS (
              SELECT 1 FROM work_items
              WHERE parent_id=mint.epic_id AND campaign_id=mint.campaign_id AND status!='done'
            )",
            params![campaign_id, revision],
            |row| row.get(0),
        )
        .optional()?;
    let Some(epic) = epic else { return Ok(false) };
    tx.execute(
        "UPDATE work_items SET status='done',state_version=state_version+1,completed_at=?2,updated_at=?2
         WHERE id=?1 AND status!='done'", params![epic, now],
    )?;
    tx.execute(
        "UPDATE consult SET phase='done',phase_epoch=phase_epoch+1,updated_at=?2 WHERE consult_id=?1",
        params![campaign_id, now],
    )?;
    tx.execute(
        "UPDATE campaign SET phase='done',phase_epoch=phase_epoch+1,terminal_outcome='completed',updated_at=?2
         WHERE campaign_id=?1", params![campaign_id, now],
    )?;
    crate::consult::settle_canceling_attempts_parent_terminal_tx(tx, campaign_id, now)?;
    crate::consult::finish_consult_pauses_and_asks_tx(tx, campaign_id, now)?;
    crate::consult_usage::rearm_terminal_usage_backfill(tx, campaign_id)?;
    // Supersede obsolete pending reminders without deleting the delivered audit trail.
    tx.execute(
        "UPDATE effect_intent SET status='superseded',terminal_reason='graph_completed',settled_at=?2,next_reconcile_at=NULL
         WHERE task_id=?1 AND status='sent_pending'
           AND (effect_id LIKE 'notify-spec-awaiting-verification-%' OR effect_id LIKE 'notify-spec-dispatch-pending-%')",
        params![campaign_id, now],
    )?;
    Ok(true)
}

/// How long a campaign whose remaining slices were cancelled by their owner stays
/// open, measured from the campaign's last item change. Owners cancel a slice and
/// re-arm it minutes later; a closed campaign refuses re-arm, so closing in
/// between would take that choice away.
pub const SPEC_PARTIAL_CLOSE_GRACE_MS: i64 = 24 * 60 * 60 * 1000;

/// What a minted spec graph whose every leaf is done or cancelled does next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettledSpecGraph {
    /// Every leaf is done: the campaign closed as completed.
    Completed,
    /// The cancelled leaves were the owner's decision and the grace period has
    /// passed: the campaign closed as partial and its owner was told.
    ClosedPartial { cancelled: Vec<String> },
    /// The cancelled leaves were the owner's decision, but the campaign changed
    /// too recently to close; it closes as partial at `closes_at`.
    GraceHeld {
        cancelled: Vec<String>,
        closes_at: i64,
    },
    /// These slices stopped on exhausted attempts or an infrastructure failure,
    /// not on an owner decision. Nothing runs until the owner re-arms or cancels
    /// them; the owner was told so once.
    AwaitingOwnerRearm { slices: Vec<String> },
}

fn is_campaign_slice_role(role: Option<&str>) -> bool {
    role.and_then(|role| role.strip_prefix('s'))
        .is_some_and(|suffix| !suffix.is_empty() && suffix.chars().all(|c| c.is_ascii_digit()))
}

/// Whether a cancelled slice stopped for a reason its owner did not choose and
/// can still re-arm: its attempts were exhausted, its epic failure names it, or
/// its last attempt died on an infrastructure fault. An owner cancellation and
/// its cascade, a relaunch supersession, and a legacy cancellation with no
/// failed attempt are the owner's decision, so they never hold a campaign open.
fn cancelled_slice_awaits_owner_rearm(
    tx: &rusqlite::Connection,
    item_id: &str,
    revision: i64,
    reason: Option<&str>,
) -> rusqlite::Result<bool> {
    if reason.is_some_and(|reason| {
        reason.starts_with("owner_cancelled:") || reason.starts_with("superseded by relaunch")
    }) {
        return Ok(false);
    }
    let (failed_attempts, epic_failure): (i64, bool) = tx.query_row(
        "SELECT (SELECT COUNT(*) FROM work_dispatch_intent
                  WHERE item_id=?1 AND campaign_revision=?2 AND state='failed' AND superseded_at IS NULL),
                EXISTS(SELECT 1 FROM work_epic_failure WHERE item_id=?1 AND campaign_revision=?2)",
        params![item_id, revision],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok(failed_attempts > 0 || epic_failure || infrastructure_failed_slice(tx, item_id)?)
}

/// The cancelled slices of a minted graph that wait for their owner to re-arm
/// or cancel them (see [`cancelled_slice_awaits_owner_rearm`]).
fn graph_slices_awaiting_owner_rearm_conn(
    connection: &rusqlite::Connection,
    campaign_id: &str,
    revision: i64,
) -> rusqlite::Result<Vec<String>> {
    let cancelled = {
        let mut statement = connection.prepare(
            "SELECT id,campaign_role,cancellation_reason FROM work_items
              WHERE campaign_id=?1
                AND parent_id=(SELECT epic_id FROM work_graph_mint WHERE campaign_id=?1 AND revision=?2)
                AND type='task' AND requires_merged_ref=0 AND status='cancelled'
              ORDER BY id",
        )?;
        let rows = statement
            .query_map(params![campaign_id, revision], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };
    let mut waiting = Vec::new();
    for (id, role, reason) in cancelled {
        if is_campaign_slice_role(role.as_deref())
            && cancelled_slice_awaits_owner_rearm(connection, &id, revision, reason.as_deref())?
        {
            waiting.push(id);
        }
    }
    Ok(waiting)
}

fn graph_awaits_owner_rearm_conn(
    connection: &rusqlite::Connection,
    campaign_id: &str,
    revision: i64,
) -> rusqlite::Result<bool> {
    Ok(!graph_slices_awaiting_owner_rearm_conn(connection, campaign_id, revision)?.is_empty())
}

fn complete_item_spec_graph_tx(
    tx: &rusqlite::Transaction<'_>,
    item_id: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    let graph: Option<(String, i64)> = tx.query_row(
        "SELECT campaign_id,campaign_revision FROM work_items WHERE id=?1 AND campaign_id IS NOT NULL AND campaign_revision IS NOT NULL",
        [item_id], |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    match graph {
        Some((campaign_id, revision)) => complete_spec_graph_tx(tx, &campaign_id, revision, now),
        None => Ok(false),
    }
}

/// Name the actual leaves behind a dispatch stall, not just the controller's
/// old round counter. A ready verifier is an owner audit, never a worker queue.
pub(crate) fn spec_dispatch_wait_conn(
    conn: &rusqlite::Connection,
    campaign_id: &str,
) -> rusqlite::Result<Option<String>> {
    let mut stmt = conn.prepare(
        "SELECT wi.id,wi.requires_merged_ref,wi.merged_ref FROM work_items wi
         JOIN campaign p ON p.campaign_id=wi.campaign_id AND p.spec_rounds_used=wi.campaign_revision
         JOIN consult c ON c.consult_id=p.campaign_id
         WHERE wi.campaign_id=?1 AND c.consult_kind='spec' AND c.phase='dispatch'
           AND wi.type IN ('task','decision') AND wi.status NOT IN ('done','cancelled')
           AND (wi.requires_merged_ref=0 OR NOT EXISTS (
             SELECT 1 FROM work_item_deps dep JOIN work_items source ON source.id=dep.from_id
             WHERE dep.to_id=wi.id AND dep.type='blocks' AND source.status!='done'))
         ORDER BY wi.requires_merged_ref DESC,wi.id",
    )?;
    let rows = stmt
        .query_map([campaign_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, bool>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let waiting = rows
        .into_iter()
        .map(|(id, verify, merged_ref)| {
            if verify {
                SpecVerificationLeaf { id, merged_ref }.waiting_message()
            } else {
                format!("work item {id} needs inspection with work(action=\"show\", id=\"{id}\")")
            }
        })
        .collect::<Vec<_>>();
    Ok((!waiting.is_empty()).then(|| waiting.join("; ")))
}

fn awaiting_verification_wake_text(leaves: &[SpecVerificationLeaf]) -> String {
    let first = leaves.first();
    let command = first
        .map(|leaf| {
            format!(
                "work(action=\"stamp\", id={}, merged_ref={})",
                leaf.id,
                valid_merge_ref(leaf.merged_ref.as_deref())
            )
        })
        .unwrap_or_else(|| "work(action=\"stamp\", id=..., merged_ref=<40-hex sha>)".to_string());
    let details = leaves
        .iter()
        .map(|leaf| {
            format!(
                "{} (merged_ref={})",
                leaf.id,
                valid_merge_ref(leaf.merged_ref.as_deref())
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "{} verify leaves await {}: {}",
        leaves.len(),
        command,
        details
    )
}

pub(crate) fn system_reminder_text(body: &str) -> String {
    format!("<system-reminder>\n{body}\n</system-reminder>")
}

/// Settle the portion of a terminal spec graph that cannot make progress after
/// its consult has stopped. Leaves with a live linked task are intentionally
/// excluded; their normal dispatch recovery owns their lifecycle.
pub(crate) fn cascade_terminal_spec_graph_tx(
    tx: &rusqlite::Transaction<'_>,
    campaign_id: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    // Unary plus preserves bound IDs but hides them from SQLite's planner so cached plans survive reuse.
    let mut statement = tx.prepare_cached(
        "SELECT epic.id
         FROM work_items epic
         JOIN work_graph_mint mint
           ON mint.epic_id=epic.id AND mint.campaign_id=epic.campaign_id
         JOIN consult c ON c.consult_id=epic.campaign_id
         WHERE epic.campaign_id=+?1
           AND epic.type='epic'
           AND substr(epic.id,1,6)='wi:ct_'
           AND c.consult_kind='spec'
           AND c.phase IN ('done','failed','superseded')
         ORDER BY epic.id",
    )?;
    let epic_ids = statement
        .query_map(params![campaign_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(statement);

    let mut changed = 0;
    for epic_id in epic_ids {
        // A terminal consult cannot dispatch re-armed work. Fail pending intents
        // along with their cancelled leaves so recovery cannot revive work the
        // consult can no longer own.
        changed += tx.prepare_cached(
            "WITH RECURSIVE cancelled(id) AS (
               SELECT leaf.id
               FROM work_items leaf
               WHERE leaf.parent_id=+?1
                 AND leaf.campaign_id=+?2
                 AND leaf.status NOT IN ('done','cancelled')
                 AND NOT EXISTS (
                   SELECT 1
                   FROM work_item_executions execution
                   JOIN manager_task task ON task.background_task_id=execution.background_task_id
                    WHERE execution.work_item_id=leaf.id
                       AND execution.adoption_state IS NULL
                       AND COALESCE(task.task_state, task.status_snapshot) IN (
                        'pending','starting','running','completing',
                        'detached_pending','detached_running'
                      )
                  )
                UNION
               SELECT dependency.to_id
               FROM work_item_deps dependency
               JOIN cancelled source ON source.id=dependency.from_id
               JOIN work_items leaf ON leaf.id=dependency.to_id
               WHERE dependency.type='blocks'
                 AND leaf.campaign_id=+?2
                 AND leaf.status NOT IN ('done','cancelled')
                 AND NOT EXISTS (
                   SELECT 1
                   FROM work_item_executions execution
                   JOIN manager_task task ON task.background_task_id=execution.background_task_id
                    WHERE execution.work_item_id=leaf.id
                       AND execution.adoption_state IS NULL
                       AND COALESCE(task.task_state, task.status_snapshot) IN (
                        'pending','starting','running','completing',
                        'detached_pending','detached_running'
                      )
                  )
              )
             UPDATE work_items
             SET state_version=state_version+1,status='cancelled',claimed_by=NULL,claimed_at=NULL,updated_at=?3
             WHERE id IN (SELECT id FROM cancelled)
                AND status NOT IN ('done','cancelled')",
        )?.execute(params![epic_id, campaign_id, now])?;
        changed += tx
            .prepare_cached(
                "UPDATE work_dispatch_intent
             SET state='failed',failure_reason='spec_consult_cancelled',settled_at=?2
             WHERE campaign_id=+?1
               AND state IN ('pending','launched')
               AND EXISTS (
                 SELECT 1 FROM work_items leaf
                 WHERE leaf.id=work_dispatch_intent.item_id AND leaf.status='cancelled'
               )
               AND NOT EXISTS (
                 SELECT 1
                 FROM work_item_executions execution
                 JOIN manager_task task ON task.background_task_id=execution.background_task_id
                  WHERE execution.work_item_id=work_dispatch_intent.item_id
                    AND execution.adoption_state IS NULL
                    AND (task.task_state IS NULL OR task.task_state IN (
                     'pending','starting','running','completing',
                     'detached_pending','detached_running'
                   ))
                )",
            )?
            .execute(params![campaign_id, now])?;

        // This mirrors close_epic's child integrity rule: only a graph whose
        // leaves are all done or explicitly cancelled may close. A cancellation
        // waiver is implicit here because the terminal consult is the authority
        // that made those leaves unreachable.
        let closable: bool = tx
            .prepare_cached(
                "SELECT NOT EXISTS (
               SELECT 1 FROM work_items leaf
               WHERE leaf.parent_id=+?1 AND leaf.campaign_id=+?2
                 AND leaf.status NOT IN ('done','cancelled')
              )",
            )?
            .query_row(params![epic_id, campaign_id], |row| row.get(0))?;
        if closable {
            changed += tx.prepare_cached(
                "UPDATE work_items
                 SET state_version=state_version+1,status='done',completed_at=COALESCE(completed_at,?2),updated_at=?2
                  WHERE id=+?1 AND status!='done'",
            )?.execute(params![epic_id, now])?;
        }
    }
    Ok(changed)
}

impl AlfonsoCoreStore {
    /// Saved-work preservation needs only cancelled IDs in the newest minted
    /// revision, not retained descriptions or verifier documents for every item.
    pub fn cancelled_campaign_item_ids(
        &self,
        campaign_id: &str,
        revision: i64,
    ) -> Result<Vec<String>, WorkGraphStoreError> {
        self.with_read(|c| {
            c.prepare("SELECT id FROM work_items WHERE campaign_id=?1 AND campaign_revision=?2
                AND campaign_revision=(SELECT MAX(campaign_revision) FROM work_items WHERE campaign_id=?1)
                AND status='cancelled' ORDER BY campaign_role")?
                .query_map(params![campaign_id, revision], |row| row.get(0))?
                .collect()
        }).map_err(err)
    }

    /// Read whether to recover stranded discards and which deliveries to settle
    /// in one query. Both repairs recheck eligibility before changing any row,
    /// so running and unfinalized tasks need no writer checkout.
    pub fn campaign_dispatch_delivery_repairs(
        &self,
        campaign_id: &str,
    ) -> Result<(bool, Vec<DispatchDeliveryRepair>), WorkGraphStoreError> {
        use dispatch_discard::{
            discarded_slice_in_current_series, DISCARDED, DISCARDED_SPEC_SLICE_CANDIDATES_SQL,
        };
        self.with_read(|c| {
            let mut statement = c.prepare_cached(&format!(
                "SELECT wi.id, x.background_task_id, COALESCE(e.outcome='rejected',0), e.notes,
                        wi.campaign_role AS repair_role, x.created_at AS execution_created_at,
                        x.id AS execution_id,
                        NULL AS campaign_revision, NULL AS rearm_at, NULL AS intent_id, NULL AS ordinal
                 FROM work_items wi
                 JOIN work_item_executions x ON x.work_item_id=wi.id AND x.adoption_state IS NULL
                 LEFT JOIN manager_task_evaluation e ON e.background_task_id=x.background_task_id
                 WHERE wi.campaign_id=?1 AND wi.status='in_progress'
                   AND wi.campaign_revision=(SELECT MAX(campaign_revision) FROM work_items WHERE campaign_id=?1)
                   AND (e.outcome='rejected' OR EXISTS (
                     SELECT 1 FROM manager_task task WHERE task.background_task_id=x.background_task_id
                       AND {DISPATCH_ACCEPTED_TASK_SQL}))
                 UNION ALL
                 SELECT id, NULL, 0, NULL, NULL, NULL, NULL, campaign_revision, rearm_at, intent_id, ordinal
                 FROM ({DISCARDED_SPEC_SLICE_CANDIDATES_SQL})
                 ORDER BY repair_role, execution_created_at, execution_id"
            ))?;
            let mut rows = statement.query(params![campaign_id, Option::<&str>::None, DISCARDED])?;
            let mut recover_discarded = false;
            let mut repairs = Vec::new();
            while let Some(row) = rows.next()? {
                let work_item_id: String = row.get(0)?;
                if let Some(background_task_id) = row.get(1)? {
                    repairs.push(DispatchDeliveryRepair {
                        work_item_id, background_task_id, rejected: row.get(2)?, notes: row.get(3)?,
                    });
                } else if !recover_discarded {
                    recover_discarded = discarded_slice_in_current_series(row, &work_item_id)?;
                }
            }
            Ok((recover_discarded, repairs))
        }).map_err(err)
    }

    pub fn require_restamp_owner(
        &self,
        item_id: &str,
        caller: &str,
    ) -> Result<(), WorkGraphStoreError> {
        let owned = self
            .with_conn(|connection| {
                SettlementCorrector::for_session(connection, caller)?.owns(connection, item_id)
            })
            .map_err(err)?;
        if !owned {
            return Err(WorkGraphStoreError(
                "not_owner: only the item's owner may correct how it was settled".into(),
            ));
        }
        Ok(())
    }
    /// Read delivery choices without turning ambiguity into a settlement refusal.
    pub fn work_delivery_selection(
        &self,
        item_id: &str,
    ) -> Result<WorkDeliverySelection, WorkGraphStoreError> {
        self.with_conn(|connection| delivery_selection_conn(connection, item_id, None))
            .map_err(err)
    }

    /// Read a verifier's recorded merge ref without requiring a settlement
    /// execution or repository; listing owner obligations is a read-only projection.
    pub fn spec_verification_leaf(
        &self,
        item_id: &str,
    ) -> Result<Option<SpecVerificationLeaf>, WorkGraphStoreError> {
        self.with_conn(|conn| conn.query_row(
            "SELECT id,merged_ref FROM work_items WHERE id=?1 AND campaign_id IS NOT NULL AND requires_merged_ref=1",
            [item_id], |row| Ok(SpecVerificationLeaf { id: row.get(0)?, merged_ref: row.get(1)? }),
        ).optional()).map_err(err)
    }

    /// Read the slice's authoritative minted fence, independently of the prose
    /// description and dispatch-check metadata that share its work-item row.
    pub fn work_item_file_fence(&self, item_id: &str) -> Result<Vec<String>, WorkGraphStoreError> {
        let raw: Option<String> = self
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT file_fence_json FROM work_items WHERE id=?1",
                    [item_id],
                    |row| row.get(0),
                )
            })
            .map_err(err)?;
        raw.map(|raw| serde_json::from_str(&raw).map_err(|e| WorkGraphStoreError(e.to_string())))
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    /// Record a replacement fence for a standalone run retry that passed a new
    /// `file_fence`. The stored fence is the retry-inheritance source (an id-only
    /// retry reuses it), so the column and the run-defaults copy advance together.
    /// Campaign slices keep the fence their mint wrote; the `campaign_id IS NULL`
    /// guard refuses them. Returns whether anything changed.
    pub fn set_standalone_file_fence(
        &self,
        item_id: &str,
        fence: &[String],
    ) -> Result<bool, WorkGraphStoreError> {
        let fence_json =
            serde_json::to_string(fence).map_err(|e| WorkGraphStoreError(e.to_string()))?;
        self.with_board_input(|conn| {
            let changed = conn.execute(
                "UPDATE work_items SET file_fence_json=?1,
                  run_defaults_json=CASE
                    WHEN json_valid(run_defaults_json) AND json_type(run_defaults_json)='object'
                    THEN json_set(run_defaults_json,'$.file_fence',json(?1))
                    ELSE json_object('file_fence',json(?1)) END,
                  updated_at=?2,state_version=state_version+1
                 WHERE id=?3 AND campaign_id IS NULL AND COALESCE(file_fence_json,'') != ?1",
                params![fence_json, now_ms(), item_id],
            )?;
            Ok(changed > 0)
        })
        .map_err(err)
    }

    /// Retain only the exact references authorized by an answered slice ask. The
    /// acceptance survives rearming the slice and keeps its first source ask.
    pub fn accept_spec_dispatch_drift(
        &self,
        campaign_id: &str,
        ask: &AskRequest,
        references: &[String],
        at: i64,
    ) -> Result<(), WorkGraphStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            tx.query_row(
                "SELECT ask.request_id FROM ask_requests ask
                 JOIN work_items item ON item.id=ask.task_id
                 WHERE ask.request_id=?1 AND item.campaign_id=?2
                   AND ask.answer=?3 AND ask.answered_at IS NOT NULL
                   AND ask.canceled_at IS NULL AND ask.auto_proceeded_at IS NULL",
                params![ask.request_id, campaign_id, ask.answer],
                |_| Ok(()),
            )?;
            for reference in references {
                tx.execute(
                    "INSERT OR IGNORE INTO spec_dispatch_drift_acceptance
                     (campaign_id,reference,source_ask_id,accepted_at) VALUES (?1,?2,?3,?4)",
                    params![
                        campaign_id,
                        reference,
                        ask.request_id,
                        ask.answered_at.unwrap_or(at)
                    ],
                )?;
            }
            tx.commit()
        })
        .map_err(err)
    }

    pub fn accepted_spec_dispatch_references(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<String>, WorkGraphStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT reference FROM spec_dispatch_drift_acceptance WHERE campaign_id=?1 ORDER BY reference",
            )?;
            let rows = statement.query_map([campaign_id], |row| row.get(0))?.collect();
            rows
        })
        .map_err(err)
    }

    /// A dispatch check is frozen in the slice's existing plan metadata before a
    /// claim. The rearm era fences the cache; a changed integration tip requires
    /// an explicit compare-and-swap refresh before the check can authorize launch.
    pub fn pin_spec_dispatch_check(
        &self,
        item_id: &str,
        rearm_at: Option<i64>,
        check: &serde_json::Value,
    ) -> Result<serde_json::Value, WorkGraphStoreError> {
        self.write_spec_dispatch_check(item_id, rearm_at, None, check, None)
    }

    /// Replace only the check the dispatcher actually revalidated. A competing
    /// refresh or rearm must not be overwritten by an older validation result.
    pub fn refresh_spec_dispatch_check(
        &self,
        item_id: &str,
        rearm_at: Option<i64>,
        previous: &serde_json::Value,
        check: &serde_json::Value,
    ) -> Result<serde_json::Value, WorkGraphStoreError> {
        self.write_spec_dispatch_check(item_id, rearm_at, Some(previous), check, None)
    }

    /// Retire an unusable option answer and file its replacement with the checked
    /// drift in one transaction. Neither a crash nor a competing refresh can leave
    /// the slice pointing at an answered hold with no way to answer again.
    pub fn reask_spec_dispatch_check(
        &self,
        item: &WorkItemRecord,
        previous: &serde_json::Value,
        check: &serde_json::Value,
        rejected: &AskRequest,
        replacement: &RecordAskInput,
        at: i64,
    ) -> Result<serde_json::Value, WorkGraphStoreError> {
        if rejected.task_id.as_deref() != Some(item.id.as_str())
            || rejected.answer.is_none()
            || replacement.task_id != rejected.task_id
            || replacement.asker_session_id != rejected.asker_session_id
            || replacement.request_id.as_deref() != check["request_id"].as_str()
            || replacement.request_id.as_deref() == Some(rejected.request_id.as_str())
        {
            return Err(WorkGraphRefusal::InvalidDispatchCheckReask.direct());
        }
        self.write_spec_dispatch_check(
            &item.id,
            item.rearm_at,
            Some(previous),
            check,
            Some((rejected, replacement, at)),
        )
    }

    fn write_spec_dispatch_check(
        &self,
        item_id: &str,
        rearm_at: Option<i64>,
        previous: Option<&serde_json::Value>,
        check: &serde_json::Value,
        reask: Option<(&AskRequest, &RecordAskInput, i64)>,
    ) -> Result<serde_json::Value, WorkGraphStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let (description, current_rearm): (Option<String>, Option<i64>) = tx.query_row(
            "SELECT description,rearm_at FROM work_items WHERE id=?1 AND campaign_id IS NOT NULL",
            [item_id], |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
            if current_rearm != rearm_at {
                return Err(WorkGraphRefusal::DispatchCheckEraChanged.error());
            }
            let mut metadata: serde_json::Value =
                serde_json::from_str(description.as_deref().unwrap_or("{}"))
                    .ok()
                    .filter(serde_json::Value::is_object)
                    .unwrap_or_else(|| serde_json::json!({"description": description}));
            if let Some(stored) = metadata
                .get("dispatch_check")
                .filter(|value| value["rearm_at"] == serde_json::json!(rearm_at))
            {
                if previous != Some(stored) || (reask.is_none() && stored == check) {
                    return Ok(stored.clone());
                }
            } else if previous.is_some() {
                return Err(WorkGraphRefusal::DispatchCheckChanged.error());
            }
            if let Some((rejected, replacement, at)) = reask {
                let consumed = tx.execute(
                    "UPDATE ask_requests SET consumed_at=COALESCE(consumed_at, ?2),
                        delivered_at=COALESCE(delivered_at, ?2), resolution_at=?2,
                        resolution='answer_did_not_match_option'
                     WHERE request_id=?1 AND answer=?3 AND answered_at IS NOT NULL
                        AND canceled_at IS NULL AND auto_proceeded_at IS NULL",
                    params![rejected.request_id, at, rejected.answer],
                )?;
                if consumed != 1 {
                    return Err(WorkGraphRefusal::DispatchCheckReaskLost.error());
                }
                crate::ask::record_ask_conn(&tx, replacement)?;
            }
            metadata["dispatch_check"] = check.clone();
            tx.execute(
                "UPDATE work_items SET description=?2 WHERE id=?1",
                params![item_id, metadata.to_string()],
            )?;
            tx.commit()?;
            Ok(check.clone())
        })
        .map_err(err)
    }

    /// Derive the current state of a minted spec graph and list its open
    /// verification leaves. No phase is stored: this read is the source of
    /// truth for the status, work-list, and wake projections.
    pub fn spec_graph_projection(
        &self,
        campaign_id: &str,
        revision: i64,
    ) -> Result<Option<SpecGraphProjection>, WorkGraphStoreError> {
        self.with_conn(|connection| spec_graph_projection_conn(connection, campaign_id, revision))
            .map_err(err)
    }

    /// Whether the minted spec graph of `campaign_id` at `revision` can still make dispatch
    /// progress: a mint exists and at least one item is NOT done/cancelled (open/in_progress/
    /// blocked items are live: mint-grace waits, worker-slot waits, in-flight slices). A graph
    /// with no mint or only settled items is terminal and its dispatch phase is a zombie.
    pub fn spec_graph_has_live_items(
        &self,
        campaign_id: &str,
        revision: i64,
    ) -> Result<bool, WorkGraphStoreError> {
        self.with_read(|connection| {
            let minted: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_graph_mint WHERE campaign_id=?1 AND revision=?2)",
                params![campaign_id, revision],
                |row| row.get(0),
            )?;
            if !minted {
                return Ok(false);
            }
            let live: bool = connection.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM work_items
                    WHERE campaign_id=?1 AND campaign_revision=?2
                      AND status NOT IN ('done','cancelled')
                 )",
                params![campaign_id, revision],
                |row| row.get(0),
            )?;
            Ok(live)
        })
        .map_err(err)
    }

    /// Spec consults parked in `phase='dispatch'` whose minted graph (at the campaign's
    /// current revision) is fully terminal: every item done or cancelled. ADJUDICATE-FIRST:
    /// the predicate is graph-state-driven, not age-driven — a consult whose graph still has
    /// ANY live undispatched item (mint-grace, worker-slot waits) is legitimately pending and
    /// never appears here. These consults otherwise emit `notify-spec-dispatch-pending`
    /// renudges forever: wakes delivered to a dead graph spend the caller's attention and
    /// each one looks individually legitimate.
    pub fn list_dead_graph_dispatch_consults(
        &self,
    ) -> Result<Vec<(String, i64)>, WorkGraphStoreError> {
        self.with_read(|connection| {
            let mut stmt = connection.prepare(
                "SELECT c.consult_id, p.spec_rounds_used
                 FROM consult c
                 JOIN campaign p ON p.campaign_id=c.consult_id
                 WHERE c.consult_kind='spec' AND c.phase='dispatch' AND p.phase='dispatch'
                   AND EXISTS (
                     SELECT 1 FROM work_graph_mint m
                     WHERE m.campaign_id=c.consult_id AND m.revision=p.spec_rounds_used
                   )
                   AND NOT EXISTS (
                     SELECT 1 FROM work_items wi
                     WHERE wi.campaign_id=c.consult_id
                       AND wi.campaign_revision=p.spec_rounds_used
                       AND wi.status NOT IN ('done','cancelled')
                   )
                 ORDER BY c.consult_id LIMIT 256",
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }
}

/// Reap graphs created by a prior process that terminalized the consult before
/// this cascade existed. The query is bounded to minted `wi:ct_` epics whose
/// owning spec consult is already terminal; the cascade itself preserves live tasks.
pub(crate) fn sweep_terminal_spec_graphs(
    store: &AlfonsoCoreStore,
) -> Result<usize, WorkGraphStoreError> {
    let sweep = |connection: &rusqlite::Connection| {
        let tx = crate::board_generations::transaction(connection)?;
        let mut statement = tx.prepare(
            "SELECT DISTINCT epic.campaign_id
                 FROM work_items epic
                 JOIN work_graph_mint mint
                   ON mint.epic_id=epic.id AND mint.campaign_id=epic.campaign_id
                 JOIN consult c ON c.consult_id=epic.campaign_id
                 WHERE epic.type='epic'
                   AND substr(epic.id,1,6)='wi:ct_'
                   AND c.consult_kind='spec'
                   AND c.phase IN ('done','failed','superseded')
                 ORDER BY epic.campaign_id",
        )?;
        let campaign_ids = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(statement);
        let now = now_ms();
        let mut changed = 0;
        for campaign_id in campaign_ids {
            changed += cascade_terminal_spec_graph_tx(&tx, &campaign_id, now)?;
        }
        tx.commit()?;
        Ok(changed)
    };
    #[cfg(test)]
    let result = store.with_conn_mut(|conn| tests::terminal_sweep::observe(conn, sweep));
    #[cfg(not(test))]
    let result = store.with_conn(sweep);
    result.map_err(err)
}

fn validate_mint(input: &MintGraphInput) -> Result<(), WorkGraphStoreError> {
    if !input.campaign_id.starts_with("ct_") || input.campaign_id.contains(':') {
        return Err(WorkGraphRefusal::InvalidCampaignId.direct());
    }
    if input.revision < 0
        || input.epic_title.trim().is_empty()
        || input.spec_document_ref.trim().is_empty()
    {
        return Err(WorkGraphRefusal::InvalidMintGraphHeader.direct());
    }
    if input.slices.is_empty() {
        return Err(WorkGraphRefusal::MintGraphRequiresSlice.direct());
    }
    for (index, slice) in input.slices.iter().enumerate() {
        if slice.title.trim().is_empty()
            || slice.acceptance_criteria.is_empty()
            || slice
                .acceptance_criteria
                .iter()
                .any(|criterion| criterion.trim().is_empty())
        {
            return Err(
                WorkGraphRefusal::SliceRequiresTitleAndCriteria((index + 1).to_string()).direct(),
            );
        }
        for dependency in &slice.dependencies {
            if *dependency == 0 || *dependency > input.slices.len() || *dependency == index + 1 {
                return Err(WorkGraphStoreError(format!(
                    "slice {} has invalid dependency {}",
                    index + 1,
                    dependency
                )));
            }
        }
    }
    fn visit(
        node: usize,
        input: &MintGraphInput,
        visiting: &mut HashSet<usize>,
        visited: &mut HashSet<usize>,
    ) -> bool {
        if visited.contains(&node) {
            return false;
        }
        if !visiting.insert(node) {
            return true;
        }
        for dependency in &input.slices[node - 1].dependencies {
            if visit(*dependency, input, visiting, visited) {
                return true;
            }
        }
        visiting.remove(&node);
        visited.insert(node);
        false
    }
    let mut visiting = HashSet::new();
    let mut visited = HashSet::new();
    for node in 1..=input.slices.len() {
        if visit(node, input, &mut visiting, &mut visited) {
            return Err(WorkGraphRefusal::DependencyCycle.direct());
        }
    }
    Ok(())
}

fn parse_intent_state(value: &str) -> rusqlite::Result<DispatchIntentState> {
    Ok(match value {
        "pending" => DispatchIntentState::Pending,
        "launched" => DispatchIntentState::Launched,
        "settled" => DispatchIntentState::Settled,
        "failed" => DispatchIntentState::Failed,
        other => return Err(WorkGraphRefusal::InvalidWorkDispatchState(other.to_owned()).error()),
    })
}

pub(crate) fn row_to_dispatch_intent(row: &Row<'_>) -> rusqlite::Result<WorkDispatchIntent> {
    #[cfg(any(test, feature = "test-support"))]
    dispatch_reads::DISPATCH_INTENT_DECODES.with(|n| n.set(n.get() + 1));
    Ok(WorkDispatchIntent {
        intent_id: row.get("intent_id")?,
        item_id: row.get("item_id")?,
        campaign_id: row.get("campaign_id")?,
        campaign_revision: row.get("campaign_revision")?,
        ordinal: row.get("ordinal")?,
        bg_task_id: row.get("bg_task_id")?,
        launch_payload_json: row.get("launch_payload_json")?,
        state: parse_intent_state(&row.get::<_, String>("state")?)?,
        failure_reason: row.get("failure_reason")?,
        created_at: row.get("created_at")?,
        settled_at: row.get("settled_at")?,
        superseded_at: row.get("superseded_at")?,
    })
}

fn row_to_epic_failure(row: &Row<'_>) -> rusqlite::Result<WorkEpicFailure> {
    Ok(WorkEpicFailure {
        epic_id: row.get("epic_id")?,
        campaign_id: row.get("campaign_id")?,
        item_id: row.get("item_id")?,
        campaign_revision: row.get("campaign_revision")?,
        attempt_ordinal: row.get("attempt_ordinal")?,
        failure_reason: row.get("failure_reason")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

/// `file_fence_json` is the slice's minted fence as its own column: the delivery
/// snapshot reads that column as frozen review provenance, so the mint writes it
/// in the same transaction rather than leaving it to a description parse. `None`
/// means the row records no fence (verifier and epic-close items); an explicitly
/// empty fence is `Some("[]")`.
#[allow(clippy::too_many_arguments)]
fn insert_campaign_item(
    tx: &rusqlite::Transaction<'_>,
    input: &MintGraphInput,
    role: &str,
    item_type: WorkItemType,
    title: &str,
    description: Option<&str>,
    acceptance_criteria: Option<&str>,
    parent_id: Option<&str>,
    file_fence_json: Option<&str>,
    mint_hash: &str,
    requires_merged_ref: bool,
    now: i64,
) -> rusqlite::Result<String> {
    let id = campaign_item_id(&input.campaign_id, input.revision, role);
    tx.execute(
        "INSERT INTO work_items
         (id,type,title,description,acceptance_criteria,status,parent_id,created_by,created_at,updated_at,
          campaign_id,campaign_revision,campaign_role,mint_payload_hash,requires_merged_ref,file_fence_json)
         VALUES (?1,?2,?3,?4,?5,'open',?6,'spec_campaign',?7,?7,?8,?9,?10,?11,?12,?13)",
        params![
            id,
            item_type.as_str(),
            title,
            description,
            acceptance_criteria,
            parent_id,
            now,
            input.campaign_id,
            input.revision,
            role,
            mint_hash,
            requires_merged_ref,
            file_fence_json,
        ],
    )?;
    Ok(id)
}

fn insert_campaign_edge(
    tx: &rusqlite::Transaction<'_>,
    input: &MintGraphInput,
    from_role: &str,
    to_role: &str,
    dep_type: WorkItemDepType,
    now: i64,
) -> rusqlite::Result<()> {
    let from_id = campaign_item_id(&input.campaign_id, input.revision, from_role);
    let to_id = campaign_item_id(&input.campaign_id, input.revision, to_role);
    let dep_id = format!(
        "dep:{}:{}:{}:{}:{}",
        input.campaign_id,
        input.revision,
        from_role,
        dep_type.as_str(),
        to_role
    );
    tx.execute(
        "INSERT INTO work_item_deps (id,from_id,to_id,type,created_at) VALUES (?1,?2,?3,?4,?5)",
        params![dep_id, from_id, to_id, dep_type.as_str(), now],
    )?;
    Ok(())
}

fn validate_mint_fence_waits(
    input: &MintGraphInput,
    fence_waits: &[MintFenceWait],
) -> Result<(), WorkGraphStoreError> {
    for wait in fence_waits {
        let edge_exists = wait.earlier >= 1
            && wait.earlier < wait.later
            && input
                .slices
                .get(wait.later.wrapping_sub(1))
                .is_some_and(|slice| slice.dependencies.contains(&wait.earlier));
        if !edge_exists || wait.shared_paths.is_empty() {
            return Err(WorkGraphStoreError(format!(
                "mint fence wait s{} -> s{} names no minted edge or no shared path",
                wait.earlier, wait.later
            )));
        }
    }
    Ok(())
}

/// A replayed mint re-supplies the same waits, so existing rows are kept as they
/// are; that also preserves an owner's earlier drop of the same edge.
fn insert_mint_fence_waits_tx(
    tx: &rusqlite::Transaction<'_>,
    input: &MintGraphInput,
    fence_waits: &[MintFenceWait],
    now: i64,
) -> rusqlite::Result<()> {
    for wait in fence_waits {
        let shared_paths_json = serde_json::to_string(&wait.shared_paths)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        tx.execute(
            "INSERT OR IGNORE INTO work_item_fence_waits (from_id,to_id,shared_paths_json,created_at)
             VALUES (?1,?2,?3,?4)",
            params![
                campaign_item_id(&input.campaign_id, input.revision, &format!("s{}", wait.earlier)),
                campaign_item_id(&input.campaign_id, input.revision, &format!("s{}", wait.later)),
                shared_paths_json,
                now
            ],
        )?;
    }
    Ok(())
}

fn row_to_fence_wait(row: &Row<'_>) -> rusqlite::Result<FenceWaitRecord> {
    let raw: String = row.get(2)?;
    Ok(FenceWaitRecord {
        from_id: row.get(0)?,
        to_id: row.get(1)?,
        shared_paths: serde_json::from_str(&raw).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                2,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?,
        created_at: row.get(3)?,
        dropped_at: row.get(4)?,
        dropped_by: row.get(5)?,
    })
}

/// What `AlfonsoCoreStore::drop_fence_waits` did for one slice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DropFenceWaitsOutcome {
    /// The slice is in progress or done, or has a dispatch intent or an
    /// execution: its dependencies can no longer be changed safely.
    Started,
    /// No live wait added at mint holds the slice.
    NothingToDrop,
    /// These waits were removed from the graph and marked dropped.
    Dropped(Vec<FenceWaitRecord>),
}

fn dispatch_claim_allowed(
    tx: &rusqlite::Transaction<'_>,
    campaign_id: &str,
    _revision: i64,
) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(
           SELECT 1
           FROM campaign c
           JOIN consult authority ON authority.consult_id=c.campaign_id
           WHERE c.campaign_id=?1
             AND c.phase='dispatch' AND authority.phase='dispatch'
             AND COALESCE(c.holding_reason,'') != 'escalation_parked'
         )",
        params![campaign_id],
        |row| row.get(0),
    )
}

pub(crate) const TERMINAL_DISPATCH_FAILURE: &str =
    "not launched: this campaign slice is already cancelled or done, so it takes no new attempt";

/// Retire attempts whose worker has not started before a cached claim can replay
/// them. The caller commits this change even when launch admission is refused.
pub(crate) fn fail_terminal_dispatch_tx(
    tx: &rusqlite::Transaction<'_>,
    item_id: &str,
) -> rusqlite::Result<bool> {
    let terminal: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM work_items
         WHERE id=?1 AND campaign_id IS NOT NULL AND status IN ('cancelled','done'))",
        params![item_id],
        |row| row.get(0),
    )?;
    if terminal {
        tx.execute(
            "UPDATE work_dispatch_intent SET state='failed',failure_reason=?2
             WHERE item_id=?1 AND (state='pending' OR (state='launched' AND EXISTS(
                 SELECT 1 FROM manager_task t WHERE t.background_task_id=work_dispatch_intent.bg_task_id
                   AND t.task_state='pending')))",
            params![item_id, TERMINAL_DISPATCH_FAILURE],
        )?;
    }
    Ok(terminal)
}

/// A selection refusal created a worker identity but admitted no run. Its
/// forensic dispatch row must not consume the slice's worker-failure budget.
pub fn dispatch_refused_before_admission(reason: Option<&str>) -> bool {
    reason
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .is_some_and(|value| value["kind"] == "routing_launch_refused")
}

/// Task recording uses the same fence as explicit launch acknowledgement, so
/// cancellation cannot win the store race yet lose to a later worker creation.
pub(crate) fn mark_dispatch_launched_tx(
    tx: &rusqlite::Transaction<'_>,
    intent_id: &str,
) -> rusqlite::Result<Option<String>> {
    let (item_id, state, superseded_at, failure_reason): (String, String, Option<i64>, Option<String>) = tx
        .query_row(
            "SELECT item_id,state,superseded_at,failure_reason FROM work_dispatch_intent WHERE intent_id=?1",
            params![intent_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?
        .ok_or_else(|| WorkGraphRefusal::UnknownDispatchIntent(intent_id.to_owned()).error())?;
    if campaign_item_is_paused(tx, &item_id)? {
        return Ok(Some(
            "The campaign is paused, so this slice won't start until it resumes.".into(),
        ));
    }
    if fail_terminal_dispatch_tx(tx, &item_id)? {
        return Ok(Some(TERMINAL_DISPATCH_FAILURE.to_string()));
    }
    if superseded_at.is_some() || state == "failed" {
        return Ok(Some(failure_reason.unwrap_or_else(|| {
            WorkGraphRefusal::UnknownDispatchIntent(intent_id.to_owned()).text()
        })));
    }
    tx.execute(
        "UPDATE work_dispatch_intent SET state='launched',failure_reason=NULL
         WHERE intent_id=?1 AND state='pending'",
        params![intent_id],
    )?;
    Ok(None)
}

pub(crate) fn claim_dispatch_tx(
    tx: &rusqlite::Transaction<'_>,
    item_id: &str,
    revision: i64,
    ordinal: i64,
    launch_payload_json: &str,
) -> rusqlite::Result<WorkDispatchIntent> {
    if campaign_item_is_paused(tx, item_id)? {
        return Err(rusqlite::Error::InvalidParameterName(
            "The campaign is paused, so no slice can start until it resumes.".into(),
        ));
    }
    let launch_payload: serde_json::Value =
        serde_json::from_str(launch_payload_json).map_err(|error| {
            rusqlite::Error::InvalidParameterName(format!("invalid launch payload JSON: {error}"))
        })?;
    let offsets = dispatch_budget_offsets_tx(tx, item_id, revision, ordinal)?;
    if ordinal < 1 || ordinal.saturating_sub(offsets) > MAX_DISPATCH_ATTEMPTS {
        return Err(WorkGraphRefusal::DispatchOrdinalRange(format!(
            "1 and {MAX_DISPATCH_ATTEMPTS}"
        ))
        .error());
    }
    let launch_hash = payload_hash(launch_payload_json);
    let (campaign_id, role, campaign_revision, requires_merged_ref, merged_ref, rearm_at) = tx
        .query_row(
            "SELECT campaign_id,campaign_role,campaign_revision,requires_merged_ref,merged_ref,rearm_at
             FROM work_items WHERE id=?1 AND type='task'",
            params![item_id],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, bool>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                ))
            },
        )
        .optional()?
        .and_then(|(campaign, role, revision, requires, merged, rearm_at)| {
            Some((campaign?, role?, revision?, requires, merged, rearm_at))
        })
        .ok_or_else(|| WorkGraphRefusal::DispatchRequiresCampaignTask(item_id.to_owned()).error())?;
    if campaign_revision != revision {
        return Err(WorkGraphRefusal::DispatchRevisionMismatch.error());
    }
    let terminal = fail_terminal_dispatch_tx(tx, item_id)?;
    if !terminal && !dispatch_claim_allowed(tx, &campaign_id, revision)? {
        return Err(rusqlite::Error::InvalidParameterName(
            "campaign is escalation_parked or is not in Dispatch phase".into(),
        ));
    }
    let intent_id = dispatch_intent_id_for_rearm(item_id, revision, ordinal, rearm_at);
    if let Some((intent, stored_hash)) = tx
        .query_row(
            "SELECT *,launch_payload_hash FROM work_dispatch_intent WHERE intent_id=?1",
            params![intent_id],
            |row| {
                Ok((
                    row_to_dispatch_intent(row)?,
                    row.get::<_, String>("launch_payload_hash")?,
                ))
            },
        )
        .optional()?
    {
        if stored_hash != launch_hash {
            return Err(WorkGraphRefusal::DispatchPayloadCorruption(intent_id.clone()).error());
        }
        return Ok(intent);
    }
    if terminal {
        return Err(WorkGraphRefusal::DispatchItemNotReady(item_id.to_owned()).error());
    }
    if ordinal > 1 {
        let predecessor = tx
            .query_row(
                "SELECT state FROM work_dispatch_intent
                 WHERE item_id=?1 AND campaign_revision=?2 AND ordinal=?3
                   AND (superseded_at IS NULL OR (intent_id=?4 AND failure_reason=?5))",
                params![
                    item_id,
                    revision,
                    ordinal - 1,
                    dispatch_intent_id_for_rearm(item_id, revision, ordinal - 1, rearm_at),
                    DISCARDED
                ],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .ok_or_else(|| {
                WorkGraphRefusal::MissingPrecedingDispatchAttempt(intent_id.clone()).error()
            })?;
        if predecessor != DispatchIntentState::Failed.as_str() {
            return Err(WorkGraphRefusal::PrecedingDispatchNotFailed(intent_id.clone()).error());
        }
    }
    if requires_merged_ref && merged_ref.is_none() {
        return Err(WorkGraphRefusal::RequiresMergedRef(item_id.to_owned()).error());
    }
    if requires_merged_ref && role.ends_with('v') {
        let binding: Option<String> = tx.query_row(
            "SELECT verifier_binding_json FROM work_items WHERE id=?1",
            params![item_id],
            |row| row.get(0),
        )?;
        let source_role = role.strip_suffix('v').unwrap_or("");
        let source: Option<Option<String>> = tx
            .query_row(
                "SELECT candidate_identity_json FROM work_items
             WHERE campaign_id=?1 AND campaign_revision=?2 AND campaign_role=?3",
                params![campaign_id, campaign_revision, source_role],
                |row| row.get(0),
            )
            .optional()?;
        match (binding, source.flatten()) {
            (None, None) => {}
            (Some(binding), Some(source)) => {
                let binding: prefrontal_core::work_graph::types::VerifierBindingV1 =
                    serde_json::from_str(&binding).map_err(|error| {
                        rusqlite::Error::InvalidParameterName(format!(
                            "invalid verifier binding: {error}"
                        ))
                    })?;
                let source: prefrontal_core::work_graph::types::CandidateIdentityV1 =
                    serde_json::from_str(&source).map_err(|error| {
                        rusqlite::Error::InvalidParameterName(format!(
                            "invalid candidate identity: {error}"
                        ))
                    })?;
                if binding.candidate_id != source.candidate_id
                    || binding.validates_candidate_generation != source.execution_generation
                {
                    return Err(rusqlite::Error::InvalidParameterName(format!(
                        "verifier_binding_mismatch:{item_id}"
                    )));
                }
            }
            _ => {
                return Err(rusqlite::Error::InvalidParameterName(format!(
                    "verifier_binding_mismatch:{item_id}"
                )))
            }
        }
    }
    let ready_sql =
        format!("SELECT EXISTS(SELECT 1 FROM work_items wi WHERE wi.id=?1 AND {READY_PREDICATE})");
    let ready: bool = tx.query_row(&ready_sql, params![item_id], |row| row.get(0))?;
    if !ready {
        return Err(WorkGraphRefusal::DispatchItemNotReady(item_id.to_owned()).error());
    }
    let is_verifier = role.ends_with('v') || role == "ec";
    let now = now_ms();
    if is_verifier {
        let inventory: i64 = tx.query_row(
            "SELECT verifier_inventory FROM work_graph_mint WHERE campaign_id=?1 AND revision=?2",
            params![campaign_id, campaign_revision],
            |row| row.get(0),
        )?;
        let charged: i64 = tx.query_row(
            "SELECT COALESCE(SUM(amount),0) FROM rigor_envelope_charge
             WHERE campaign_id=?1 AND kind='verifier_consult'",
            params![campaign_id],
            |row| row.get(0),
        )?;
        if charged >= inventory {
            return Err(WorkGraphRefusal::EnvelopeExhausted.error());
        }
        tx.execute(
            "INSERT INTO rigor_envelope_charge
             (campaign_id,charge_id,kind,amount,created_at)
             VALUES (?1,?2,'verifier_consult',1,?3)",
            params![campaign_id, format!("charge-{intent_id}"), now],
        )?;
    }
    let bg_task_id = dispatch_task_id(&intent_id);
    if let Some(payload_task_id) = launch_payload
        .get("backgroundTaskId")
        .and_then(serde_json::Value::as_str)
        .or_else(|| {
            launch_payload
                .get("background_task_id")
                .and_then(serde_json::Value::as_str)
        })
    {
        if payload_task_id != bg_task_id {
            return Err(WorkGraphRefusal::DispatchPayloadTaskMismatch(intent_id.clone()).error());
        }
    }
    tx.execute(
        "UPDATE work_items SET status='in_progress',state_version=state_version+1,claimed_by='campaign_dispatcher',
         claimed_at=?1,updated_at=?1 WHERE id=?2",
        params![now, item_id],
    )?;
    tx.execute(
        "INSERT INTO work_dispatch_intent
         (intent_id,item_id,campaign_id,campaign_revision,ordinal,bg_task_id,
          launch_payload_json,launch_payload_hash,state,failure_reason,created_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'pending',NULL,?9)",
        params![
            intent_id,
            item_id,
            campaign_id,
            campaign_revision,
            ordinal,
            bg_task_id,
            launch_payload_json,
            launch_hash,
            now
        ],
    )?;
    tx.query_row(
        "SELECT * FROM work_dispatch_intent WHERE intent_id=?1",
        params![intent_id],
        row_to_dispatch_intent,
    )
}

pub(crate) fn campaign_item_is_paused(
    conn: &rusqlite::Connection,
    item: &str,
) -> rusqlite::Result<bool> {
    conn.query_row("SELECT EXISTS(SELECT 1 FROM work_items w JOIN consult_pause p ON p.consult_id=w.campaign_id WHERE w.id=?1 AND p.resumed_at IS NULL)",[item],|row| row.get(0))
}

fn mint_graph_tx(
    tx: &rusqlite::Transaction<'_>,
    input: &MintGraphInput,
    now: i64,
) -> rusqlite::Result<MintGraphResult> {
    let graph_exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM work_graph_mint WHERE campaign_id=?1 AND revision=?2)",
        params![input.campaign_id, input.revision],
        |row| row.get(0),
    )?;
    if !graph_exists {
        let is_spec: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM consult WHERE consult_id=?1 AND consult_kind='spec')",
            params![input.campaign_id],
            |row| row.get(0),
        )?;
        if is_spec {
            // This shared transactional fence covers ordinary mint, composed mint,
            // and recovery/reconcile callers. Starting a zero-round refire or
            // inheriting an ancestor's answer is not approval of its new candidate.
            let requires_owner: bool = tx.query_row(
                "SELECT COALESCE(json_extract(spec_document_json,'$.mint'),'auto')='owner' FROM campaign WHERE campaign_id=?1",
                params![input.campaign_id], |row| row.get(0),
            )?;
            if requires_owner {
                let approved: bool = tx.query_row(
                    "SELECT COALESCE((SELECT d.round_index=MAX(0,c.spec_rounds_used-1)
                       AND d.verdict='FOLD_AND_MINT'
                       AND json_extract(d.payload_text,'$.decision') IN ('fold_and_mint','mint_over_ceiling')
                     FROM spec_decision d JOIN campaign c ON c.campaign_id=d.campaign_id
                     WHERE d.campaign_id=?1 AND d.kind='owner_answer' AND d.actor='campaign_owner' AND d.trigger IS NULL
                     ORDER BY d.created_at_ms DESC,d.seq DESC LIMIT 1),0)",
                    params![input.campaign_id], |row| row.get(0),
                )?;
                if !approved {
                    return Err(rusqlite::Error::InvalidParameterName(
                        "mint_owner_decision_required".into(),
                    ));
                }
            }
            // Owner authority is the newest owner answer recorded on this campaign
            // itself; answers copied from a refire source were decided about another
            // fold and authorise nothing here. It must be fold-and-mint: a later
            // park (or split) on this campaign withdraws an earlier fold-and-mint,
            // and also blocks the automated path below.
            let newest_own_answer =
                crate::spec_decision::newest_own_owner_answer_verdict(tx, &input.campaign_id)?;
            let owner_authorized = newest_own_answer
                == Some(Some(crate::spec_decision::SpecDecisionVerdict::FoldAndMint));
            let owner_withheld = newest_own_answer
                == Some(Some(crate::spec_decision::SpecDecisionVerdict::Escalate));
            let automated_authorized: bool = tx.query_row(
                "SELECT EXISTS(
                   SELECT 1 FROM spec_decision
                   WHERE campaign_id=?1 AND kind='verdict'
                     AND verdict='FOLD_AND_MINT'
                 )",
                params![input.campaign_id],
                |row| row.get(0),
            )?;
            let blocking_findings: i64 = tx
                .query_row(
                    "SELECT CAST(json_extract(finding_counts_json,'$.blocking') AS INTEGER)
                     FROM spec_round WHERE campaign_id=?1 ORDER BY round DESC LIMIT 1",
                    params![input.campaign_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .optional()?
                .flatten()
                .unwrap_or(0)
                .max(0);
            if !owner_authorized
                && (owner_withheld || !(automated_authorized && blocking_findings == 0))
            {
                return Err(rusqlite::Error::InvalidParameterName(
                    "spec graph mint requires zero blocking findings with a FOLD_AND_MINT verdict or an explicit owner decision".into(),
                ));
            }
        }
    }

    let payload_json = serde_json::to_string(input)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let mint_hash = payload_hash(&payload_json);
    if let Some((epic_id, stored_hash)) = tx
        .query_row(
            "SELECT epic_id,payload_hash FROM work_graph_mint WHERE campaign_id=?1 AND revision=?2",
            params![input.campaign_id, input.revision],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?
    {
        if stored_hash != mint_hash {
            return Err(WorkGraphRefusal::MintPayloadCorruption(format!(
                "{} revision {}",
                input.campaign_id, input.revision
            ))
            .error());
        }
        let mut statement = tx.prepare(
            "SELECT id FROM work_items WHERE campaign_id=?1 AND campaign_revision=?2
             ORDER BY campaign_role",
        )?;
        let item_ids = statement
            .query_map(params![input.campaign_id, input.revision], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        drop(statement);
        return Ok(MintGraphResult {
            epic_id,
            item_ids,
            payload_hash: mint_hash,
            replayed: true,
        });
    }

    let controller_id: Option<String> = tx
        .query_row(
            "SELECT controller_work_id FROM consult WHERE consult_id=?1",
            params![input.campaign_id],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let epic_id = insert_campaign_item(
        tx,
        input,
        "e",
        WorkItemType::Epic,
        &input.epic_title,
        Some(&input.spec_document_ref),
        None,
        controller_id.as_deref(),
        None,
        &mint_hash,
        false,
        now,
    )?;
    let mut item_ids = vec![epic_id.clone()];
    for (index, slice) in input.slices.iter().enumerate() {
        let ordinal = index + 1;
        let role = format!("s{ordinal}");
        let criteria = slice.acceptance_criteria.join("\n");
        let description = slice
            .description
            .clone()
            .unwrap_or_else(|| serde_json::json!({"fileFence": slice.file_fence}).to_string());
        let file_fence_json = serde_json::to_string(&slice.file_fence)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        item_ids.push(insert_campaign_item(
            tx,
            input,
            &role,
            WorkItemType::Task,
            &slice.title,
            Some(&description),
            Some(&criteria),
            Some(&epic_id),
            Some(&file_fence_json),
            &mint_hash,
            false,
            now,
        )?);
    }
    if matches!(input.rigor, RigorLevel::R2 | RigorLevel::R3) {
        for ordinal in 1..=input.slices.len() {
            let role = format!("s{ordinal}v");
            item_ids.push(insert_campaign_item(
                tx,
                input,
                &role,
                WorkItemType::Task,
                &format!("Verify slice {ordinal}"),
                Some("Audit the merged slice diff and park findings for triage."),
                Some("The merged diff has been audited and every finding is durably triaged."),
                Some(&epic_id),
                None,
                &mint_hash,
                true,
                now,
            )?);
        }
    }
    if input.rigor == RigorLevel::R3 {
        item_ids.push(insert_campaign_item(
            tx,
            input,
            "ec",
            WorkItemType::Task,
            "Verify epic close",
            Some("Audit the complete merged epic before guarded close."),
            Some("The complete epic diff has been audited and every finding is durably triaged."),
            Some(&epic_id),
            None,
            &mint_hash,
            true,
            now,
        )?);
    }

    for (index, slice) in input.slices.iter().enumerate() {
        let role = format!("s{}", index + 1);
        for dependency in &slice.dependencies {
            insert_campaign_edge(
                tx,
                input,
                &format!("s{dependency}"),
                &role,
                WorkItemDepType::Blocks,
                now,
            )?;
        }
    }
    if matches!(input.rigor, RigorLevel::R2 | RigorLevel::R3) {
        for ordinal in 1..=input.slices.len() {
            let slice_role = format!("s{ordinal}");
            let verifier_role = format!("s{ordinal}v");
            insert_campaign_edge(
                tx,
                input,
                &slice_role,
                &verifier_role,
                WorkItemDepType::Blocks,
                now,
            )?;
            insert_campaign_edge(
                tx,
                input,
                &verifier_role,
                &slice_role,
                WorkItemDepType::Validates,
                now,
            )?;
        }
    }
    if input.rigor == RigorLevel::R3 {
        for ordinal in 1..=input.slices.len() {
            insert_campaign_edge(
                tx,
                input,
                &format!("s{ordinal}"),
                "ec",
                WorkItemDepType::Blocks,
                now,
            )?;
            insert_campaign_edge(
                tx,
                input,
                &format!("s{ordinal}v"),
                "ec",
                WorkItemDepType::Blocks,
                now,
            )?;
        }
        insert_campaign_edge(tx, input, "ec", "e", WorkItemDepType::Validates, now)?;
    }
    let verifier_inventory = match input.rigor {
        RigorLevel::R1 => 0,
        RigorLevel::R2 => input.slices.len() as i64,
        RigorLevel::R3 => input.slices.len() as i64 + 1,
    };
    tx.execute(
        "INSERT INTO work_graph_mint
         (campaign_id,revision,epic_id,payload_hash,payload_json,rigor,verifier_inventory,created_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        params![
            input.campaign_id,
            input.revision,
            epic_id,
            mint_hash,
            payload_json,
            input.rigor.as_str(),
            verifier_inventory,
            now,
        ],
    )?;
    Ok(MintGraphResult {
        epic_id,
        item_ids,
        payload_hash: payload_hash(
            &serde_json::to_string(input)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?,
        ),
        replayed: false,
    })
}

fn rejection_excerpt(notes: &str) -> String {
    let normalized = notes.split_whitespace().collect::<Vec<_>>().join(" ");
    let normalized = if normalized.is_empty() {
        "delivery rejected"
    } else {
        normalized.as_str()
    };
    normalized.chars().take(500).collect()
}

fn rejection_history_contains(history_json: &str, task_id: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(history_json)
        .ok()
        .and_then(|value| value.as_array().cloned())
        .is_some_and(|entries| {
            entries.iter().any(|entry| {
                entry.get("taskId").and_then(serde_json::Value::as_str) == Some(task_id)
            })
        })
}

fn append_rejection_history(history_json: &str, task_id: &str, now: i64, notes: &str) -> String {
    let mut entries = serde_json::from_str::<serde_json::Value>(history_json)
        .ok()
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default();
    entries.push(serde_json::json!({
        "taskId": task_id,
        "rejectedAt": now,
        "notesExcerpt": rejection_excerpt(notes),
    }));
    let keep = (MAX_DISPATCH_ATTEMPTS as usize).saturating_add(1);
    if entries.len() > keep {
        entries.drain(0..entries.len() - keep);
    }
    serde_json::Value::Array(entries).to_string()
}

fn ensure_slice_exhaustion_wake_tx(
    tx: &rusqlite::Transaction<'_>,
    item_id: &str,
    attempts_used: i64,
    excerpt: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let (campaign_id, title, session, caller_kind, rearm_at): (
        String,
        String,
        Option<String>,
        String,
        Option<i64>,
    ) = tx.query_row(
        "SELECT wi.campaign_id,wi.title,c.caller_session,c.caller_kind,wi.rearm_at
         FROM work_items wi JOIN consult c ON c.consult_id=wi.campaign_id
         WHERE wi.id=?1",
        params![item_id],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        },
    )?;
    let transport = if caller_kind == "primary" {
        "live_server"
    } else {
        "in_process"
    };
    let payload = serde_json::json!({
        "target_session_id": session,
        "no_reply": false,
        "transport": transport,
        "target_is_subagent": caller_kind != "primary",
        "resolve_prompt_context": true,
        "campaign_id": campaign_id,
        "status": "failed",
        "publication_status": "failed",
        "parts": [{"type":"text","text":system_reminder_text(&format!("Spec slice {item_id} is exhausted after {attempts_used} attempts: {excerpt}"))}],
        "kind": "spec_dispatch_exhausted",
        "work_item_id": item_id,
        "slice_id": item_id,
        "slice_title": title,
        "attempts_used": attempts_used,
        "last_rejection_excerpt": excerpt,
    })
    .to_string();
    // Re-arming a slice starts a new attempt series whose count starts again,
    // so the attempt number alone repeats. The slice's last re-arm time (0
    // before any re-arm) names the series; without it the inbox would answer
    // a later exhaustion with the first notice's receipt and file nothing.
    let key = format!(
        "notify-slice-exhausted-{item_id}-{}-{attempts_used}",
        rearm_at.unwrap_or(0)
    );
    match crate::inbox::adopt_f::post_tx(
        tx,
        "spec_caller_notice",
        &key,
        None,
        session.as_deref().unwrap_or(""),
        &serde_json::from_str(&payload).unwrap(),
        now,
    )? {
        crate::inbox::CoreNoticeOutcome::Inserted { .. } => {}
        crate::inbox::CoreNoticeOutcome::Refused { code } => tracing::warn!(
            item_id,
            key = %key,
            code = %code,
            "the inbox refused the owner notice for an exhausted spec slice"
        ),
        crate::inbox::CoreNoticeOutcome::Unresolved { reason } => tracing::warn!(
            item_id,
            key = %key,
            reason,
            "the owner notice for an exhausted spec slice has no inbox target"
        ),
    }
    Ok(())
}

pub(crate) fn record_campaign_delivery_rejection_tx(
    tx: &rusqlite::Transaction<'_>,
    background_task_id: &str,
    notes: &str,
    now: i64,
) -> rusqlite::Result<CampaignDeliveryRejectionOutcome> {
    let finalized: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM manager_task
         WHERE background_task_id=?1 AND finalized_at IS NOT NULL)",
        params![background_task_id],
        |row| row.get(0),
    )?;
    if !finalized {
        return Ok(CampaignDeliveryRejectionOutcome::NotCampaignDelivery);
    }
    let execution_terminal_at: i64 = tx.query_row(
        "SELECT COALESCE(completed_at,time_updated,time_created)
         FROM manager_task WHERE background_task_id=?1",
        params![background_task_id],
        |row| row.get(0),
    )?;
    let candidate: Option<(
        String,
        String,
        String,
        i64,
        Option<String>,
        String,
        String,
        Option<i64>,
    )> = tx
        .query_row(
            "SELECT wi.id,wi.campaign_id,wi.status,wi.campaign_revision,
                    wi.parent_id,wi.rejection_history_json,wi.campaign_role,wi.rearm_at
             FROM work_items wi
             WHERE wi.campaign_id IS NOT NULL
               AND wi.campaign_role LIKE 's%'
               AND wi.campaign_role NOT LIKE '%v'
               AND (EXISTS(
                    SELECT 1 FROM work_item_executions e
                     WHERE e.work_item_id=wi.id AND e.background_task_id=?1
                       AND e.adoption_state IS NULL
               ) OR EXISTS(
                    SELECT 1 FROM work_dispatch_intent i
                    WHERE i.item_id=wi.id AND i.bg_task_id=?1
               ))
             ORDER BY CASE wi.status WHEN 'done' THEN 0 WHEN 'cancelled' THEN 2 ELSE 1 END,
                      wi.id LIMIT 1",
            params![background_task_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                ))
            },
        )
        .optional()?;
    let Some((item_id, campaign_id, status, revision, _parent_id, history_json, _role, rearm_at)) =
        candidate
    else {
        return Ok(CampaignDeliveryRejectionOutcome::NotCampaignDelivery);
    };
    // If the slice was explicitly re-armed after this execution ended, the rejection belongs to
    // the previous attempt series and must not create or update the current epic-failure record.
    if rearm_at.is_some_and(|rearm_at| rearm_at > execution_terminal_at) {
        return Ok(CampaignDeliveryRejectionOutcome::NotCampaignDelivery);
    }
    if status != "done" && rejection_history_contains(&history_json, background_task_id) {
        if status == "cancelled"
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_epic_failure WHERE item_id=?1)",
                params![item_id],
                |row| row.get(0),
            )?
        {
            return Ok(CampaignDeliveryRejectionOutcome::SliceExhausted { item_id });
        }
        return Ok(CampaignDeliveryRejectionOutcome::AlreadyReopened { item_id });
    }

    // The intent bound to this task is admissible even when already superseded: a
    // task that terminalized without completing had its intent settled negatively
    // (and superseded) at terminalization, and the rejection recorded afterwards is
    // what reopens the slice. Requiring a live intent there left the slice
    // in_progress with nothing running and nothing able to re-arm it. Only an
    // unrelated intent of the same item must still be live to stand in.
    let accepted_intent: Option<(String, i64, String, String, String)> = tx
        .query_row(
            "SELECT intent_id,ordinal,launch_payload_json,launch_payload_hash,campaign_id
             FROM work_dispatch_intent
              WHERE item_id=?2
                AND (bg_task_id=?1 OR superseded_at IS NULL)
             ORDER BY CASE WHEN bg_task_id=?1 THEN 0 ELSE 1 END,ordinal DESC
             LIMIT 1",
            params![background_task_id, item_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()?;
    let Some((intent_id, prior_ordinal, launch_payload, launch_hash, intent_campaign_id)) =
        accepted_intent
    else {
        return Ok(CampaignDeliveryRejectionOutcome::NotCampaignDelivery);
    };
    if intent_campaign_id != campaign_id {
        return Ok(CampaignDeliveryRejectionOutcome::NotCampaignDelivery);
    }

    // Mark the rejected dispatch intent as failed before appending rejection history. Leaving it
    // `settled` would make the intent look like accepted delivery.
    tx.execute(
        "UPDATE work_dispatch_intent
         SET state='failed',failure_reason='delivery_rejected',settled_at=?2,
             superseded_at=COALESCE(superseded_at,?2)
         WHERE intent_id=?1",
        params![intent_id, now],
    )?;

    let excerpt = rejection_excerpt(notes);
    let history = append_rejection_history(&history_json, background_task_id, now, notes);
    let worker_attempt = prior_ordinal.saturating_sub(dispatch_budget_offsets_tx(
        tx,
        &item_id,
        revision,
        prior_ordinal,
    )?);
    if worker_attempt >= MAX_DISPATCH_ATTEMPTS {
        // Keep a failed dispatch-intent row for the final rejection even though no retry will be
        // launched. Its prior+1 ordinal records the event outside the launchable retry range.
        let terminal_ordinal = prior_ordinal + 1;
        let terminal_intent_id =
            dispatch_intent_id_for_rearm(&item_id, revision, terminal_ordinal, rearm_at);
        let terminal_task_id = dispatch_task_id(&terminal_intent_id);
        tx.execute(
            "INSERT INTO work_dispatch_intent
             (intent_id,item_id,campaign_id,campaign_revision,ordinal,bg_task_id,
              launch_payload_json,launch_payload_hash,state,failure_reason,created_at,settled_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'failed','delivery_rejected',?9,?9)
             ON CONFLICT(intent_id) DO NOTHING",
            params![
                terminal_intent_id,
                item_id,
                campaign_id,
                revision,
                terminal_ordinal,
                terminal_task_id,
                launch_payload,
                launch_hash,
                now,
            ],
        )?;
        tx.execute(
            "UPDATE work_items
             SET state_version=state_version+1,status='cancelled',claimed_by=NULL,claimed_at=NULL,
                 completed_at=NULL,rejection_history_json=?2,updated_at=?3
             WHERE id=?1 AND status!='cancelled'",
            params![item_id, history, now],
        )?;
        // The verifier role is derived from the slice role, not from its
        // title; use the numeric suffix preserved in campaign_role.
        let slice_role: String = tx.query_row(
            "SELECT campaign_role FROM work_items WHERE id=?1",
            params![item_id],
            |row| row.get(0),
        )?;
        tx.execute(
            "UPDATE work_items SET status='cancelled',state_version=state_version+1,claimed_by=NULL,claimed_at=NULL,updated_at=?2
             WHERE campaign_id=?1 AND campaign_role=?3 AND status!='cancelled'",
            params![campaign_id, now, format!("{slice_role}v")],
        )?;
        tx.execute(
            "INSERT INTO work_epic_failure
             (epic_id,campaign_id,item_id,campaign_revision,attempt_ordinal,failure_reason,created_at,updated_at)
             VALUES ((SELECT parent_id FROM work_items WHERE id=?1),?2,?1,?3,?4,'delivery_rejected',?5,?5)
             ON CONFLICT(epic_id) DO UPDATE SET attempt_ordinal=excluded.attempt_ordinal,
               failure_reason=excluded.failure_reason,updated_at=excluded.updated_at",
            params![item_id, campaign_id, revision, worker_attempt, now],
        )?;
        ensure_slice_exhaustion_wake_tx(tx, &item_id, worker_attempt, &excerpt, now)?;
        return Ok(CampaignDeliveryRejectionOutcome::SliceExhausted { item_id });
    }

    let next_ordinal = prior_ordinal + 1;
    let next_intent_id = dispatch_intent_id_for_rearm(&item_id, revision, next_ordinal, rearm_at);
    let next_task_id = dispatch_task_id(&next_intent_id);
    tx.execute(
        "INSERT INTO work_dispatch_intent
         (intent_id,item_id,campaign_id,campaign_revision,ordinal,bg_task_id,
          launch_payload_json,launch_payload_hash,state,failure_reason,created_at,settled_at)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'failed','delivery_rejected',?9,?9)
         ON CONFLICT(intent_id) DO NOTHING",
        params![
            next_intent_id,
            item_id,
            campaign_id,
            revision,
            next_ordinal,
            next_task_id,
            launch_payload,
            launch_hash,
            now,
        ],
    )?;
    tx.execute(
        "UPDATE work_items
         SET state_version=state_version+1,status='open',claimed_by=NULL,claimed_at=NULL,completed_at=NULL,
             rejection_history_json=?2,updated_at=?3
         WHERE id=?1 AND status!='cancelled'",
        params![item_id, history, now],
    )?;
    let slice_role: String = tx.query_row(
        "SELECT campaign_role FROM work_items WHERE id=?1",
        params![item_id],
        |row| row.get(0),
    )?;
    tx.execute(
        "UPDATE work_items SET status='blocked',state_version=state_version+1,claimed_by=NULL,claimed_at=NULL,updated_at=?2
         WHERE campaign_id=?1 AND campaign_role=?3 AND status NOT IN ('cancelled','done')",
        params![campaign_id, now, format!("{slice_role}v")],
    )?;
    Ok(CampaignDeliveryRejectionOutcome::Reopened {
        item_id,
        next_ordinal,
    })
}

impl AlfonsoCoreStore {
    /// Reopen a campaign slice after a finalized delivery is rejected.
    ///
    /// Finalization calls the transaction-level helper so task finalization and slice reopening
    /// commit together. This wrapper remains for retries and rows created before the atomic path.
    pub fn record_campaign_delivery_rejection(
        &self,
        background_task_id: &str,
        notes: &str,
        now: i64,
    ) -> Result<CampaignDeliveryRejectionOutcome, WorkGraphStoreError> {
        if background_task_id.trim().is_empty() {
            return Err(WorkGraphStoreError(
                "rejection requires a background task id".into(),
            ));
        }
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let outcome =
                record_campaign_delivery_rejection_tx(&tx, background_task_id, notes, now)?;
            tx.commit()?;
            Ok(outcome)
        })
        .map_err(err)
    }

    /// Atomically create an authorized spec graph and advance both campaign
    /// authorities to dispatch. A replay does not modify retired audit rows:
    /// graph rows and phase records are the complete dispatch authority.
    pub fn mint_spec_graph(
        &self,
        input: &MintGraphInput,
        fence: CampaignFence,
        now: i64,
    ) -> Result<MintGraphResult, WorkGraphStoreError> {
        self.mint_spec_graph_with_fence_waits(input, fence, now, &[])
    }

    /// Complete successful graphs, including ones left open by an older core,
    /// or recreate the human-verification wake derived from the live graph.
    #[cfg(test)]
    pub fn recover_spec_graph_wake(
        &self,
        campaign_id: &str,
        revision: i64,
        now: i64,
    ) -> Result<bool, WorkGraphStoreError> {
        let plan = self.plan_spec_partial_close(campaign_id, revision, now)?;
        self.recover_spec_graph_wake_with_saved_work(
            campaign_id,
            revision,
            now,
            self.spec_graph_state(campaign_id, revision)?,
            plan.as_ref().map(|plan| (plan, [].as_slice())),
        )
    }

    /// Recover verification and graph closure. Partial closes require the
    /// current plan and saved work checked outside the writer. `observed_state`
    /// avoids opening the writer on a no-op; it never authorizes a mutation.
    pub fn recover_spec_graph_wake_with_saved_work(
        &self,
        campaign_id: &str,
        revision: i64,
        now: i64,
        observed_state: Option<SpecGraphState>,
        saved_work: Option<CheckedSavedWork<'_>>,
    ) -> Result<bool, WorkGraphStoreError> {
        if !matches!(
            observed_state,
            Some(SpecGraphState::AwaitingVerification | SpecGraphState::Closable)
        ) {
            return Ok(false);
        }
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction_with_behavior(
                connection,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            // A leaf or owner decision may have changed after preparation.
            // Recheck only this campaign revision under the write lock.
            let changed = match spec_graph_projection_conn(&tx, campaign_id, revision)? {
                Some(projection)
                    if projection.state == SpecGraphState::AwaitingVerification
                        && saved_work.is_none() =>
                {
                    ensure_awaiting_verification_wake_tx(
                        &tx,
                        campaign_id,
                        revision,
                        &projection,
                        now,
                    )?
                }
                Some(projection) if projection.state == SpecGraphState::Closable => matches!(
                    settle_closable_spec_graph_tx(&tx, campaign_id, revision, now, saved_work)?,
                    Some(SettledSpecGraph::Completed | SettledSpecGraph::ClosedPartial { .. })
                ),
                _ => false,
            };
            tx.commit_input()?;
            Ok(changed)
        })
        .map_err(err)
    }

    /// Spec campaigns in dispatch whose minted graph has an open epic and no
    /// open leaf: nothing in them can run, so each needs a close, a grace wait
    /// or an owner re-arm. Reads only dispatch-phase consults (indexed by phase)
    /// and each graph's children (indexed by campaign and parent).
    pub fn list_closable_spec_graph_campaigns(
        &self,
        limit: usize,
    ) -> Result<Vec<(String, i64)>, WorkGraphStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(
                "SELECT c.consult_id,p.spec_rounds_used
                 FROM consult c
                 JOIN campaign p ON p.campaign_id=c.consult_id
                 JOIN work_graph_mint m ON m.campaign_id=c.consult_id AND m.revision=p.spec_rounds_used
                 JOIN work_items epic ON epic.id=m.epic_id
                 WHERE c.phase='dispatch' AND c.consult_kind='spec' AND p.phase='dispatch'
                   AND epic.status NOT IN ('done','cancelled')
                   AND EXISTS (SELECT 1 FROM work_items wi
                               WHERE wi.campaign_id=c.consult_id AND wi.parent_id=m.epic_id)
                   AND NOT EXISTS (SELECT 1 FROM work_items wi
                                   WHERE wi.campaign_id=c.consult_id AND wi.parent_id=m.epic_id
                                     AND wi.status NOT IN ('done','cancelled'))
                 ORDER BY c.consult_id LIMIT ?1",
            )?;
            let rows = statement
                .query_map(params![limit as i64], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }
}

fn row_to_alias_candidate(row: &Row<'_>) -> rusqlite::Result<WorkAliasCandidate> {
    Ok(WorkAliasCandidate {
        campaign_id: row.get(0)?,
        campaign_revision: row.get(1)?,
        role: row.get(2)?,
        work_item_id: row.get(3)?,
        epic_title: row.get(4)?,
    })
}

fn row_to_unsettled_execution(row: &Row<'_>) -> rusqlite::Result<UnsettledWorkExecution> {
    Ok(UnsettledWorkExecution {
        work_item_id: row.get(0)?,
        background_task_id: row.get(1)?,
        task_state: row.get(2)?,
        session_id: row.get(7)?,
        completed_at: row.get(8)?,
        finalized_at: row.get(3)?,
        has_result: row.get::<_, i64>(6)? != 0,
        latest_result_text: row.get("latest_result_text")?,
        declaration_count: row.get("declaration_count")?,
        terminal_at: row.get(4)?,
        work_item_created_at: row.get(9)?,
        terminal_reason: row.get(10)?,
        worktree_json: row.get(5)?,
        settlement_generation: row.get(13)?,
        follow_up_failure: row.get(14)?,
    })
}

// A settled item's relaunch ancestry is usually empty, so walk it first and probe
// executions by task id. Left to choose, SQLite can scan every execution instead,
// and this runs while settle holds the store's writer.
const SETTLEMENT_RELAUNCH_ANCESTORS_SQL: &str =
    "WITH RECURSIVE prior_tasks(task_id,caller_session_id) AS (
               SELECT edge.prior_background_task_id,edge.caller_session_id
               FROM work_execution_relaunch edge
               JOIN manager_task current_task
                 ON current_task.background_task_id=?1
                AND current_task.parent_session_id=edge.caller_session_id
               WHERE edge.relaunched_background_task_id=?1
               UNION
               SELECT edge.prior_background_task_id,edge.caller_session_id
               FROM work_execution_relaunch edge
               JOIN prior_tasks prior
                 ON edge.relaunched_background_task_id=prior.task_id
                AND edge.caller_session_id=prior.caller_session_id
             )
             SELECT DISTINCT execution.work_item_id,execution.background_task_id
             FROM prior_tasks prior
             CROSS JOIN work_item_executions execution
               ON execution.background_task_id=prior.task_id
              AND execution.terminal_state IS NULL
              AND execution.adoption_state IS NULL
             JOIN work_items item ON item.id=execution.work_item_id
             WHERE execution.work_item_id!=?2
               AND item.status NOT IN ('done','cancelled')
             ORDER BY execution.work_item_id,execution.background_task_id";

/// Retire every failed item in a relaunch chain before the replacement is marked
/// done. Keeping both updates in the settlement transaction prevents a crash from
/// hiding the replacement while leaving the accepted settle visible, or vice versa.
fn supersede_relaunch_ancestors_tx(
    tx: &rusqlite::Transaction<'_>,
    settled_item_id: &str,
    settled_task_id: &str,
    now: i64,
) -> rusqlite::Result<Vec<String>> {
    let prior_executions = {
        let mut statement = tx.prepare(SETTLEMENT_RELAUNCH_ANCESTORS_SQL)?;
        let rows = statement
            .query_map(params![settled_task_id, settled_item_id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };

    for (item_id, task_id) in &prior_executions {
        tx.execute(
            "UPDATE work_item_executions
             SET terminal_state='superseded_by_relaunch',terminalized_at=?1
             WHERE work_item_id=?2 AND background_task_id=?3
               AND terminal_state IS NULL",
            params![now, item_id, task_id],
        )?;
    }
    let affected_items = prior_executions
        .iter()
        .map(|(item_id, _)| item_id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    for item_id in &affected_items {
        tx.execute(
            "UPDATE work_items
             SET state_version=state_version+1,status='cancelled',cancellation_reason=?1,updated_at=?2
             WHERE id=?3 AND status NOT IN ('done','cancelled')",
            params![
                format!("superseded by relaunch settlement {settled_item_id}"),
                now,
                item_id
            ],
        )?;
    }
    Ok(affected_items)
}

impl AlfonsoCoreStore {
    /// Resolve one campaign-local role without guessing between live campaigns.
    /// Full ids are handled by the module because they do not need a database read.
    pub fn resolve_work_alias(
        &self,
        alias: &str,
        campaign_id: Option<&str>,
        caller_directory: Option<&str>,
    ) -> Result<Vec<WorkAliasCandidate>, WorkGraphStoreError> {
        self.with_conn(|connection| {
            let mut sql = String::from(
                "SELECT wi.campaign_id,wi.campaign_revision,wi.campaign_role,wi.id,epic.title
                 FROM work_items wi INDEXED BY work_items_campaign_role_idx
                 JOIN campaign c ON c.campaign_id=wi.campaign_id
                 JOIN consult owner ON owner.consult_id=wi.campaign_id
                 JOIN work_items epic INDEXED BY work_items_campaign_ready_idx ON epic.campaign_id=wi.campaign_id
                   AND epic.campaign_revision=wi.campaign_revision AND epic.campaign_role='e'
                 WHERE wi.campaign_role=?1
                   AND c.phase NOT IN ('done','failed','superseded')",
            );
            if campaign_id.is_some() {
                sql.push_str(" AND wi.campaign_id=?2");
            }
            if caller_directory.is_some() {
                sql.push_str(if campaign_id.is_some() {
                    " AND owner.caller_directory=?3"
                } else {
                    " AND owner.caller_directory=?2"
                });
            }
            sql.push_str(" ORDER BY wi.campaign_id,wi.campaign_revision DESC");
            let mut statement = connection.prepare(&sql)?;
            let rows = match (campaign_id, caller_directory.map(directory_key)) {
                (Some(campaign_id), Some(directory)) => statement.query_map(
                    params![alias, campaign_id, directory],
                    row_to_alias_candidate,
                )?,
                (Some(campaign_id), None) => {
                    statement.query_map(params![alias, campaign_id], row_to_alias_candidate)?
                }
                (None, Some(directory)) => {
                    statement.query_map(params![alias, directory], row_to_alias_candidate)?
                }
                (None, None) => statement.query_map(params![alias], row_to_alias_candidate)?,
            };
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(err)
    }

    /// Return the campaign owner for an item, if the item belongs to a campaign.
    pub fn work_item_campaign(
        &self,
        item_id: &str,
    ) -> Result<Option<(String, i64, Option<String>)>, WorkGraphStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT campaign_id,campaign_revision,campaign_role FROM work_items WHERE id=?1 AND campaign_id IS NOT NULL",
                    params![item_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
        })
        .map_err(err)
    }

    /// Whether a work item is a strike-cancelled campaign slice: cancelled, with at least one
    /// failed dispatch attempt that a rearm has not superseded in the item's own campaign
    /// revision. This is the predicate `rearm_slice` enforces before it re-arms, so a reader
    /// that reports "strike-cancelled" never offers a rearm the store would refuse.
    pub fn work_item_strike_cancelled(&self, item_id: &str) -> Result<bool, WorkGraphStoreError> {
        self.with_conn(|connection| {
            connection.query_row(
                "SELECT EXISTS(
                   SELECT 1 FROM work_items wi
                   JOIN work_dispatch_intent d
                     ON d.item_id=wi.id AND d.campaign_revision=wi.campaign_revision
                   WHERE wi.id=?1 AND wi.status='cancelled'
                     AND d.state='failed' AND d.superseded_at IS NULL
                 )",
                params![item_id],
                |row| row.get::<_, bool>(0),
            )
        })
        .map_err(err)
    }

    pub fn work_item_infrastructure_failed(
        &self,
        item_id: &str,
    ) -> Result<bool, WorkGraphStoreError> {
        self.with_conn(|connection| infrastructure_failed_slice(connection, item_id))
            .map_err(err)
    }

    /// Whether a live slice may re-arm off its latest execution: the
    /// execution is terminal in `error` or `interrupt` and captured no
    /// delivery. The `work` tool gates its id-only slice retry on this
    /// alongside the cancelled, strike-cancelled and infrastructure-failed
    /// states, so a slice stuck on a poisoned session can reach a new one.
    /// Non-infrastructure failures nominate a continuation execution. The
    /// module checks for saved work before promising or preserving continuity.
    pub fn work_item_failed_execution_rearmable(
        &self,
        item_id: &str,
    ) -> Result<bool, WorkGraphStoreError> {
        self.with_conn(|connection| {
            // An item with no campaign revision (a standalone item, or a child
            // attached to a campaign epic by hand) is never a slice to re-arm.
            let revision: Option<i64> = connection
                .query_row(
                    "SELECT campaign_revision FROM work_items WHERE id=?1",
                    params![item_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .optional()?
                .flatten();
            revision.map_or(Ok(false), |revision| {
                failed_execution_rearmable_conn(connection, item_id, revision)
            })
        })
        .map_err(err)
    }

    /// Drop an explicit continuation and its implicit fallback in the same write
    /// as the reason. A repeat, or a re-arm a newer one replaced, leaves the
    /// recorded reason unchanged.
    pub fn drop_rearm_continuation(
        &self,
        item_id: &str,
        rearm_at: i64,
        execution: &str,
        reason: &str,
    ) -> Result<bool, WorkGraphStoreError> {
        self.with_conn(|connection| {
            connection.execute(
                "UPDATE work_rearm_saga
                 SET continue_from=NULL,continue_bg_task_id=NULL,continuation_drop_reason=?4
                 WHERE item_id=?1 AND rearm_at=?2 AND continue_from=?3
                   AND EXISTS(SELECT 1 FROM work_items WHERE id=?1 AND rearm_at=?2)",
                params![item_id, rearm_at, execution, reason],
            )
        })
        .map(|updated| updated != 0)
        .map_err(err)
    }

    pub fn rearm_continuation_drop_reasons(
        &self,
        item_id: &str,
    ) -> Result<Vec<String>, WorkGraphStoreError> {
        self.with_conn(|connection| {
            let mut statement = connection.prepare(
                "SELECT continuation_drop_reason FROM work_rearm_saga
                 WHERE item_id=?1 AND continuation_drop_reason IS NOT NULL ORDER BY rearm_at",
            )?;
            let rows = statement.query_map([item_id], |row| row.get(0))?.collect();
            rows
        })
        .map_err(err)
    }

    /// Cancel a campaign item and its cascade over parentage and `blocks` edges (within the
    /// same campaign). The reply names every member of that closure: the ones this call
    /// cancelled and the ones that were already done or cancelled, so a caller stopping
    /// workers can reach the executions of every member, not only the newly cancelled ones.
    pub fn cancel_campaign_item_closure(
        &self,
        item_id: &str,
    ) -> Result<CampaignItemCancellation, WorkGraphStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let campaign_id = tx
                .query_row(
                    "SELECT campaign_id FROM work_items WHERE id=?1",
                    params![item_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()?
                .flatten()
                .ok_or_else(|| {
                    rusqlite::Error::InvalidParameterName(format!(
                        "Campaign item cancellation requires a campaign-owned item: {item_id}"
                    ))
                })?;
            // The cascade walks BOTH parentage and 'blocks' edges. Edges alone are not
            // enough: an epic has no outgoing edge to its slices (the slice chain is
            // s1 -> s2 -> s3, and the epic sits above it via parent_id), so an
            // edge-only walk cancelled the epic and left every slice open. That reads
            // as success (the verb returns the ids it cancelled) while the slices stay
            // dispatchable, which is the worst possible shape for a stop verb:
            // cancelling an epic must stop its slices too, not leave them queued.
            const CLOSURE: &str = "WITH RECURSIVE cancelled(id) AS (
                   SELECT ?1
                   UNION
                   SELECT wi.id FROM work_items wi
                   JOIN cancelled c ON wi.parent_id=c.id
                   WHERE wi.campaign_id=?2
                   UNION
                   SELECT d.to_id FROM work_item_deps d
                   JOIN cancelled c ON d.from_id=c.id
                   JOIN work_items wi ON wi.id=d.to_id
                   WHERE d.type='blocks' AND wi.campaign_id=?2
                 )";
            let mut stmt = tx.prepare(&format!(
                "{CLOSURE} SELECT wi.id, wi.status IN ('done','cancelled') FROM work_items wi
                   JOIN cancelled c ON c.id=wi.id
                   ORDER BY wi.id"
            ))?;
            let closure = stmt
                .query_map(params![item_id, campaign_id], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(stmt);
            let mut outcome = CampaignItemCancellation::default();
            for (id, terminal) in closure {
                if terminal {
                    outcome.already_terminal.push(id);
                } else {
                    outcome.cancelled.push(id);
                }
            }
            let cancelled_at = now_ms();
            tx.execute(
                &format!(
                    "{CLOSURE} UPDATE work_items SET status='cancelled',state_version=state_version+1,updated_at=?3,cancellation_reason=?4
                     WHERE id IN (SELECT id FROM cancelled) AND status NOT IN ('done','cancelled')"
                ),
                params![item_id, campaign_id, cancelled_at, format!("owner_cancelled:{item_id}:{cancelled_at}")],
            )?;
            // Cancelling a slice that already stopped on exhausted attempts or an
            // infrastructure failure records that stop as the owner's decision, so
            // a campaign waiting on its owner to re-arm or cancel it can close.
            tx.execute(
                "UPDATE work_items SET cancellation_reason=?2,state_version=state_version+1,updated_at=?3
                 WHERE id=?1 AND status='cancelled' AND campaign_id IS NOT NULL
                   AND (cancellation_reason IS NULL OR cancellation_reason NOT LIKE 'owner_cancelled:%')",
                params![item_id, format!("owner_cancelled:{item_id}:{cancelled_at}"), cancelled_at],
            )?;
            for id in outcome.cancelled.iter().chain(&outcome.already_terminal) {
                fail_terminal_dispatch_tx(&tx, id)?;
            }
            tx.commit()?;
            Ok(outcome)
        })
        .map_err(err)
    }

    /// Work item ids whose `:` separators, written as `_`, give `underscored`.
    /// Settlement notes written before the drill-in hint printed the canonical id
    /// spell a campaign slice such as `wi:ct_<uuid>:0:s12` as
    /// `wi_ct_<uuid>_0_s12` (the filename-safe form used for carried report names),
    /// so the work tool resolves that spelling back to the stored id. Callers must
    /// treat more than one match as ambiguous.
    pub fn work_item_ids_with_colons_underscored(
        &self,
        underscored: &str,
    ) -> Result<Vec<String>, WorkGraphStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(
                "SELECT id FROM work_items
                  WHERE instr(id, ':') > 0 AND replace(id, ':', '_') = ?1
                  ORDER BY id LIMIT 2",
            )?;
            let rows = statement
                .query_map(params![underscored], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Decide whether an item belongs to the caller's project without loading any
    /// foreign item fields. A campaign's ownership comes from its originating
    /// consult. Standalone items are owned through the execution's immutable
    /// origin snapshot, or the item's caller project when admission refused
    /// before any execution.
    /// Old parent-only campaign children use their parent's scope for recovery,
    /// without becoming minted campaign roles or acquiring dispatch authority.
    pub fn work_item_belongs_to_directory(
        &self,
        item_id: &str,
        caller_directory: &str,
    ) -> Result<bool, WorkGraphStoreError> {
        self.with_read(|connection| {
            connection.query_row(
                "WITH RECURSIVE ancestors(id) AS (
                   SELECT parent_id FROM work_items WHERE id=?1 UNION
                   SELECT p.parent_id FROM work_items p JOIN ancestors a ON p.id=a.id
                 )
                 SELECT EXISTS(
                   SELECT 1 FROM work_items wi
                    WHERE wi.id=?1 AND CASE WHEN EXISTS (
                        SELECT 1 FROM consult c WHERE c.consult_id=wi.campaign_id
                      )
                      THEN EXISTS (
                        SELECT 1 FROM consult c
                         WHERE c.consult_id=wi.campaign_id AND c.caller_directory=?2
                      )
                      WHEN EXISTS (
                         SELECT 1 FROM ancestors a JOIN work_items p ON p.id=a.id
                         JOIN consult c ON c.consult_id=p.campaign_id
                      ) THEN EXISTS (
                         SELECT 1 FROM ancestors a
                         JOIN work_items p ON p.id=a.id
                         JOIN consult c ON c.consult_id=p.campaign_id
                         WHERE c.caller_directory=?2
                       ) ELSE (EXISTS (
                          SELECT 1 FROM work_item_executions x
                           WHERE x.work_item_id=wi.id AND x.origin_directory=?2
                             AND x.adoption_state IS NULL
                       ) OR (wi.origin_directory=?2 AND NOT EXISTS (
                          SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id
                       )))
                    END
                 )",
                params![item_id, directory_key(caller_directory)],
                |row| row.get::<_, i64>(0).map(|value| value != 0),
            )
        })
        .map_err(err)
    }

    /// Recover parent-only children alongside the newest campaign graph. These
    /// rows stay standalone: inventing a role, mint hash, or revision would bypass
    /// the campaign's approved graph and its dispatch contracts.
    pub fn list_legacy_campaign_children(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<WorkItemRecord>, WorkGraphStoreError> {
        self.with_conn(|connection| {
            let mut statement = connection.prepare(&format!(
                "{CAMPAIGN_VIEW_SCOPE_SQL}
                 SELECT wi.* FROM work_items wi JOIN attached a ON a.id=wi.id
                   WHERE wi.campaign_id IS NULL ORDER BY wi.created_at,wi.id"
            ))?;
            let rows = statement
                .query_map(params![campaign_id], row_to_item)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Discard a never-launched standalone leaf atomically. A launch racing the
    /// caller's execution read must not be mistaken for an unwanted empty item.
    pub fn discard_unexecuted_work_item(
        &self,
        item_id: &str,
        notes: &str,
    ) -> Result<(), WorkGraphStoreError> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let changed = tx.execute(
                "UPDATE work_items SET status='cancelled',state_version=state_version+1,
                   updated_at=?2,completed_at=?2,cancellation_reason=?3
                 WHERE id=?1 AND type IN ('task','decision') AND campaign_id IS NULL
                   AND status IN ('open','blocked','cancelled') AND claimed_by IS NULL
                   AND NOT EXISTS (SELECT 1 FROM work_item_executions x WHERE x.work_item_id=work_items.id)",
                params![item_id, now_ms(), notes],
            )?;
            if changed == 0 {
                return Err(
                    WorkGraphRefusal::unexecuted_discard_refused(item_id).error()
                );
            }
            tx.commit()
        })
        .map_err(err)
    }

    #[cfg(test)]
    pub(crate) fn list_board_work_items(
        &self,
        owner_session_id: &str,
    ) -> Result<Vec<WorkItemRecord>, WorkGraphStoreError> {
        self.with_read(|connection| board_work_items_conn(connection, owner_session_id, true))
            .map_err(err)
    }

    /// Read one section of the scoped work table with a query tailored to that
    /// section. Project-scoped callers only see campaigns owned by their directory
    /// and standalone work whose execution (or never-launched item) captured that directory.
    pub fn list_scoped_work_items(
        &self,
        section: &str,
        campaign_id: Option<&str>,
        caller_directory: Option<&str>,
        now: i64,
    ) -> Result<Vec<WorkItemRecord>, WorkGraphStoreError> {
        self.with_read(|connection| {
            let sql = match section {
                "epics" => {
                    "SELECT wi.* FROM work_items wi
                     WHERE wi.type='epic' AND wi.status NOT IN ('done','cancelled')
                       AND (?2 IS NULL OR wi.campaign_id=?2)
                       AND (?3 IS NULL OR EXISTS (
                         SELECT 1 FROM consult c
                          WHERE c.consult_id=wi.campaign_id AND c.caller_directory=?3
                       ))
                       AND ?1 IS NOT NULL
                     ORDER BY wi.updated_at DESC,wi.id"
                }
                // Verifier work has its own section; this section lists slice workers only.
                "campaign_slices" => {
                    "SELECT wi.* FROM work_items wi
                     JOIN work_items epic ON epic.id=wi.parent_id AND epic.type='epic'
                     JOIN consult c ON c.consult_id=wi.campaign_id
                     WHERE wi.type IN ('task','decision') AND wi.campaign_role GLOB 's[0-9]*'
                       AND wi.campaign_role NOT LIKE '%v'
                       AND epic.status NOT IN ('done','cancelled')
                       AND (?2 IS NULL OR wi.campaign_id=?2)
                       AND (?3 IS NULL OR c.caller_directory=?3)
                       AND ?1 IS NOT NULL
                     ORDER BY wi.updated_at DESC,wi.id"
                }
                "standalone" => {
                    "SELECT wi.* FROM work_items wi
                     WHERE wi.type IN ('task','decision') AND wi.parent_id IS NULL
                       AND wi.campaign_id IS NULL
                       AND (?2 IS NULL OR wi.campaign_id=?2)
                        AND (EXISTS (
                          SELECT 1 FROM work_item_executions x
                          JOIN manager_task t ON t.background_task_id=x.background_task_id
                            WHERE x.work_item_id=wi.id
                              AND x.adoption_state IS NULL
                              AND (?3 IS NULL OR x.origin_directory=?3)
                             AND (COALESCE(t.task_state,t.status_snapshot) NOT IN
                                  ('completed','error','cancelled','interrupt')
                                  OR COALESCE(t.completed_at,t.time_updated)>=?1)
                        ) OR (wi.origin_directory IS NOT NULL
                          AND (?3 IS NULL OR wi.origin_directory=?3)
                          AND NOT EXISTS (SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id)
                          AND (wi.status NOT IN ('done','cancelled') OR wi.updated_at>=?1)))
                     ORDER BY wi.updated_at DESC,wi.id"
                }
                "verify" => {
                    "SELECT wi.* FROM work_items wi
                     WHERE wi.type IN ('task','decision') AND wi.campaign_id IS NOT NULL
                       AND wi.campaign_role LIKE 's%v'
                       AND wi.status='open' AND wi.claimed_by IS NULL
                       AND (?2 IS NULL OR wi.campaign_id=?2)
                       AND (?3 IS NULL OR EXISTS (
                         SELECT 1 FROM consult c
                          WHERE c.consult_id=wi.campaign_id AND c.caller_directory=?3
                       ))
                       AND NOT EXISTS (
                         SELECT 1 FROM work_item_deps d JOIN work_items b ON b.id=d.from_id
                          WHERE d.to_id=wi.id AND d.type='blocks' AND b.status!='done'
                       )
                       AND NOT EXISTS (
                         WITH RECURSIVE ancestors(id) AS (
                           SELECT wi.parent_id UNION
                           SELECT p.parent_id FROM work_items p JOIN ancestors a ON p.id=a.id
                         )
                         SELECT 1 FROM ancestors JOIN work_items p ON p.id=ancestors.id
                          WHERE p.status='cancelled'
                       )
                       AND ?1 IS NOT NULL
                     ORDER BY wi.updated_at DESC,wi.id"
                }
                "all_today" => {
                    "SELECT wi.* FROM work_items wi
                     WHERE wi.updated_at>=?1
                       AND (?2 IS NULL OR wi.campaign_id=?2)
                       AND (?3 IS NULL OR CASE WHEN wi.campaign_id IS NOT NULL
                         THEN EXISTS (
                           SELECT 1 FROM consult c
                            WHERE c.consult_id=wi.campaign_id AND c.caller_directory=?3
                         )
                          ELSE (EXISTS (
                             SELECT 1 FROM work_item_executions x
                              WHERE x.work_item_id=wi.id AND x.origin_directory=?3
                                AND x.adoption_state IS NULL
                          ) OR (wi.origin_directory=?3 AND NOT EXISTS (
                            SELECT 1 FROM work_item_executions x WHERE x.work_item_id=wi.id
                          )))
                       END)
                     ORDER BY wi.updated_at DESC,wi.id"
                }
                _ => {
                    return Err(rusqlite::Error::InvalidParameterName(format!(
                        "unknown scoped work section: {section}"
                    )))
                }
            };
            let mut statement = connection.prepare(sql)?;
            let rows = statement
                .query_map(
                    params![
                        now.saturating_sub(86_400_000),
                        campaign_id,
                        caller_directory.map(directory_key)
                    ],
                    row_to_item,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Whether an execution still awaits a work-item decision and has not been superseded.
    pub fn work_execution_is_unsettled(
        &self,
        item_id: &str,
        task_id: &str,
    ) -> Result<bool, WorkGraphStoreError> {
        self.with_read(|connection| {
            connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_item_executions
                 WHERE work_item_id=?1 AND background_task_id=?2
                   AND terminal_state IS NULL AND adoption_state IS NULL)",
                params![item_id, task_id],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    /// Project terminal executions that have not reached manager finalization.
    pub fn list_unsettled_work_executions(
        &self,
        campaign_id: Option<&str>,
        caller_directory: Option<&str>,
    ) -> Result<Vec<UnsettledWorkExecution>, WorkGraphStoreError> {
        self.read_unsettled_work_executions(campaign_id, caller_directory, false)
    }

    /// Board review nudges report captured results, not attempts that ended before producing one.
    pub fn list_board_review_executions(
        &self,
    ) -> Result<Vec<UnsettledWorkExecution>, WorkGraphStoreError> {
        self.read_unsettled_work_executions(None, None, true)
    }

    /// Select a bounded batch of delivery-backed executions missing their manager
    /// terminal transition, or a recent finalized completed run's completion outbox.
    /// Selection never changes lifecycle state; the runtime repairs each candidate
    /// through its durable terminal owner using row_version.
    /// A recent running row is excluded:
    /// a captured result alone must never let settlement close a worker that may still
    /// be producing its current generation.
    ///
    /// Delivery snapshots are keyed on the dispatch ordinal, and a rearm restarts
    /// ordinals at 1 inside a new era, so a rejected prior-era snapshot shares its key
    /// with the live rearmed run. A snapshot built before the execution row existed
    /// cannot be that execution's delivery; the time fence keeps the old era's snapshot
    /// from completing the new worker while it still runs.
    pub fn reconcile_stranded_work_executions(
        &self,
        limit: usize,
    ) -> Result<Vec<(String, i64, bool)>, WorkGraphStoreError> {
        let limit = i64::try_from(limit).map_err(|_| {
            WorkGraphStoreError("work execution reconciliation limit exceeds SQLite range".into())
        })?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        // IDs are immutable; progress writes must not move deferred rows across the page boundary.
        let mut cursor = self
            .stranded_repair_cursor
            .lock()
            .map_err(|_| WorkGraphStoreError("stranded repair cursor poisoned".into()))?;
        let candidates = self
            .with_read(|connection| {
                let now = now_ms();
                let stale_before = now.saturating_sub(CAPTURED_DELIVERY_STALE_AFTER_MS);
                // Seek tasks that could need repair before joining their executions.
                let sql = crate::startup_indexes::STRANDED_TASKS
                    .sql(connection, STRANDED_EXECUTION_CANDIDATES_SQL)?;
                let mut statement = connection.prepare_cached(&sql)?;
                let candidates = statement
                    .query_map(
                        params![
                            stale_before,
                            limit,
                            cursor.as_deref(),
                            now.saturating_sub(FINALIZED_NOTICE_REPAIR_WINDOW_MS)
                        ],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, i64>(1)?,
                                row.get::<_, Option<String>>(2)?,
                                row.get::<_, String>(3)?,
                                row.get::<_, i64>(4)?,
                                row.get::<_, bool>(5)?,
                            ))
                        },
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                drop(statement);

                Ok(candidates
                    .into_iter()
                    .map(|(id, version, _, _, _, has_delivery)| (id, version, has_delivery))
                    .collect::<Vec<_>>())
            })
            .map_err(err)?;
        *cursor = if candidates.len() < limit as usize {
            None
        } else {
            candidates.last().map(|(id, _, _)| id.clone())
        };
        Ok(candidates)
    }
}

impl AlfonsoCoreStore {
    /// Waits added at mint that still hold slices of one campaign: not dropped
    /// by the owner and still present as "blocks" edges.
    pub fn live_fence_waits_for_campaign(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<FenceWaitRecord>, WorkGraphStoreError> {
        self.with_read(|c| {
            let mut statement = c.prepare(
                "SELECT w.from_id,w.to_id,w.shared_paths_json,w.created_at,w.dropped_at,w.dropped_by
                 FROM work_item_fence_waits w
                 JOIN work_items later ON later.id=w.to_id
                 WHERE later.campaign_id=?1
                   AND w.dropped_at IS NULL
                   AND EXISTS(SELECT 1 FROM work_item_deps d
                              WHERE d.from_id=w.from_id AND d.to_id=w.to_id AND d.type='blocks')
                 ORDER BY w.to_id,w.from_id",
            )?;
            let rows = statement
                .query_map(params![campaign_id], row_to_fence_wait)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Every recorded wait into one slice, live or dropped.
    pub fn fence_waits_into(
        &self,
        to_id: &str,
    ) -> Result<Vec<FenceWaitRecord>, WorkGraphStoreError> {
        self.with_read(|c| {
            let mut statement = c.prepare(
                "SELECT from_id,to_id,shared_paths_json,created_at,dropped_at,dropped_by
                 FROM work_item_fence_waits WHERE to_id=?1 ORDER BY from_id",
            )?;
            let rows = statement
                .query_map(params![to_id], row_to_fence_wait)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Make sure an overlap edge from `from_id` to `to_id` exists and is recorded
    /// as a wait added at mint. Returns false, changing nothing, when the owner
    /// already dropped this wait: re-adding it would undo their decision. An
    /// existing edge keeps its row; only the wait record is added beside it.
    pub fn ensure_fence_wait(
        &self,
        from_id: &str,
        to_id: &str,
        shared_paths: &[String],
        now: i64,
    ) -> Result<bool, WorkGraphStoreError> {
        let shared_paths_json = serde_json::to_string(shared_paths)
            .map_err(|error| WorkGraphStoreError(error.to_string()))?;
        let added = self
            .with_conn(|c| {
                let tx = crate::board_generations::transaction(c)?;
                let dropped: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM work_item_fence_waits
                       WHERE from_id=?1 AND to_id=?2 AND dropped_at IS NOT NULL)",
                    params![from_id, to_id],
                    |row| row.get(0),
                )?;
                if dropped {
                    return Ok(Some(false));
                }
                let edge_exists: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM work_item_deps
                       WHERE from_id=?1 AND to_id=?2 AND type='blocks')",
                    params![from_id, to_id],
                    |row| row.get(0),
                )?;
                if !edge_exists {
                    if has_blocks_path(&tx, to_id, from_id)? {
                        return Ok(None);
                    }
                    let dep_id = mint_id(c, "dep")?;
                    tx.execute(
                        "INSERT INTO work_item_deps (id,from_id,to_id,type,created_at)
                         VALUES (?1,?2,?3,'blocks',?4)",
                        params![dep_id, from_id, to_id, now],
                    )?;
                }
                tx.execute(
                    "INSERT OR IGNORE INTO work_item_fence_waits (from_id,to_id,shared_paths_json,created_at)
                     VALUES (?1,?2,?3,?4)",
                    params![from_id, to_id, shared_paths_json, now],
                )?;
                tx.commit()?;
                Ok(Some(true))
            })
            .map_err(err)?;
        added.ok_or_else(|| WorkGraphRefusal::DependencyCycle.direct())
    }

    /// Remove every live wait added at mint that holds `to_id`, leaving all other
    /// edges (the plan's own dependencies among them) in place. The rows stay,
    /// marked dropped with who dropped them and when, as the audit record and so
    /// the fence repair pass does not add the edges back.
    pub fn drop_fence_waits(
        &self,
        to_id: &str,
        dropped_by: &str,
        now: i64,
    ) -> Result<DropFenceWaitsOutcome, WorkGraphStoreError> {
        self.drop_fence_waits_matching(to_id, dropped_by, now, |_| true)
    }

    /// `drop_fence_waits` limited to the live waits `select` accepts; the rest
    /// stay in place. The same started-slice refusal applies, and a dropped
    /// wait is recorded the same way, so the fence repair pass never adds it
    /// back. NothingToDrop when `select` accepts no live wait.
    pub fn drop_fence_waits_matching(
        &self,
        to_id: &str,
        dropped_by: &str,
        now: i64,
        select: impl Fn(&FenceWaitRecord) -> bool,
    ) -> Result<DropFenceWaitsOutcome, WorkGraphStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let started: bool = tx.query_row(
                "SELECT status IN ('in_progress','done')
                        OR EXISTS(SELECT 1 FROM work_item_executions WHERE work_item_id=?1)
                        OR EXISTS(SELECT 1 FROM work_dispatch_intent WHERE item_id=?1)
                 FROM work_items WHERE id=?1",
                params![to_id],
                |row| row.get(0),
            )?;
            if started {
                return Ok(DropFenceWaitsOutcome::Started);
            }
            let live = {
                let mut statement = tx.prepare(
                    "SELECT w.from_id,w.to_id,w.shared_paths_json,w.created_at,w.dropped_at,w.dropped_by
                     FROM work_item_fence_waits w
                     WHERE w.to_id=?1 AND w.dropped_at IS NULL
                       AND EXISTS(SELECT 1 FROM work_item_deps d
                                  WHERE d.from_id=w.from_id AND d.to_id=w.to_id AND d.type='blocks')
                     ORDER BY w.from_id",
                )?;
                let rows = statement
                    .query_map(params![to_id], row_to_fence_wait)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows.into_iter().filter(|wait| select(wait)).collect::<Vec<_>>()
            };
            if live.is_empty() {
                return Ok(DropFenceWaitsOutcome::NothingToDrop);
            }
            let mut dropped = Vec::with_capacity(live.len());
            for mut wait in live {
                tx.execute(
                    "DELETE FROM work_item_deps WHERE from_id=?1 AND to_id=?2 AND type='blocks'",
                    params![wait.from_id, wait.to_id],
                )?;
                tx.execute(
                    "UPDATE work_item_fence_waits SET dropped_at=?3,dropped_by=?4
                     WHERE from_id=?1 AND to_id=?2",
                    params![wait.from_id, wait.to_id, now, dropped_by],
                )?;
                wait.dropped_at = Some(now);
                wait.dropped_by = Some(dropped_by.to_string());
                dropped.push(wait);
            }
            tx.commit()?;
            Ok(DropFenceWaitsOutcome::Dropped(dropped))
        })
        .map_err(err)
    }
}

impl UnreviewedDeliveryStore for AlfonsoCoreStore {
    fn list_unreviewed_deliveries(
        &self,
        caller_directory: &str,
        older_than_ms: i64,
        now: i64,
    ) -> Result<Vec<UnreviewedDelivery>, ManagerStoreError> {
        if caller_directory.trim().is_empty() {
            return Err(ManagerStoreError(
                "unreviewed delivery query requires a caller directory".into(),
            ));
        }
        self.with_read(|connection| {
            let mut statement = connection.prepare(LIST_UNREVIEWED_DELIVERIES_SQL)?;
            let rows = statement
                .query_map(
                    params![directory_key(caller_directory), older_than_ms.max(0), now],
                    |row| {
                        Ok(UnreviewedDelivery {
                            item_id: row.get(0)?,
                            title: row.get(1)?,
                            delivered_at: row.get(2)?,
                            age_ms: row.get(3)?,
                            worktree_json: row.get(4)?,
                            failed_undeclared: row.get(5)?,
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(|error| ManagerStoreError(error.to_string()))
    }
}

pub(crate) fn insert_launch_work_item(
    tx: &rusqlite::Transaction<'_>,
    input: &CreateWorkItemInput,
) -> rusqlite::Result<String> {
    if let Some(parent) = &input.parent_id {
        let campaign: Option<String> = tx
            .query_row(
                "WITH RECURSIVE ancestors(id) AS (
                   SELECT ?1 UNION
                   SELECT p.parent_id FROM work_items p JOIN ancestors a ON p.id=a.id
                 )
                 SELECT p.campaign_id FROM work_items p JOIN ancestors a ON p.id=a.id
                   WHERE p.campaign_id IS NOT NULL LIMIT 1",
                params![parent],
                |row| row.get(0),
            )
            .optional()?;
        if campaign.is_some() {
            return Err(WorkGraphRefusal::campaign_parent_requires_mint(parent).error());
        }
    }
    let item_id = match &input.id {
        Some(id) => id.clone(),
        None => mint_id(tx, "wi")?,
    };
    let now = input.created_at.unwrap_or_else(now_ms);
    // A standalone run's fence lives in the same column that carries a
    // campaign slice's minted fence, so work.show and the delivery snapshot
    // read both from one source. Older launchers send the fence only inside
    // run defaults; that copy is the fallback, never a second authority.
    let file_fence_json: Option<String> = input
        .file_fence
        .as_ref()
        .map(|fence| {
            serde_json::to_string(fence)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
        })
        .transpose()?
        .or_else(|| {
            input
                .run_defaults
                .as_ref()
                .and_then(|defaults| defaults.get("file_fence"))
                .filter(|fence| fence.is_array())
                .map(serde_json::Value::to_string)
        });
    tx.execute(
        "INSERT INTO work_items (id, type, title, description, acceptance_criteria, status, parent_id, assignee, created_by, created_at, updated_at, run_defaults_json, origin_directory, file_fence_json)
         VALUES (?1, ?2, ?3, ?4, ?5, 'open', ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![item_id, input.item_type.as_str(), input.title, input.description,
            input.acceptance_criteria, input.parent_id, input.assignee, input.created_by, now, now,
            input.run_defaults.as_ref().map(serde_json::Value::to_string), input.origin_directory.as_deref().map(directory_key),
            file_fence_json],
    )?;
    Ok(item_id)
}

impl WorkGraphStore for AlfonsoCoreStore {
    fn create_item(
        &self,
        input: &CreateWorkItemInput,
    ) -> Result<WorkItemRecord, WorkGraphStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let item_id = insert_launch_work_item(&tx, input)?;
            let created = tx
                .query_row(
                    "SELECT * FROM work_items WHERE id = ?1",
                    params![item_id],
                    row_to_item,
                )
                .optional()?;
            tx.commit()?;
            created.ok_or_else(|| {
                rusqlite::Error::InvalidParameterName(format!(
                    "Failed to read back created work item {item_id}"
                ))
            })
        })
        .map_err(err)
    }

    fn get_item(&self, item_id: &str) -> Result<Option<WorkItemRecord>, WorkGraphStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT * FROM work_items WHERE id = ?1",
                params![item_id],
                row_to_item,
            )
            .optional()
        })
        .map_err(err)
    }

    fn list_items(
        &self,
        status: Option<WorkItemStatus>,
    ) -> Result<Vec<WorkItemRecord>, WorkGraphStoreError> {
        self.with_read(|c| match status {
            Some(s) => {
                let mut stmt = c.prepare(LIST_WORK_ITEMS_BY_STATUS_SQL)?;
                let rows = stmt
                    .query_map(params![s.as_str()], row_to_item)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            }
            None => {
                let mut stmt = c.prepare(LIST_WORK_ITEMS_SQL)?;
                let rows = stmt
                    .query_map([], row_to_item)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            }
        })
        .map_err(err)
    }

    fn children(&self, parent_id: &str) -> Result<Vec<WorkItemRecord>, WorkGraphStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare(LIST_CHILD_WORK_ITEMS_SQL)?;
            let rows = stmt
                .query_map(params![parent_id], row_to_item)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// List the work items minted for one campaign revision (epic, slices,
    /// verify leaves, epic-close). Read-only: used by the `athena.spec_status`
    /// projection to assemble the slice ladder without widening `list_items`.
    fn list_campaign_items(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<CampaignWorkItem>, WorkGraphStoreError> {
        self.with_read(|c| {
            // The graph is minted once per campaign at the revision the spec
            // rounds settled on; project the NEWEST minted revision rather than
            // trusting a caller-supplied round (the consult row's round stays -1
            // for campaigns, which made a round-keyed lookup return nothing).
            let mut stmt = c.prepare(
                "SELECT * FROM work_items
                 WHERE campaign_id=?1
                   AND campaign_revision=(SELECT MAX(campaign_revision) FROM work_items WHERE campaign_id=?1)
                 ORDER BY campaign_role",
            )?;
            let rows = stmt
                .query_map(params![campaign_id], |row| {
                    Ok(CampaignWorkItem {
                        item: row_to_item(row)?,
                        campaign_id: row.get("campaign_id")?,
                        campaign_revision: row.get("campaign_revision")?,
                        campaign_role: row.get("campaign_role")?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Fetch the dispatch intent row for a slice work item, if any. Read-only:
    /// the `athena.spec_status` projection uses this to find the background task
    /// bound to a slice's dispatch.
    fn get_dispatch_intent_for_item(
        &self,
        item_id: &str,
    ) -> Result<Option<WorkDispatchIntent>, WorkGraphStoreError> {
        self.with_conn(|c| {
            c.query_row(
                "SELECT * FROM work_dispatch_intent WHERE item_id=?1
                   AND superseded_at IS NULL
                 ORDER BY campaign_revision DESC,ordinal DESC,created_at DESC LIMIT 1",
                params![item_id],
                row_to_dispatch_intent,
            )
            .optional()
        })
        .map_err(err)
    }

    fn add_dep(
        &self,
        from_id: &str,
        to_id: &str,
        dep_type: WorkItemDepType,
    ) -> Result<WorkItemDepRecord, WorkGraphStoreError> {
        self.with_conn(|c| {
            let now = now_ms();
            let dep_id = mint_id(c, "dep")?;
            let tx = crate::board_generations::transaction(c)?;
            if let Some(existing) = tx
                .query_row(
                    "SELECT * FROM work_item_deps WHERE from_id = ?1 AND to_id = ?2 AND type = ?3",
                    params![from_id, to_id, dep_type.as_str()],
                    row_to_dep,
                )
                .optional()?
            {
                tx.commit()?;
                return Ok(AddDepOutcome::Row(existing));
            }
            if dep_type == WorkItemDepType::Blocks && has_blocks_path(&tx, to_id, from_id)? {
                return Ok(AddDepOutcome::Cycle);
            }
            // Conflict on the NATURAL key (from,to,type), not the random pk: a pk
            // collision still surfaces, while re-linking is idempotent and the
            // readback returns the existing/new row.
            tx.execute(
                "INSERT INTO work_item_deps (id, from_id, to_id, type, created_at) VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(from_id, to_id, type) DO NOTHING",
                params![dep_id, from_id, to_id, dep_type.as_str(), now],
            )?;
            let row = tx
                .query_row(
                    "SELECT * FROM work_item_deps WHERE from_id = ?1 AND to_id = ?2 AND type = ?3",
                    params![from_id, to_id, dep_type.as_str()],
                    row_to_dep,
                )
                .optional()?;
            tx.commit()?;
            Ok(AddDepOutcome::Row(row.ok_or_else(|| {
                rusqlite::Error::InvalidParameterName(format!(
                    "Failed to read back dependency {from_id} --{}--> {to_id}",
                    dep_type.as_str()
                ))
            })?))
        })
        .map_err(err)
        .and_then(|outcome| match outcome {
            AddDepOutcome::Cycle => Err(WorkGraphRefusal::DependencyCycle.direct()),
            AddDepOutcome::Row(row) => Ok(row),
        })
    }

    fn deps(&self, to_id: &str) -> Result<Vec<WorkItemDepRecord>, WorkGraphStoreError> {
        self.with_read(|c| {
            let mut stmt =
                c.prepare("SELECT * FROM work_item_deps WHERE to_id = ?1 ORDER BY created_at")?;
            let rows = stmt
                .query_map(params![to_id], row_to_dep)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn deps_from(&self, from_id: &str) -> Result<Vec<WorkItemDepRecord>, WorkGraphStoreError> {
        self.with_read(|c| {
            let mut stmt =
                c.prepare("SELECT * FROM work_item_deps WHERE from_id = ?1 ORDER BY created_at")?;
            let rows = stmt
                .query_map(params![from_id], row_to_dep)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn child_rollup(&self, parent_id: &str) -> Result<ChildRollup, WorkGraphStoreError> {
        self.with_read(|c| {
            let mut by_status = std::collections::BTreeMap::new();
            for s in [
                WorkItemStatus::Open,
                WorkItemStatus::InProgress,
                WorkItemStatus::Blocked,
                WorkItemStatus::Done,
                WorkItemStatus::Cancelled,
            ] {
                by_status.insert(s.as_str().to_string(), 0i64);
            }
            // Campaign epics count only children with the same campaign_id.
            // Standalone epics count all children.
            let mut stmt = c.prepare(
                "SELECT child.status, COUNT(*) AS n
                 FROM work_items child
                 LEFT JOIN work_items parent ON parent.id=?1
                 WHERE child.parent_id=?1
                   AND (parent.campaign_id IS NULL OR child.campaign_id=parent.campaign_id)
                 GROUP BY child.status",
            )?;
            let rows = stmt
                .query_map(params![parent_id], |r| {
                    Ok((r.get::<_, String>("status")?, r.get::<_, i64>("n")?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut total = 0i64;
            for (status, n) in rows {
                if let Some(slot) = by_status.get_mut(&status) {
                    *slot = n;
                }
                total += n;
            }
            Ok(ChildRollup { total, by_status })
        })
        .map_err(err)
    }

    fn list_ready(&self) -> Result<Vec<WorkItemRecord>, WorkGraphStoreError> {
        self.with_read(|c| {
            let sql = format!(
                "SELECT wi.* FROM work_items wi INDEXED BY work_items_created_at_idx WHERE {READY_PREDICATE} ORDER BY wi.created_at"
            );
            let mut stmt = c.prepare(&sql)?;
            let rows = stmt
                .query_map([], row_to_item)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn list_ready_for_campaign(
        &self,
        campaign_id: &str,
        campaign_revision: i64,
    ) -> Result<Vec<WorkItemRecord>, WorkGraphStoreError> {
        self.with_read(|c| {
            let sql = campaign_ready_sql();
            let mut stmt = c.prepare(&sql)?;
            let rows = stmt
                .query_map(params![campaign_id, campaign_revision], row_to_item)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn is_ready(&self, item_id: &str) -> Result<bool, WorkGraphStoreError> {
        self.with_read(|c| work_ready_conn(c, item_id)).map_err(err)
    }

    fn claim(
        &self,
        item_id: &str,
        worker: &str,
        leaf_claimer: bool,
    ) -> Result<ClaimResult, WorkGraphStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let c = &tx;
            let existing = c
                .query_row(
                    "SELECT * FROM work_items WHERE id = ?1",
                    params![item_id],
                    row_to_item,
                )
                .optional()?;
            let Some(existing) = existing else {
                return Ok(ClaimResult::NotFound);
            };
            let campaign_owner = c.query_row(
                "SELECT campaign_id FROM work_items WHERE id=?1",
                params![item_id],
                |row| row.get::<_, Option<String>>(0),
            )?;
            if let Some(campaign_id) = campaign_owner {
                return Err(WorkGraphRefusal::campaign_owned_claim(&campaign_id).error());
            }
            if leaf_claimer && !existing.item_type.is_leaf() {
                return Ok(ClaimResult::NotLeaf);
            }
            let now = now_ms();
            // UPDATE can't alias its target, so the ready guard is an
            // `id IN (SELECT wi.id ...)` subquery aliasing the outer row `wi`.
            // Atomic single statement → exactly one racer wins.
            let sql = format!(
                "UPDATE work_items SET state_version=state_version+1,claimed_by = ?1, status = 'in_progress', claimed_at = ?2, updated_at = ?3
                 WHERE id IN (SELECT wi.id FROM work_items wi WHERE wi.id = ?4 AND {READY_PREDICATE})"
            );
            let changes = c.execute(&sql, params![worker, now, now, item_id])?;
            if changes == 0 {
                return Ok(ClaimResult::Conflict);
            }
            let claimed = c
                .query_row(
                    "SELECT * FROM work_items WHERE id = ?1",
                    params![item_id],
                    row_to_item,
                )
                .optional()?;
            tx.commit()?;
            Ok(match claimed {
                Some(item) => ClaimResult::Ok(item),
                None => ClaimResult::NotFound,
            })
        })
        .map_err(err)
    }

    fn set_status(&self, item_id: &str, status: WorkItemStatus) -> Result<(), WorkGraphStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let c = &tx;
            let owner = c
                .query_row(
                    "SELECT campaign_id FROM work_items WHERE id = ?1",
                    params![item_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()?;
            if let Some(Some(campaign_id)) = owner {
                return Err(WorkGraphRefusal::campaign_owned_status(&campaign_id).error());
            }
            let now = now_ms();
            if status == WorkItemStatus::Cancelled {
                let exists = tx
                    .query_row(
                        "SELECT 1 FROM work_items WHERE id = ?1",
                        params![item_id],
                        |_| Ok(()),
                    )
                    .optional()?
                    .is_some();
                if !exists {
                    return Ok(SetStatusOutcome::NotFound);
                }
                tx.execute(
                    "UPDATE work_items SET state_version=state_version+1,status = 'cancelled', updated_at = ?1 WHERE id = ?2 AND status NOT IN ('done', 'cancelled')",
                    params![now, item_id],
                )?;
                tx.execute(
                    "WITH RECURSIVE descendants(id) AS (                         SELECT id FROM work_items WHERE parent_id = ?1                         UNION                         SELECT wi.id                         FROM work_items wi                         JOIN descendants d ON wi.parent_id = d.id                     )                     UPDATE work_items                     SET state_version=state_version+1,status = 'cancelled', updated_at = ?2                     WHERE id IN (SELECT id FROM descendants)                       AND status NOT IN ('done', 'cancelled')",
                    params![item_id, now],
                )?;
                tx.commit()?;
                return Ok(SetStatusOutcome::Ok);
            }
            let completed_at: Option<i64> = if status == WorkItemStatus::Done {
                Some(now)
            } else {
                None
            };
            let changes = c.execute(
                "UPDATE work_items SET state_version=state_version+1,status = ?1, updated_at = ?2, completed_at = COALESCE(?3, completed_at) WHERE id = ?4 AND status NOT IN ('done', 'cancelled')",
                params![status.as_str(), now, completed_at, item_id],
            )?;
            tx.commit()?;
            Ok(if changes == 0 {
                SetStatusOutcome::NotFound
            } else {
                SetStatusOutcome::Ok
            })
        })
        .map_err(err)
        .and_then(|outcome| match outcome {
            SetStatusOutcome::NotFound => Err(WorkGraphRefusal::UnknownWorkItem(item_id.to_owned()).direct()),
            SetStatusOutcome::Ok => Ok(()),
        })
    }

    fn mint_graph(&self, input: &MintGraphInput) -> Result<MintGraphResult, WorkGraphStoreError> {
        validate_mint(input)?;
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let result = mint_graph_tx(&tx, input, now_ms())?;
            tx.commit_input()?;
            Ok(result)
        })
        .map_err(err)
    }

    fn close_epic(
        &self,
        epic_id: &str,
        cancellation_waivers: &[String],
    ) -> Result<(), WorkGraphStoreError> {
        let waivers = cancellation_waivers
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        if waivers.len() != cancellation_waivers.len() {
            return Err(WorkGraphRefusal::DuplicateCancellationWaiver.direct());
        }
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let campaign_id = tx
                .query_row(
                    "SELECT campaign_id FROM work_items WHERE id=?1 AND type='epic'",
                    params![epic_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()?
                .flatten()
                .ok_or_else(|| rusqlite::Error::InvalidParameterName(format!(
                    "unknown spec epic {epic_id}"
                )))?;
            let mut stmt = tx.prepare(
                "SELECT id,status FROM work_items WHERE campaign_id=?1 AND parent_id=?2 ORDER BY id",
            )?;
            let leaves = stmt
                .query_map(params![campaign_id, epic_id], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(stmt);
            let leaf_ids = leaves.iter().map(|(id, _)| id).collect::<HashSet<_>>();
            for waiver in &waivers {
                let status = leaves
                    .iter()
                    .find(|(id, _)| id == waiver)
                    .map(|(_, status)| status.as_str());
                if status != Some("cancelled") {
                    return Err(WorkGraphRefusal::InvalidCancellationWaiver(waiver.clone()).error());
                }
                if !leaf_ids.contains(waiver) {
                    return Err(WorkGraphRefusal::WaiverOutsideEpic(waiver.clone()).error());
                }
            }
            let blockers = leaves
                .into_iter()
                .filter_map(|(id, status)| {
                    if status == "done" || (status == "cancelled" && waivers.contains(&id)) {
                        None
                    } else {
                        Some(id)
                    }
                })
                .collect::<Vec<_>>();
            if !blockers.is_empty() {
                return Err(WorkGraphRefusal::close_epic_blocked(&blockers).error());
            }
            let already_closed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_items epic JOIN consult c ON c.consult_id=epic.campaign_id
                 JOIN campaign p ON p.campaign_id=c.consult_id
                 WHERE epic.id=?1 AND epic.status='done' AND c.phase='done' AND p.phase='done')",
                [epic_id], |row| row.get(0),
            )?;
            if already_closed {
                return Ok(());
            }
            let now = now_ms();
            tx.execute(
                "UPDATE work_items SET status='done',state_version=state_version+1,completed_at=?1,updated_at=?1 WHERE id=?2",
                params![now, epic_id],
            )?;
            let campaign_exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM campaign WHERE campaign_id=?1)",
                params![campaign_id],
                |row| row.get(0),
            )?;
            if campaign_exists {
                let authority = tx.execute(
                    "UPDATE consult SET phase='done',phase_epoch=phase_epoch+1,updated_at=?1
                     WHERE consult_id=?2 AND consult_kind='spec' AND phase IN ('dispatch','close')",
                    params![now, campaign_id],
                )?;
                let follower = tx.execute(
                    "UPDATE campaign SET phase='done',phase_epoch=phase_epoch+1,updated_at=?1
                     WHERE campaign_id=?2 AND phase IN ('dispatch','close')",
                    params![now, campaign_id],
                )?;
                if authority != 1 || follower != 1 {
                    return Err(WorkGraphRefusal::CloseEpicPhase(campaign_id.clone()).error());
                }
                crate::consult_usage::rearm_terminal_usage_backfill(&tx, &campaign_id)?;
            }
            // Settle canceling attempts in the closing transaction: the grace
            // probe has nothing left to prove once the consult is terminal.
            let settled_canceling =
                crate::consult::settle_canceling_attempts_parent_terminal_tx(
                    &tx,
                    &campaign_id,
                    now,
                )?;
            crate::consult::finish_consult_pauses_and_asks_tx(&tx, &campaign_id, now)?;
            tx.commit()?;
            for attempt_id in settled_canceling {
                eprintln!(
                    "[alfonso-core] reap: canceling attempt {attempt_id} settled -> canceled (parent_terminal; consult {campaign_id} terminalized)"
                );
            }
            Ok(())
        })
        .map_err(err)
    }

    fn cancel_campaign_item(&self, item_id: &str) -> Result<Vec<String>, WorkGraphStoreError> {
        self.cancel_campaign_item_closure(item_id)
            .map(|outcome| outcome.cancelled)
    }

    fn rearm_slice(
        &self,
        input: &RearmSliceInput,
    ) -> Result<RearmSliceOutcome, WorkGraphStoreError> {
        self.rearm_slice_continuing(input, &RearmContinuation::default())
    }

    fn rearm_continuation(
        &self,
        item_id: &str,
        rearm_at: i64,
    ) -> Result<Option<RearmContinuation>, WorkGraphStoreError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    "SELECT continue_from,addendum FROM work_rearm_saga
                     WHERE item_id=?1 AND rearm_at=?2
                       AND (continue_from IS NOT NULL OR addendum IS NOT NULL)",
                    params![item_id, rearm_at],
                    |row| {
                        Ok(RearmContinuation {
                            continue_from: row.get(0)?,
                            addendum: row.get(1)?,
                        })
                    },
                )
                .optional()
        })
        .map_err(err)
    }

    fn rearm_receipt_item(
        &self,
        idempotency_key: &str,
    ) -> Result<Option<String>, WorkGraphStoreError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    "SELECT item_id FROM work_rearm_saga WHERE idempotency_key=?1",
                    params![idempotency_key],
                    |row| row.get(0),
                )
                .optional()
        })
        .map_err(err)
    }

    fn rearm_slice_with_demand(
        &self,
        input: &RearmSliceInput,
        continuation: &RearmContinuation,
        demand: &prefrontal_core::work_graph::types::SliceWorkerDemand,
    ) -> Result<RearmSliceOutcome, WorkGraphStoreError> {
        if input.idempotency_key.trim().is_empty() {
            return Err(WorkGraphStoreError(
                "rearm_slice_refused:missing_idempotency_key".into(),
            ));
        }
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let item = tx
                .query_row(
                    "SELECT type,status,campaign_id,campaign_revision,campaign_role,rearm_at,cancellation_reason,updated_at
                     FROM work_items WHERE id=?1",
                    params![input.item_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, Option<String>>(2)?,
                            row.get::<_, Option<i64>>(3)?,
                            row.get::<_, Option<String>>(4)?,
                            row.get::<_, Option<i64>>(5)?,
                            row.get::<_, Option<String>>(6)?,
                            row.get::<_, i64>(7)?,
                        ))
                    },
                )
                .optional()?
                .ok_or_else(|| WorkGraphRefusal::UnknownWorkItem(input.item_id.clone()).error())?;
            let (item_type, status, campaign_id, revision, role, previous_rearm_at, cancellation_reason, cancelled_at) = item;
            let is_slice_role = role.as_deref().is_some_and(|role| {
                role.strip_prefix('s').is_some_and(|suffix| {
                    !suffix.is_empty() && suffix.chars().all(|c| c.is_ascii_digit())
                })
            });
            let (Some(campaign_id), Some(revision)) = (campaign_id, revision) else {
                return Err(rusqlite::Error::InvalidParameterName(format!(
                    "rearm_slice_refused:non_slice_item:{}",
                    input.item_id
                )));
            };
            if item_type != WorkItemType::Task.as_str() || !is_slice_role {
                return Err(rusqlite::Error::InvalidParameterName(format!(
                    "rearm_slice_refused:non_slice_item:{}",
                    input.item_id
                )));
            }
            let owner: Option<String> = tx
                .query_row(
                    "SELECT caller_session FROM consult WHERE consult_id=?1",
                    params![campaign_id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            if input.caller_session_id.is_none() || input.caller_session_id != owner {
                return Err(rusqlite::Error::InvalidParameterName(
                    "rearm_slice_refused:not_owner".into(),
                ));
            }
            let closed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM consult WHERE consult_id=?1 AND phase IN ('done','failed','superseded'))
                     OR EXISTS(SELECT 1 FROM campaign WHERE campaign_id=?1 AND phase IN ('done','failed','canceled','cancelled','superseded'))
                     OR EXISTS(SELECT 1 FROM work_items WHERE campaign_id=?1 AND campaign_revision=?2 AND type='epic' AND status IN ('done','cancelled'))",
                params![campaign_id, revision],
                |row| row.get(0),
            )?;
            let closed_partial: bool = closed && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM consult c
                 JOIN campaign p ON p.campaign_id=c.consult_id
                 JOIN work_graph_mint mint ON mint.campaign_id=p.campaign_id AND mint.revision=p.spec_rounds_used
                 JOIN work_items epic ON epic.id=mint.epic_id
                 WHERE c.consult_id=?1 AND c.consult_kind='spec'
                   AND c.phase='done' AND c.terminal_reason='partial'
                   AND p.phase='done' AND p.terminal_outcome='partial'
                   AND mint.revision=?2 AND epic.status='done')",
                params![campaign_id, revision],
                |row| row.get::<_, bool>(0),
            )?;
            if closed && !closed_partial {
                return Err(rusqlite::Error::InvalidParameterName(
                    format!("rearm_slice_refused:campaign_closed:{campaign_id}"),
                ));
            }
            if closed_partial && status != WorkItemStatus::Cancelled.as_str() {
                return Err(rusqlite::Error::InvalidParameterName(format!(
                    "rearm_slice_refused:not_cancelled:{status}:{}",
                    input.item_id
                )));
            }
            let prior = tx
                .query_row(
                    "SELECT operation_id,item_id,attempts_superseded,epic_failure_cleared,
                            next_ordinal,rearm_at,restored_items_json,continue_bg_task_id
                     FROM work_rearm_saga WHERE idempotency_key=?1",
                    params![input.idempotency_key],
                    |row| {
                        Ok(RearmSliceOutcome {
                            operation_id: row.get(0)?,
                            item_id: row.get(1)?,
                            attempts_superseded: row.get(2)?,
                            epic_failure_cleared: row.get::<_, bool>(3)?,
                            next_ordinal: row.get(4)?,
                            rearm_at: row.get(5)?,
                            restored_item_ids: serde_json::from_str(&row.get::<_, String>(6)?)
                                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?,
                            continue_bg_task_id: row.get(7)?,
                        })
                    },
                )
                .optional()?;
            if let Some(prior) = prior {
                if prior.item_id != input.item_id {
                    return Err(rusqlite::Error::InvalidParameterName(
                        "rearm_slice_refused:idempotency_key_belongs_to_another_item".into(),
                    ));
                }
                tx.commit_input()?;
                return Ok(prior);
            }
            // An automatic model move may finish stopping its old worker after
            // the owner has cancelled the slice. It cannot use the owner's
            // explicit re-arm privilege to undo that cancellation. Receipt
            // replay above still returns the already committed outcome.
            if status == WorkItemStatus::Cancelled.as_str()
                && crate::routing_wait::refuse_cancelled_quota_move_tx(&tx, &input.idempotency_key, &input.item_id)?
            {
                tx.commit_input()?;
                return Err(rusqlite::Error::InvalidParameterName(
                    "quota_model_move_cancelled".into(),
                ));
            }
            let infrastructure_failed = infrastructure_failed_slice(&tx, &input.item_id)?;
            // A slice stuck on a poisoned session re-arms off its latest failed
            // execution even while live: the next dispatch continues from that
            // execution's preserved tip in a new session instead of resuming
            // the same one. Only the slice itself is restored, never its
            // dependents, and the failed era is superseded like any other.
            let failed_execution = status != WorkItemStatus::Cancelled.as_str()
                && failed_execution_rearmable_conn(&tx, &input.item_id, revision)?;
            if status != WorkItemStatus::Cancelled.as_str()
                && !infrastructure_failed
                && !failed_execution
            {
                return Err(rusqlite::Error::InvalidParameterName(format!(
                    "rearm_slice_refused:not_cancelled:{status}:{}",
                    input.item_id
                )));
            }
            // The poisoned-session re-arm names the failed execution the next
            // dispatch inspects for saved work. Read it before the supersession below
            // retires the era: afterwards no live failed attempt remains.
            // Owner-cancelled, strike and infrastructure re-arms name none, so
            // their successors start fresh from the checked base.
            // (Infrastructure failures overlap this rule structurally, but
            // their re-arm keeps its standing fresh-start contract.)
            let continue_bg_task_id: Option<String> = if failed_execution && !infrastructure_failed {
                tx.query_row(
                    "SELECT bg_task_id FROM work_dispatch_intent
                     WHERE item_id=?1 AND campaign_revision=?2 AND superseded_at IS NULL
                     ORDER BY ordinal DESC LIMIT 1",
                    params![input.item_id, revision],
                    |row| row.get(0),
                )
                .optional()?
            } else {
                None
            };
            let (failed_attempts, newest_failed_at): (i64, Option<i64>) = tx.query_row(
                "SELECT COUNT(*),MAX(COALESCE(settled_at,created_at))
                 FROM work_dispatch_intent
                 WHERE item_id=?1 AND campaign_revision=?2 AND state='failed'
                   AND superseded_at IS NULL",
                params![input.item_id, revision],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let owner_cancelled = status == WorkItemStatus::Cancelled.as_str()
                && (cancellation_reason.as_deref().is_some_and(|reason| reason.starts_with("owner_cancelled:"))
                    || (cancellation_reason.is_none() && failed_attempts == 0));

            if failed_attempts == 0 && !infrastructure_failed && !owner_cancelled && !failed_execution {
                return Err(rusqlite::Error::InvalidParameterName(format!(
                    "rearm_slice_refused:cancellation_reason:{}:{}",
                    cancellation_reason.as_deref().unwrap_or("unknown"), input.item_id
                )));
            }
            let rearm_at = now_ms()
                .max(previous_rearm_at.unwrap_or(-1).saturating_add(1))
                .max(newest_failed_at.unwrap_or(-1).saturating_add(1));
            // Every live intent of the prior era is superseded, not only the failed
            // strikes: a delivery the chair REJECTED settles its intent as 'settled',
            // and the dispatcher treats a live settled newest intent as "delivered,
            // awaiting review" and never mints another attempt. Supersede those
            // rejected-delivery rows too, or the rearmed slice cannot launch.
            let mut restored_item_ids = vec![input.item_id.clone()];
            if owner_cancelled {
                // Cancellation provenance keeps an independently cancelled descendant
                // stopped. Older cascades had no reason; their shared update time is
                // the durable evidence that they were cancelled together.
                let mut statement = tx.prepare(
                    "WITH RECURSIVE closure(id) AS (
                       SELECT ?1 UNION
                       SELECT d.to_id FROM work_item_deps d JOIN closure c ON d.from_id=c.id
                         JOIN work_items wi ON wi.id=d.to_id
                         WHERE d.type='blocks' AND wi.campaign_id=?2 AND wi.campaign_revision=?3
                       UNION
                       SELECT wi.id FROM work_items wi JOIN closure c ON wi.parent_id=c.id
                         WHERE wi.campaign_id=?2 AND wi.campaign_revision=?3
                     ) SELECT wi.id FROM work_items wi JOIN closure c ON c.id=wi.id
                       WHERE wi.status='cancelled'
                         AND ((?4 IS NOT NULL AND wi.cancellation_reason=?4)
                           OR (?4 IS NULL AND wi.cancellation_reason IS NULL AND wi.updated_at=?5))
                       ORDER BY wi.id",
                )?;
                restored_item_ids = statement.query_map(
                    params![input.item_id, campaign_id, revision, cancellation_reason, cancelled_at],
                    |row| row.get::<_, String>(0),
                )?.collect::<rusqlite::Result<Vec<_>>>()?;
            }
            let mut attempts_superseded = 0;
            let mut epic_failure_cleared = false;
            for restored in &restored_item_ids {
                attempts_superseded += tx.execute(
                    "UPDATE work_dispatch_intent SET superseded_at=?3
                     WHERE item_id=?1 AND campaign_revision=?2 AND superseded_at IS NULL",
                    params![restored, revision, rearm_at],
                )? as i64;
                epic_failure_cleared |= tx.execute(
                    "DELETE FROM work_epic_failure WHERE item_id=?1 AND campaign_revision=?2",
                    params![restored, revision],
                )? > 0;
                tx.execute(
                    "UPDATE work_items
                     SET status=CASE WHEN requires_merged_ref=1 THEN 'blocked' ELSE 'open' END,
                         claimed_by=NULL,claimed_at=NULL,completed_at=NULL,cancellation_reason=NULL,
                         rearm_at=?2,state_version=state_version+1,updated_at=?2
                     WHERE id=?1 AND status IN ('cancelled','open','in_progress','blocked')",
                    params![restored, rearm_at],
                )?;
            }
            // Exhaustion cancelled the slice's paired verifier with it. A rearm that
            // revives only the slice leaves that verifier cancelled forever: the
            // replacement delivery can be accepted and stamped, but the epic then
            // refuses to close without a cancellation waiver for a verification the
            // owner never chose to skip. Restore it to the state a verifier holds
            // before its slice is accepted.
            if let Some(role) = role.as_deref() {
                tx.execute(
                    "UPDATE work_items
                     SET status='blocked',claimed_by=NULL,claimed_at=NULL,completed_at=NULL,
                         cancellation_reason=NULL,state_version=state_version+1,updated_at=?3
                     WHERE campaign_id=?1 AND campaign_revision=?4 AND campaign_role=?2
                       AND status='cancelled'",
                    params![campaign_id, format!("{role}v"), rearm_at, revision],
                )?;
            }
            if closed_partial {
                // Reopen the same graph atomically with its slice. Updating the epic
                // also restarts the partial-close grace period from this re-arm.
                tx.execute(
                    "UPDATE work_items SET status='open',completed_at=NULL,
                         state_version=state_version+1,updated_at=?3
                     WHERE id=(SELECT epic_id FROM work_graph_mint WHERE campaign_id=?1 AND revision=?2)",
                    params![campaign_id, revision, rearm_at],
                )?;
                tx.execute(
                    "UPDATE consult SET phase='dispatch',phase_epoch=phase_epoch+1,
                         terminal_reason=NULL,updated_at=?2 WHERE consult_id=?1",
                    params![campaign_id, rearm_at],
                )?;
                tx.execute(
                    "UPDATE campaign SET phase='dispatch',phase_epoch=phase_epoch+1,
                         terminal_outcome=NULL,updated_at=?2 WHERE campaign_id=?1",
                    params![campaign_id, rearm_at],
                )?;
            }
            let operation_id = mint_id(&tx, "wrs")?;
            tx.execute(
                "INSERT INTO work_rearm_saga
                 (operation_id,idempotency_key,item_id,campaign_revision,attempts_superseded,
                   epic_failure_cleared,next_ordinal,rearm_at,created_at,restored_items_json,
                   continue_bg_task_id,continue_from,addendum)
                  VALUES (?1,?2,?3,?4,?5,?6,1,?7,?7,?8,?9,?10,?11)",
                params![
                    operation_id,
                    input.idempotency_key,
                    input.item_id,
                    revision,
                    attempts_superseded,
                    epic_failure_cleared,
                    rearm_at,
                    serde_json::to_string(&restored_item_ids).map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?,
                    continue_bg_task_id,
                    continuation.continue_from,
                    continuation.addendum,
                ],
            )?;
            crate::slice_owner_addenda::upsert_slice_owner_demand_tx(
                &tx, &input.item_id, owner.as_deref().unwrap_or_default(), demand, rearm_at,
            )?;
            tx.commit_input()?;
            Ok(RearmSliceOutcome {
                operation_id,
                item_id: input.item_id.clone(),
                attempts_superseded,
                epic_failure_cleared,
                next_ordinal: 1,
                rearm_at,
                restored_item_ids,
                continue_bg_task_id,
            })
        })
        .map_err(err)
    }

    fn stamp_merged(&self, input: &StampMergedInput) -> Result<(), WorkGraphStoreError> {
        if input.merged_ref.trim().is_empty() {
            return Err(WorkGraphStoreError("merged ref must not be empty".into()));
        }
        // The ref check has two regimes. When the slice's settle pre-wrote a ref
        // onto this leaf, the stamp must MATCH it (the WHERE clause below). When
        // nothing was pre-written - precisely the deadlock population, leaves whose
        // slice recorded no delivery - the match degenerates to accept-anything,
        // and a stamped leaf carrying an unvalidated ref is worse than an open one
        // because it looks settled. The store cannot ask git whether a ref
        // exists, but it can refuse shapes that cannot BE a verified merge ref:
        // with no recorded value to compare, the stamp must be a full 40-hex
        // object id, stated as the reason when refused.
        let full_sha = is_full_object_sha(&input.merged_ref);
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let c = &tx;
            // A stamp IS the verify leaf's completion: the leaf exists to record a
            // human-verified merged ref, and once that ref is recorded there is no
            // further work the leaf could represent. Writing only merged_ref and
            // leaving status open would strand every stamped leaf: close_epic
            // requires leaves done, the ready_verify queue would retain verified
            // leaves, and parked consults would keep waking their callers.
            // Cancelled leaves keep their status: a stamp
            // arriving after cancellation still records the ref (audit trail) without
            // resurrecting the leaf.
            if !full_sha {
                let recorded: Option<Option<String>> = c
                    .query_row(
                        "SELECT merged_ref FROM work_items
                         WHERE id=?1 AND campaign_id IS NOT NULL AND requires_merged_ref=1",
                        params![input.item_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                match recorded {
                    Some(Some(existing)) if existing == input.merged_ref => {}
                    Some(Some(existing)) => {
                        return Err(rusqlite::Error::InvalidParameterName(format!(
                            "stamp_merged refused {}: the slice settle recorded merged ref {} and the stamp must match it (got {:?})",
                            input.item_id, existing, input.merged_ref
                        )));
                    }
                    Some(None) => {
                        return Err(rusqlite::Error::InvalidParameterName(format!(
                            "stamp_merged refused {}: with no recorded delivery ref to compare, the stamp must be a full 40-hex commit sha (got {:?})",
                            input.item_id, input.merged_ref
                        )));
                    }
                    None => {
                        return Err(
                            WorkGraphRefusal::stamp_merged_not_verifier(&input.item_id).error()
                        );
                    }
                }
            }
            let now = now_ms();
            let changed = c.execute(
                "UPDATE work_items SET state_version=state_version+1,merged_ref=?1,updated_at=?2,
                   status=CASE WHEN status='open' THEN 'done' ELSE status END,
                   completed_at=CASE WHEN status='open' THEN ?2 ELSE completed_at END
                 WHERE id=?3 AND campaign_id IS NOT NULL AND requires_merged_ref=1
                   AND (merged_ref IS NULL OR merged_ref=?1)",
                params![input.merged_ref, now, input.item_id],
            )?;
            if changed == 0 {
                // Distinguish the mismatch (recorded ref present, stamp differs) from a
                // wrong item id: the caller's remedies are opposite (re-read the recorded
                // ref vs fix the id), and the merged three-guess string sent a peer
                // debugging their parameter binding instead of their ref.
                let recorded: Option<Option<String>> = c
                    .query_row(
                        "SELECT merged_ref FROM work_items\n                         WHERE id=?1 AND campaign_id IS NOT NULL AND requires_merged_ref=1",
                        params![input.item_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                return Err(match recorded {
                    Some(Some(existing)) => rusqlite::Error::InvalidParameterName(format!(
                        "stamp_merged refused {}: the slice settle recorded merged ref {} and the stamp must match it (got {:?})",
                        input.item_id, existing, input.merged_ref
                    )),
                    _ => WorkGraphRefusal::stamp_merged_not_verifier(&input.item_id).error(),
                });
            }
            complete_item_spec_graph_tx(&tx, &input.item_id, now)?;
            tx.commit()?;
            Ok(())
        })
        .map_err(err)
    }

    fn review_execution(
        &self,
        item_id: &str,
        execution_id: Option<&str>,
    ) -> Result<Option<String>, WorkGraphStoreError> {
        self.with_read(|connection| review_execution_conn(connection, item_id, execution_id))
            .map_err(err)
    }

    fn settlement_context(
        &self,
        item_id: &str,
    ) -> Result<WorkSettlementContext, WorkGraphStoreError> {
        self.with_read(|connection| settlement_context_conn(connection, item_id))
            .map_err(err)
    }

    fn completed_settlement(
        &self,
        item_id: &str,
        generation: Option<i64>,
    ) -> Result<Option<SettleWorkItemOutcome>, WorkGraphStoreError> {
        self.with_read(|connection| {
            connection.query_row(
                &format!(
                    "SELECT {SETTLEMENT_OUTCOME_COLUMNS}
                     FROM work_items AS item JOIN work_settlement_saga AS saga ON saga.item_id=item.id
                     WHERE item.id=?1 AND item.status='done' AND saga.outcome='settled'
                       AND saga.execution_generation IS ?2
                     ORDER BY saga.created_at DESC, saga.rowid DESC LIMIT 1"
                ),
                params![item_id, generation],
                row_to_settlement_outcome,
            ).optional()
        }).map_err(err)
    }

    fn latest_settlement(
        &self,
        item_id: &str,
    ) -> Result<Option<SettleWorkItemOutcome>, WorkGraphStoreError> {
        self.with_read(|connection| {
            connection.query_row(
                &format!(
                    "SELECT {SETTLEMENT_OUTCOME_COLUMNS}
                     FROM work_items AS item JOIN work_settlement_saga AS saga ON saga.item_id=item.id
                     WHERE item.id=?1 AND item.status='done' AND saga.outcome='settled'
                     ORDER BY saga.created_at DESC, saga.rowid DESC LIMIT 1"
                ),
                params![item_id],
                row_to_settlement_outcome,
            ).optional()
        }).map_err(err)
    }

    fn settle_work_item(
        &self,
        input: &SettleWorkItemInput,
    ) -> Result<SettleWorkItemOutcome, WorkGraphStoreError> {
        self.settle_work_item_phase(input, None, None)
    }
    fn restamp_work_item(
        &self,
        input: &RestampWorkItemInput,
    ) -> Result<RestampWorkItemOutcome, WorkGraphStoreError> {
        let idempotency_key = prefrontal_core::work_graph::types::trailer_safe_idempotency_key(
            &input.idempotency_key,
        )
        .ok_or_else(|| WorkGraphStoreError("restamp requires idempotency key".into()))?;
        if input.reason.trim().is_empty() {
            return Err(WorkGraphStoreError(
                "work restamp requires notes saying why the settlement record changes.".into(),
            ));
        }
        if input
            .new_ref
            .as_deref()
            .is_some_and(|reference| !is_full_object_sha(reference))
        {
            return Err(WorkGraphStoreError(
                "restamp requires a full 40-hex commit sha".into(),
            ));
        }
        // Refusals are carried out of the transaction beside the error rather
        // than inside it: the storage layer flattens every rusqlite error into
        // "storage backend: Invalid parameter name: ...", which read as a SQL
        // bug to the caller instead of the reason the correction was refused.
        let mut refusal: Option<String> = None;
        let history_rewrite = input.commit_map_sha256.is_some();
        let result = self.with_conn(|connection| {
            let mut refuse = |message: String| {
                refusal = Some(message);
                rusqlite::Error::QueryReturnedNoRows
            };
            let tx = crate::board_generations::transaction(connection)?;
            let prior = tx
                .query_row(
                    &format!("SELECT {STAMP_CORRECTION_COLUMNS} FROM work_stamp_correction WHERE idempotency_key=?1"),
                    params![(!history_rewrite).then_some(&idempotency_key)],
                    row_to_stamp_correction,
                )
                .optional()?;
            let integrated: Option<bool> = tx.query_row(
                "SELECT COALESCE((SELECT new_ref IS NOT NULL FROM work_stamp_correction
                    WHERE item_id=?1 ORDER BY correction_id DESC LIMIT 1),integrated)
                 FROM work_settlement_saga WHERE item_id=?1 AND outcome='settled'
                 ORDER BY created_at DESC,rowid DESC LIMIT 1",
                [&input.item_id], |row| row.get(0),
            ).optional()?;
            // A ref-only request can change acceptance too. Replays retain the
            // owner check even after the first request marked the delivery integrated.
            let acceptance_correction = input.new_ref.is_none() || input.merged_with_changes.is_some()
                || input.left_out.is_some() || input.accepted_ref.is_some() || integrated == Some(false)
                || prior.as_ref().is_some_and(|correction| correction.accepted_ref.is_some());
            if acceptance_correction || history_rewrite {
                let status: String = tx.query_row("SELECT status FROM work_items WHERE id=?1", [&input.item_id], |row| row.get(0))?;
                if status != "done" {
                    return Err(refuse("Only a settled item can have its integration record corrected.".into()));
                }
                let caller = input.caller_session_id.as_deref().unwrap_or_default();
                if !SettlementCorrector::for_session(&tx, caller)?.owns(&tx, &input.item_id)? {
                    return Err(refuse("not_owner: only the item's owner may correct how it was settled".into()));
                }
                if !history_rewrite && input.accepted_ref.as_deref().or_else(|| prior.as_ref().and_then(|correction| correction.accepted_ref.as_deref()))
                    .is_none_or(|reference| reference.trim().is_empty()) {
                    return Err(refuse("The delivery for this item is no longer kept, so core can't correct its integration record.".into()));
                }
            }
            // A committed restamp advanced the version the retry compares, so an
            // identical request after a lost reply replays its receipt before any
            // CAS read; the key reused for another item or another correction is
            // refused rather than answered with a foreign receipt.
            if let Some(correction) = prior {
                if correction.item_id != input.item_id || correction.new_ref != input.new_ref
                    || (acceptance_correction && (correction.reason != input.reason
                        || correction.corrected_by != input.caller_session_id
                        || correction.merged_with_changes != input.merged_with_changes
                        || correction.left_out != input.left_out)) {
                    return Err(refuse(
                        "idempotency key belongs to another restamp".into(),
                    ));
                }
                let (affected_item_ids, _) = restamp_downstream_tx(&tx, &input.item_id)?;
                tx.commit_input()?;
                return Ok(RestampWorkItemOutcome {
                    operation_id: format!("restamp:{idempotency_key}"),
                    outcome: "restamped".into(),
                    phase: "store_completed".into(),
                    new_state_version: input.expected_state_version + 1,
                    resolved_merged_ref: input.new_ref.clone(),
                    affected_item_ids,
                    correction,
                });
            }
            if acceptance_correction || history_rewrite {
                if integrated.is_none() {
                    return Err(refuse("This item has no completed settlement to correct.".into()));
                }
                if input.new_ref.is_none() && integrated == Some(false) {
                    return Err(refuse("This item is already recorded as accepted without integration.".into()));
                }
            }
            let current: Option<(i64, Option<String>)> = tx
                .query_row(
                    "SELECT state_version,merged_ref FROM work_items WHERE id=?1",
                    params![input.item_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let Some((state_version, row_ref)) = current else {
                return Err(refuse(format!("unknown work item {}", input.item_id)));
            };
            // A plain task keeps its settled merged ref in its settlement record,
            // not on the item row (only merge-stamp rows carry one there), so
            // the stamp being corrected is read from wherever it was recorded.
            let (old_ref, saga_provenance) = match row_ref {
                Some(reference) => (reference, None),
                None => match settled_saga_stamp_conn(&tx, &input.item_id, true)? {
                    Some((reference, provenance)) => (reference, Some(provenance)),
                    None => {
                        return Err(refuse(format!(
                            "Work item {} has no settlement to correct.",
                            input.item_id
                        )))
                    }
                },
            };
            // The stamp being corrected is the one read here, inside the transaction, and
            // that is the one the correction row audits: the caller does not name it, so two
            // corrections in a row each audit whatever the previous one wrote.
            if state_version != input.expected_state_version {
                return Err(refuse(format!(
                    "expected_state_version {} does not match the item's state version {state_version}; retry with expected_state_version {state_version}, or omit expected_state_version to act on the live row",
                    input.expected_state_version
                )));
            }
            let affected_item_ids = if history_rewrite {
                // A rewritten commit supersedes the recorded ref, not any graph edge.
                vec![input.item_id.clone()]
            } else {
                let (ids, downstream) = restamp_downstream_tx(&tx, &input.item_id)?;
                if downstream && !acceptance_correction {
                    return Err(refuse("restamp refused because downstream effects exist".into()));
                }
                ids
            };
            let now = now_ms();
            let changed_paths = input.merged_with_changes.as_ref()
                .map(serde_json::to_string).transpose()
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            let omitted_paths = input.left_out.as_ref()
                .map(serde_json::to_string).transpose()
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            tx.execute(
                "INSERT INTO work_stamp_correction (item_id,old_ref,new_ref,reason,restamped_at,idempotency_key,corrected_by,merged_with_changes_json,left_out_json,accepted_ref,commit_map_sha256) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                params![input.item_id, old_ref, input.new_ref, input.reason, now, (!history_rewrite).then_some(&idempotency_key),input.caller_session_id,changed_paths,omitted_paths,input.accepted_ref,input.commit_map_sha256],
            )?;
            let correction_id = tx.last_insert_rowid();
            // A settlement-record stamp is written onto the item row from here on,
            // with the delivery it was settled for, so the corrected ref is what
            // the item reports and the next correction starts from it.
            let changed = match saga_provenance {
                None => tx.execute(
                    "UPDATE work_items SET merged_ref=?1,state_version=state_version+1,updated_at=?2 WHERE id=?3 AND state_version=?4 AND merged_ref=?5",
                    params![input.new_ref, now, input.item_id, input.expected_state_version, old_ref],
                )?,
                Some(provenance) => tx.execute(
                    "UPDATE work_items SET merged_ref=?1,provenance_ref=COALESCE(provenance_ref,?2),state_version=state_version+1,updated_at=?3 WHERE id=?4 AND state_version=?5 AND merged_ref IS NULL",
                    params![input.new_ref, provenance, now, input.item_id, input.expected_state_version],
                )?,
            };
            if changed == 0 {
                return Err(refuse("restamp lost a concurrent update; retry with expected_state_version omitted to act on the live row".into()));
            }
            // The settlement receipt stays immutable; reads apply the audited
            // integration state and paths from the correction history.
            let correction = tx.query_row(
                &format!("SELECT {STAMP_CORRECTION_COLUMNS} FROM work_stamp_correction WHERE correction_id=?1"),
                params![correction_id],
                row_to_stamp_correction,
            )?;
            tx.commit_input()?;
            Ok(RestampWorkItemOutcome {
                operation_id: format!("restamp:{idempotency_key}"),
                outcome: "restamped".into(),
                phase: "store_completed".into(),
                new_state_version: input.expected_state_version + 1,
                resolved_merged_ref: input.new_ref.clone(),
                affected_item_ids,
                correction,
            })
        });
        match (result, refusal) {
            (Ok(outcome), _) => Ok(outcome),
            (Err(_), Some(message)) => {
                Err(WorkGraphStoreError(format!("restamp refused: {message}")))
            }
            (Err(error), None) => Err(err(error)),
        }
    }

    fn list_work_stamp_corrections(
        &self,
        item_id: &str,
    ) -> Result<Vec<WorkStampCorrection>, WorkGraphStoreError> {
        self.with_conn(|connection| {
            let mut statement = connection.prepare(&format!(
                "SELECT {STAMP_CORRECTION_COLUMNS}
                 FROM work_stamp_correction WHERE item_id=?1
                  ORDER BY correction_id ASC"
            ))?;
            let rows = statement
                .query_map(params![item_id], row_to_stamp_correction)?
                .collect::<rusqlite::Result<Vec<_>>>();
            rows
        })
        .map_err(err)
    }

    fn rescore_work_item(
        &self,
        input: &RescoreWorkItemInput,
    ) -> Result<WorkScoreCorrection, WorkGraphStoreError> {
        score_correction::rescore_work_item(self, input)
    }

    fn list_work_score_corrections(
        &self,
        item_id: &str,
    ) -> Result<Vec<WorkScoreCorrection>, WorkGraphStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(
                "SELECT correction_id,item_id,background_task_id,old_score,new_score,reason,corrected_by,corrected_at FROM work_score_correction WHERE item_id=?1 ORDER BY correction_id",
            )?;
            let records = statement.query_map([item_id], row_to_score_correction)?.collect();
            records
        }).map_err(err)
    }

    fn claim_dispatch(
        &self,
        input: &ClaimDispatchInput,
    ) -> Result<WorkDispatchIntent, WorkGraphStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let intent = claim_dispatch_tx(
                &tx,
                &input.item_id,
                input.revision,
                1,
                &input.launch_payload_json,
            )?;
            tx.commit()?;
            Ok(intent)
        })
        .map_err(err)
    }

    fn claim_dispatch_successor(
        &self,
        input: &ClaimDispatchSuccessorInput,
    ) -> Result<WorkDispatchIntent, WorkGraphStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let intent = claim_dispatch_tx(
                &tx,
                &input.item_id,
                input.revision,
                input.ordinal,
                &input.launch_payload_json,
            )?;
            tx.commit()?;
            Ok(intent)
        })
        .map_err(err)
    }

    fn get_dispatch_intent(
        &self,
        intent_id: &str,
    ) -> Result<Option<WorkDispatchIntent>, WorkGraphStoreError> {
        self.with_conn(|c| {
            c.query_row(
                "SELECT * FROM work_dispatch_intent WHERE intent_id=?1",
                params![intent_id],
                row_to_dispatch_intent,
            )
            .optional()
        })
        .map_err(err)
    }

    fn list_unsettled_dispatch_intents(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<WorkDispatchIntent>, WorkGraphStoreError> {
        self.with_read(|c| {
            let mut statement = c.prepare(UNSETTLED_DISPATCH_INTENTS_SQL)?;
            let rows = statement
                .query_map(params![campaign_id], row_to_dispatch_intent)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn record_dispatch_launch_refusal(
        &self,
        intent_id: &str,
        code: &str,
    ) -> Result<u32, WorkGraphStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let previous = tx
                .query_row(
                    "SELECT failure_reason FROM work_dispatch_intent WHERE intent_id=?1 AND state='pending'",
                    params![intent_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()?
                .ok_or_else(|| {
                    WorkGraphRefusal::PendingDispatchIntentUnavailable(intent_id.to_owned()).error()
                })?;
            let strikes = previous
                .as_deref()
                .and_then(|marker| serde_json::from_str::<serde_json::Value>(marker).ok())
                .filter(|marker| {
                    marker.get("kind").and_then(serde_json::Value::as_str)
                        == Some("launch_refusal")
                        && marker.get("code").and_then(serde_json::Value::as_str) == Some(code)
                })
                .and_then(|marker| marker.get("strikes").and_then(serde_json::Value::as_u64))
                .and_then(|strikes| u32::try_from(strikes).ok())
                .unwrap_or(0)
                .saturating_add(1);
            let marker = serde_json::json!({
                "kind": "launch_refusal",
                "code": code,
                "strikes": strikes,
            })
            .to_string();
            tx.execute(
                "UPDATE work_dispatch_intent SET failure_reason=?2 WHERE intent_id=?1 AND state='pending'",
                params![intent_id, marker],
            )?;
            tx.commit()?;
            Ok(strikes)
        })
        .map_err(err)
    }

    fn clear_dispatch_launch_refusal(&self, intent_id: &str) -> Result<(), WorkGraphStoreError> {
        self.with_conn(|c| {
            let exists: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_dispatch_intent WHERE intent_id=?1)",
                params![intent_id],
                |row| row.get(0),
            )?;
            if !exists {
                return Err(WorkGraphRefusal::UnknownDispatchIntent(intent_id.to_owned()).error());
            }
            c.execute(
                "UPDATE work_dispatch_intent SET failure_reason=NULL WHERE intent_id=?1 AND state='pending'",
                params![intent_id],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    fn list_dispatch_attempts(
        &self,
        item_id: &str,
        revision: i64,
    ) -> Result<Vec<WorkDispatchIntent>, WorkGraphStoreError> {
        self.with_conn(|c| {
            let mut statement = c.prepare(
                "SELECT * FROM work_dispatch_intent
                 WHERE item_id=?1 AND campaign_revision=?2
                   AND superseded_at IS NULL
                 ORDER BY ordinal ASC",
            )?;
            let rows = statement
                .query_map(params![item_id, revision], row_to_dispatch_intent)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn reconcile_dispatch_failure(
        &self,
        intent_id: &str,
        background_task_id: &str,
        failure_reason: &str,
    ) -> Result<DispatchFailureOutcome, WorkGraphStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let Some((
                item_id,
                campaign_id,
                campaign_revision,
                ordinal,
                state,
            )) = tx
                .query_row(
                    "SELECT item_id,campaign_id,campaign_revision,ordinal,state
                     FROM work_dispatch_intent WHERE intent_id=?1",
                    params![intent_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, i64>(3)?,
                            row.get::<_, String>(4)?,
                        ))
                    },
                )
                .optional()?
            else {
                return Err(WorkGraphRefusal::UnknownDispatchIntent(intent_id.to_owned()).error());
            };
            if state != DispatchIntentState::Launched.as_str() {
                tx.commit()?;
                return Ok(DispatchFailureOutcome::Lost);
            }
            let stored_task: Option<(Option<String>, String, Option<String>)> = tx
                .query_row(
                    "SELECT task_state,status_snapshot,terminal_reason FROM manager_task
                     WHERE background_task_id=?1",
                    params![background_task_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            let Some((task_state, status_snapshot, terminal_reason)) = stored_task else {
                tx.commit()?;
                return Ok(DispatchFailureOutcome::Ignored);
            };
            if !["error", "cancelled", "interrupt"]
                .iter()
                .any(|bad| task_state.as_deref() == Some(bad) || status_snapshot == *bad)
            {
                tx.commit()?;
                return Ok(DispatchFailureOutcome::Ignored);
            }
            let (status, epic_id, rearm_at): (String, Option<String>, Option<i64>) = tx
                .query_row(
                    "SELECT status,parent_id,rearm_at FROM work_items WHERE id=?1",
                    params![item_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
            // A failure from the new era must compare newer than its re-arm fence even
            // when both transactions land in the same millisecond.
            let now = now_ms().max(rearm_at.unwrap_or(-1).saturating_add(1));
            // The store retains the complete host failure as evidence. Agent-facing wakes render
            // their compact form later, so persistence must not strip frames or truncate text.
            let changed = tx.execute(
                "UPDATE work_dispatch_intent
                 SET state='failed',failure_reason=?3,settled_at=?4
                 WHERE intent_id=?1 AND bg_task_id=?2 AND state='launched'",
                params![intent_id, background_task_id, failure_reason, now],
            )?;
            if changed == 0 {
                tx.commit()?;
                return Ok(DispatchFailureOutcome::Lost);
            }
            let worker_attempt = ordinal.saturating_sub(dispatch_budget_offsets_tx(&tx, &item_id, campaign_revision, ordinal)?);
            // An automatic retry would use the same refused inputs. The owner
            // can fix them and explicitly rearm the work item.
            if terminal_reason.as_deref() != Some("internal_doc_input_refused")
                && worker_attempt < MAX_DISPATCH_ATTEMPTS
            {
                if status != WorkItemStatus::Done.as_str()
                    && status != WorkItemStatus::Cancelled.as_str()
                {
                    tx.execute(
                        "UPDATE work_items SET status='open',state_version=state_version+1,claimed_by=NULL,claimed_at=NULL,updated_at=?2
                         WHERE id=?1 AND status NOT IN ('done','cancelled')",
                        params![item_id, now],
                    )?;
                    tx.commit()?;
                    return Ok(DispatchFailureOutcome::Rearmed {
                        next_ordinal: ordinal + 1,
                    });
                }
                tx.commit()?;
                return Ok(DispatchFailureOutcome::Ignored);
            }
            let epic_id = epic_id.ok_or_else(|| {
                WorkGraphRefusal::DispatchItemHasNoEpicParent(item_id.to_owned()).error()
            })?;
            tx.execute(
                "UPDATE work_items SET status='cancelled',state_version=state_version+1,claimed_by=NULL,claimed_at=NULL,updated_at=?2
                 WHERE id=?1 AND status != 'done'",
                params![item_id, now],
            )?;
            tx.execute(
                "INSERT INTO work_epic_failure
                 (epic_id,campaign_id,item_id,campaign_revision,attempt_ordinal,failure_reason,created_at,updated_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?7)
                 ON CONFLICT(epic_id) DO UPDATE SET updated_at=excluded.updated_at",
                params![
                    epic_id,
                    campaign_id,
                    item_id,
                    campaign_revision,
                    worker_attempt,
                    failure_reason,
                    now
                ],
            )?;
            let failure = tx.query_row(
                "SELECT * FROM work_epic_failure WHERE epic_id=?1",
                params![epic_id],
                row_to_epic_failure,
            )?;
            tx.commit()?;
            Ok(DispatchFailureOutcome::Exhausted(failure))
        })
        .map_err(err)
    }

    fn list_epic_failures(
        &self,
        campaign_id: &str,
    ) -> Result<Vec<WorkEpicFailure>, WorkGraphStoreError> {
        self.with_read(|c| {
            let mut statement = c.prepare(
                "SELECT * FROM work_epic_failure WHERE campaign_id=?1 ORDER BY created_at,epic_id",
            )?;
            let rows = statement
                .query_map(params![campaign_id], row_to_epic_failure)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn mark_dispatch_launched(&self, intent_id: &str) -> Result<(), WorkGraphStoreError> {
        let refusal = self
            .with_conn(|c| {
                let tx = crate::board_generations::transaction(c)?;
                let refusal = mark_dispatch_launched_tx(&tx, intent_id)?;
                tx.commit()?;
                Ok(refusal)
            })
            .map_err(err)?;
        match refusal {
            Some(reason) => Err(WorkGraphStoreError(reason)),
            None => Ok(()),
        }
    }

    fn settle_dispatch_accept(
        &self,
        background_task_id: &str,
    ) -> Result<Option<String>, WorkGraphStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            // A finalized completed task is only an ACCEPTED delivery when its evaluation
            // says so and its dispatch intent is still the live era. A rejected delivery is
            // finalized too (rejection finalizes the task), and a rearm leaves the prior era's
            // rows in place for forensics. Treating either as accepted would settle
            // the wrong delivery and dispatch work that was never built.
            let accepted: bool = tx.query_row(
                &format!("SELECT EXISTS(SELECT 1 FROM manager_task task
                 WHERE task.background_task_id=?1 AND {DISPATCH_ACCEPTED_TASK_SQL})"),
                params![background_task_id],
                |row| row.get(0),
            )?;
            if !accepted {
                return Ok(None);
            }
            let item = tx
                .query_row(
                    "SELECT intent.item_id,wi.campaign_id
                     FROM work_dispatch_intent intent
                     JOIN work_items wi ON wi.id=intent.item_id
                     WHERE intent.bg_task_id=?1",
                    params![background_task_id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .optional()?;
            // A relaunched slice (the original dispatch task cancelled, a manual
            // mason launched with the work item linked) has no dispatch-intent row
            // of its own - resolve the slice through the execution link instead.
            // Otherwise, an accepted relaunch leaves the work item in_progress
            // indefinitely and prevents the campaign work graph from advancing.
            let item = match item {
                Some(item) => Some(item),
                None => tx
                    .query_row(
                        "SELECT e.work_item_id,wi.campaign_id
                         FROM work_item_executions e
                         JOIN work_items wi ON wi.id=e.work_item_id
                         WHERE e.background_task_id=?1 AND e.adoption_state IS NULL
                           AND wi.campaign_id IS NOT NULL AND wi.status='in_progress'",
                        params![background_task_id],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                    )
                    .optional()?,
            };
            let Some((item_id, campaign_id)) = item else {
                return Ok(None);
            };
            let now = now_ms();
            tx.execute(
                "UPDATE work_items
                 SET state_version=state_version+1,status='done',completed_at=?1,updated_at=?1,delivery_execution_id=?2
                 WHERE id=?3",
                params![now, background_task_id, item_id],
            )?;
            tx.execute(
                "UPDATE work_items AS verifier SET status='open',state_version=state_version+1,updated_at=?1
                 WHERE verifier.campaign_id=(SELECT campaign_id FROM work_items WHERE id=?2)
                   AND verifier.campaign_revision=(SELECT campaign_revision FROM work_items WHERE id=?2)
                   AND verifier.campaign_role=(SELECT campaign_role || 'v' FROM work_items WHERE id=?2)
                   AND verifier.status='blocked'",
                params![now, item_id],
            )?;
            tx.execute(
                "UPDATE work_dispatch_intent SET state='settled',settled_at=?1 WHERE bg_task_id=?2",
                params![now, background_task_id],
            )?;
            complete_item_spec_graph_tx(&tx, &item_id, now)?;
            tx.commit()?;
            Ok(Some(campaign_id))
        })
        .map_err(err)
    }

    fn link_execution(
        &self,
        work_item_id: &str,
        background_task_id: &str,
    ) -> Result<(), WorkGraphStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let c = &tx;
            let work_item_exists = c
                .query_row(
                    "SELECT 1 FROM work_items WHERE id = ?1",
                    params![work_item_id],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
            if !work_item_exists {
                return Ok(LinkExecutionOutcome::UnknownWorkItem);
            }
            let background_task_exists = c
                .query_row(
                    "SELECT 1 FROM manager_task WHERE background_task_id = ?1",
                    params![background_task_id],
                    |_| Ok(()),
                )
                .optional()?
                .is_some();
            if !background_task_exists {
                return Ok(LinkExecutionOutcome::UnknownBackgroundTask);
            }
            let owning_item = c
                .query_row(
                    "SELECT work_item_id FROM work_item_executions
                     WHERE background_task_id = ?1 AND adoption_state IS NULL
                     ORDER BY created_at, id LIMIT 1",
                    params![background_task_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            if owning_item
                .as_deref()
                .is_some_and(|owner| owner != work_item_id)
            {
                return Ok(LinkExecutionOutcome::OwnedBy(owning_item.unwrap()));
            }
            let exec_id = mint_id(c, "wex")?;
            c.execute(
                "INSERT OR IGNORE INTO work_item_executions
                 (id,work_item_id,background_task_id,created_at,origin_directory)
                 VALUES (?1,?2,?3,?4,(
                   SELECT parent_directory FROM manager_task WHERE background_task_id=?3
                 ))",
                params![exec_id, work_item_id, background_task_id, now_ms()],
            )?;
            tx.commit()?;
            Ok(LinkExecutionOutcome::Ok)
        })
        .map_err(err)
        .and_then(|outcome| match outcome {
            LinkExecutionOutcome::UnknownWorkItem => Err(
                WorkGraphRefusal::UnknownWorkItem(work_item_id.to_owned()).direct(),
            ),
            LinkExecutionOutcome::UnknownBackgroundTask => Err(
                WorkGraphRefusal::UnknownBackgroundTask(background_task_id.to_owned()).direct(),
            ),
            LinkExecutionOutcome::OwnedBy(owner) => Err(WorkGraphStoreError(format!(
                "background task {background_task_id} is already linked to work item {owner}; cannot link to work item {work_item_id}"
            ))),
            LinkExecutionOutcome::Ok => Ok(()),
        })
    }

    /// The work item a background-task execution is linked to, if any. Completion
    /// wakes use this so work-mode callers see the work-shaped id, not the raw bg_ id.
    fn work_item_for_execution(
        &self,
        background_task_id: &str,
    ) -> Result<Option<String>, WorkGraphStoreError> {
        self.with_read(|c| work_item_for_execution_conn(c, background_task_id))
            .map_err(err)
    }

    fn executions(&self, work_item_id: &str) -> Result<Vec<String>, WorkGraphStoreError> {
        // Match the campaign snapshot and board's latest-execution index when
        // timestamps tie, rather than letting the query plan pick an attempt.
        self.with_read(|c| {
            let mut stmt = c.prepare(
                "SELECT background_task_id FROM work_item_executions
                 WHERE work_item_id = ?1 AND adoption_state IS NULL
                 ORDER BY created_at,id",
            )?;
            let rows = stmt
                .query_map(params![work_item_id], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn execution_generation(
        &self,
        work_item_id: &str,
        background_task_id: &str,
    ) -> Result<Option<i64>, WorkGraphStoreError> {
        self.with_conn(|c| {
            // Same authority as settlement (settlement_context above): the live
            // dispatch intent's ordinal, superseded strike rows excluded.
            c.query_row(
                "SELECT ordinal FROM work_dispatch_intent
                 WHERE item_id=?1 AND bg_task_id=?2 AND superseded_at IS NULL
                 ORDER BY created_at DESC LIMIT 1",
                params![work_item_id, background_task_id],
                |row| row.get::<_, i64>(0),
            )
            .optional()
        })
        .map_err(err)
    }

    fn delivery_execution_cursor(
        &self,
        work_item_id: &str,
    ) -> Result<Option<String>, WorkGraphStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT delivery_execution_id FROM work_items WHERE id=?1",
                params![work_item_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map(Option::flatten)
        })
        .map_err(err)
    }
}

impl AlfonsoCoreStore {
    /// Reserve the validated delivery without holding the store lock during Git I/O.
    /// The rehearsal is rolled back; only the claim and its recovery facts commit.
    pub fn claim_work_settlement(
        &self,
        input: &SettleWorkItemInput,
        recovery: &str,
    ) -> Result<SettleWorkItemOutcome, WorkGraphStoreError> {
        self.settle_work_item_phase(input, None, Some(recovery))
    }

    pub fn complete_work_settlement(
        &self,
        input: &SettleWorkItemInput,
        token: &str,
    ) -> Result<SettleWorkItemOutcome, WorkGraphStoreError> {
        self.settle_work_item_phase(input, Some(token), None)
    }

    pub fn pending_work_settlement(
        &self,
        item_id: &str,
    ) -> Result<Option<(String, String)>, WorkGraphStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT operation_id,notes FROM work_settlement_saga WHERE item_id=?1 AND outcome='settling'",
            params![item_id], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()).map_err(err)
    }

    pub fn pending_work_settlements(&self) -> Result<Vec<(String, String)>, WorkGraphStoreError> {
        self.with_conn(|conn| {
            let mut query = conn.prepare(
                "SELECT operation_id,notes FROM work_settlement_saga WHERE outcome='settling'",
            )?;
            let rows = query
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect();
            rows
        })
        .map_err(err)
    }

    /// Keep incomplete effects auditable while releasing the item for a fresh attempt.
    /// Archiving the key permits its Git receipt to be reused by an idempotent retry.
    pub fn fail_work_settlement(
        &self,
        token: &str,
        evidence: &str,
    ) -> Result<bool, WorkGraphStoreError> {
        self.with_conn(|conn| conn.execute(
            "UPDATE work_settlement_saga SET outcome='git_effect_incomplete',phase='git_effect_incomplete',
             idempotency_key='incomplete:' || operation_id,notes=?2,updated_at=?3
             WHERE operation_id=?1 AND outcome='settling'",
            params![token, evidence, now_ms()],
        )).map(|changed| changed == 1).map_err(err)
    }

    fn settle_work_item_phase(
        &self,
        input: &SettleWorkItemInput,
        claim_token: Option<&str>,
        preparation: Option<&str>,
    ) -> Result<SettleWorkItemOutcome, WorkGraphStoreError> {
        let idempotency_key = prefrontal_core::work_graph::types::trailer_safe_idempotency_key(
            &input.idempotency_key,
        )
        .ok_or_else(|| WorkGraphStoreError("settlement requires idempotency key".into()))?;
        if input.merged_ref.trim().is_empty() || input.provenance_ref.trim().is_empty() {
            return Err(WorkGraphStoreError(
                "settlement requires idempotency, merged, and provenance refs".into(),
            ));
        }
        if input.unscored
            && (input.work_quality.is_some()
                || !input.integrated
                || input
                    .notes
                    .as_ref()
                    .is_none_or(|notes| notes.trim().is_empty()))
        {
            return Err(WorkGraphStoreError(
                "unscored settlement requires no score, merged work, and non-empty notes".into(),
            ));
        }
        if (!input.left_out.is_empty() || !input.merged_with_changes.is_empty())
            && (!input.integrated
                || input
                    .accepted_ref
                    .as_ref()
                    .is_none_or(|reference| reference.trim().is_empty())
                || input
                    .notes
                    .as_ref()
                    .is_none_or(|notes| notes.trim().is_empty()))
        {
            return Err(WorkGraphStoreError(
                "partial settlement requires a merged portion, accepted ref, and notes".into(),
            ));
        }
        // Settlement refusals travel out of the transaction as rusqlite
        // InvalidParameterName errors. The storage layer would render each one as
        // "storage backend: Invalid parameter name: ...", which reads as a database
        // failure, so the refusal text is returned on its own instead.
        let mut refusal: Option<String> = None;
        // Comparing directory spellings canonicalizes paths on disk, which must not run
        // under the writer. Resolve them on a reader first; the transaction below then
        // requires exactly the repository pairs seen here, and refuses if they changed.
        let directory_checks = self
            .with_read(|connection| {
                let mut checks = Vec::new();
                // This read only collects the pairs to compare. Any refusal is left to
                // the same check inside the transaction, which formats it as before.
                let _ = settlement_context_with_directory_check_conn(
                    connection,
                    &input.item_id,
                    |left, right| {
                        checks.push((left.to_owned(), right.to_owned()));
                        Ok(true)
                    },
                );
                Ok(checks)
            })
            .map_err(err)?;
        let directory_checks = directory_checks
            .into_iter()
            .map(|(left, right)| {
                let matches = same_directory(&left, &right);
                (left, right, matches)
            })
            .collect::<Vec<_>>();
        let result = self.with_conn(|connection| {
            let outcome = (|| {
            let tx = crate::board_generations::transaction_with_behavior(connection, rusqlite::TransactionBehavior::Immediate)?;
            if let Some(token) = claim_token {
                if tx.execute(
                    "DELETE FROM work_settlement_saga WHERE operation_id=?1 AND outcome='settling'
                     AND idempotency_key=?2 AND expected_state_version=?3 AND execution_generation IS ?4
                     AND resolved_merged_ref=?5 AND provenance_ref=?6 AND accepted_ref IS ?7",
                    params![token, idempotency_key, input.expected_state_version, input.execution_generation,
                        input.merged_ref, input.provenance_ref, input.accepted_ref],
                )? != 1 {
                    return Err(rusqlite::Error::InvalidParameterName("settlement_claim_lost: re-read the item before retrying".into()));
                }
            }
            tx.execute_batch("SAVEPOINT settlement_validation")?;
            // Resolve an execution selector before comparing or writing item IDs.
            // All durable graph rows retain the owning item, while evaluation and
            // provenance use the selected execution throughout this transaction.
            let mut context = settlement_context_with_directory_check_conn(&tx, &input.item_id, |left, right| {
                directory_checks.iter()
                    .find(|(observed_left, observed_right, _)| observed_left == left && observed_right == right)
                    .map(|(_, _, matches)| *matches)
                    .ok_or_else(|| rusqlite::Error::InvalidParameterName("settlement state changed concurrently".into()))
            })?;
            if input.outside_graph {
                let owner: Option<String> = tx.query_row(
                    "SELECT c.caller_session FROM consult c JOIN work_items wi ON wi.campaign_id=c.consult_id
                       JOIN campaign campaign ON campaign.campaign_id=c.consult_id
                       WHERE wi.id=?1 AND c.phase NOT IN ('done','failed','superseded')
                         AND campaign.phase NOT IN ('done','failed','superseded')
                         AND NOT EXISTS(SELECT 1 FROM work_items epic WHERE epic.campaign_id=wi.campaign_id
                           AND epic.campaign_revision=wi.campaign_revision AND epic.type='epic' AND epic.status IN ('done','cancelled'))",
                    params![context.item_id], |row| row.get(0),
                ).optional()?.flatten();
                if !matches!(context.status, WorkItemStatus::Cancelled | WorkItemStatus::Done) || context.campaign_id.is_none()
                    || input.evaluator_session_id.is_none() || input.evaluator_session_id != owner
                    || !input.integrated || input.notes.as_ref().is_none_or(|notes| notes.trim().is_empty())
                {
                    return Err(rusqlite::Error::InvalidParameterName(
                        "outside completion requires the owner of an open campaign, a cancelled slice, merged_ref and notes".into(),
                    ));
                }
                let live: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM work_item_executions e JOIN manager_task t ON t.background_task_id=e.background_task_id
                       WHERE e.work_item_id=?1 AND e.adoption_state IS NULL AND COALESCE(t.task_state,t.status_snapshot) NOT IN ('completed','error','cancelled','interrupt'))",
                    params![context.item_id], |row| row.get(0),
                )?;
                if live {
                    return Err(rusqlite::Error::InvalidParameterName("outside completion requires stopping the slice's workers first; use work cancel".into()));
                }
                // Outside work is attributed to its replacement or the owner, never
                // to a cancelled worker whose delivery is not being accepted.
                context.execution_task_id = None;
                context.execution_generation = None;
                context.execution_worktree_json = None;
                tx.execute("UPDATE work_items SET delivery_execution_id=NULL WHERE id=?1", params![context.item_id])?;
            }
            let mut input = input.clone();
            input.item_id = context.item_id.clone();
            let busy: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_settlement_saga s,json_each(s.affected_items_json) a
                 WHERE s.outcome='settling' AND a.value=?1)", params![input.item_id], |row| row.get(0),
            )?;
            if busy {
                return Err(rusqlite::Error::InvalidParameterName("settlement_in_progress: settle, reject and retry are refused while Git effects are pending".into()));
            }
            let prior: Option<(String, SettleWorkItemOutcome)> = tx
                .query_row(
                    &format!(
                        "SELECT saga.item_id,{SETTLEMENT_OUTCOME_COLUMNS}
                         FROM work_settlement_saga AS saga WHERE saga.idempotency_key=?1"
                    ),
                    params![idempotency_key],
                    |row| {
                        let item_id: String = row.get(0)?;
                        let outcome = settlement_outcome_at(row, 1)?;
                        Ok((item_id, outcome))
                    },
                )
                .optional()?;
            if let Some((item_id, outcome)) = prior {
                if item_id != input.item_id {
                    return Err(rusqlite::Error::InvalidParameterName("idempotency key belongs to another work item".into()));
                }
                tx.commit_input()?;
                return Ok(outcome);
            }
            if context.state_version != input.expected_state_version {
                // Older host plugins send the item's updated_at timestamp as their
                // state-version token. Both tokens change on every row mutation;
                // accept the timestamp alias, but refuse a token matching neither.
                let updated_at: Option<i64> = tx
                    .query_row(
                        "SELECT updated_at FROM work_items WHERE id=?1",
                        params![input.item_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                if updated_at != Some(input.expected_state_version) {
                    // Include both versions so callers can identify the state-version conflict.
                    return Err(rusqlite::Error::InvalidParameterName(format!(
                        "settlement state version conflict: expected {}, current {} (omit expected_state_version to settle against the live row)",
                        input.expected_state_version, context.state_version
                    )));
                }
            }
            if input.execution_generation.is_some() && input.execution_generation != context.execution_generation {
                return Err(WorkGraphRefusal::settlement_generation_conflict(
                    &input.execution_generation,
                    &context.execution_generation,
                )
                .error());
            }
            if context.status == WorkItemStatus::Done {
                return Err(rusqlite::Error::InvalidParameterName("work item is already settled".into()));
            }
            if context.status == WorkItemStatus::Cancelled && !input.outside_graph {
                let task_id = context.execution_task_id.as_deref().ok_or_else(|| {
                    rusqlite::Error::InvalidParameterName(
                        "cancelled work item has no captured delivery".into(),
                    )
                })?;
                let result_text = current_run_provenance(&tx, task_id)?;
                if !result_text
                    .as_deref()
                    .is_some_and(captured_delivery_was_observed)
                {
                    return Err(rusqlite::Error::InvalidParameterName(
                        "cancelled work item has no captured delivery".into(),
                    ));
                }
            }
            let now = now_ms();
            if let Some(task_id) = context.execution_task_id.as_deref() {
                if input.work_quality.is_none() && !input.unscored {
                    return Err(rusqlite::Error::InvalidParameterName("linked execution requires a score".into()));
                }
                let (
                    finalized_at,
                    task_state,
                    status_snapshot,
                    agent,
                    model_json,
                    row_version,
                    time_updated,
                    result_snapshotted_at,
                ): (
                    Option<i64>,
                    Option<String>,
                    String,
                    Option<String>,
                    Option<String>,
                    i64,
                    i64,
                    Option<i64>,
                ) = tx.query_row(
                    "SELECT finalized_at,task_state,status_snapshot,agent,model_json,row_version,time_updated,
                            (SELECT MAX(snapshotted_at) FROM manager_task_result
                             WHERE background_task_id=manager_task.background_task_id)
                     FROM manager_task WHERE background_task_id=?1",
                    params![task_id],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                            row.get(7)?,
                        ))
                    },
                )?;
                let manager_is_terminal = manager_state_is_terminal(task_state.as_deref())
                    && manager_state_is_terminal(Some(status_snapshot.as_str()));
                if !manager_is_terminal {
                    // Name the state the caller sees in status output, not a SQL detail.
                    let observed_state = task_state.clone().unwrap_or_else(|| status_snapshot.clone());
                    let terminal_reason = if input.attested_without_declaration {
                        // The owner vouches for commits whose worker never declared them, so
                        // the attestation must name where they landed and why it is trusted.
                        // A partial attestation (paths named in left_out or
                        // merged_with_changes) still names a merged ref; the runtime has
                        // already checked that every other delivered path is contained there.
                        if !input.integrated
                            || input.notes.as_ref().is_none_or(|notes| notes.trim().is_empty())
                        {
                            return Err(rusqlite::Error::InvalidParameterName(format!(
                                "owner_attestation_incomplete: execution {task_id} is {observed_state} and recorded no delivery declaration; an owner-attested settle needs a merged_ref that holds the delivery (naming each delivered path that differs there in merged_with_changes or left_out) and notes explaining the attestation"
                            )));
                        }
                        "owner_attested_no_declaration"
                    } else {
                        let captured_delivery = captured_delivery_exists_tx(
                            &tx,
                            &context.item_id,
                            task_id,
                            context.execution_generation,
                        )?;
                        let latest_activity = time_updated.max(result_snapshotted_at.unwrap_or(i64::MIN));
                        let manager_has_terminal_observation = manager_state_is_terminal(task_state.as_deref())
                            || manager_state_is_terminal(Some(status_snapshot.as_str()));
                        let manager_is_stale = now.saturating_sub(latest_activity)
                            >= CAPTURED_DELIVERY_STALE_AFTER_MS;
                        if !captured_delivery {
                            return Err(rusqlite::Error::InvalidParameterName(format!(
                                "settle_execution_not_finished: execution {task_id} is {observed_state} and recorded no delivery declaration for its current run. If it is still working, steer it to finish and declare its delivery, or stop it with work(action=\"cancel\"). If its run has finished and its commits are merged, settle with merged_ref and notes as an owner attestation."
                            )));
                        }
                        if !manager_has_terminal_observation && !manager_is_stale {
                            return Err(rusqlite::Error::InvalidParameterName(format!(
                                "settle_execution_not_finished: execution {task_id} is {observed_state}; its delivery declaration was captured but core has not yet recorded the end of its run. Retry settle once core reconciles the run."
                            )));
                        }
                        "settled_from_captured_delivery"
                    };
                    // A stored result, a captured delivery or an owner attestation
                    // records completion of this execution. A later prompt can restart
                    // its manager task, so the row-version CAS must reject that newer
                    // run instead of marking it completed from an earlier observation.
                    if tx.execute(
                        "UPDATE manager_task
                         SET task_state='completed',status_snapshot='completed',recovery_state='terminal',
                             terminal_reason=COALESCE(NULLIF(terminal_reason,''),?7),
                             completed_at=COALESCE(completed_at,?1),row_version=row_version+1,
                             time_updated=?1
                         WHERE background_task_id=?2 AND row_version=?3
                           AND task_state IS ?4 AND status_snapshot=?5 AND time_updated=?6",
                        params![now, task_id, row_version, task_state, status_snapshot, time_updated, terminal_reason],
                    )? == 0 {
                        return Err(rusqlite::Error::InvalidParameterName(format!(
                            "settle_execution_changed: execution {task_id} changed while it was being settled; re-read the item and retry settle"
                        )));
                    }
                    crate::manager::delivery_backfill::refresh_candidate(&tx, task_id)?;
                    settle_moot_task_intents_tx(&tx, task_id, "completed", now)?;
                    if input.attested_without_declaration {
                        withdraw_contract_stall_asks_tx(&tx, task_id, now)?;
                    }
                }
                if finalized_at.is_none() && tx.execute(
                    "UPDATE manager_task SET finalized_at=?2,time_updated=?2,
                     progress_json=CASE WHEN json_valid(progress_json) AND json_type(progress_json, '$.slot_prompt') = 'object' THEN json_remove(progress_json, '$.slot_prompt', '$.startupSteers') ELSE progress_json END
                     WHERE background_task_id=?1 AND finalized_at IS NULL AND task_state IN ('completed','error','cancelled','interrupt')",
                    params![task_id, now],
                )? == 0 {
                    return Err(rusqlite::Error::InvalidParameterName("linked execution could not be finalized".into()));
                }
                if input.unscored {
                    // A scoreless acceptance closes the execution without leaving
                    // an evaluation row for model routing to learn from.
                    tx.execute(
                        "DELETE FROM manager_task_evaluation WHERE background_task_id=?1",
                        params![task_id],
                    )?;
                } else {
                    let scorer = crate::work_score_report::scorer_binding(&tx, input.scorer_agent_id.as_deref())?;
                    tx.execute(
                        "INSERT INTO manager_task_evaluation (background_task_id,outcome,agent,model_json,requirement_json,signals_json,work_quality,notes,evaluator_session_id,created_at,scorer_agent_id,scorer_model_json,scorer_unresolved)
                         VALUES (?1,'finalized',?2,?3,NULL,(SELECT CASE WHEN json_valid(COALESCE(routing_json,routing_scan_json)) THEN CASE WHEN json_type(COALESCE(routing_json,routing_scan_json),'$.modelPin')='text' THEN '{\"modelPinnedByHead\":true}' END END FROM manager_task WHERE background_task_id=?1),?4,?5,?6,?7,?8,?9,?10)
                          ON CONFLICT(background_task_id) DO UPDATE SET outcome=excluded.outcome,model_json=COALESCE(excluded.model_json,manager_task_evaluation.model_json),signals_json=excluded.signals_json,work_quality=excluded.work_quality,notes=excluded.notes,evaluator_session_id=excluded.evaluator_session_id,created_at=excluded.created_at,scorer_agent_id=excluded.scorer_agent_id,scorer_model_json=excluded.scorer_model_json,scorer_unresolved=excluded.scorer_unresolved",
                         params![task_id, agent, model_json, input.work_quality, input.notes, input.evaluator_session_id, now,
                            input.scorer_agent_id, scorer, scorer.is_none()],
                    )?;
                }
                tx.execute("UPDATE work_dispatch_intent SET state='settled',settled_at=?1 WHERE bg_task_id=?2", params![now, task_id])?;
                // Settlement ends the execution: drop its scope and queue its session's end in this commit.
                crate::session_scope::refresh_closed_task_scope_tx(&tx, &*task_id, now)?;
                crate::entorhinal_session_sync::queue_ended_session_end_tx(&tx, &task_id, now)?;
            }
            let candidate_json = serde_json::to_string(&input.candidate_identity).map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            let verifier_binding_json = serde_json::to_string(&prefrontal_core::work_graph::types::VerifierBindingV1 {
                schema_version: 1,
                candidate_id: input.candidate_identity.candidate_id.clone(),
                validates_candidate_generation: input.candidate_identity.execution_generation,
            }).map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            let mut affected_item_ids = vec![context.item_id.clone()];
            if let Some(task_id) = context.execution_task_id.as_deref() {
                affected_item_ids.extend(supersede_relaunch_ancestors_tx(
                    &tx,
                    &context.item_id,
                    task_id,
                    now,
                )?);
            }
            let partial = !input.left_out.is_empty() || !input.merged_with_changes.is_empty();
            if (!input.integrated || (partial && context.campaign_id.is_none())) && (context.stamp_item_id.is_some() || context.integration_ref.is_some() || context.campaign_id.is_some()) {
                // For a campaign, partial integration checks the worker's changed
                // paths except left_out (omitted) and merged_with_changes (edited
                // during integration). With no integration, there is no merged
                // commit to authorize the campaign's verification work item.
                return Err(rusqlite::Error::InvalidParameterName(
                    "unintegrated settlement cannot settle a campaign slice or write a merge stamp; non-campaign merge stamps require full integration".into(),
                ));
            }
            if let Some(stamp_id) = context.stamp_item_id.as_deref() {
                let stamp: (Option<String>, Option<String>) = tx.query_row(
                    "SELECT merged_ref,provenance_ref FROM work_items WHERE id=?1", params![stamp_id], |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                if stamp.0.as_deref().is_some_and(|value| value != input.merged_ref)
                    || stamp.1.as_deref().is_some_and(|value| value != input.provenance_ref)
                {
                    return Err(rusqlite::Error::InvalidParameterName("settlement stamp conflict".into()));
                }
                if stamp_id != context.item_id {
                    tx.execute(
                        "UPDATE work_items SET merged_ref=?1,provenance_ref=?2,verifier_binding_json=?3,status=CASE WHEN status='blocked' OR (status='cancelled' AND ?6) THEN 'open' ELSE status END,cancellation_reason=CASE WHEN ?6 THEN NULL ELSE cancellation_reason END,state_version=state_version+1,updated_at=?4 WHERE id=?5",
                        params![input.merged_ref, input.provenance_ref, verifier_binding_json, now, stamp_id, input.outside_graph],
                    )?;
                    affected_item_ids.push(stamp_id.to_string());
                }
            }
            if let Some(task_id) = context.execution_task_id.as_deref() {
                // The work-item status trigger updates all linked executions. Save
                // this execution's ID first so only it is marked accepted; other
                // linked executions must instead be marked superseded.
                tx.execute(
                    "UPDATE work_items SET delivery_execution_id=?1 WHERE id=?2",
                    params![task_id, context.item_id],
                )?;
            }
            let own_stamp = context.stamp_item_id.as_deref() == Some(context.item_id.as_str());
            // The earlier freshness check accepts expected_state_version when
            // it equals either state_version or updated_at. This UPDATE must use
            // the actual state_version counter; an accepted updated_at timestamp
            // cannot match that integer counter column.
            let changed = if own_stamp {
                tx.execute(
                    "UPDATE work_items SET status='done',completed_at=?1,merged_ref=?2,provenance_ref=?3,candidate_identity_json=?4,state_version=state_version+1,updated_at=?1 WHERE id=?5 AND state_version=?6 AND status IN ('open','in_progress','blocked','cancelled')",
                    params![now, input.merged_ref, input.provenance_ref, candidate_json, context.item_id, context.state_version],
                )?
            } else {
                tx.execute(
                    "UPDATE work_items SET status='done',completed_at=?1,candidate_identity_json=?2,state_version=state_version+1,updated_at=?1 WHERE id=?3 AND state_version=?4 AND status IN ('open','in_progress','blocked','cancelled')",
                    params![now, candidate_json, context.item_id, context.state_version],
                )?
            };
            if changed == 0 {
                return Err(rusqlite::Error::InvalidParameterName("settlement state changed concurrently".into()));
            }
            complete_item_spec_graph_tx(&tx, &context.item_id, now)?;
            let operation_id = match claim_token { Some(token) => token.to_string(), None => mint_id(&tx, "wso")? };
            let new_state_version = context.state_version + i64::from(preparation.is_none());
            let affected_json = serde_json::to_string(&affected_item_ids).map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            let (phase, outcome, notes) = if let Some(recovery) = preparation {
                tx.execute_batch("ROLLBACK TO settlement_validation; RELEASE settlement_validation;")?;
                ("git_pending", "settling", Some(recovery.to_string()))
            } else {
                if let Some(task_id) = context.execution_task_id.as_deref() {
                    tx.execute("UPDATE manager_task SET progress_json=json_remove(progress_json,'$.follow_up_failure')
                        WHERE background_task_id=?1 AND json_valid(progress_json)
                            AND json_type(progress_json,'$.follow_up_failure') IS NOT NULL", [task_id])?;
                }
                ("store_completed", "settled", input.notes.clone())
            };
            tx.execute(
                "INSERT INTO work_settlement_saga (operation_id,idempotency_key,item_id,execution_generation,expected_state_version,state_version,phase,outcome,resolved_merged_ref,provenance_ref,git_receipt,affected_items_json,created_at,updated_at,execution_worktree_json,integrated,accepted_ref,left_out_json,merged_with_changes_json,replaced_by,owner_attested,notes,unscored)
                  VALUES (?1,?2,?3,?4,?5,?6,?20,?21,?7,?8,?9,?10,?11,?11,?12,?13,?14,?15,?16,?17,?18,?19,?22)",
                params![operation_id, idempotency_key, context.item_id, input.execution_generation, input.expected_state_version, new_state_version, input.merged_ref, input.provenance_ref, input.git_receipt, affected_json, now, context.execution_worktree_json, input.integrated, input.accepted_ref, serde_json::to_string(&input.left_out).map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?, serde_json::to_string(&input.merged_with_changes).map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?, input.replaced_by, (input.outside_graph && input.replaced_by.is_none()) || input.attested_without_declaration, notes, phase, outcome, input.unscored],
            )?;
            tx.commit_input()?;
            Ok(SettleWorkItemOutcome {
                operation_id,
                outcome: outcome.into(),
                phase: phase.into(),
                unscored: input.unscored,
                new_state_version,
                resolved_merged_ref: input.merged_ref.clone(),
                provenance_ref: input.provenance_ref.clone(),
                replaced_by: input.replaced_by.clone(),
                owner_attested: (input.outside_graph && input.replaced_by.is_none()) || input.attested_without_declaration,
                notes: input.notes.clone(),
                git_receipt: input.git_receipt.clone(),
                affected_item_ids,
                integrated: input.integrated,
                accepted_ref: input.accepted_ref.clone(),
                left_out: input.left_out.clone(),
                merged_with_changes: input.merged_with_changes.clone(),
            })
            })();
            if let Err(rusqlite::Error::InvalidParameterName(message)) = &outcome {
                refusal = Some(message.clone());
            }
            outcome
        });
        match (result, refusal) {
            (Err(_), Some(message)) => Err(WorkGraphStoreError(message)),
            (result, _) => result.map_err(err),
        }
    }
}

#[cfg(test)]
#[path = "work_graph/board_summary_tests.rs"]
mod board_summary_tests;

#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
use crate::work_graph_fixtures::spec_test::SeedSpecCampaign as _;

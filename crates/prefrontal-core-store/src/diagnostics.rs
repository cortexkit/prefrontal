//! Rows behind core's self-diagnosis read (`diagnostics.findings`).
//!
//! Each method answers one check for one time window. The SQL lives here because
//! the module crate must not carry any; the rules themselves (which states count,
//! what the age floor is) are documented on each method so a reader of the wire
//! reply can find the exact predicate that produced a finding.
//!
//! Methods return raw rows, not findings: grouping, sample trimming and the
//! reply's size budget belong to the caller, which composes several checks.

use prefrontal_core::campaign::spec::is_spec_attempt_guard_refusal;
use prefrontal_core::campaign::types::CampaignPhase;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use crate::{AlfonsoCoreStore, CoreStoreError};

/// How long an excerpt of a tool result stays, which the user page promises.
const TOOL_DUMP_EXCERPT_MS: i64 = 7 * 24 * 60 * 60 * 1_000;

/// Metadata only: the collector never persists the original result text.
#[derive(Debug, Clone)]
pub struct ToolDumpHit {
    pub event_id: String,
    pub tool: String,
    pub session_id: String,
    pub time_ms: i64,
    pub excerpt: String,
}

/// How long a worker's overdue account recheck still counts as waiting.
const QUOTA_RECHECK_MS: i64 = 15 * 60_000;

impl AlfonsoCoreStore {
    pub fn diagnostics_tool_cursor(&self, source: &str) -> Result<Option<String>, String> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT cursor_json FROM diagnostics_tool_cursor WHERE source=?1",
                [source],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(|error| error.to_string())
    }

    /// Commit evidence and its cursor together, so a restart cannot lose a hit.
    pub fn diagnostics_save_tool_scan(
        &self,
        source: &str,
        cursor: &str,
        hits: &[ToolDumpHit],
        retain_since: i64,
        reset: bool,
    ) -> Result<(), String> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            if reset {
                tx.execute("DELETE FROM diagnostics_tool_dump WHERE source=?1", [source])?;
            }
            for hit in hits {
                tx.execute("INSERT OR IGNORE INTO diagnostics_tool_dump(source,event_id,tool,session_id,time_ms,excerpt) VALUES(?1,?2,?3,?4,?5,?6)",
                    params![source, hit.event_id, hit.tool, hit.session_id, hit.time_ms, hit.excerpt])?;
            }
            tx.execute("INSERT INTO diagnostics_tool_cursor(source,cursor_json) VALUES(?1,?2) ON CONFLICT(source) DO UPDATE SET cursor_json=excluded.cursor_json WHERE cursor_json<>excluded.cursor_json", params![source, cursor])?;
            tx.execute("DELETE FROM diagnostics_tool_dump WHERE time_ms<?1", [retain_since])?;
            tx.commit()
        }).map_err(|error| error.to_string())
    }

    /// Delete excerpts of tool results past their seven days. A scan does this too,
    /// but it runs only when somebody asks for a diagnosis. Takes no writer when
    /// nothing is due. Returns the rows deleted.
    pub fn prune_tool_dump_excerpts(&self, now: i64) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(TOOL_DUMP_EXCERPT_MS);
        let due = self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM diagnostics_tool_dump WHERE time_ms<?1)",
                [cutoff],
                |row| row.get::<_, bool>(0),
            )
        })?;
        if !due {
            return Ok(0);
        }
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM diagnostics_tool_dump WHERE time_ms<?1",
                [cutoff],
            )
        })
    }

    pub fn diagnostics_tool_dumps(&self, since: i64) -> Result<Vec<ToolDumpHit>, String> {
        self.with_read(|conn| {
            let mut statement = conn.prepare("SELECT event_id,tool,session_id,time_ms,excerpt FROM diagnostics_tool_dump WHERE time_ms>=?1 ORDER BY time_ms,event_id")?;
            let rows = statement.query_map([since], |row| Ok(ToolDumpHit {
                event_id: row.get(0)?, tool: row.get(1)?, session_id: row.get(2)?,
                time_ms: row.get(3)?, excerpt: row.get(4)?,
            }))?;
            rows.collect::<Result<Vec<_>, _>>()
        }).map_err(|error| error.to_string())
    }
}

/// One unsuccessful consult or spec seat attempt, with the route and reason it ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedSeatRow {
    pub consult_id: String,
    pub attempt_id: String,
    /// The route the attempt ran on, frozen in its registry context.
    pub route_key: Option<String>,
    /// The error code the attempt failed under (`output_exhausted_without_answer`,
    /// `content_filter`, the provider's own refusal code, `cancelled`, ...).
    pub code: String,
    /// The campaign received a reply but refused it under a spec guard.
    pub spec_guard_refusal: bool,
    /// The code the provider itself reported, when the error carried one.
    pub provider_code: Option<String>,
    pub final_step_finish_reason: Option<String>,
    /// Provider-reported run-total token usage, JSON, absent when unreported.
    pub usage_json: Option<String>,
    pub settle_window_ms: i64,
}

/// One effect intent that outlived its reconcile deadline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StuckEffectRow {
    pub effect_id: String,
    pub effect_type: String,
    pub status: String,
    /// The deadline the row crossed, or its mint time when it never carried one.
    pub overdue_since_ms: i64,
    pub target_session: Option<String>,
}

/// One inbox item that never landed, retired or withdrew, addressed to a live
/// head or to any worker task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrandedInboxRow {
    pub item_id: String,
    pub target_kind: String,
    pub target_id: String,
    pub target_name: Option<String>,
    pub target_session: Option<String>,
    pub family: String,
    /// Peer-message urgency from the item's source, for the readiness check.
    pub urgency: Option<String>,
    /// Original send time from the peer-message source, when available.
    pub sent_at_ms: Option<i64>,
    // A stand-in for the item's claim block kind; None when nothing blocked it.
    pub claim_block_kind: Option<String>,
    /// The busy block's activity sequence, the head's busy-start clock the
    /// scheduler recorded when it kept the item waiting on a busy head.
    pub claim_block_activity_seq: Option<i64>,
    pub created_at_ms: i64,
    /// When the item becomes deliverable.
    pub deliver_after_ms: i64,
    /// The item is for a worker whose task is terminal, finalized or gone, judged
    /// by the task's own state. Such an item is not waiting on a live target: it
    /// is one that retirement should have closed and did not.
    pub target_ended: bool,
    /// When the target's runner last said that it still holds an open send to it.
    /// Later items wait behind that send. The send itself waits for the target's next step
    /// or for the end of its turn, which a long tool call can put off for an hour.
    pub runner_confirmed_ms: Option<i64>,
}

/// One task that terminalized, with the reason it recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalTaskRow {
    pub task_id: String,
    pub terminal_reason: String,
    /// The model the run was launched with, JSON, when recorded.
    pub model_json: Option<String>,
    pub last_error: Option<String>,
    pub completed_at_ms: i64,
}

/// One pending launch still in the slot queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedLaunchRow {
    pub task_id: String,
    pub model_json: Option<String>,
    pub queued_at_ms: i64,
    /// Position within that model's queue, one-based.
    pub position: i64,
}

/// One task a check has to judge, with only the fields that judgement reads so
/// the classifier stays in the module while this stays a plain SQL read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnosticsTaskRow {
    pub task_id: String,
    pub session_id: Option<String>,
    pub task_state: String,
    pub terminal_reason: Option<String>,
    /// The run state core persists for a launched task (active run, pending
    /// reports, control frames); JSON, empty when the task never produced one.
    pub progress_json: Option<String>,
    pub agent: Option<String>,
    /// The launch time the run's window is measured from.
    pub started_at_ms: i64,
}

/// An integrated settlement old enough for the periodic git containment check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledWorkRow {
    pub work_item_id: String,
    pub title: String,
    pub settled_at: i64,
    pub merged_ref: String,
    /// Original dispatch base, not the checkout tip of a resumed delivery.
    pub dispatch_base: Option<String>,
    pub repo_path: String,
    /// Campaigns retain their integration branch. Standalone settlements do not,
    /// so their recorded commit is the only durable holding ref we can name.
    pub holding_ref: String,
    /// Present for a slice of a spec campaign with a recorded branch.
    /// In that case `holding_ref` names the integration branch, not a commit.
    pub campaign_id: Option<String>,
    /// Terminal time of that campaign, if it has closed.
    pub campaign_closed_at: Option<i64>,
}

pub const SETTLED_WORK_SQL: &str = "WITH projected AS (
    SELECT s.item_id AS id, wi.title, s.created_at,
        -- A stamp or restamp records where the work actually landed, for example a
        -- cherry-pick merged through a pull request; it wins over the commit the
        -- settlement resolved, which may never reach main itself.
        COALESCE(NULLIF(wi.merged_ref, ''), s.resolved_merged_ref) AS resolved_merged_ref,
        COALESCE(
            CASE WHEN json_valid(s.execution_worktree_json)
                 THEN NULLIF(json_extract(s.execution_worktree_json, '$.baseSha'), '') END,
            CASE WHEN json_valid(mt.worktree_json)
                 THEN NULLIF(json_extract(mt.worktree_json, '$.baseSha'), '') END
        ) AS dispatch_base,
        COALESCE(
            CASE WHEN json_valid(s.execution_worktree_json)
                 THEN NULLIF(json_extract(s.execution_worktree_json, '$.repoRoot'), '') END,
            CASE WHEN json_valid(mt.worktree_json)
                 THEN NULLIF(json_extract(mt.worktree_json, '$.repoRoot'), '') END,
            CASE WHEN wi.campaign_id IS NOT NULL THEN COALESCE(
                CASE WHEN json_valid(cc.resolved_scope_json)
                     THEN NULLIF(json_extract(cc.resolved_scope_json, '$.root'), '') END,
                NULLIF(cc.caller_directory, ''))
                ELSE NULLIF(mt.parent_directory, '') END
        ) AS repo_path,
        COALESCE(NULLIF(c.integration_ref, ''), s.resolved_merged_ref) AS holding_ref,
        CASE WHEN cc.consult_kind = 'spec' AND wi.type = 'task'
                  AND NULLIF(c.integration_ref, '') IS NOT NULL THEN c.campaign_id END AS campaign_id,
        c.phase AS campaign_phase,
        COALESCE(epic.completed_at, terminal.terminal_at, c.updated_at) AS campaign_closed_at
    FROM work_settlement_saga s INDEXED BY work_settlement_saga_integrated_time_idx
    JOIN work_items wi ON wi.id = s.item_id
    LEFT JOIN campaign c INDEXED BY campaign_settled_work_cover ON c.campaign_id = wi.campaign_id
    LEFT JOIN consult cc ON cc.consult_id = wi.campaign_id
    -- Completion stamps the minted epic, cancellation records a tombstone.
    -- Both survive later updates to the campaign's integration ref.
    LEFT JOIN work_graph_mint mint ON c.phase = 'done' AND mint.campaign_id = c.campaign_id
        AND mint.revision = c.spec_rounds_used
    LEFT JOIN work_items epic ON epic.id = mint.epic_id
    LEFT JOIN consult_terminal_tombstone terminal ON terminal.consult_id = c.campaign_id
        AND terminal.terminal_phase = c.phase
    LEFT JOIN manager_task mt ON mt.background_task_id = wi.delivery_execution_id
    WHERE wi.status = 'done' AND s.outcome = 'settled' AND s.integrated = 1
      AND NOT EXISTS (SELECT 1 FROM work_stamp_correction WHERE item_id=wi.id)
      AND NULLIF(s.resolved_merged_ref, '') IS NOT NULL
      AND s.created_at >= ?1 AND (s.created_at, s.item_id) < (?2, ?4)
      AND s.rowid = (SELECT latest.rowid FROM work_settlement_saga latest
          WHERE latest.item_id = wi.id AND latest.outcome = 'settled'
           ORDER BY latest.created_at DESC, latest.rowid DESC LIMIT 1)
)
 SELECT id, title, created_at, resolved_merged_ref, repo_path, holding_ref, dispatch_base,
        campaign_id, campaign_phase, campaign_closed_at
FROM projected WHERE repo_path IS NOT NULL
ORDER BY created_at DESC, id DESC LIMIT ?3";

/// The corrected settlements. A correction also applies to a settlement that isn't
/// marked as integrated, so this needs an index over all settled rows by time.
pub const CORRECTED_SETTLED_WORK_SQL: &str = "WITH projected AS (
    SELECT s.item_id AS id, wi.title, s.created_at,
        stamp.new_ref AS resolved_merged_ref,
        COALESCE(
            CASE WHEN json_valid(s.execution_worktree_json)
                 THEN NULLIF(json_extract(s.execution_worktree_json, '$.baseSha'), '') END,
            CASE WHEN json_valid(mt.worktree_json)
                 THEN NULLIF(json_extract(mt.worktree_json, '$.baseSha'), '') END
        ) AS dispatch_base,
        COALESCE(
            CASE WHEN json_valid(s.execution_worktree_json)
                 THEN NULLIF(json_extract(s.execution_worktree_json, '$.repoRoot'), '') END,
            CASE WHEN json_valid(mt.worktree_json)
                 THEN NULLIF(json_extract(mt.worktree_json, '$.repoRoot'), '') END,
            CASE WHEN wi.campaign_id IS NOT NULL THEN COALESCE(
                CASE WHEN json_valid(cc.resolved_scope_json)
                     THEN NULLIF(json_extract(cc.resolved_scope_json, '$.root'), '') END,
                NULLIF(cc.caller_directory, ''))
                ELSE NULLIF(mt.parent_directory, '') END
        ) AS repo_path,
        COALESCE(NULLIF(c.integration_ref, ''), stamp.new_ref) AS holding_ref,
        CASE WHEN cc.consult_kind = 'spec' AND wi.type = 'task'
                  AND NULLIF(c.integration_ref, '') IS NOT NULL THEN c.campaign_id END AS campaign_id,
        c.phase AS campaign_phase,
        COALESCE(epic.completed_at, terminal.terminal_at, c.updated_at) AS campaign_closed_at
    FROM work_settlement_saga s INDEXED BY work_settlement_saga_settled_time_idx
    -- An item's newest correction decides, even one that takes the integration back.
    CROSS JOIN work_stamp_correction stamp ON stamp.correction_id = (
        SELECT latest.correction_id FROM work_stamp_correction latest
        WHERE latest.item_id = s.item_id ORDER BY latest.correction_id DESC LIMIT 1)
    CROSS JOIN work_items wi ON wi.id = s.item_id
    LEFT JOIN campaign c INDEXED BY campaign_settled_work_cover ON c.campaign_id = wi.campaign_id
    LEFT JOIN consult cc ON cc.consult_id = wi.campaign_id
    LEFT JOIN work_graph_mint mint ON c.phase = 'done' AND mint.campaign_id = c.campaign_id
        AND mint.revision = c.spec_rounds_used
    LEFT JOIN work_items epic ON epic.id = mint.epic_id
    LEFT JOIN consult_terminal_tombstone terminal ON terminal.consult_id = c.campaign_id
        AND terminal.terminal_phase = c.phase
    LEFT JOIN manager_task mt ON mt.background_task_id = wi.delivery_execution_id
    WHERE wi.status = 'done' AND s.outcome = 'settled'
      AND NULLIF(stamp.new_ref, '') IS NOT NULL
      AND s.created_at >= ?1 AND (s.created_at, s.item_id) < (?2, ?4)
      AND s.rowid = (SELECT latest.rowid FROM work_settlement_saga latest
          WHERE latest.item_id = s.item_id AND latest.outcome = 'settled'
           ORDER BY latest.created_at DESC, latest.rowid DESC LIMIT 1)
)
 SELECT id, title, created_at, resolved_merged_ref, repo_path, holding_ref, dispatch_base,
        campaign_id, campaign_phase, campaign_closed_at
FROM projected WHERE repo_path IS NOT NULL
ORDER BY created_at DESC, id DESC LIMIT ?3";

impl AlfonsoCoreStore {
    /// A new settlement can hide the prior settlement; a restamp changes the
    /// current one. Only the newest applicable receipt can be in the diagnosis.
    pub fn diagnostics_settlement_in_window(
        &self,
        item: &str,
        exclude_operation: Option<&str>,
        since: i64,
        before: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT COALESCE((SELECT created_at >= ?3 AND created_at < ?4
                 FROM work_settlement_saga WHERE item_id=?1 AND outcome='settled'
                   AND operation_id IS NOT ?2 ORDER BY created_at DESC,rowid DESC LIMIT 1),0)",
                params![item, exclude_operation, since, before],
                |row| row.get(0),
            )
        })
    }
}

/// The statements the checks run, named so the planning test can explain the exact
/// SQL production executes.
///
/// Most of them name their index with `INDEXED BY`. Left to choose, the planner
/// prefers an equality key that looks cheaper (a state index shared by every live
/// row, or the unique session index whose key is NULL for every queued launch) and
/// then walks far more rows than the check reports. Naming the index also makes a
/// migration that renames one fail at prepare time rather than quietly regress. The
/// planning tests in `diagnostics_plans_tests.rs` hold each statement to this.
pub const FAILED_SEATS_SQL: &str = "SELECT attempt_id, consult_id, state, error_json, usage_json,
        CASE WHEN json_valid(registry_context_json)
             THEN NULLIF(json_extract(registry_context_json,'$.routeKey'),'') END
          AS route_key,
        COALESCE(settled_at, created_at) AS settle_window_ms
   FROM llm_attempt INDEXED BY llm_attempt_seat_failure_settled_idx
  WHERE state IN ('failed','superseded','canceled','dead')
    AND COALESCE(settled_at, created_at) >= ?1
  ORDER BY settle_window_ms DESC, attempt_id DESC
  LIMIT 4000";

pub const STUCK_EFFECTS_SQL: &str = "SELECT effect_id, effect_type, status, target_session,
        COALESCE(reconcile_deadline, created_at) AS settled_clock_ms,
        reconcile_deadline IS NULL AS measured_from_mint
   FROM effect_intent INDEXED BY effect_intent_unsettled_deadline_idx
  WHERE status IN ('pending','sent_pending','outcome_unknown')
    AND (hold_reason IS NULL OR hold_reason NOT IN ('quiet_window','account_wait'))
    AND NOT COALESCE(CASE WHEN hold_reason IS NULL AND json_valid(error_json) THEN
        json_type(error_json, '$.routingWait') = 'object'
        AND json_type(error_json, '$.routingWait.reason') = 'text'
        AND json_type(error_json, '$.routingWait.retry_at') = 'integer'
        AND json_type(error_json, '$.routingWait.deadline') = 'integer'
        ELSE 0 END, 0)
    AND COALESCE(reconcile_deadline, created_at) <= ?1
  ORDER BY settled_clock_ms ASC, effect_id ASC
  LIMIT 2000";

pub const STRANDED_INBOX_SQL: &str = concat!(
    "SELECT i.item_id, i.target_kind, i.target_id, i.family,
        b.kind, b.activity_seq, i.created_at_ms, i.deliver_after_ms,
        ",
    crate::inbox::worker_item_ended_sql!(),
    " AS target_ended,
        a.name, json_extract(a.residence_address_json, '$.session'), i.source_json,
        (SELECT MAX(s.last_report_ms) FROM inbox_attempt s
            WHERE s.target_kind=i.target_kind AND s.target_id=i.target_id AND s.phase='sending'),
        i.target_kind='head' AND i.state='pending' AND EXISTS(
          SELECT 1 FROM runner_head_observation o WHERE o.agent_id=i.target_id
            AND json_type(o.observation_json,'$.account_wait_continuation')='object')
   FROM inbox_item i
   LEFT JOIN inbox_claim_block b ON b.item_id = i.item_id
   LEFT JOIN agent a ON i.target_kind='head' AND a.agent_id=i.target_id
  WHERE i.state IN ('pending','in_flight','unconfirmed')
    AND i.created_at_ms <= ?1
    AND (target_ended OR i.attention = 'wake')
    AND (target_ended OR i.state != 'pending' OR i.deliver_after_ms <= ?2)
    AND (i.target_kind != 'head' OR i.state != 'pending' OR NOT EXISTS(
        SELECT 1 FROM runner_head_delivery_refusals r
        JOIN agent a USING(agent_id) JOIN runner_head_binding b USING(agent_id)
        WHERE r.agent_id=i.target_id AND r.account_retry_at_ms > ?2
          AND CASE WHEN json_valid(r.account_binding_json) AND json_valid(r.account_model_json)
                   AND json_valid(b.plan_json) THEN
            CASE WHEN json_valid(COALESCE(json_extract(b.plan_json,'$.model'),b.model_json)) THEN ",
    crate::inbox::same_account_route_sql!(),
    " ELSE 0 END ELSE 0 END
    ))
    AND (i.target_kind!='head' OR i.runner_next_step!=0 OR NOT EXISTS(
        SELECT 1 FROM runner_head_observation o JOIN runner_head_binding rb USING(agent_id)
        WHERE o.agent_id=i.target_id AND a.residence_state='live'
          AND a.residence_harness=rb.harness
          AND json_extract(a.residence_address_json,'$.session')=rb.native_session
          AND ",
    crate::inbox::paused_queue_diagnostic_after_sql!(o),
    ">?2
    ))
    AND CASE i.target_kind
          WHEN 'head' THEN EXISTS(
            SELECT 1 FROM agent a
             WHERE a.agent_id = i.target_id AND a.role IN ",
    crate::agent_registry::head_roles_sql!(),
    "
                AND a.terminal_reason IS NULL)
          WHEN 'worker' THEN target_ended OR EXISTS(
            SELECT 1 FROM manager_task t
             WHERE t.background_task_id = i.target_id
               AND t.finalized_at IS NULL
               AND COALESCE(t.task_state, t.status_snapshot)
                   NOT IN ('completed','error','cancelled','interrupt'))
          ELSE 0
        END
    AND NOT EXISTS(
      SELECT 1 FROM inbox_move_hold_claim m
       WHERE m.agent_id = i.target_id AND i.target_kind = 'head'
         AND (m.until_ms IS NULL OR m.until_ms > ?2))
  ORDER BY i.created_at_ms ASC, i.insert_seq ASC
  LIMIT 2000"
);

pub const RUNNING_MASONS_SQL: &str = "SELECT background_task_id, session_id,
        COALESCE(task_state, status_snapshot), terminal_reason, progress_json, agent,
        COALESCE(started_at, time_created)
   FROM manager_task INDEXED BY manager_task_running_started_idx
  WHERE task_state = 'running' AND finalized_at IS NULL
  ORDER BY COALESCE(started_at, time_created) ASC
  LIMIT 4000";

/// Tasks that reached a terminal state and whose closing time is inside the window,
/// newest first. Two arms, because a terminal write can record a reason without
/// moving the state (the terminal update COALESCEs both); each arm reads the partial
/// index built for exactly its own predicate. The caller merges the two by time.
pub const TERMINAL_TASKS_BY_STATE_SQL: &str = "SELECT background_task_id,
        COALESCE(terminal_reason, 'unknown'), model_json, last_error,
        COALESCE(completed_at, time_updated)
   FROM manager_task INDEXED BY manager_task_terminal_state_idx
  WHERE task_state IN ('completed','error','cancelled','interrupt')
    AND COALESCE(completed_at, time_updated) >= ?1
  ORDER BY COALESCE(completed_at, time_updated) DESC
  LIMIT 4000";

pub const TERMINAL_TASKS_BY_REASON_SQL: &str = "SELECT background_task_id,
        COALESCE(terminal_reason, 'unknown'), model_json, last_error,
        COALESCE(completed_at, time_updated)
   FROM manager_task INDEXED BY manager_task_terminal_reason_idx
  WHERE terminal_reason IS NOT NULL
    AND task_state IS NULL
    AND COALESCE(completed_at, time_updated) >= ?1
  ORDER BY COALESCE(completed_at, time_updated) DESC
  LIMIT 4000";

pub const QUEUED_LAUNCHES_SQL: &str = "SELECT q.background_task_id, q.model_json, q.queued_at,
        (SELECT COUNT(*) + 1 FROM manager_task o
          WHERE o.task_state = 'pending' AND o.started_at IS NULL
            AND o.session_id IS NULL AND o.finalized_at IS NULL
            AND o.queued_at IS NOT NULL
            AND COALESCE(o.model_json,'') = COALESCE(q.model_json,'')
            AND (o.queued_at, o.background_task_id)
                < (q.queued_at, q.background_task_id)) AS position
   FROM manager_task q INDEXED BY manager_task_queued_launch_idx
  WHERE q.task_state = 'pending' AND q.started_at IS NULL
    AND q.session_id IS NULL AND q.finalized_at IS NULL
    AND q.queued_at IS NOT NULL AND q.queued_at <= ?1
  ORDER BY q.queued_at ASC
  LIMIT 2000";

pub const CONTRACT_STALL_ASK_SQL: &str = "SELECT EXISTS(
   SELECT 1 FROM ask_requests
    WHERE request_id >= ?1 AND request_id < ?2
      AND answered_at IS NULL AND canceled_at IS NULL)";

fn err(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// How much of an attempt's error is read: the interesting codes live near the
/// root of the object, and a huge provider body must not be parsed per row.
fn error_object(raw: Option<&str>) -> Value {
    raw.and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .filter(Value::is_object)
        .unwrap_or(Value::Null)
}

/// The first non-empty string among the named keys of `value`, or of its
/// `detail` member: provider errors are nested either way.
fn first_text<'a>(value: &'a Value, keys: &[&str]) -> Option<&'a str> {
    let sources = [Some(value), value.get("detail")];
    for source in sources.into_iter().flatten() {
        for key in keys {
            if let Some(text) = source.get(*key).and_then(Value::as_str) {
                if !text.is_empty() {
                    return Some(text);
                }
            }
        }
    }
    None
}

fn attempt_code(error: &Value) -> Option<String> {
    first_text(
        error,
        &[
            "code",
            "error_code",
            "errorCode",
            "provider_code",
            "providerCode",
        ],
    )
    .map(str::to_owned)
}

/// The finish reason a seat's last step reported, from the provider's own usage
/// block. Providers spell it under a few keys; the first present one wins.
fn finish_reason(usage: Option<&Value>) -> Option<String> {
    let usage = usage?;
    first_text(
        usage,
        &[
            "finish_reason",
            "finishReason",
            "final_step_finish_reason",
            "stop_reason",
            "stopReason",
        ],
    )
    .or_else(|| {
        usage
            .get("final_step")
            .or_else(|| usage.get("finalStep"))
            .and_then(|step| first_text(step, &["finish_reason", "finishReason"]))
    })
    .map(str::to_owned)
}

/// One page of [`AlfonsoCoreStore::diagnostics_settled_work`].
fn settled_work_page(
    conn: &Connection,
    settled_since: i64,
    settled_before: i64,
    limit: usize,
    after: Option<(i64, &str)>,
) -> rusqlite::Result<Vec<SettledWorkRow>> {
    let (cursor_time, cursor_id) = after
        .filter(|(time, _)| *time < settled_before)
        .unwrap_or((settled_before, ""));
    let limit = limit.min(201);
    // The common read keeps its smaller index of integrated settlements.
    let mut rows: Vec<SettledWorkRow> = Vec::new();
    for sql in [SETTLED_WORK_SQL, CORRECTED_SETTLED_WORK_SQL] {
        // Corrected settlements older than a page that is already full can't be on it.
        // Without this bound, finding few or none would walk the rest of the window.
        let oldest = rows
            .last()
            .filter(|_| rows.len() == limit)
            .map_or(settled_since, |row| row.settled_at);
        let sql = crate::startup_indexes::CAMPAIGN_SETTLED_WORK.sql(conn, sql)?;
        let sql = crate::startup_indexes::SETTLED_WORK_TIME.sql(conn, &sql)?;
        let mut statement = conn.prepare_cached(&sql)?;
        let branch = statement.query_map(
            params![oldest, cursor_time, limit as i64, cursor_id],
            |row| {
                let campaign_id: Option<String> = row.get(7)?;
                let campaign_phase: Option<String> = row.get(8)?;
                let campaign_phase = campaign_phase.as_deref().and_then(CampaignPhase::parse);
                let campaign_id = campaign_id.filter(|_| campaign_phase.is_some());
                let campaign_closed_at = if campaign_id.is_some()
                    && campaign_phase.is_some_and(|phase| phase.is_terminal())
                {
                    row.get(9)?
                } else {
                    None
                };
                Ok(SettledWorkRow {
                    work_item_id: row.get(0)?,
                    title: row.get(1)?,
                    settled_at: row.get(2)?,
                    merged_ref: row.get(3)?,
                    repo_path: row.get(4)?,
                    holding_ref: row.get(5)?,
                    dispatch_base: row.get(6)?,
                    campaign_id,
                    campaign_closed_at,
                })
            },
        )?;
        rows.extend(branch.collect::<rusqlite::Result<Vec<_>>>()?);
    }
    rows.sort_by(|left, right| {
        right
            .settled_at
            .cmp(&left.settled_at)
            .then_with(|| right.work_item_id.cmp(&left.work_item_id))
    });
    rows.truncate(limit);
    Ok(rows)
}

impl AlfonsoCoreStore {
    /// Done work items whose latest settlement or correction marks them as integrated,
    /// from `settled_since` inclusive to `settled_before` exclusive, newest first.
    /// Continue strictly after `(settled_at, work_item_id)` in that order when
    /// `after` is present; the time/item index also bounds each continuation.
    /// Each branch walks its own time index and stops where the page ends, so the cost
    /// follows the page and not how many settlements or corrections there are.
    pub fn diagnostics_settled_work(
        &self,
        settled_since: i64,
        settled_before: i64,
        limit: usize,
        after: Option<(i64, &str)>,
    ) -> Result<Vec<SettledWorkRow>, String> {
        self.with_read(|conn| settled_work_page(conn, settled_since, settled_before, limit, after))
            .map_err(err)
    }

    /// Failed or superseded consult/spec seat attempts settled inside the window.
    ///
    /// A seat attempt is returned when it settled at or after `since` in one of these
    /// states:
    ///   - `failed`: the provider refused (a policy `content_filter` or the
    ///     provider's own refusal code), the reply exhausted its output without an
    ///     answer (`output_exhausted_without_answer`), the send failed, or the run
    ///     died without proof (`dead`). A campaign guard can also reject a reply
    ///     after the model answered; those rows carry `spec_guard_refusal`.
    ///   - `superseded`: a retry replaced it before it produced a usable result, so
    ///     its own error is what the replacement was attempted over.
    ///   - `canceled`: the parent consult reached a terminal phase while the attempt
    ///     was still being cancelled, so no outcome was ever harvested.
    ///
    /// `replied` and `prepared`/`sent`/`canceling` never count: the first produced a
    /// result and the rest are still live.
    pub fn diagnostics_failed_seats(&self, since: i64) -> Result<Vec<FailedSeatRow>, String> {
        self.with_read(|conn: &Connection| {
            let mut statement = conn.prepare(FAILED_SEATS_SQL)?;
            let rows = statement
                .query_map(params![since], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, Option<String>>(4)?,
                        row.get::<_, Option<String>>(5)?,
                        row.get::<_, i64>(6)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows
                .into_iter()
                .map(
                    |(attempt_id, consult_id, state, error_json, usage_json, route_key, settle)| {
                        let error = error_object(error_json.as_deref());
                        let usage: Option<Value> = usage_json
                            .as_deref()
                            .and_then(|raw| serde_json::from_str(raw).ok());
                        let code = attempt_code(&error).unwrap_or_else(|| state.clone());
                        FailedSeatRow {
                            consult_id,
                            attempt_id,
                            route_key,
                            code,
                            spec_guard_refusal: is_spec_attempt_guard_refusal(&error),
                            provider_code: first_text(
                                &error,
                                &["provider_code", "providerCode", "provider_class"],
                            )
                            .map(str::to_owned),
                            final_step_finish_reason: finish_reason(usage.as_ref()),
                            usage_json: usage_json.filter(|raw| !raw.is_empty() && raw != "null"),
                            settle_window_ms: settle,
                        }
                    },
                )
                .collect())
        })
        .map_err(err)
    }

    /// Effect intents that are still unsettled after their own reconcile deadline.
    ///
    /// Unsettled means `pending`, `sent_pending` or `outcome_unknown`. An intent is
    /// overdue when the deadline it carries (`reconcile_deadline`) is at or before
    /// `now`; an intent that never carried one is measured from its mint time with
    /// the same grace the reconciler allows a fresh dispatch. Rows waiting for
    /// permission to send a room notification, or for routing's next account
    /// admission attempt, are excluded: those waits are deliberate, not stranded
    /// deliveries.
    pub fn diagnostics_stuck_effects(
        &self,
        now: i64,
        grace_ms: i64,
    ) -> Result<Vec<StuckEffectRow>, String> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(STUCK_EFFECTS_SQL)?;
            let rows = statement
                .query_map(params![now.saturating_sub(grace_ms)], |row| {
                    Ok(StuckEffectRow {
                        effect_id: row.get(0)?,
                        effect_type: row.get(1)?,
                        status: row.get(2)?,
                        target_session: row.get(3)?,
                        // An intent that never carried a deadline is measured from
                        // its mint time plus the reconciler's grace for a fresh
                        // dispatch. That grace is added here, not in the query, so the
                        // comparison and order can use the index's own expression.
                        overdue_since_ms: if row.get::<_, bool>(5)? {
                            row.get::<_, i64>(4)?.saturating_add(grace_ms)
                        } else {
                            row.get(4)?
                        },
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// Inbox items minted before `created_before` that are still undelivered, for
    /// an awake live head or for any worker task. Only wake items count as stranded;
    /// ride items deliberately wait for a turn. Ended workers' items are returned
    /// regardless of attention so their missing retirement remains visible.
    ///
    /// Undelivered means the item is in `pending`, `in_flight` or `unconfirmed`:
    /// `landed` is delivered, and a `retired` row with reason `withdrawn` was
    /// withdrawn. Items for a departed head are left out: head retirement covers
    /// them. Worker items are marked by what the inbox sweep makes of them:
    /// `target_ended` is true when the sweep's own rule
    /// (`inbox::worker_item_ended_sql`) says the worker will never take the item,
    /// so the item should already have been retired, and false while the task is
    /// non-terminal and not finalized (the item is stranded on a live worker).
    /// Items the sweep deliberately keeps for a terminal worker its parent can
    /// still resume are left out: they wait for that resume. Each row also carries the claim
    /// block's busy-start clock for wait evidence and the target's session, so
    /// the caller can check progress against its live activity tracker. Items
    /// held by do-not-disturb or by a worker's owner pause are excluded, using
    /// the scheduler's own rules for both. Heads holding a move-hold claim (the
    /// person's Sleep, a restart window, or a move) are left out too while the
    /// claim is still standing — indefinite or dated in the future. Nothing is
    /// deliverable to them while such a claim stands, so their items are held,
    /// not stranded on a live target. A claim whose deadline already passed
    /// still blocks the scheduler until its expiry write commits, but the read
    /// keeps it: that hold should have ended. A pending item scheduled for later
    /// or held by a future account retry on the current route is not stranded.
    /// Those waits block new claims, not settlement of earlier attempts.
    /// The items of a worker whose account has no room wait for that account.
    /// A worker's item counts as left behind once the worker ended before
    /// `created_before` too.
    pub fn diagnostics_stranded_inbox(
        &self,
        created_before: i64,
        now: i64,
    ) -> Result<Vec<StrandedInboxRow>, String> {
        let read = self.with_read(|conn| {
            let mut statement = conn.prepare(STRANDED_INBOX_SQL)?;
            let rows = statement
                .query_map(params![created_before, now], |row| {
                    let source: Value =
                        serde_json::from_str(&row.get::<_, String>(11)?).unwrap_or_default();
                    Ok((StrandedInboxRow {
                        item_id: row.get(0)?,
                        target_kind: row.get(1)?,
                        target_id: row.get(2)?,
                        family: row.get(3)?,
                        urgency: source["urgency"].as_str().map(str::to_owned),
                        sent_at_ms: source["sent_at_ms"].as_i64(),
                        claim_block_kind: row.get(4)?,
                        claim_block_activity_seq: row.get(5)?,
                        created_at_ms: row.get(6)?,
                        deliver_after_ms: row.get(7)?,
                        target_ended: row.get(8)?,
                        target_name: row.get(9)?,
                        target_session: row.get(10)?,
                        runner_confirmed_ms: row.get(12)?,
                    }, row.get::<_,bool>(13)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut stranded = Vec::new();
            // The item can be old when its worker ends, and a later pass retires it.
            let mut ended_lately = conn.prepare(
                "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1
                   AND MAX(COALESCE(completed_at,0),COALESCE(finalized_at,0))>?2)",
            )?;
            // The wait rechecks its account in steps of a quarter of an hour. One whose
            // recheck is long overdue has stopped, and its items count again.
            let mut waits_for_quota = conn.prepare(
                "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1
                   AND json_valid(progress_json)
                   AND json_extract(progress_json,'$.brocaQuotaExhausted.routingWait.retry_at')>?2)",
            )?;
            // A turn that ran out of quota can hold new claims even when the last
            // delivery refusal expired. Check the scheduler's current deadline once
            // per target agent, without hiding sends that are already awaiting receipts.
            let mut scheduled = std::collections::HashMap::new();
            for (row, has_continuation) in rows {
                if has_continuation && self.inbox_account_gate_enabled() {
                    let waiting = match scheduled.entry(row.target_id.clone()) {
                        std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
                        std::collections::hash_map::Entry::Vacant(entry) => *entry.insert(
                            crate::inbox::account_gate::load(conn, &row.target_id)?.is_some_and(|wait| {
                                wait.pending.is_some() && !wait.hard_refused && wait.snapshot.due_at() > now
                            }),
                        ),
                    };
                    if waiting {
                        continue;
                    }
                }
                if row.target_kind == "worker"
                    && !row.target_ended
                    && waits_for_quota
                        .query_row(params![row.target_id, now - QUOTA_RECHECK_MS], |r| {
                            r.get(0)
                        })?
                {
                    continue;
                }
                if row.target_ended
                    && row.target_kind == "worker"
                    && ended_lately
                        .query_row(params![row.target_id, created_before], |r| r.get(0))?
                {
                    continue;
                }
                if !crate::inbox::held_by_active_hold(conn, &row.item_id, now)?
                    && !crate::inbox::held_by_owner_pause(conn, &row.item_id)?
                {
                    stranded.push(row);
                }
            }
            Ok(stranded)
        });
        let mut rows = read.map_err(err)?;
        // After a runner takes ownership, the agent's residence row can still
        // name the old plugin session. Use the scheduler's residence reader once
        // per head to check progress on the session that would receive the notice.
        let mut sessions = std::collections::HashMap::new();
        for row in rows.iter_mut().filter(|row| row.target_kind == "head") {
            let session = match sessions.entry(row.target_id.clone()) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
                    self.inbox_target_residence(&crate::inbox::InboxTarget::Head(
                        row.target_id.clone(),
                    ))
                    .map_err(err)?
                    .and_then(|residence| residence.address["session"].as_str().map(str::to_owned)),
                ),
            };
            row.target_session = session.clone();
        }
        Ok(rows)
    }

    /// Every running task, projected to the fields the idle-mason rule reads.
    ///
    /// Only `running` rows are returned: a pending, starting or terminal row can
    /// never be an idle mason, and the caller applies the rest of the rule.
    pub fn diagnostics_running_masons(&self) -> Result<Vec<DiagnosticsTaskRow>, String> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(RUNNING_MASONS_SQL)?;
            let rows = statement
                .query_map([], |row| {
                    Ok(DiagnosticsTaskRow {
                        task_id: row.get(0)?,
                        session_id: row.get(1)?,
                        task_state: row.get(2)?,
                        terminal_reason: row.get(3)?,
                        progress_json: row.get(4)?,
                        agent: row.get(5)?,
                        started_at_ms: row.get(6)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    /// One task by id, projected like [`Self::diagnostics_running_masons`], so a
    /// caller that already has candidate ids can apply the same rule to them.
    pub fn diagnostics_task(&self, task_id: &str) -> Result<Option<DiagnosticsTaskRow>, String> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT background_task_id, session_id, COALESCE(task_state, status_snapshot),
                        terminal_reason, progress_json, agent,
                        COALESCE(started_at, time_created)
                   FROM manager_task WHERE background_task_id = ?1",
                [task_id],
                |row| {
                    Ok(DiagnosticsTaskRow {
                        task_id: row.get(0)?,
                        session_id: row.get(1)?,
                        task_state: row.get(2)?,
                        terminal_reason: row.get(3)?,
                        progress_json: row.get(4)?,
                        agent: row.get(5)?,
                        started_at_ms: row.get(6)?,
                    })
                },
            )
            .optional()
        })
        .map_err(err)
    }

    /// Tasks terminalized inside the window, with the reason they recorded.
    ///
    /// The caller decides which reasons are infrastructure rather than code; this
    /// read hands every terminal row back so that classifier lives in one place.
    ///
    /// Two statements rather than one OR: a task whose state did not move but whose
    /// terminal reason was recorded (the terminal update COALESCEs both) is only
    /// findable by the reason arm, and each arm reads the partial index built for
    /// exactly its own predicate instead of scanning the ledger.
    pub fn diagnostics_terminal_tasks(&self, since: i64) -> Result<Vec<TerminalTaskRow>, String> {
        self.with_read(|conn| {
            let mut rows = Vec::new();
            for sql in [TERMINAL_TASKS_BY_STATE_SQL, TERMINAL_TASKS_BY_REASON_SQL] {
                let mut statement = conn.prepare(sql)?;
                rows.extend(
                    statement
                        .query_map(params![since], |row| {
                            Ok(TerminalTaskRow {
                                task_id: row.get(0)?,
                                terminal_reason: row.get(1)?,
                                model_json: row.get(2)?,
                                last_error: row.get(3)?,
                                completed_at_ms: row.get(4)?,
                            })
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?,
                );
            }
            // Newest first across both arms, the order one statement would have given.
            rows.sort_by(|left, right| right.completed_at_ms.cmp(&left.completed_at_ms));
            Ok(rows)
        })
        .map_err(err)
    }

    /// Whether `task_id` has an open contract-stall ask: the blocking question
    /// core files with a parent when a worker exhausts its finalization nudges.
    /// Those asks are named `contract-stall-<task>-r<run>-n<nudge>`, so the id
    /// prefix is the whole record of which worker stalled.
    pub fn diagnostics_contract_stall_ask(&self, task_id: &str) -> Result<bool, String> {
        // Increment the prefix's final byte for the exclusive upper bound, so
        // SQLite can seek in the open-asks index and task IDs match literally.
        let lower = format!("contract-stall-{task_id}-r");
        let upper = format!("contract-stall-{task_id}-s");
        self.with_read(|conn| {
            conn.query_row(CONTRACT_STALL_ASK_SQL, [lower, upper], |row| row.get(0))
        })
        .map_err(err)
    }

    /// Launches still in the slot queue whose enqueue time is at or before
    /// `queued_before`, with each row's one-based position among the other pending
    /// launches of the same model.
    pub fn diagnostics_queued_launches(
        &self,
        queued_before: i64,
    ) -> Result<Vec<QueuedLaunchRow>, String> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(QUEUED_LAUNCHES_SQL)?;
            let mut rows = statement
                .query_map(params![queued_before], |row| {
                    Ok(QueuedLaunchRow {
                        task_id: row.get(0)?,
                        model_json: row.get(1)?,
                        queued_at_ms: row.get(2)?,
                        position: row.get(3)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            // Oldest first, ties by id. The index supplies the time order, so only
            // same-instant launches need this stable tie-break.
            rows.sort_by(|left, right| {
                left.queued_at_ms
                    .cmp(&right.queued_at_ms)
                    .then_with(|| left.task_id.cmp(&right.task_id))
            });
            Ok(rows)
        })
        .map_err(err)
    }
}

#[cfg(test)]
#[path = "diagnostics_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "diagnostics_plans_tests.rs"]
mod plan_tests;

#[cfg(test)]
#[path = "diagnostics_campaign_pages_tests.rs"]
mod campaign_pages_tests;

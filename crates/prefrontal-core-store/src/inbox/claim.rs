use cortexkit_role_agent_inbox::{post::Attention, read::ItemState};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    account_gate::{self, AccountCheckSnapshot},
    attempt, decode, encode, fold, load_item, target_parts, worker_catalog, InboxAttempt,
    InboxItem, InboxTarget, RUNNER_HEAD_ADAPTER, RUNNER_HEAD_QUEUE,
};
use crate::awaited_work::delivery::{is_terminal_result_notice, IDLE_RESULT_TURN_MODE};
use crate::{mint_id, AlfonsoCoreStore, CoreStoreError};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaimTrigger {
    Wake,
    Ride,
    UserInput,
    FollowUp,
    Release,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ActivityObservation {
    pub boot_id: String,
    pub sequence: i64,
    pub idle: bool,
    pub capabilities: Value,
}

#[derive(Clone, Debug)]
pub struct InboxClaim {
    pub target: InboxTarget,
    pub candidate_ids: Vec<String>,
    pub trigger: ClaimTrigger,
    pub expected_residence_epoch: i64,
    pub observation: ActivityObservation,
    /// Candidates the scheduler's wake policy allows to ride but not to start
    /// a turn. The claim forms no attempt unless another candidate may anchor.
    pub ride_only_ids: Vec<String>,
    pub now_ms: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ClaimedInbox {
    pub attempt: InboxAttempt,
    pub items: Vec<InboxItem>,
    pub folds: Vec<super::FoldSnapshot>,
    /// Only a plain queue send may take over an overdue ordinary runner slot.
    pub force_plain_runner_queue: bool,
    pub required_account_continuation: Option<String>,
    pub checked_account_wait: Option<AccountCheckSnapshot>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ClaimReply {
    Claimed(ClaimedInbox),
    NothingClaimable,
    /// Otherwise claimable ordinary Runner work is still coalescing.
    CoalescingUntil(i64),
    EpochMismatch,
    Unavailable,
}

/// Stored source identities, not scheduler booleans, determine currentness.
/// Families without a revocable durable source omit `source.currentness`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InboxCurrentness {
    Peer {
        recipient_agent_id: String,
        message_ids: Vec<String>,
    },
    ProviderConsentNotice {
        request_id: String,
        revision: i64,
        at: i64,
    },
    ConsentOutbox {
        key: String,
        record: String,
        agent_id: String,
    },
    PermissionResult {
        elicitation_id: String,
        purpose: String,
        scope_ref: String,
        scope_epoch: u64,
    },
    AskResolution {
        request_id: String,
        revision: i64,
        resolution: String,
    },
    Ask {
        request_id: String,
        revision: i64,
        answered: bool,
        #[serde(default)]
        task_id: Option<String>,
        #[serde(default)]
        worker_run: Option<i64>,
        #[serde(default)]
        thread_revision: Option<usize>,
        #[serde(default)]
        round: Option<i64>,
    },
    AskClarification {
        request_id: String,
        revision: i64,
        index: usize,
    },
    RemoteSupervisorAsk {
        origin: String,
        ask_id: String,
        revision: i64,
    },
    /// Accepted on a daemon-attested Basal scope; Basal ends it on revoke.
    BasalFlowDigest,
    RoomFold {
        room_id: String,
        agent_id: String,
    },
    /// Current while the task is still in the run the item reports on.
    WorkerRun {
        task_id: String,
        run: i64,
    },
    /// Queue warnings stop being actionable as soon as a session starts or is cancelled.
    WorkerQueue {
        task_id: String,
        queued_at: i64,
        model_json: Option<String>,
    },
    /// A reminder applies only to the same open, nonterminal pause episode.
    WorkerPause {
        task_id: String,
        paused_at: i64,
    },
    SidekickSpendPause {
        request_id: String,
        task: u32,
        episode: String,
    },
    /// A delayed command-stop warning is obsolete once its stop obligation settles.
    WorkerScopeStop {
        effect_id: String,
    },
    /// Every settled commit in the notice's `cases` is still recorded as told
    /// to its agent and is still the commit its work item settled on.
    UnshippedWork,
}

pub(crate) fn move_as_text(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    // The destination has the inbox but not the work ledgers used to check
    // currentness or render these notices. Check them before dropping the refs.
    let work_currentness = item.source.get("currentness").is_some_and(|value| {
        matches!(
            serde_json::from_value::<InboxCurrentness>(value.clone()),
            Ok(InboxCurrentness::WorkerRun { .. }
                | InboxCurrentness::WorkerQueue { .. }
                | InboxCurrentness::WorkerPause { .. }
                | InboxCurrentness::WorkerScopeStop { .. }
                | InboxCurrentness::UnshippedWork)
        )
    });
    let group_f_work = item.source["group_f"] == true
        && match item.family.as_str() {
            "spec_caller_notice" => item.source["payload"]["campaign_id"].is_string(),
            "board_correction_nudge" | "reasoning_stop_nudge" => false,
            _ => item.source["task_id"].is_string(),
        };
    if work_currentness
        || group_f_work
        || matches!(
            item.family.as_str(),
            crate::awaited_work::delivery::AWAITED_WORK_RESULT
                | super::adopt_a::CONSULT_COMPLETION
                | super::adopt_a::CAMPAIGN_NOTICE
        )
    {
        return current(c, item);
    }
    Ok(false)
}

pub(super) fn current(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    use crate::awaited_work::delivery;
    if item.family == delivery::AWAITED_WORK_RESULT {
        return delivery::current(c, item);
    }
    if item.family == super::restart_cut::FAMILY {
        return super::restart_cut::current(c, item);
    }
    if super::worker_notice::source_finished(c, item)?
        || !super::owned_stall::current(c, item)?
        || !super::adopt_f::current(c, item)?
    {
        return Ok(false);
    }
    let predicate = if let Some(value) = item.source.get("currentness") {
        match serde_json::from_value::<InboxCurrentness>(value.clone()) {
            Ok(value) => Some(value),
            Err(_) => return Ok(false),
        }
    } else {
        None
    };
    if item.family == "flow_digest" && !matches!(predicate, Some(InboxCurrentness::BasalFlowDigest))
    {
        return Ok(false);
    }
    let valid = match predicate {
        Some(InboxCurrentness::Peer { recipient_agent_id, message_ids }) =>
            super::adopt_c::current(c, &recipient_agent_id, &message_ids)?,
        Some(InboxCurrentness::ProviderConsentNotice{request_id,revision,at})=>super::adopt_b::provider_consent_current(c,&request_id,revision,at)?,
        Some(InboxCurrentness::ConsentOutbox {
            key,
            record,
            agent_id,
        }) => super::adopt_b_consent::current(c, &key, &record, &agent_id)?,
        Some(InboxCurrentness::PermissionResult {
            elicitation_id,
            purpose,
            scope_ref,
            scope_epoch,
        }) => super::adopt_b::permission_current(
            c,
            &elicitation_id,
            &purpose,
            &scope_ref,
            scope_epoch,
            item.source["permission_body"]["round"].as_u64().unwrap_or(0),
        )?,
        Some(InboxCurrentness::AskResolution {
            request_id,
            revision,
            resolution,
        }) => super::adopt_b::resolution_current(c, &request_id, revision, &resolution)?,
        Some(InboxCurrentness::Ask {
            request_id,
            revision,
            answered,
            task_id,
            worker_run,
            thread_revision,
            round,
        }) => {
            super::adopt_b::ask_current(c, &request_id, revision, answered,round)?
                && match thread_revision {
                    Some(expected) => crate::ask::ask_extras_conn(c,&request_id)?.unwrap_or_default().thread.len() == expected,
                    None => true,
                }
                && match (task_id,worker_run) {
                    // A follow-up claim starts the successor run before bytes
                    // commit. Its own CAS must not obsolete the answer that
                    // caused that continuation; an unrelated later run does.
                    (Some(task),Some(run)) => super::adopt_a::worker_run_current(c,&task,run)? || c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM inbox_attempt a JOIN manager_task t ON t.background_task_id=a.target_id
                            WHERE a.attempt_id=?1 AND a.target_id=?2 AND a.trigger='follow_up'
                            AND COALESCE(json_extract(a.prior_task_json,'$.started_at'),t.time_created)=?3
                            AND t.started_at=a.created_at_ms)",params![item.attempt_id,task,run],|r|r.get(0))?,
                    _ => true,
                }
        }
        Some(InboxCurrentness::AskClarification {
            request_id,
            revision: _,
            index,
        }) => super::adopt_b::clarification_current(c, &request_id, index, &item.target)?,
        Some(InboxCurrentness::RemoteSupervisorAsk { origin, ask_id, revision }) => c.query_row(
            "SELECT EXISTS(SELECT 1 FROM fed_supervisor_mirror
                WHERE origin_box=?1 AND ask_id=?2 AND revision=?3 AND state='open')",
            params![origin, ask_id, revision], |r| r.get(0),
        )?,
        Some(InboxCurrentness::BasalFlowDigest) => item.family == "flow_digest",
        Some(InboxCurrentness::RoomFold { room_id, agent_id }) => c.query_row(
            "SELECT EXISTS(SELECT 1 FROM room_members WHERE room_id=?1 AND agent_id=?2)",
            params![room_id, agent_id],
            |r| r.get(0),
        )?,
        Some(InboxCurrentness::WorkerRun { task_id, run }) => {
            super::adopt_a::worker_run_current(c, &task_id, run)?
                && (item.family != super::adopt_a::WORKER_COMPLETION
                    || !crate::delivery_currentness::launch_refusal_superseded_conn(c, &task_id)?)
        }
        Some(InboxCurrentness::WorkerQueue { task_id, queued_at, model_json }) => c.query_row(
            "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1
             AND queued_at=?2 AND task_state='pending' AND session_id IS NULL
             AND started_at IS NULL AND finalized_at IS NULL AND model_json IS ?3)",
            params![task_id, queued_at, model_json], |row| row.get(0),
        )?,
        Some(InboxCurrentness::WorkerPause { task_id, paused_at }) => c.query_row(
            "SELECT EXISTS(SELECT 1 FROM manager_task_pause p
             JOIN manager_task t ON t.background_task_id=p.background_task_id
             WHERE p.background_task_id=?1 AND p.paused_at=?2 AND p.resumed_at IS NULL
             AND t.finalized_at IS NULL AND t.recovery_state IS NOT 'terminal'
             AND COALESCE(t.task_state,t.status_snapshot) NOT IN ('completed','error','cancelled','timeout','interrupt')
             AND NOT EXISTS(SELECT 1 FROM work_item_executions x
               WHERE x.background_task_id=t.background_task_id AND x.terminal_state IS NOT NULL))",
            params![task_id, paused_at], |row| row.get(0),
        )?,
        Some(InboxCurrentness::SidekickSpendPause { request_id, task, episode }) =>
            crate::sidekick_progress::spend_pause_notice_current(c, &request_id, task, &episode)?,
        Some(InboxCurrentness::WorkerScopeStop { effect_id }) => c.query_row(
            "SELECT EXISTS(SELECT 1 FROM effect_intent WHERE effect_id=?1 AND effect_type='kill_worker_scope' AND status IN ('sent_pending','outcome_unknown'))",
            [effect_id], |row| row.get(0),
        )?,
        Some(InboxCurrentness::UnshippedWork) => crate::unshipped_work_notices::current(c, item)?,
        None => true,
    };
    if !valid {
        return Ok(false);
    }
    fold::is_current(c, item)
}

/// A head's residence read. A head moved onto a runner is delivered to through
/// that runner, so its residence reads as the runner adapter with the session
/// the runner hosts. The agent's own residence row stays as it is: other
/// readers (head backup, presence) still find the head where they expect it.
///
/// The binding row stores `plan_identity` and `adopted_at_ms` after `plan_json`,
/// so reading them from the row walks every overflow page of the plan. Every
/// binding column this read takes is in `runner_head_binding_narrow`, which it
/// names: for an `agent_id` lookup SQLite would otherwise keep the primary-key
/// index and read the row.
pub(crate) static HEAD_RESIDENCE_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| {
        format!(
            "SELECT a.residence_epoch,
            CASE WHEN b.agent_id IS NULL THEN a.residence_harness ELSE '{RUNNER_HEAD_ADAPTER}' END,
            CASE WHEN b.agent_id IS NULL THEN a.residence_address_json ELSE json_object(
                'runner_module', b.runner_module, 'harness', b.harness, 'session', b.native_session,
                'project_root', b.project_root, 'plan_identity', b.plan_identity) END,
            a.residence_harness, a.residence_address_json
        FROM agent a LEFT JOIN runner_head_binding b INDEXED BY runner_head_binding_narrow
            ON b.agent_id=a.agent_id AND
            (b.adopted_at_ms IS NOT NULL OR (b.harness='broca' AND a.residence_harness='broca'
              AND CASE WHEN json_valid(a.residence_address_json)
                  THEN json_extract(a.residence_address_json, '$.session') END=b.native_session
              AND EXISTS(SELECT 1 FROM runner_head_first_send f
                  WHERE f.agent_id=b.agent_id AND f.awaited_identity=b.plan_identity)))
        WHERE a.agent_id=?1 AND {} AND a.terminal_reason IS NULL AND a.residence_state='live'",
            super::HEAD_ROLE_SQL.replace("role", "a.role")
        )
    });

/// The target's persisted residence: epoch, harness and address. `None` for a
/// head that is not live, or a worker that is paused, terminal or unbound.
pub(crate) fn residence(
    c: &Connection,
    target: &InboxTarget,
) -> rusqlite::Result<Option<(i64, String, Value)>> {
    let _timer = super::read_metrics::ReadTimer::new(target, "residence");
    if let InboxTarget::Head(id) = target {
        if crate::entorhinal_residence::not_held_here(c, id)? {
            return Ok(None);
        }
    }
    let revision = super::read_cache::revision();
    let row: Option<(i64, String, String)> = match target {
        InboxTarget::Head(id) => c.prepare_cached(&HEAD_RESIDENCE_SQL)?.query_row([id], |r| {
                let epoch = r.get(0)?;
                let harness: String = r.get(3)?;
                let address: String = r.get(4)?;
                if !crate::residence_session::readable_address(c, id, &harness, &address, epoch) {
                    return Ok(None);
                }
                Ok(Some((epoch, r.get(1)?, r.get(2)?)))
            }).optional().map(Option::flatten),
        InboxTarget::Worker(id) => c.prepare_cached("SELECT s.scope_epoch,CASE WHEN s.worker_runner IS NOT NULL THEN 'broca' ELSE s.harness END,
            CASE WHEN s.worker_runner IS NOT NULL AND s.worker_runner <> 'broca' THEN json_object('session',s.bound_session,'scope_ref',s.scope_ref,'runner_module',s.worker_runner,'harness',s.harness)
              ELSE json_object('session',s.bound_session,'scope_ref',s.scope_ref) END
            FROM manager_task t JOIN session_scope s ON s.task_id=t.background_task_id
            WHERE t.background_task_id=?1 AND s.kind='worker' AND s.bound_session=t.session_id AND s.removed_at IS NULL
            AND COALESCE(t.task_state,t.status_snapshot) NOT IN ('paused','completed','error','cancelled','interrupt')")?.query_row([id],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional(),
    }?;
    row.map(|row| {
        let address = super::read_cache::residence_address(c, target, &row, revision)?;
        Ok((row.0, row.1, address))
    })
    .transpose()
}

pub(super) fn dnd_active(c: &Connection, target: &InboxTarget) -> rusqlite::Result<bool> {
    match target {
        InboxTarget::Worker(_) => Ok(false),
        InboxTarget::Head(id) => c
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE agent_id='' OR agent_id=?1)",
            )?
            .query_row([id], |r| r.get(0)),
    }
}

pub(super) fn move_hold_active(c: &Connection, target: &InboxTarget) -> rusqlite::Result<bool> {
    match target {
        InboxTarget::Worker(_) => Ok(false),
        InboxTarget::Head(id) => c.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE layer='move_hold' AND agent_id=?1)
             OR EXISTS(SELECT 1 FROM agent_move_freeze WHERE agent_id=?1)")?.query_row(
            [id],
            |r| r.get(0),
        ),
    }
}

/// Whether a move hold the self-diagnosis treats as still standing covers
/// `target` at `now`: an indefinite or still-future move-hold claim (the
/// person's Sleep, a restart window, a move), a claim-less move-hold layer
/// left by an older writer with the same standing, or a move freeze, which
/// carries no deadline. An expired claim or layer still blocks the scheduler
/// until its expiry write commits, but the finding counts it: that hold
/// should have ended.
pub(super) fn move_hold_active_at(
    c: &Connection,
    target: &InboxTarget,
    now: i64,
) -> rusqlite::Result<bool> {
    match target {
        InboxTarget::Worker(_) => Ok(false),
        InboxTarget::Head(id) => c.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM inbox_move_hold_claim
                          WHERE agent_id=?1 AND (until_ms IS NULL OR until_ms>?2))
             OR EXISTS(SELECT 1 FROM inbox_dnd_layer
                        WHERE layer='move_hold' AND agent_id=?1 AND (until_ms IS NULL OR until_ms>?2))
             OR EXISTS(SELECT 1 FROM agent_move_freeze WHERE agent_id=?1)")?.query_row(
            params![id, now],
            |r| r.get(0),
        ),
    }
}

/// Whether an ordinary do-not-disturb layer the self-diagnosis treats as
/// still standing covers `target` at `now`: any fleet or per-head layer that
/// is indefinite (the person's own hold) or dated in the future. An expired
/// layer still blocks the scheduler until its expiry write commits, but the
/// finding counts it: that hold should have ended.
pub(super) fn dnd_active_at(
    c: &Connection,
    target: &InboxTarget,
    now: i64,
) -> rusqlite::Result<bool> {
    match target {
        InboxTarget::Worker(_) => Ok(false),
        InboxTarget::Head(id) => c
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM inbox_dnd_layer
                          WHERE (agent_id='' OR agent_id=?1) AND layer<>'move_hold'
                            AND (until_ms IS NULL OR until_ms>?2))",
            )?
            .query_row(params![id, now], |r| r.get(0)),
    }
}

pub(super) const UNCOVERED_DND_INTERVALS: &str =
    "SELECT episode_id,agent_id,started_at_ms FROM inbox_dnd_interval i WHERE ended_at_ms IS NULL
     AND NOT EXISTS(SELECT 1 FROM agent_move_freeze f WHERE f.agent_id=i.agent_id)
     AND NOT EXISTS(SELECT 1 FROM inbox_dnd_layer l WHERE l.agent_id IN ('',i.agent_id))";

const EXPIRING_DND_LAYERS: &str = "SELECT l.layer,l.agent_id,l.until_ms,l.created_at_ms,NULL FROM inbox_dnd_layer l
    WHERE l.until_ms<=?1 AND NOT EXISTS(SELECT 1 FROM agent_move_freeze f WHERE f.agent_id=l.agent_id)
      AND (l.layer<>'move_hold' OR NOT EXISTS(SELECT 1 FROM inbox_move_hold_claim m WHERE m.agent_id=l.agent_id))
    UNION ALL
    SELECT l.layer,m.agent_id,m.until_ms,l.created_at_ms,m.claim FROM inbox_move_hold_claim m
    JOIN inbox_dnd_layer l ON l.layer='move_hold' AND l.agent_id=m.agent_id
    WHERE m.until_ms<=?1 AND (m.claim='restart' OR NOT EXISTS(
        SELECT 1 FROM agent_move_freeze f WHERE f.agent_id=m.agent_id))";

/// Whether `expire_dnd` would change anything in this snapshot. Use its same
/// selectors so a due but frozen layer does not send every clock to the writer.
pub(super) fn dnd_expiry_due(c: &Connection, now: i64) -> rusqlite::Result<bool> {
    c.prepare_cached(&format!(
        "SELECT EXISTS({UNCOVERED_DND_INTERVALS}) OR EXISTS({EXPIRING_DND_LAYERS})"
    ))?
    .query_row([now], |row| row.get(0))
}

fn end_uncovered_dnd_intervals(tx: &Transaction<'_>, end: i64, now: i64) -> rusqlite::Result<()> {
    let intervals = tx
        .prepare_cached(&format!("{UNCOVERED_DND_INTERVALS} ORDER BY episode_id"))?
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (episode, head, started) in intervals {
        end_dnd_interval(tx, &head, episode, started, end, now)?;
    }
    Ok(())
}

pub(crate) fn end_uncovered_imported_dnd_interval(
    tx: &Transaction<'_>,
    head: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let interval = tx
        .prepare_cached(&format!("{UNCOVERED_DND_INTERVALS} AND i.agent_id=?1"))?
        .query_row([head], |r| Ok((r.get(0)?, r.get::<_, i64>(2)?)))
        .optional()?;
    if let Some((episode, started)) = interval {
        end_dnd_interval(tx, head, episode, started, now.max(started), now)?;
    }
    Ok(())
}

fn end_dnd_interval(
    tx: &Transaction<'_>,
    head: &str,
    episode: i64,
    started: i64,
    end: i64,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "UPDATE inbox_dnd_interval SET ended_at_ms=?2 WHERE episode_id=?1",
        params![episode, end],
    )?;
    // Restore the peer messages' held time before selecting release members.
    super::dnd::resume_dnd_paused_expiry(tx, head, started, end)?;
    super::release::create_record(tx, head, episode, end, now)?;
    Ok(())
}

/// The final DND layer's expiry time ends the interval. Its release contains
/// pending, non-exempt items that are due and unexpired at that time.
pub(super) fn expire_dnd(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
    use super::dnd;
    // Already-uncovered episodes have no expiry deadline. Close them before
    // processing timed layers so they don't inherit an unrelated deadline.
    end_uncovered_dnd_intervals(tx, now, now)?;
    let layers = tx
        .prepare_cached(&format!("{EXPIRING_DND_LAYERS} ORDER BY 3,1,2,5"))?
        .query_map([now], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, Option<String>>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (layer, agent, end, start, owner) in layers {
        if layer == "move_hold" {
            if let Some(owner) = owner {
                tx.execute(
                    "DELETE FROM inbox_move_hold_claim WHERE agent_id=?1 AND claim=?2",
                    params![agent, owner],
                )?;
                let held_by = dnd::move_hold_claims(tx, &agent)?;
                if !held_by.is_empty() {
                    dnd::refresh_move_hold(tx, &agent, &held_by, end, now)?;
                    continue;
                }
            }
            dnd::resume_inbox_expiry(tx, &agent, start, end)?;
        }
        tx.execute(
            "DELETE FROM inbox_dnd_layer WHERE layer=?1 AND agent_id=?2",
            params![layer, agent],
        )?;
        end_uncovered_dnd_intervals(tx, end, now)?;
    }
    Ok(())
}

/// The family decides whether its notice may bring a terminal worker back.
/// Only a message the worker acts on by continuing its task may: the parent's
/// answer or steer, and the user's own turn. Every other family delivered to a
/// worker reports on that worker from outside, so a terminal one retires it as
/// `target_terminal` instead of reviving a task that already finished.
fn may_revive_terminal(family: &str) -> bool {
    matches!(
        family,
        "parent_answer_to_worker" | "user_message" | "user_answer"
    )
}

pub(super) fn target_terminal(c: &Connection, target: &InboxTarget) -> rusqlite::Result<bool> {
    outcome(c, target, true)
}

/// The same question for `family`'s item: a family that may revive a terminal
/// worker sees it as resumable, every other family sees it as terminal.
pub(super) fn terminal_for(
    c: &Connection,
    target: &InboxTarget,
    family: &str,
) -> rusqlite::Result<bool> {
    use crate::awaited_work::delivery;
    if let InboxTarget::Worker(task) = target {
        if family == delivery::AWAITED_WORK_RESULT {
            return delivery::worker_ended(c, task);
        }
    }
    outcome(c, target, may_revive_terminal(family))
}

/// A pending permission result answers a tool call from the run that just
/// ended. Unlike an answer to the worker's question, it cannot start a new run.
pub(super) fn terminal_for_item(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    if item.state == ItemState::Pending && item.source["currentness"]["kind"] == "permission_result"
    {
        return outcome(c, &item.target, false);
    }
    terminal_for(c, &item.target, &item.family)
}

/// Whether the head is terminal or the worker already finished. With `revives`,
/// a resumable terminal worker is not terminal; a deleted or merged head never revives.
///
/// A finished Broca worker whose checkout was reclaimed (`worktree_reclaimed_at`
/// set; reviving the task through the owner's own prompt recreates the checkout
/// and clears it) is never resumable here. The inbox's follow-up launch sends
/// straight to the worker's recorded checkout without recreating it, so Broca
/// refuses every send with `invalid_project_root` while the task reads
/// `running` with no run behind it. Its items retire as `target_terminal`
/// instead.
fn outcome(c: &Connection, target: &InboxTarget, revives: bool) -> rusqlite::Result<bool> {
    if let InboxTarget::Head(id) = target {
        return c.query_row(
            "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NOT NULL)",
            [id],
            |r| r.get(0),
        );
    }
    let InboxTarget::Worker(id) = target else {
        unreachable!("head targets handled above");
    };
    let task = c
        .query_row(
            "SELECT COALESCE(task_state,status_snapshot),terminal_reason,session_id,finalized_at,
                worktree_reclaimed_at IS NOT NULL
                  AND COALESCE(substrate,'') IN ('broca','thalamus-opencode')
        FROM manager_task WHERE background_task_id=?1",
            [id],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                    r.get::<_, bool>(4)?,
                ))
            },
        )
        .optional()?;
    let Some((state, reason, session, finalized, checkout_reclaimed)) = task else {
        return Ok(true);
    };
    let terminal = matches!(
        state.as_str(),
        "completed" | "error" | "cancelled" | "interrupt"
    );
    let resumable = revives
        && !checkout_reclaimed
        && finalized.is_none()
        && session.as_deref().is_some_and(|s| !s.is_empty())
        && match state.as_str() {
            "completed" | "error" => true,
            "cancelled" => reason.as_deref() == Some("circuit_breaker"),
            "interrupt" => matches!(
                reason.as_deref(),
                Some("host_interrupted" | "broca_interrupted")
            ),
            _ => false,
        };
    Ok(terminal && !resumable)
}

pub(super) fn blocked(
    c: &Connection,
    item: &str,
    epoch: i64,
    obs: &ActivityObservation,
    now: i64,
) -> rusqlite::Result<bool> {
    blocked_inner(c, item, epoch, obs, now, true, false, None)
}

fn blocked_inner(
    c: &Connection,
    item: &str,
    epoch: i64,
    obs: &ActivityObservation,
    now: i64,
    cleanup: bool,
    waive_noted_busy: bool,
    runner_address: Option<&Value>,
) -> rusqlite::Result<bool> {
    if super::runner_head_refusals::head_blocked(c, item, now)? {
        return Ok(true);
    }
    let refusal = c.query_row(
        "SELECT code,residence_epoch FROM inbox_target_refusal WHERE item_id=?1 AND permanent=1",
        [item],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?)),
    ).optional()?;
    if let Some((code, old_epoch)) = refusal {
        // Progress writes and status probes do not repair admission. A loaded
        // plan baseline does, even when the task's row version did not change.
        let plan_restored = code == "plan_unavailable" && c.query_row(
            "SELECT EXISTS(SELECT 1 FROM inbox_item i JOIN manager_task t ON t.background_task_id=i.target_id
             WHERE i.item_id=?1 AND i.target_kind='worker' AND json_type(
                CASE WHEN json_valid(COALESCE(t.substrate_run_scan_json,t.substrate_run_json)) THEN COALESCE(t.substrate_run_scan_json,t.substrate_run_json) ELSE '{}' END,
                '$.plan.baseline')='object')", [item], |r| r.get::<_, bool>(0))?;
        if !plan_restored && !old_epoch.is_some_and(|old| old != epoch) {
            return Ok(true);
        }
        if cleanup {
            c.execute("DELETE FROM inbox_target_refusal WHERE item_id=?1", [item])?;
        }
    }
    let block = c
        .query_row(
            "SELECT kind,boot_id,activity_seq,residence_epoch,capabilities_json,retry_at_ms
        FROM inbox_claim_block WHERE item_id=?1",
            [item],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, Option<i64>>(5)?,
                ))
            },
        )
        .optional()?;
    let Some((kind, boot, seq, old_epoch, caps, retry)) = block else {
        return Ok(false);
    };
    if waive_noted_busy && kind == "busy" && old_epoch.is_some() {
        return Ok(false);
    }
    let clear = match kind.as_str() {
        // A scheduler note (marked by its residence epoch; a refusal busy
        // row leaves it NULL) records a turn the module itself watched, so
        // any idle reading ends that wait: readings the scheduler invents
        // when no host status is available (a queued user turn, an
        // activity-unknown fallback) carry a fixed boot and sequence, and a
        // turn that starts and ends within one millisecond advances neither,
        // and holding the items on a head that reads idle would wedge real
        // deliveries behind a turn that already ended. A refusal busy row
        // carries only the host's word against the module's own idle reading,
        // so it still needs a strictly newer reading before the next attempt,
        // or a refusing host would be hammered right back.
        "busy" => {
            let noted = old_epoch.is_some();
            obs.idle
                && (noted
                    || boot.as_deref() != Some(&obs.boot_id)
                    || seq.is_some_and(|s| obs.sequence > s))
        }
        "capability" => {
            old_epoch != Some(epoch)
                || caps.map(decode::<Value>).transpose()?.as_ref() != Some(&obs.capabilities)
        }
        // Runner adoption can change the delivery address without changing
        // the epoch. A native probe's evidence does not apply to that address.
        "target_session_missing" => {
            old_epoch.is_some_and(|e| epoch > e)
                || caps
                    .as_deref()
                    .zip(runner_address)
                    .is_some_and(|(saved, address)| saved != address.to_string())
        }
        "backoff" => retry.is_some_and(|at| now >= at),
        // A claim carries a known observation; this scheduler hold grants no
        // permission itself and must not delay the first valid observation.
        // A claim also only reaches this gate through a registered adapter,
        // which ends a missing-adapter hold.
        "activity_unknown" | "no_adapter" => true,
        _ => false,
    };
    // Keep the backoff record through a retry so consecutive refusals continue doubling the delay.
    if cleanup && clear && kind != "backoff" {
        c.execute("DELETE FROM inbox_claim_block WHERE item_id=?1", [item])?;
    }
    Ok(!clear)
}

fn delivery_mode(
    adapter: &str,
    request: &InboxClaim,
    urgent_room_post: bool,
) -> Option<&'static str> {
    if request.trigger == ClaimTrigger::Ride && request.observation.idle {
        return None;
    }
    match request.trigger {
        // These admissions also own a task or release-record CAS and use their dedicated claimant.
        ClaimTrigger::FollowUp | ClaimTrigger::Release => None,
        ClaimTrigger::UserInput => match (&request.target, adapter) {
            (InboxTarget::Head(_), "opencode") => Some("prompt"),
            (_, "pi") => Some("steer"),
            (InboxTarget::Head(_), RUNNER_HEAD_ADAPTER) => Some(RUNNER_HEAD_QUEUE),
            _ => None,
        },
        ClaimTrigger::Wake | ClaimTrigger::Ride => {
            match (&request.target, adapter, request.observation.idle) {
                (InboxTarget::Head(_), "opencode", true) => Some("prompt"),
                (InboxTarget::Head(_), "opencode", false)
                    if request.trigger == ClaimTrigger::Wake && urgent_room_post =>
                {
                    Some("prompt")
                }
                (InboxTarget::Head(_), "pi", true) => Some("now"),
                (InboxTarget::Head(_), "pi", false) => Some("steer"),
                // The runner queues a send behind a running turn and starts a
                // turn with it when the session is idle, so either state is safe.
                (InboxTarget::Head(_), RUNNER_HEAD_ADAPTER, _) => Some(RUNNER_HEAD_QUEUE),
                (InboxTarget::Worker(_), "broca", true)
                    if request.trigger == ClaimTrigger::Wake =>
                {
                    Some(IDLE_RESULT_TURN_MODE)
                }
                (InboxTarget::Worker(_), "broca", false) => {
                    let caps = &request.observation.capabilities;
                    (caps.get("steer").and_then(Value::as_bool) == Some(true)
                        || caps.get("delivery_order").and_then(Value::as_bool) == Some(true))
                    .then_some("steer_idle_start")
                }
                _ => None,
            }
        }
    }
}

struct ClaimSelection {
    epoch: i64,
    adapter: String,
    address: Value,
    mode: &'static str,
    items: Vec<InboxItem>,
    force_plain_runner_queue: bool,
    required_account_continuation: Option<String>,
    catalog: super::head_catalog::Admission,
    worker_hold: worker_catalog::Admission,
}

// Preview and claim share every persisted admission guard. Preview never retires
// obsolete work or clears a block: it only predicts what a claim would select.
fn select_claim(
    c: &Connection,
    request: &InboxClaim,
    cleanup: Option<&Transaction<'_>>,
    gate: bool,
    checked: Option<&AccountCheckSnapshot>,
    check_preview: bool,
    catalog_enabled: bool,
) -> rusqlite::Result<Result<ClaimSelection, ClaimReply>> {
    if move_hold_active(c, &request.target)? {
        return Ok(Err(ClaimReply::NothingClaimable));
    }
    let Some((epoch, adapter, address)) = residence(c, &request.target)? else {
        return Ok(Err(ClaimReply::Unavailable));
    };
    if epoch != request.expected_residence_epoch {
        return Ok(Err(ClaimReply::EpochMismatch));
    }
    let wait = match &request.target {
        InboxTarget::Head(agent) if gate => account_gate::load(c, agent)?,
        _ => None,
    };
    let mut required_account_continuation = None;
    let mut user_only = false;
    let mut sleep_exempt_only = false;
    match (wait.as_ref(), checked) {
        (Some(wait), Some(checked))
            if wait.permits(checked, request.now_ms) && (wait.asleep || wait.release.is_none()) =>
        {
            if wait.asleep {
                sleep_exempt_only = true;
            } else {
                required_account_continuation = wait.pending.clone();
            }
        }
        (_, Some(_)) => return Ok(Err(ClaimReply::NothingClaimable)),
        (Some(_), None) if request.trigger == ClaimTrigger::UserInput => user_only = true,
        (Some(_), None) => return Ok(Err(ClaimReply::NothingClaimable)),
        (None, None) => {}
    }
    let own_user_prompt = adapter == "opencode" && request.trigger == ClaimTrigger::UserInput;
    let busy_room_prompt =
        adapter == "opencode" && !request.observation.idle && request.trigger == ClaimTrigger::Wake;
    let mode = delivery_mode(&adapter, request, false);
    if mode.is_none() && !busy_room_prompt {
        return Ok(Err(ClaimReply::Unavailable));
    }
    let idle_result_turn = mode == Some(IDLE_RESULT_TURN_MODE);
    if idle_result_turn {
        let (_, task_id) = target_parts(&request.target);
        let admitting: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM inbox_attempt
                WHERE target_kind='worker' AND target_id=?1 AND residence_epoch=?2
                  AND phase IN ('claimed','ready','sending'))",
            params![task_id, epoch],
            |row| row.get(0),
        )?;
        if admitting {
            return Ok(Err(ClaimReply::NothingClaimable));
        }
    }
    let dnd = dnd_active(c, &request.target)?;
    let catalog = super::head_catalog::admission(
        c,
        &request.target,
        &adapter,
        epoch,
        &address,
        catalog_enabled,
    )?;
    let worker_hold = worker_catalog::admission(c, &request.target, catalog_enabled)?;
    use super::runner_head_queue::OrdinaryQueueSlot;
    let queue_slot = if !check_preview
        && adapter == RUNNER_HEAD_ADAPTER
        && request.trigger != ClaimTrigger::UserInput
    {
        super::runner_head_queue::queue_slot(c, &request.target, epoch, request.now_ms)?
    } else {
        OrdinaryQueueSlot::Free
    };
    let queue_has_owner = queue_slot != OrdinaryQueueSlot::Free;
    let mut continuation = None;
    let mut restart_prompt_waits = None;
    let mut items = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut seen_folds = std::collections::HashSet::new();
    for id in &request.candidate_ids {
        if !seen.insert(id) {
            continue;
        }
        let Some(item) = load_item(c, id)? else {
            continue;
        };
        if item.target != request.target || item.state != ItemState::Pending {
            continue;
        }
        if sleep_exempt_only && item.family == super::account_continuation::FAMILY {
            continue;
        }
        if super::read::read_satisfies_delivery(&item) {
            if let Some(tx) = cleanup {
                super::read::retire_read(tx, &item, request.now_ms)?;
            }
            continue;
        }
        if idle_result_turn && !is_terminal_result_notice(&item) {
            continue;
        }
        if (own_user_prompt || user_only) && !item.is_user_turn() {
            continue;
        }
        if busy_room_prompt && item.family != super::adopt_d::ROOM_POST {
            continue;
        }
        let retirement = if terminal_for_item(c, &item)? {
            Some("target_terminal")
        } else if super::dnd::expiry_passed(c, &item, request.now_ms)? {
            Some("expired")
        } else if i128::from(account_gate::delivery_due_at(&item, wait.as_ref()))
            > i128::from(request.now_ms)
        {
            continue;
        } else if !current(c, &item)? {
            Some("obsolete")
        } else {
            fold::settled_reason(c, &item)?
        };
        if let Some(reason) = retirement {
            if let Some(tx) = cleanup {
                attempt::retire(tx, &item, reason, request.now_ms)?;
            }
            continue;
        }
        if item.family == super::account_continuation::FAMILY {
            let InboxTarget::Head(agent) = &item.target else {
                continue;
            };
            if continuation.is_none() {
                continuation = Some(super::account_continuation::AccountContinuations::load(
                    c, agent,
                )?);
            }
            if continuation
                .as_ref()
                .and_then(|current| current.pending_claimable())
                != Some(id.as_str())
            {
                continue;
            }
        }
        if item.family == super::restart_cut::FAMILY {
            use super::restart_cut::Admission;
            let user_input = request.trigger == ClaimTrigger::UserInput;
            match super::restart_cut::admission(
                c,
                &item,
                user_input,
                &request.ride_only_ids,
                request.now_ms,
            )? {
                Admission::Send => {}
                Admission::Wait(until) => {
                    restart_prompt_waits = until;
                    continue;
                }
                Admission::TooOld => {
                    if let Some(tx) = cleanup {
                        attempt::retire(tx, &item, "expired", request.now_ms)?;
                    }
                    continue;
                }
            }
        }
        if !catalog.permits(&item) || worker_hold.blocks() {
            continue;
        }
        if busy_room_prompt && !fold::interrupts_busy(c, &item)? {
            continue;
        }
        if dnd && !item.passes_dnd() {
            continue;
        }
        if cleanup.is_some() && busy_room_prompt {
            c.execute("DELETE FROM inbox_claim_block WHERE item_id=?1 AND kind='busy' AND residence_epoch IS NOT NULL", [id])?;
        }
        if blocked_inner(
            c,
            id,
            epoch,
            &request.observation,
            request.now_ms,
            cleanup.is_some(),
            busy_room_prompt,
            (adapter == RUNNER_HEAD_ADAPTER).then_some(&address),
        )? {
            continue;
        }
        let released: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM inbox_release_member m JOIN inbox_release r USING(release_id)
            WHERE m.item_id=?1 AND r.state IN ('pending','in_flight'))", [id], |r| r.get(0))?;
        if released || !fold::has_free(c, &item)? {
            continue;
        }
        items.push(item);
    }
    // Retiring the last held item can remove the gate during selection.
    let catalog =
        if cleanup.is_some() && !matches!(catalog, super::head_catalog::Admission::Ordinary) {
            super::head_catalog::admission(
                c,
                &request.target,
                &adapter,
                epoch,
                &address,
                catalog_enabled,
            )?
        } else {
            catalog
        };
    items.retain(|item| catalog.permits(item));
    // Expired and withdrawn items were retired above even while held. If those
    // were the hold's last items, the next claim starts without it.
    if let Some(tx) = cleanup {
        worker_catalog::prune(tx, &request.target, request.now_ms)?;
    }
    let tool_result_anchor = |item: &InboxItem| {
        super::runner_delivery::claimed_group(item, request.now_ms)
            == Some(super::runner_delivery::Group::ToolResult)
            && attempt::anchor(item, request.trigger, dnd, &request.ride_only_ids)
    };
    let tool_result_lane = queue_has_owner
        && items.iter().any(tool_result_anchor)
        && super::runner_head_queue::is_busy(c, &request.target)?;
    items.sort_by_key(|item| {
        (
            required_account_continuation.as_deref() != Some(item.item_id.as_str()),
            // When the plain queue is held, choose a wake that can bypass it
            // before an older quiet wake. The first wake can determine which
            // member gets a separate send (for example an awaited result).
            !(queue_has_owner && !super::runner_head_queue::ordinary_queue_item(item)
                || tool_result_lane && tool_result_anchor(item)),
            item.notice.attention != Attention::Wake,
            item.notice.deliver_after_ms.unwrap_or(0),
            item.insert_seq,
        )
    });
    let has_files = |item: &InboxItem| {
        item.source["file_parts"]
            .as_array()
            .is_some_and(|parts| !parts.is_empty())
    };
    if own_user_prompt || items.first().is_some_and(has_files) {
        items.truncate(1);
    } else {
        items.retain(|item| !has_files(item));
    }
    let mut ordered = Vec::new();
    for item in items {
        if let Some(key) = fold::reservation_key(&item)? {
            if !seen_folds.insert(key) {
                continue;
            }
        }
        ordered.push(item);
    }
    let mut items = ordered;
    if idle_result_turn {
        items.retain(|item| attempt::anchor(item, request.trigger, dnd, &request.ride_only_ids));
        items.truncate(1);
    }
    let pointer = crate::awaited_work::delivery::has_notice_record;
    if request.trigger == ClaimTrigger::UserInput {
        items.retain(|item| !pointer(item));
    } else if let Some(first) = items
        .iter()
        .find(|item| attempt::anchor(item, request.trigger, dnd, &request.ride_only_ids))
    {
        if pointer(first) {
            let id = first.item_id.clone();
            items.retain(|item| item.item_id == id);
        } else {
            items.retain(|item| !pointer(item));
        }
    }
    // Recheck the surviving bundle: a file send, fold deduplication or an
    // awaited result can narrow the group selected above.
    if let Some(required) = &required_account_continuation {
        if !items.iter().any(|item| {
            &item.item_id == required
                && attempt::anchor(item, request.trigger, dnd, &request.ride_only_ids)
        }) {
            return Ok(Err(ClaimReply::NothingClaimable));
        }
    }
    // The item a restart prompt waits for can get stuck without another change
    // to the store, so arm the time to decide again. That item may also own the
    // queue slot checked next, whose refusal names no time.
    if let Some(until) = restart_prompt_waits.filter(|_| {
        adapter == RUNNER_HEAD_ADAPTER
            && !items
                .iter()
                .any(|item| attempt::anchor(item, ClaimTrigger::Wake, dnd, &request.ride_only_ids))
    }) {
        return Ok(Err(ClaimReply::CoalescingUntil(until)));
    }
    let needs_ordinary_slot = queue_has_owner
        && (required_account_continuation.is_some()
            || items
                .iter()
                .all(super::runner_head_queue::ordinary_queue_item)
                && !(tool_result_lane && items.iter().any(tool_result_anchor)));
    if needs_ordinary_slot && queue_slot == OrdinaryQueueSlot::Held {
        return Ok(Err(ClaimReply::NothingClaimable));
    }
    // Recheck after currentness, holds and fold selection: the wake that
    // justified planning may no longer be eligible. Runner queue sends can
    // start a later turn, so rides must remain pending without a wake anchor.
    if adapter == RUNNER_HEAD_ADAPTER
        && !items
            .iter()
            .any(|item| attempt::anchor(item, ClaimTrigger::Wake, dnd, &request.ride_only_ids))
    {
        return Ok(Err(ClaimReply::NothingClaimable));
    }
    if adapter == RUNNER_HEAD_ADAPTER && request.trigger != ClaimTrigger::UserInput {
        if let Some(at) = super::runner_head_queue::idle_coalescing_deadline(
            c,
            &request.target,
            epoch,
            &items,
            request.now_ms,
        )? {
            return Ok(Err(ClaimReply::CoalescingUntil(at)));
        }
    }
    let Some(mode) = delivery_mode(&adapter, request, busy_room_prompt && !items.is_empty()) else {
        return Ok(Err(ClaimReply::Unavailable));
    };
    if !items
        .iter()
        .any(|i| attempt::anchor(i, request.trigger, dnd, &request.ride_only_ids))
    {
        return Ok(Err(ClaimReply::NothingClaimable));
    }
    Ok(Ok(ClaimSelection {
        epoch,
        adapter,
        address,
        mode,
        items,
        force_plain_runner_queue: needs_ordinary_slot && queue_slot == OrdinaryQueueSlot::Overdue,
        required_account_continuation,
        catalog,
        worker_hold,
    }))
}

pub(crate) fn preview_claim_conn(
    c: &Connection,
    request: &InboxClaim,
) -> rusqlite::Result<Vec<InboxItem>> {
    Ok(
        match select_claim(c, request, None, false, None, false, false)? {
            Ok(selection) => selection.items,
            Err(_) => Vec::new(),
        },
    )
}

pub(crate) fn preview_anchor_conn(
    c: &Connection,
    request: &InboxClaim,
    item: &InboxItem,
) -> rusqlite::Result<bool> {
    Ok(attempt::anchor(
        item,
        request.trigger,
        dnd_active(c, &request.target)?,
        &request.ride_only_ids,
    ))
}

pub(crate) use residence as preview_residence_conn;

impl AlfonsoCoreStore {
    /// Reconcile a head's missing-session blocks against its current residence.
    /// `None` only invalidates evidence from another residence; `Some(true)`
    /// records confirmed absence and `Some(false)` records a successful host read.
    /// Items remain pending, and a probe never changes the agent's residence.
    pub fn inbox_reconcile_head_session(
        &self,
        target: &InboxTarget,
        expected: &super::InboxResidence,
        missing: Option<bool>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        if !matches!(target, InboxTarget::Head(_)) {
            return Ok(false);
        }
        let (kind, target_id) = target_parts(target);
        let address = expected.address.to_string();
        let (needs_write, remains_missing) = self.with_read(|c| {
            let mut q = c.prepare(
                "SELECT b.kind,b.residence_epoch,b.capabilities_json FROM inbox_item i
                 LEFT JOIN inbox_claim_block b ON b.item_id=i.item_id
                 WHERE i.target_kind=?1 AND i.target_id=?2 AND i.state='pending'",
            )?;
            let rows = q.query_map(params![kind, target_id], |r| {
                Ok((
                    r.get::<_, Option<String>>(0)?,
                    r.get::<_, Option<i64>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            })?;
            let mut needs_write = false;
            let mut remains_missing = false;
            for row in rows {
                let (block, epoch, saved_address) = row?;
                let was_missing = block.as_deref() == Some("target_session_missing");
                // Missing-session probes use the otherwise unused capability
                // snapshot to bind their evidence to the address as well as the
                // epoch. Host refusal blocks written before probing have no
                // address snapshot and retain their epoch-based invalidation.
                let current = was_missing
                    && epoch == Some(expected.epoch)
                    && saved_address.as_ref().is_none_or(|saved| saved == &address);
                let keep = missing.unwrap_or(current);
                remains_missing |= keep;
                needs_write |= match missing {
                    Some(true) => !current || saved_address.is_none(),
                    Some(false) => was_missing,
                    None => was_missing && !current,
                };
            }
            Ok((needs_write, remains_missing))
        })?;
        if !needs_write {
            return Ok(remains_missing);
        }
        self.with_inbox_writer("reconcile_head_session", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if residence(&tx, target)?
                != Some((expected.epoch, expected.harness.clone(), expected.address.clone()))
            {
                return Ok(false);
            }
            if missing == Some(true) {
                tx.execute(
                    "INSERT INTO inbox_claim_block(item_id,kind,residence_epoch,capabilities_json,created_at_ms)
                     SELECT item_id,'target_session_missing',?3,?4,?5 FROM inbox_item
                     WHERE target_kind=?1 AND target_id=?2 AND state='pending'
                     ON CONFLICT(item_id) DO UPDATE SET kind=excluded.kind,boot_id=NULL,activity_seq=NULL,
                       residence_epoch=excluded.residence_epoch,capabilities_json=excluded.capabilities_json,
                       retry_at_ms=NULL,created_at_ms=excluded.created_at_ms
                     WHERE inbox_claim_block.kind!='target_session_missing'
                        OR inbox_claim_block.residence_epoch IS NOT excluded.residence_epoch
                        OR inbox_claim_block.capabilities_json IS NOT excluded.capabilities_json",
                    params![kind, target_id, expected.epoch, address, now],
                )?;
            } else {
                tx.execute(
                    "DELETE FROM inbox_claim_block WHERE kind='target_session_missing'
                     AND item_id IN (SELECT item_id FROM inbox_item WHERE target_kind=?1
                       AND target_id=?2 AND state='pending')
                     AND (?5 OR residence_epoch IS NOT ?3
                       OR (capabilities_json IS NOT NULL AND capabilities_json!=?4))",
                    params![kind, target_id, expected.epoch, address, missing == Some(false)],
                )?;
            }
            tx.commit()?;
            Ok(remains_missing)
        })
    }

    /// Check every persisted claim guard without acquiring the writer or
    /// performing cleanup. A positive result is revalidated by `inbox_claim`.
    pub fn inbox_claim_would_select(&self, request: &InboxClaim) -> Result<bool, CoreStoreError> {
        self.would_select(request, false)
    }

    pub fn inbox_claim_would_select_with_head_catalog(
        &self,
        request: &InboxClaim,
    ) -> Result<bool, CoreStoreError> {
        self.would_select(request, true)
    }

    fn would_select(
        &self,
        request: &InboxClaim,
        catalog_enabled: bool,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            Ok(select_claim(
                c,
                request,
                None,
                self.inbox_account_gate_enabled(),
                None,
                false,
                catalog_enabled,
            )?
            .is_ok())
        })
    }

    /// Do not read Routing while the candidate items are still waiting for a
    /// retry deadline or batching window, or while a catalog hold keeps them.
    /// An unrelated runner send does not prevent the read; the claim still
    /// competes for the queue slot afterward.
    pub fn inbox_preview_account_check(
        &self,
        request: &InboxClaim,
        snapshot: &AccountCheckSnapshot,
        catalog_enabled: bool,
    ) -> Result<Result<(), ClaimReply>, CoreStoreError> {
        self.with_inbox_reader("preview_account_check", |c| {
            Ok(select_claim(
                c,
                request,
                None,
                self.inbox_account_gate_enabled(),
                Some(snapshot),
                true,
                catalog_enabled,
            )?
            .map(|_| ()))
        })
    }

    pub fn inbox_claim(&self, request: &InboxClaim) -> Result<ClaimReply, CoreStoreError> {
        self.inbox_claim_inner(request, None, false)
    }

    pub fn inbox_claim_with_account_check(
        &self,
        request: &InboxClaim,
        checked: Option<&AccountCheckSnapshot>,
    ) -> Result<ClaimReply, CoreStoreError> {
        self.inbox_claim_inner(request, checked, false)
    }

    pub fn inbox_claim_with_head_catalog(
        &self,
        request: &InboxClaim,
        checked: Option<&AccountCheckSnapshot>,
    ) -> Result<ClaimReply, CoreStoreError> {
        self.inbox_claim_inner(request, checked, true)
    }

    fn inbox_claim_inner(
        &self,
        request: &InboxClaim,
        checked: Option<&AccountCheckSnapshot>,
        catalog_enabled: bool,
    ) -> Result<ClaimReply, CoreStoreError> {
        self.with_inbox_writer("claim", |c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if let InboxTarget::Head(agent) = &request.target {
                expire_dnd(&tx, request.now_ms)?;
                super::account_continuation::withdraw_superseded(&tx, agent, request.now_ms)?;
            }
            let ClaimSelection { epoch, adapter, address, mode, items, force_plain_runner_queue, required_account_continuation, catalog, worker_hold } = match select_claim(&tx, request, Some(&tx), self.inbox_account_gate_enabled(), checked, false, catalog_enabled)? {
                Ok(selection) => selection,
                Err(reply) => { tx.commit()?; return Ok(reply); }
            };
            let id = format!("inbox-{}", mint_id(&tx, "attempt")?);
            let send = mint_id(&tx, "inbox-send")?;
            let (kind, target) = target_parts(&request.target);
            let trigger = encode(&request.trigger)?;
            tx.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
                residence_epoch,delivery_mode,phase,created_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'claimed',?10)",
                params![id, send, kind, target, trigger.trim_matches('"'), adapter, encode(&address)?, epoch, mode, request.now_ms])?;
            if !catalog.bind(&tx, &id, &send, request.now_ms)?
                || !worker_hold.bind(&tx, &id, &send, request.now_ms)?
            {
                return Ok(ClaimReply::NothingClaimable);
            }
            let mut folds = Vec::new();
            let mut claimed = Vec::new();
            for (ordinal, item) in items.iter().enumerate() {
                let changed = tx.execute("UPDATE inbox_item SET state='in_flight',attempt_id=?2 WHERE item_id=?1 AND state='pending'", params![item.item_id, id])?;
                if changed == 0 { continue; }
                let snapshot = fold::reserve(&tx, item, &id)?;
                tx.execute("INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,fold_snapshot_json) VALUES(?1,?2,?3,?4)",
                    params![id, item.item_id, ordinal as i64, snapshot.as_ref().map(encode).transpose()?])?;
                if let Some(snapshot) = snapshot { folds.push(snapshot); }
                claimed.push(load_item(&tx, &item.item_id)?.expect("claimed item exists"));
            }
            let attempt = attempt::get_attempt(&tx, &id)?.expect("created attempt exists");
            tx.commit()?;
            Ok(ClaimReply::Claimed(ClaimedInbox { attempt, items: claimed, folds, force_plain_runner_queue, required_account_continuation, checked_account_wait: checked.cloned() }))
        })
    }

    /// The oldest pending scheduler busy note under the current residence.
    /// Refusal blocks have no residence epoch and keep their separate retry rule.
    pub fn inbox_head_busy_note_since(
        &self,
        target: &InboxTarget,
        residence_epoch: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        let (kind, target_id) = target_parts(target);
        self.with_read(|c| {
            c.query_row(
                "SELECT MIN(b.created_at_ms) FROM inbox_claim_block b
                 JOIN inbox_item i ON i.item_id=b.item_id
                 WHERE i.target_kind=?1 AND i.target_id=?2 AND i.state='pending'
                   AND b.kind='busy' AND b.residence_epoch=?3",
                params![kind, target_id, residence_epoch],
                |r| r.get(0),
            )
        })
    }

    /// End scheduler busy waits after a current activity read no longer says busy,
    /// even if no claim can reach the items (for example, idle ride-only work).
    /// Host refusal blocks are not scheduler notes and must retain their proof.
    pub fn inbox_clear_head_busy_notes(
        &self,
        target: &InboxTarget,
        residence_epoch: i64,
    ) -> Result<(), CoreStoreError> {
        if self
            .inbox_head_busy_note_since(target, residence_epoch)?
            .is_none()
        {
            return Ok(());
        }
        let (kind, target_id) = target_parts(target);
        self.with_inbox_writer("clear_busy_notes", |c| {
            c.execute(
                "DELETE FROM inbox_claim_block WHERE kind='busy' AND residence_epoch=?3
                   AND item_id IN (SELECT item_id FROM inbox_item
                     WHERE target_kind=?1 AND target_id=?2 AND state='pending')",
                params![kind, target_id, residence_epoch],
            )?;
            Ok(())
        })
    }

    /// Remember that `target`'s head is busy in the turn that started at
    /// `activity_seq` while `item_ids` wait, under residence `residence_epoch`.
    ///
    /// The scheduler calls this when it holds delivery only because the head
    /// is in a turn: without a block the wait is invisible and self-diagnosis
    /// reports it as stranded. The note carries its residence epoch, which a
    /// refusal busy row leaves NULL: the mark tells the claim gate that this
    /// wait ends at any idle reading, while a refusal still needs a strictly
    /// newer one before the next attempt, or a refusing host would be
    /// hammered. The steady state is read-only: a pass first
    /// reads which waiting items lack this turn's busy row and returns without
    /// a write transaction when there are none, so a long turn never holds
    /// the store writer. Rows of another kind are left alone: a capability or
    /// backoff block still owns that item, and so does a refusal busy row:
    /// the note must neither hide it nor soften its fresher proof.
    pub fn inbox_note_head_busy(
        &self,
        target: &InboxTarget,
        boot_id: &str,
        activity_seq: i64,
        residence_epoch: i64,
        item_ids: &[String],
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let (kind, target_id) = target_parts(target);
        // Decided on the read connection so the common case, every pass of an
        // unchanged turn, never reserves the writer.
        let stale: Vec<&String> = self.with_read(|c| {
            let mut pending = c.prepare(
                "SELECT 1 FROM inbox_item WHERE item_id=?1 AND target_kind=?2 AND target_id=?3
                 AND (state='pending' OR (state='in_flight' AND family IN ('board_correction_nudge','reasoning_stop_nudge')))",
            )?;
            let mut blocked = c.prepare(
                "SELECT kind,boot_id,activity_seq,residence_epoch FROM inbox_claim_block WHERE item_id=?1",
            )?;
            let mut stale = Vec::new();
            for item_id in item_ids {
                let waiting: bool = pending
                    .query_row(params![item_id, kind, target_id], |_| Ok(()))
                    .optional()?
                    .is_some();
                if !waiting {
                    continue;
                }
                let row: Option<(String, Option<String>, Option<i64>, Option<i64>)> =
                    blocked
                        .query_row([item_id], |r| {
                            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                        })
                        .optional()?;
                // Only a note row is ever refreshed: a refusal busy row
                // (no residence epoch) keeps the host's own proof, and a row
                // of another kind still owns its item.
                let noted = matches!(&row, Some((block_kind, _, _, epoch))
                    if block_kind.as_str() == "busy" && *epoch == Some(residence_epoch));
                let current = matches!(&row, Some((_, boot, seq, _))
                    if boot.as_deref() == Some(boot_id) && *seq == Some(activity_seq));
                if (row.is_none() || noted) && !current {
                    stale.push(item_id);
                }
            }
            Ok(stale)
        })?;
        if stale.is_empty() {
            return Ok(());
        }
        for item_id in stale {
            self.with_inbox_writer("note_busy", |c| {
                let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
                // Re-decided under the writer: a claim may have moved the
                // item since the read.
                let changed = tx.execute(
                    "INSERT OR IGNORE INTO inbox_claim_block(item_id,kind,boot_id,activity_seq,residence_epoch,created_at_ms)
                     SELECT ?1,'busy',?2,?3,?4,?5 WHERE EXISTS(SELECT 1 FROM inbox_item
                      WHERE item_id=?1 AND target_kind=?6 AND target_id=?7
                        AND (state='pending' OR (state='in_flight' AND family IN ('board_correction_nudge','reasoning_stop_nudge'))))",
                    params![item_id, boot_id, activity_seq, residence_epoch, now, kind, target_id],
                )?;
                if changed == 0 {
                    tx.execute(
                        "UPDATE inbox_claim_block SET boot_id=?2,activity_seq=?3,residence_epoch=?4,created_at_ms=?5
                         WHERE item_id=?1 AND kind='busy' AND residence_epoch IS NOT NULL
                           AND (boot_id IS NOT ?2 OR activity_seq IS NOT ?3 OR residence_epoch IS NOT ?4)",
                        params![item_id, boot_id, activity_seq, residence_epoch, now],
                    )?;
                }
                tx.commit()?;
                Ok(())
            })?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod revive_tests {
    use super::may_revive_terminal;

    /// Every moved family named by `crates/prefrontal-core-module/src/inbox/manifest`.
    /// A family added to the campaigns must be listed here, so whoever adds it
    /// states whether a terminal worker may come back for it.
    const MOVED_FAMILIES: &[&str] = &[
        "worker_scope_stop",
        "worker_completion",
        "consult_completion",
        "campaign_notice",
        "sidekick_answer",
        "ask_auto_resolved",
        "ask_wake",
        "parent_question_reminder",
        "user_answer",
        "user_clarification",
        "parent_answer_to_worker",
        "user_message",
        "review",
        "peer_message",
        super::super::chat::FAMILY,
        "room_post",
        "room_lifecycle",
        "room_seat_reminder",
        "flow_digest",
        "flow_owner_notice",
        "flow_template_expiry",
        "external_event",
        "schedule",
        "worker_stall_notice",
        "revival_notice",
        "launch_refusal_notice",
        "broca_worker_notice",
        "worker_finalize_nudge",
        "wake_planner",
        "undelivered_notice_followup",
        "board_correction_nudge",
        "reasoning_stop_nudge",
        "worktree_retention_notice",
        "worktree_include_copy_notice",
        "spec_caller_notice",
        crate::unshipped_work_notices::INBOX_FAMILY,
    ];

    /// The families that may revive a terminal worker, each with the reason its
    /// delivery is something the worker continues from.
    const REVIVING: &[(&str, &str)] = &[
        (
            "parent_answer_to_worker",
            "the parent's answer to the worker's own ask",
        ),
        ("user_message", "the user's turn addressed to the worker"),
        ("user_answer", "the user's answer to the worker's own ask"),
    ];

    #[test]
    fn only_a_continuing_message_revives_a_terminal_worker() {
        for (family, why) in REVIVING {
            assert!(
                MOVED_FAMILIES.contains(family),
                "{family} must be a moved family"
            );
            assert!(may_revive_terminal(family), "{why} must revive");
        }
        for family in MOVED_FAMILIES {
            if REVIVING.iter().any(|(reviving, _)| reviving == family) {
                continue;
            }
            assert!(
                !may_revive_terminal(family),
                "{family} only reports on the worker; it must not revive it"
            );
        }
    }
}

#[cfg(test)]
mod busy_note_clearing_tests {
    use super::{blocked, ActivityObservation};
    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    fn idle_obs(boot: &str, sequence: i64) -> ActivityObservation {
        ActivityObservation {
            boot_id: boot.into(),
            sequence,
            idle: true,
            capabilities: serde_json::json!({}),
        }
    }

    /// A scheduler note ends at any idle reading, even one carrying the same
    /// boot and clock it was written with: the module watched the turn
    /// itself, so the reading is new information. A refusal carries only the
    /// host's word against the module's own idle reading, so it still needs
    /// a strictly newer one before the next attempt.
    #[test]
    fn a_noted_busy_wait_ends_at_the_first_idle_reading() {
        let dir = ScratchDir::new("busy-note-clearing");
        let descriptor =
            dev_descriptor("busy-note-clearing", dir.join("store.db").to_string_lossy());
        let store = open_migrated_for_tests(&descriptor)
            .expect("open a migrated store")
            .with_test_scratch(dir);
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms) VALUES
                     ('noted','test','test','head','agent','test','key-noted','{}','wake',0,'pending',1),
                     ('refused','test','test','head','agent','test','key-refused','{}','wake',0,'pending',1);",
                )?;
                conn.execute_batch(
                    "INSERT INTO inbox_claim_block(item_id,kind,boot_id,activity_seq,residence_epoch,created_at_ms) VALUES
                     ('noted','busy','boot',1,7,100),
                     ('refused','busy','boot',1,NULL,100)",
                )
            })
            .unwrap();
        let same_clock = idle_obs("boot", 1);
        assert!(
            !store
                .with_conn(|conn| blocked(conn, "noted", 7, &same_clock, 200))
                .unwrap(),
            "a noted wait ends at the first idle reading"
        );
        assert!(
            store
                .with_conn(|conn| blocked(conn, "refused", 7, &same_clock, 200))
                .unwrap(),
            "a refusal holds without a strictly newer reading"
        );
        assert!(
            !store
                .with_conn(|conn| blocked(conn, "refused", 7, &idle_obs("boot", 2), 200))
                .unwrap(),
            "a strictly newer reading still clears a refusal"
        );
    }
}

//! Group (a) of the move to the inbox: the core producers that tell a parent
//! that delegated work ended, and the upgrade step that adopts the notices
//! they left behind as legacy effect intents.
//!
//! Producers insert their item inside the transaction that records the end of
//! the work, through [`insert_core_notice_tx`]. An inbox policy outcome never
//! aborts or silently drops a core producer's transition (a storage error
//! still fails the shared transaction):
//! - a notice too long for the inbox is inserted as a bounded excerpt that
//!   names where the full text can be read;
//! - any refusal (`target_terminal`, `idempotency_conflict`, ...) commits the
//!   producer without the item, and is logged and counted in `inbox_alarm`;
//! - a parent that resolves to no registered agent is handled the same way;
//! - a core family holding more than [`super::INBOX_PENDING_LIMIT`] pending
//!   items for one target is not refused; crossing the limit records an alarm.
//!
//! Adoption runs once at module start, before the inbox scheduler. Each
//! unsettled legacy notice becomes at most one item; one whose target cannot
//! be resolved, or whose insert is refused, stays with the effect path. A notice the effect path
//! may already have handed to a host becomes `unconfirmed` and keeps its
//! `effect_id`, so it is never sent twice; [`reconcile_adopted_tx`] then
//! follows the legacy intent until it settles.

use cortexkit_role_agent_inbox::{
    errors::Refusal,
    post::{check_notice_len, Attention, Content, Notice, MAX_NOTICE_BYTES},
    read::ItemState,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Map, Value};

use super::{
    attempt::{self, ReturnCause},
    item::insert_tx_with_encoding,
    load_item, InboxContext, InboxTarget, InboxTemplate,
};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// The family name of worker completion and failure notices.
pub const WORKER_COMPLETION: &str = "worker_completion";

/// The `source.currentness` kind of an item that is current only while the
/// task is still in the run the item reports on.
pub const WORKER_RUN_CURRENTNESS: &str = "worker_run";

/// The family name of consult completion and failure notices.
pub const CONSULT_COMPLETION: &str = "consult_completion";

/// The catalog template of a consult completion notice: rendered like a
/// worker completion, from the legacy payload's body and facts.
pub const CONSULT_COMPLETION_TEMPLATE: &str = "consult_completion.notice.v1";

/// The family name of campaign approval and report notices.
pub const CAMPAIGN_NOTICE: &str = "campaign_notice";

// For either overflow family, the explicit predicate makes the partial index
// eligible without SQLite having to inspect the bound family. Other families
// still use the general lookup and are not restricted to the partial index.
macro_rules! core_notice_key_sql {
    ($family:expr, $select:literal, $tail:literal) => {{
        match $family {
            "worker_completion" | "worktree_retention_notice" => concat!(
                $select,
                " FROM inbox_item INDEXED BY inbox_worktree_overflow_notice_idx
                  WHERE principal='core' AND delegated_source=?1 AND idempotency_key=?2
                    AND (delegated_source='worker_completion' OR delegated_source='worktree_retention_notice')",
                $tail,
            ),
            _ => concat!(
                $select,
                " FROM inbox_item WHERE principal='core' AND delegated_source=?1 AND idempotency_key=?2",
                $tail,
            ),
        }
    }};
}
pub(super) use core_notice_key_sql;

/// The catalog template of a campaign notice, rendered like the others.
pub const CAMPAIGN_NOTICE_TEMPLATE: &str = "campaign_notice.notice.v1";

/// The catalog template of a worker completion notice. Its slots are the
/// notice body (`text`) and the facts the module re-reads when it renders the
/// notice (`payload`), so a notice held for hours does not show a stale board
/// wait or stale retry advice.
pub const WORKER_COMPLETION_TEMPLATE: &str = "worker_completion.notice.v1";

/// Appended to a notice that had to be cut to fit the inbox.
fn excerpt_suffix(read_more: &str) -> String {
    format!("\n[This notice was cut to fit the inbox. Read the full text with {read_more}.]")
}

/// One notice from a core-internal producer, as plain text.
#[derive(Clone, Debug, PartialEq)]
pub struct CoreNotice {
    /// The manifest family. The item's principal is `core` and its delegated
    /// source is the family name.
    pub family: &'static str,
    /// Run- or attempt-scoped, never task-only.
    pub idempotency_key: String,
    /// The notice body, without any envelope tag: the inbox wraps each item.
    pub text: String,
    /// Where the reader finds the full source when the text is cut, for
    /// example `work("show", id=wi_1)`.
    pub read_more: String,
    /// The stored source identity, including its `currentness` predicate.
    pub source: Value,
    /// A core catalog template that renders the notice at delivery, with
    /// `text` and `slots` as its slots; `None` for a plain text notice.
    pub template: Option<&'static str>,
    pub slots: Map<String, Value>,
    /// One pending edition per key: a newer notice retires the older pending
    /// one; `None` keeps every edition.
    pub replace_key: Option<String>,
    /// The family's maximum attention: the scheduler may downgrade it under
    /// wake policy, but a notice never starts a turn its family forbids.
    pub attention: Attention,
}

/// What became of a core notice. None of these fails the producer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoreNoticeOutcome {
    /// Accepted, or replayed under the same key with the same content.
    Inserted {
        item_id: String,
        target: InboxTarget,
        /// Whether the text was cut to fit the inbox.
        excerpt: bool,
    },
    /// The inbox refused the item; the refusal was logged and counted.
    Refused { code: String },
    /// The notice had nowhere to go; logged and counted.
    Unresolved { reason: &'static str },
}

/// A worker's completion or failure notice, built by the module before the
/// terminal transaction. The store resolves the parent inside it.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkerCompletionNotice {
    pub notice: CoreNotice,
    pub parent_session_id: String,
}

/// Count one inbox alarm. `kind` names the family and the cause.
pub(crate) fn alarm_tx(
    tx: &Connection,
    kind: &str,
    item_id: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO inbox_alarm(attempt_id,item_id,kind,created_at_ms) VALUES(NULL,?1,?2,?3)",
        params![item_id, kind, now],
    )?;
    Ok(())
}

fn wire_notice(notice: &CoreNotice, text: String) -> Notice {
    let content = match notice.template {
        Some(id) => {
            let mut slots = notice.slots.clone();
            slots.insert("text".into(), Value::String(text));
            Content::template(id, slots)
        }
        None => Content::text(text),
    };
    Notice::new(notice.idempotency_key.clone(), content, Attention::Wake)
}

fn serialized_len(notice: &Notice) -> usize {
    serde_json::to_vec(notice).map_or(usize::MAX, |bytes| bytes.len())
}

/// The notice as the inbox will store it. A text that makes the notice too
/// long is cut at a character boundary and ends with a line naming where the
/// full text is. Returns whether it was cut.
pub fn bounded_notice(notice: &CoreNotice) -> (Notice, bool) {
    bounded_notice_with_data(notice, None)
}

pub(super) fn bounded_notice_with_data(
    notice: &CoreNotice,
    data: Option<Map<String, Value>>,
) -> (Notice, bool) {
    bounded_notice_with_options(notice, data, None)
}

fn bounded_notice_with_options(
    notice: &CoreNotice,
    data: Option<Map<String, Value>>,
    due: Option<i64>,
) -> (Notice, bool) {
    let mut whole = wire_notice(notice, notice.text.clone());
    whole.data = data.clone();
    whole.deliver_after_ms = due.map(|due| due.max(0) as u64);
    if check_notice_len(&whole).is_ok() {
        return (whole, false);
    }
    let suffix = excerpt_suffix(&notice.read_more);
    let mut keep = notice.text.len();
    loop {
        let mut candidate = wire_notice(notice, format!("{}{suffix}", &notice.text[..keep]));
        candidate.data = data.clone();
        candidate.deliver_after_ms = due.map(|due| due.max(0) as u64);
        let len = serialized_len(&candidate);
        if len <= MAX_NOTICE_BYTES || keep == 0 {
            return (candidate, true);
        }
        // JSON escaping can make a byte of text cost several bytes of
        // notice, so shrink by the whole excess and measure again.
        keep = keep.saturating_sub((len - MAX_NOTICE_BYTES).max(1));
        while keep > 0 && !notice.text.is_char_boundary(keep) {
            keep -= 1;
        }
    }
}

fn refusal_code(refusal: &Refusal) -> String {
    refusal.code.as_str().to_owned()
}

/// Insert a core notice for `target` in the producer's transaction.
pub fn insert_core_notice_tx(
    tx: &Transaction<'_>,
    target: &InboxTarget,
    notice: &CoreNotice,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    insert_core_notice_timed_tx(tx, target, notice, None, now)
}

/// Timing is part of the admitted notice: include it before measuring the
/// size and computing the idempotency hash, not in a later bookkeeping update.
pub(crate) fn insert_core_notice_timed_tx(
    tx: &Transaction<'_>,
    target: &InboxTarget,
    notice: &CoreNotice,
    due: Option<i64>,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    insert_core_notice_with_options(tx, target, notice, due, false, now)
}

/// [`insert_core_notice_tx`] for a producer whose transaction is already open
/// on `conn`.
pub(crate) fn insert_core_notice_conn(
    conn: &Connection,
    target: &InboxTarget,
    notice: &CoreNotice,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    insert_core_notice_with_options(conn, target, notice, None, false, now)
}

/// Custody can outlive a worker. Preserve the legacy unit even after target
/// terminalization so its original receipt, not a fresh send, settles it.
pub(crate) fn insert_adopted_core_notice_tx(
    tx: &Transaction<'_>,
    target: &InboxTarget,
    notice: &CoreNotice,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    insert_core_notice_with_options(tx, target, notice, None, true, now)
}

fn insert_core_notice_with_options(
    tx: &Connection,
    target: &InboxTarget,
    notice: &CoreNotice,
    due: Option<i64>,
    legacy: bool,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    // Display references are part of the durable notice's equality hash, not
    // just source metadata. Changing a reference changes the inbox post.
    let data = if notice.family == crate::awaited_work::delivery::AWAITED_WORK_RESULT {
        let data = ["notice_record", "card_id"]
            .into_iter()
            .filter_map(|field| Some((field.into(), notice.source.get(field)?.clone())))
            .collect::<Map<_, _>>();
        (!data.is_empty()).then_some(data)
    } else {
        None
    };
    let (mut wire, excerpt) = bounded_notice_with_options(notice, data, due);
    wire.replace_key.clone_from(&notice.replace_key);
    wire.attention = notice.attention;
    let mut context = InboxContext::core(notice.family, notice.attention)
        .with_source(notice.source.clone(), false);
    if legacy {
        context = context.for_legacy_adoption();
    }
    // Only core may post a core template.
    let catalog = notice
        .template
        .map(|id| InboxTemplate {
            id,
            principals: &["core"],
        })
        .into_iter()
        .collect::<Vec<_>>();
    match insert_tx_with_encoding(tx, &context, target, &wire, &catalog, now, None)? {
        Ok((reply, crossed_limit)) => {
            let item_id = reply.item_id.unwrap_or_default();
            if crossed_limit {
                alarm_tx(
                    tx,
                    &format!("{}_pending_over_limit", notice.family),
                    Some(&item_id),
                    now,
                )?;
            }
            Ok(CoreNoticeOutcome::Inserted {
                item_id,
                target: target.clone(),
                excerpt,
            })
        }
        Err(refusal) => {
            let code = refusal_code(&refusal);
            tracing::error!(
                family = notice.family,
                key = %notice.idempotency_key,
                code,
                message = %refusal.message,
                "the inbox refused a core notice; the producer commits without it"
            );
            alarm_tx(tx, &format!("{}_refused_{code}", notice.family), None, now)?;
            Ok(CoreNoticeOutcome::Refused { code })
        }
    }
}

/// Why a worker's parent has no inbox target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParentUnresolved {
    /// No registered agent or worker owns the parent session.
    NotFound,
    /// More than one does.
    Ambiguous,
}

impl ParentUnresolved {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotFound => "parent_not_found",
            Self::Ambiguous => "parent_ambiguous",
        }
    }
}

fn one(rows: Vec<String>) -> Result<Option<String>, ParentUnresolved> {
    match rows.as_slice() {
        [] => Ok(None),
        [only] => Ok(Some(only.clone())),
        _ => Err(ParentUnresolved::Ambiguous),
    }
}

fn strings(
    tx: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
) -> rusqlite::Result<Vec<String>> {
    tx.prepare(sql)?
        .query_map(params, |row| row.get::<_, String>(0))?
        .collect()
}

/// The inbox target for a notice about worker `task_id` whose parent is
/// `parent_session`:
/// - a parent session owned by another worker task: that worker;
/// - else the head named by the worker's scope row (`parent_ref` is the
///   head's scope, which keeps naming the agent after the head moves to a
///   new session);
/// - else, for a task with no scope parent, the head whose current
///   residence session is `parent_session`.
pub fn resolve_worker_parent_tx(
    tx: &Transaction<'_>,
    task_id: &str,
    parent_session: &str,
) -> rusqlite::Result<Result<InboxTarget, ParentUnresolved>> {
    resolve_session_target_tx(tx, Some(task_id), parent_session)
}

/// The inbox target living in `session`: a worker task bound to it, else a
/// head. `scope_task` is the worker the notice is about, whose scope row's
/// parent names the head even after the head moved to another session; a
/// notice not about a worker (a consult's caller) passes `None`.
pub fn resolve_session_target_tx(
    tx: &Connection,
    scope_task: Option<&str>,
    parent_session: &str,
) -> rusqlite::Result<Result<InboxTarget, ParentUnresolved>> {
    if parent_session.is_empty() {
        return Ok(Err(ParentUnresolved::NotFound));
    }
    let workers = strings(
        tx,
        "SELECT background_task_id FROM manager_task
         WHERE session_id=?1 AND background_task_id IS NOT ?2 ORDER BY background_task_id LIMIT 2",
        params![parent_session, scope_task],
    )?;
    match one(workers) {
        Ok(Some(parent)) => return Ok(Ok(InboxTarget::Worker(parent))),
        Ok(None) => {}
        Err(unresolved) => return Ok(Err(unresolved)),
    }
    let parent_ref: Option<Option<String>> = match scope_task {
        Some(task_id) => tx
            .query_row(
                "SELECT parent_ref FROM session_scope WHERE task_id=?1 AND kind='worker'
                 ORDER BY removed_at IS NOT NULL, updated_at DESC LIMIT 1",
                [task_id],
                |row| row.get(0),
            )
            .optional()?,
        None => None,
    };
    if let Some(Some(parent_ref)) = parent_ref {
        let heads = strings(
            tx,
            &format!(
                "SELECT h.agent_id FROM session_scope h JOIN agent a ON a.agent_id=h.agent_id
                 WHERE h.scope_ref=?1 AND h.kind='head' AND a.terminal_reason IS NULL AND a.{} LIMIT 2",
                super::HEAD_ROLE_SQL
            ),
            [&parent_ref],
        )?;
        return Ok(match one(heads) {
            Ok(Some(agent)) => Ok(InboxTarget::Head(agent)),
            Ok(None) => Err(ParentUnresolved::NotFound),
            Err(unresolved) => Err(unresolved),
        });
    }
    // No scope parent: the task predates scope rows, or activation has not
    // filled its parent yet. Its direct parent is the head living in the
    // parent session.
    let heads = strings(
        tx,
        crate::agent_registry::resolve_live_agent_by_session_sql(true),
        [parent_session],
    )?;
    Ok(match one(heads) {
        // The direct parent has to be an eligible inbox head target.
        Ok(Some(agent)) if is_head_tx(tx, &agent)? => Ok(InboxTarget::Head(agent)),
        Ok(_) => Err(ParentUnresolved::NotFound),
        Err(unresolved) => Err(unresolved),
    })
}

fn is_head_tx(tx: &Connection, agent_id: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        &format!(
            "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND {})",
            super::HEAD_ROLE_SQL
        ),
        [agent_id],
        |row| row.get(0),
    )
}

/// Insert a worker's completion notice in its terminal transaction. The
/// counts of the worker's own inbox items that the transition retired or
/// left unresolved are appended to the text.
pub(crate) fn insert_worker_completion_tx(
    tx: &Transaction<'_>,
    task_id: &str,
    completion: &WorkerCompletionNotice,
    counts: Option<&super::TargetTerminalCounts>,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    let mut notice = completion.notice.clone();
    if let Some(counts) = counts {
        notice.text.push('\n');
        notice.text.push_str(&counts.notice_line(task_id));
    }
    insert_for_session_tx(
        tx,
        Some(task_id),
        &completion.parent_session_id,
        &notice,
        now,
    )
}

/// Insert a core notice for whoever lives in `session` (see
/// [`resolve_session_target_tx`]). A session that resolves to no target, or
/// to two, commits the producer without the notice; it is logged and
/// counted, and never falls back to a legacy intent.
pub(crate) fn insert_for_session_tx(
    tx: &Transaction<'_>,
    scope_task: Option<&str>,
    session: &str,
    notice: &CoreNotice,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    let target = resolve_session_target_tx(tx, scope_task, session)?;
    insert_for_resolved_session_tx(tx, target, session, notice, now)
}

pub(super) fn insert_for_resolved_session_tx(
    tx: &Transaction<'_>,
    target: Result<InboxTarget, ParentUnresolved>,
    session: &str,
    notice: &CoreNotice,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    match target {
        Ok(target) => insert_core_notice_tx(tx, &target, notice, now),
        Err(unresolved) => {
            tracing::error!(
                family = notice.family,
                key = %notice.idempotency_key,
                session,
                reason = unresolved.as_str(),
                "core notice has no inbox target; the producer commits without it"
            );
            alarm_tx(
                tx,
                &format!("{}_{}", notice.family, unresolved.as_str()),
                None,
                now,
            )?;
            Ok(CoreNoticeOutcome::Unresolved {
                reason: unresolved.as_str(),
            })
        }
    }
}

pub(super) fn resolve_consult_notice_target_tx(
    tx: &Connection,
    consult_id: &str,
    session: &str,
) -> rusqlite::Result<Result<InboxTarget, ParentUnresolved>> {
    let target = resolve_session_target_tx(tx, None, session)?;
    if target != Err(ParentUnresolved::NotFound) {
        return Ok(target);
    }
    // The local session can disappear during a move. Its work owner stays
    // on the source computer and identifies the head for inbox hand-off.
    let agent = tx
        .query_row(
            &format!(
                "SELECT o.agent_id FROM work_owner o JOIN agent a USING(agent_id)
            WHERE o.kind='consult' AND o.id=?1 AND a.terminal_reason IS NULL AND a.{}",
                super::HEAD_ROLE_SQL
            ),
            [consult_id],
            |r| r.get(0),
        )
        .optional()?;
    Ok(agent
        .map(InboxTarget::Head)
        .ok_or(ParentUnresolved::NotFound))
}

/// A core notice from a legacy host prompt payload: its text parts, without
/// their envelope, become the body, and its other fields the facts the
/// family's template renders from at delivery.
pub fn legacy_prompt_notice(
    family: &'static str,
    template: &'static str,
    idempotency_key: String,
    payload_json: &str,
    read_more: String,
    source: Value,
) -> CoreNotice {
    CoreNotice {
        family,
        idempotency_key,
        text: legacy_payload_text(payload_json),
        read_more,
        source,
        template: Some(template),
        slots: completion_slots(payload_json),
        replace_key: None,
        attention: Attention::Wake,
    }
}

/// Whether a worker-run item is still current: the task still exists and is
/// still in the run the item reports on. A follow-up run makes the previous
/// run's completion obsolete.
pub(super) fn worker_run_current(
    c: &rusqlite::Connection,
    task_id: &str,
    run: i64,
) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM manager_task
         WHERE background_task_id=?1 AND COALESCE(started_at,time_created)=?2)",
        params![task_id, run],
        |row| row.get(0),
    )
}

/// The source identity of a worker completion item.
pub fn worker_completion_source(task_id: &str, run: i64) -> Value {
    json!({
        "task_id": task_id,
        "run": run,
        "currentness": {"kind": WORKER_RUN_CURRENTNESS, "task_id": task_id, "run": run},
    })
}

pub(super) fn superseded_launch_refusal(
    c: &Connection,
    item: &super::InboxItem,
) -> rusqlite::Result<bool> {
    if item.family == WORKER_COMPLETION {
        if let Some(task_id) = item.source["task_id"].as_str() {
            return crate::delivery_currentness::launch_refusal_superseded_conn(c, task_id);
        }
    }
    Ok(false)
}

/// The families whose legacy notices group (a) adopts and settles.
const GROUP_A_FAMILIES: &[&str] = &[
    WORKER_COMPLETION,
    CONSULT_COMPLETION,
    CAMPAIGN_NOTICE,
    crate::awaited_work::delivery::AWAITED_WORK_RESULT,
];

/// The body of a legacy host prompt payload: its text parts, without the
/// `<system-reminder>` envelope the legacy producer wrapped around each, since
/// the inbox wraps every item itself.
pub fn legacy_payload_text(payload_json: &str) -> String {
    let payload: Value = serde_json::from_str(payload_json).unwrap_or(Value::Null);
    payload["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .map(|text| {
            text.strip_prefix("<system-reminder>\n")
                .and_then(|inner| inner.strip_suffix("\n</system-reminder>"))
                .unwrap_or(text)
                .to_owned()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The render facts of a legacy completion payload: everything but its text
/// parts, which become the notice's `text` slot.
fn completion_slots(payload_json: &str) -> Map<String, Value> {
    let mut payload = serde_json::from_str::<Value>(payload_json).unwrap_or(Value::Null);
    let mut slots = Map::new();
    if let Some(object) = payload.as_object_mut() {
        object.remove("parts");
        object.remove("composed_text");
        slots.insert("payload".into(), Value::Object(object.clone()));
    }
    slots
}

/// What one adoption pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AdoptionReport {
    /// Legacy notices that became an item.
    pub adopted: usize,
    /// Legacy notices left undelivered because their recipient could not be
    /// resolved. Boot adoption may summarize these without a per-notice alarm.
    pub unresolved: usize,
    /// Legacy rows retired without becoming an item (finished work
    /// superseded so no later step reads it again).
    pub retired: usize,
}

/// Adopt every unsettled legacy worker completion notice. Its unit is one
/// intent, `notify-{task_id}-r{run}` (or the older `notify-{task_id}`), and
/// it becomes exactly one item: a rerun finds the item by its
/// `legacy_effect_id` and adopts nothing.
///
/// Every unsettled status means the notice may already be in a host's
/// custody (`sent_pending` after a dispatch, `outcome_unknown`, a Pi
/// `not_sent` awaiting its own redrive), so the item is `unconfirmed`: never
/// pushed by the inbox, readable by the head, and settled by
/// [`reconcile_adopted_tx`] when the legacy intent settles. The intent stays
/// with the effect path, which keeps redriving it.
fn adopt_worker_completions_tx(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<AdoptionReport> {
    let rows = tx
        .prepare(
            "SELECT e.effect_id, e.task_id, COALESCE(e.target_session,''), e.payload_json,
                    COALESCE(t.started_at, t.time_created)
             FROM effect_intent e JOIN manager_task t ON t.background_task_id = e.task_id
             WHERE (e.effect_id = 'notify-' || e.task_id OR e.effect_id LIKE 'notify-' || e.task_id || '-r%')
               AND e.status IN ('sent_pending','outcome_unknown','not_sent','waiting_on_run')
               AND NOT EXISTS (SELECT 1 FROM inbox_item i WHERE i.legacy_effect_id = e.effect_id)
             ORDER BY e.created_at, e.effect_id",
        )?
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut report = AdoptionReport::default();
    for (effect_id, task_id, parent_session, payload_json, current_run) in rows {
        let run = effect_id
            .strip_prefix(&format!("notify-{task_id}-r"))
            .and_then(|run| run.parse::<i64>().ok())
            .unwrap_or(current_run);
        let notice = legacy_prompt_notice(
            WORKER_COMPLETION,
            WORKER_COMPLETION_TEMPLATE,
            format!("{WORKER_COMPLETION}:{task_id}:{run}"),
            &payload_json,
            format!("work(\"show\", id={task_id})"),
            worker_completion_source(&task_id, run),
        );
        let target = match resolve_worker_parent_tx(tx, &task_id, &parent_session)? {
            Ok(target) => target,
            Err(unresolved) => {
                tracing::warn!(
                    effect_id,
                    task_id,
                    reason = unresolved.as_str(),
                    "legacy worker completion left with the effect path: its parent has no inbox target"
                );
                alarm_tx(
                    tx,
                    &format!("{WORKER_COMPLETION}_adoption_{}", unresolved.as_str()),
                    None,
                    now,
                )?;
                report.unresolved += 1;
                continue;
            }
        };
        if let CoreNoticeOutcome::Inserted { item_id, .. } =
            insert_core_notice_tx(tx, &target, &notice, now)?
        {
            tx.execute(
                "UPDATE inbox_item SET state='unconfirmed', legacy_effect_id=?2, notice_state='unnamed'
                 WHERE item_id=?1 AND state='pending'",
                params![item_id, effect_id],
            )?;
            report.adopted += 1;
        }
    }
    Ok(report)
}

/// Adopt every unsettled legacy consult completion notice
/// (`notify-consult-{consult_id}`), as for worker completions.
fn adopt_consult_completions_tx(
    tx: &Transaction<'_>,
    now: i64,
) -> rusqlite::Result<AdoptionReport> {
    let rows = tx
        .prepare(
            "SELECT e.effect_id, e.task_id, COALESCE(e.target_session,''), e.payload_json
             FROM effect_intent e JOIN consult c ON c.consult_id = e.task_id
             WHERE e.effect_id = 'notify-consult-' || e.task_id
               AND NOT EXISTS (SELECT 1 FROM campaign WHERE campaign_id = e.task_id)
               AND e.status IN ('sent_pending','outcome_unknown','not_sent','waiting_on_run')
               AND NOT EXISTS (SELECT 1 FROM inbox_item i WHERE i.legacy_effect_id = e.effect_id)
             ORDER BY e.created_at, e.effect_id",
        )?
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut report = AdoptionReport::default();
    for (effect_id, consult_id, session, payload_json) in rows {
        let notice = consult_notice(&consult_id, "legacy", &payload_json);
        match insert_for_session_tx(tx, None, &session, &notice, now)? {
            CoreNoticeOutcome::Inserted { item_id, .. } => {
                tx.execute(
                    "UPDATE inbox_item SET state='unconfirmed', legacy_effect_id=?2, notice_state='unnamed'
                     WHERE item_id=?1 AND state='pending'",
                    params![item_id, effect_id],
                )?;
                report.adopted += 1;
            }
            CoreNoticeOutcome::Unresolved { .. } => report.unresolved += 1,
            CoreNoticeOutcome::Refused { .. } => {}
        }
    }
    Ok(report)
}

/// A consult's completion notice for its caller, from the payload the
/// consult terminal transaction built. `attempt` scopes the key: the phase
/// epoch the terminal transition moved to, or `legacy` for an adoption.
fn consult_notice(consult_id: &str, attempt: &str, payload_json: &str) -> CoreNotice {
    let payload = serde_json::from_str::<Value>(payload_json).unwrap_or(Value::Null);
    let path = payload["path"].as_str().map(str::to_owned);
    let mut source = json!({"consult_id": consult_id, "attempt": attempt});
    // The report is moved into place after this notice commits. Keep where it
    // belongs and where it waits, so a restart can finish an interrupted move.
    for field in ["path", "staged"] {
        if let Some(value) = payload[field].as_str() {
            source[field] = json!(value);
        }
    }
    if let Some(bytes) = payload["report_bytes"].as_u64() {
        source["report_bytes"] = json!(bytes);
    }
    legacy_prompt_notice(
        CONSULT_COMPLETION,
        CONSULT_COMPLETION_TEMPLATE,
        format!("{CONSULT_COMPLETION}:{consult_id}:{attempt}"),
        payload_json,
        match path {
            Some(path) => format!("the consult output at {path}"),
            None => format!("the consult record {consult_id}"),
        },
        source,
    )
}

/// Insert a consult's completion notice in its terminal transaction.
pub(crate) fn insert_consult_completion_tx(
    tx: &Transaction<'_>,
    consult_id: &str,
    attempt: &str,
    caller_session: Option<&str>,
    payload_json: &str,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    let notice = consult_notice(consult_id, attempt, payload_json);
    let session = caller_session.unwrap_or("");
    let target = resolve_consult_notice_target_tx(tx, consult_id, session)?;
    insert_for_resolved_session_tx(tx, target, session, &notice, now)
}

/// The delivery state of a consult's newest caller notice: its inbox item's
/// state (`retired:<reason>` for a retired one), or for a consult that ended
/// before notices moved to the inbox, its legacy notice intent's status, or
/// `no_longer_retained` when the retention prune removed that row. `None`
/// when no notice exists.
pub(crate) fn consult_notice_status(
    c: &rusqlite::Connection,
    consult_id: &str,
    no_longer_retained: &str,
) -> rusqlite::Result<Option<String>> {
    let item: Option<(String, Option<String>)> = c
        .query_row(
            "SELECT state, retired_reason FROM inbox_item
             WHERE principal='core' AND delegated_source=?1
               AND json_extract(source_json,'$.consult_id')=?2
             ORDER BY insert_seq DESC LIMIT 1",
            params![CONSULT_COMPLETION, consult_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((state, reason)) = item {
        return Ok(Some(match reason {
            Some(reason) if state == "retired" => format!("retired:{reason}"),
            _ => state,
        }));
    }
    let legacy_id = format!("notify-consult-{consult_id}");
    let live: Option<String> = c
        .query_row(
            "SELECT status FROM effect_intent WHERE effect_id=?1",
            [&legacy_id],
            |row| row.get(0),
        )
        .optional()?;
    if live.is_some() {
        return Ok(live);
    }
    let pruned: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM effect_intent_tombstone WHERE effect_id=?1)",
        [&legacy_id],
        |row| row.get(0),
    )?;
    Ok(pruned.then(|| no_longer_retained.to_owned()))
}

/// A campaign's notice for its caller. The unit is the notice id the
/// campaign producer names (`notify-approval-{campaign}-r{revision}`, the
/// report publication's `notify-consult-{campaign}` and its restoration, or a
/// spec refire's correction), so each is its own item.
pub fn campaign_notice(campaign_id: &str, notice_id: &str, payload_json: &str) -> CoreNotice {
    legacy_prompt_notice(
        CAMPAIGN_NOTICE,
        CAMPAIGN_NOTICE_TEMPLATE,
        format!("{CAMPAIGN_NOTICE}:{notice_id}"),
        payload_json,
        format!("campaign {campaign_id}'s report and asks"),
        json!({"campaign_id": campaign_id, "notice_id": notice_id}),
    )
}

/// Insert a campaign notice described by `notify` in the campaign's own
/// transaction.
pub(crate) fn insert_campaign_notice_tx(
    tx: &Transaction<'_>,
    campaign_id: &str,
    notify: &prefrontal_core::consult::TerminalNotifyIntent,
    now: i64,
) -> rusqlite::Result<CoreNoticeOutcome> {
    let notice = campaign_notice(campaign_id, &notify.effect_id, &notify.payload_json);
    let session = notify.target_session.as_deref().unwrap_or("");
    let target = resolve_consult_notice_target_tx(tx, campaign_id, session)?;
    insert_for_resolved_session_tx(tx, target, session, &notice, now)
}

/// Whether the campaign notice `notify` describes is already recorded with
/// the same content, for a producer's idempotent replay check. A notice whose
/// target session resolves to no inbox target was never inserted and never
/// would be, so it matches.
pub(crate) fn campaign_notice_matches_tx(
    tx: &Transaction<'_>,
    campaign_id: &str,
    notify: &prefrontal_core::consult::TerminalNotifyIntent,
) -> rusqlite::Result<bool> {
    let notice = campaign_notice(campaign_id, &notify.effect_id, &notify.payload_json);
    let target = match resolve_consult_notice_target_tx(
        tx,
        campaign_id,
        notify.target_session.as_deref().unwrap_or(""),
    )? {
        Ok(target) => target,
        Err(_) => return Ok(true),
    };
    let (kind, target_id) = super::target_parts(&target);
    let stored: Option<String> = tx
        .query_row(
            "SELECT notice_json FROM inbox_item WHERE principal='core' AND delegated_source='campaign_notice'
             AND target_kind=?1 AND target_id=?2 AND idempotency_key=?3
             ORDER BY insert_seq DESC LIMIT 1",
            params![kind, target_id, notice.idempotency_key],
            |row| row.get(0),
        )
        .optional()?;
    let expected = serde_json::to_value(bounded_notice(&notice).0).unwrap_or(Value::Null);
    Ok(stored
        .and_then(|stored| serde_json::from_str::<Value>(&stored).ok())
        .is_some_and(|stored| stored == expected))
}

/// Adopt every unsettled legacy campaign notice: approval asks and report
/// publications, by their notice ids.
fn adopt_campaign_notices_tx(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<AdoptionReport> {
    let rows = tx
        .prepare(
            "SELECT e.effect_id, c.campaign_id, COALESCE(e.target_session,''), e.payload_json
             FROM effect_intent e JOIN campaign c
               ON e.effect_id LIKE 'notify-approval-' || c.campaign_id || '-r%'
               OR (e.task_id = c.campaign_id AND e.effect_id LIKE 'notify-consult-' || c.campaign_id || '%')
             WHERE e.status IN ('sent_pending','outcome_unknown','not_sent','waiting_on_run')
               AND NOT EXISTS (SELECT 1 FROM inbox_item i WHERE i.legacy_effect_id = e.effect_id)
             ORDER BY e.created_at, e.effect_id",
        )?
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut report = AdoptionReport::default();
    for (effect_id, campaign_id, session, payload_json) in rows {
        let notice = campaign_notice(&campaign_id, &effect_id, &payload_json);
        match insert_for_session_tx(tx, None, &session, &notice, now)? {
            CoreNoticeOutcome::Inserted { item_id, .. } => {
                tx.execute(
                    "UPDATE inbox_item SET state='unconfirmed', legacy_effect_id=?2, notice_state='unnamed'
                     WHERE item_id=?1 AND state='pending'",
                    params![item_id, effect_id],
                )?;
                report.adopted += 1;
            }
            CoreNoticeOutcome::Unresolved { .. } => report.unresolved += 1,
            CoreNoticeOutcome::Refused { .. } => {}
        }
    }
    Ok(report)
}

/// How a legacy intent's current row settles the item adopted from it.
fn legacy_settlement(
    family: &str,
    status: Option<&str>,
    error_code: Option<&str>,
) -> attempt::AdoptionOutcome {
    use attempt::AdoptionOutcome::{Delivered, Other, RetiredWithoutPresentation};
    match (status, error_code) {
        (Some("completed"), _) => Delivered,
        // The effect path gave up without knowing whether the host saw it.
        (Some("terminal"), Some("undelivered_reconcile_exhausted")) => Other,
        // Retired, refused or suppressed: never presented.
        (Some("superseded" | "terminal"), _) => RetiredWithoutPresentation,
        // A migrated sidekick no longer has a direct sender to resend it.
        (Some("not_sent"), _) if family == crate::awaited_work::delivery::AWAITED_WORK_RESULT => {
            RetiredWithoutPresentation
        }
        // Still owned by the effect path, or outcome unknown, or pruned.
        _ => Other,
    }
}

/// Settle group (a) items adopted as `unconfirmed` from the current row of
/// their legacy intent: delivered → `landed` with notice state `named`, so
/// no notice line names it; retired without presentation → the guarded
/// return (`retired(target_terminal)` for a worker that cannot resume, else
/// `retired(replaced)` when a newer edition exists, else `pending` for one
/// inbox delivery); anything else → no change. It reads only current rows,
/// so it can run after any legacy writer, any number of times.
pub(crate) fn reconcile_adopted_tx(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<usize> {
    reconcile_adopted_selected_tx(tx, now, None)
}

fn reconcile_adopted_selected_tx(
    tx: &Transaction<'_>,
    now: i64,
    selected: Option<&str>,
) -> rusqlite::Result<usize> {
    let selection = if selected.is_some() {
        "AND i.item_id=?1"
    } else {
        "AND ?1 IS NULL"
    };
    let families = GROUP_A_FAMILIES
        .iter()
        .chain(super::adopt_b::GROUP_B_FAMILIES.iter())
        .chain([super::adopt_c::PEER_MESSAGE].iter())
        .chain(super::adopt_f::GROUP_F_FAMILIES.iter())
        .map(|family| format!("'{family}'"))
        .collect::<Vec<_>>()
        .join(",");
    let rows = tx
        .prepare(&format!(
            "SELECT i.item_id, e.status, e.error_code FROM inbox_item i
             LEFT JOIN effect_intent e ON e.effect_id = i.legacy_effect_id
             WHERE i.state='unconfirmed' AND i.legacy_effect_id IS NOT NULL AND i.attempt_id IS NULL
                AND i.family IN ({families}) {selection}
             ORDER BY i.insert_seq"
        ))?
        .query_map([selected], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut changed = 0;
    for (item_id, status, error_code) in rows {
        let Some(item) = load_item(tx, &item_id)? else {
            continue;
        };
        if item.state != ItemState::Unconfirmed {
            continue;
        }
        let outcome = if super::adopt_b::GROUP_B_FAMILIES.contains(&item.family.as_str()) {
            super::adopt_b::legacy_outcome(tx, &item)?
        } else {
            legacy_settlement(&item.family, status.as_deref(), error_code.as_deref())
        };
        match outcome {
            attempt::AdoptionOutcome::Delivered => {
                tx.execute(
                    "UPDATE inbox_item SET state='landed', landing_kind='body', notice_state='named',
                     notice_attempt_id=NULL, terminal_at_ms=?2 WHERE item_id=?1",
                    params![item_id, now],
                )?;
                super::adopt_b::settle_landed_conn(tx, &item_id, now)?;
                super::adopt_c::settle_landed_conn(tx, &item_id, now)?;
            }
            attempt::AdoptionOutcome::RetiredWithoutPresentation => {
                attempt::unsent(tx, &item, &ReturnCause::Unblocked, now)?;
            }
            attempt::AdoptionOutcome::Other => continue,
        }
        changed += 1;
    }
    Ok(changed)
}

impl AlfonsoCoreStore {
    /// Insert a core notice in a transaction of its own, for a producer that
    /// has no store transaction of its own to put it in.
    pub fn inbox_insert_core_notice(
        &self,
        target: &InboxTarget,
        notice: &CoreNotice,
        now: i64,
    ) -> Result<CoreNoticeOutcome, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let outcome = insert_core_notice_tx(&tx, target, notice, now)?;
            tx.commit()?;
            Ok(outcome)
        })
    }

    /// Insert a core notice for whoever lives in `session`, in a transaction
    /// of its own (see [`resolve_session_target_tx`]).
    pub fn inbox_insert_core_notice_for_session(
        &self,
        session: &str,
        notice: &CoreNotice,
        now: i64,
    ) -> Result<CoreNoticeOutcome, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let outcome = insert_for_session_tx(&tx, None, session, notice, now)?;
            tx.commit()?;
            Ok(outcome)
        })
    }

    /// Insert a core notice about consult `consult_id` for its caller, in a
    /// transaction of its own. The target resolves like the consult's
    /// completion notice: whoever lives in `session`, else the head that owns
    /// the consult when that session is gone (see
    /// [`resolve_consult_notice_target_tx`]).
    pub fn inbox_insert_consult_notice(
        &self,
        consult_id: &str,
        session: &str,
        notice: &CoreNotice,
        now: i64,
    ) -> Result<CoreNoticeOutcome, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let target = resolve_consult_notice_target_tx(&tx, consult_id, session)?;
            let outcome = insert_for_resolved_session_tx(&tx, target, session, notice, now)?;
            tx.commit()?;
            Ok(outcome)
        })
    }

    /// The facts (the legacy payload's fields other than its text) of the
    /// newest core notice of `family` whose source names `value` under `key`,
    /// for readers that took them from the legacy notice intent (a consult's
    /// output path, for example).
    pub fn inbox_notice_facts(
        &self,
        family: &str,
        key: &str,
        value: &str,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT json_extract(notice_json,'$.content.template.slots.payload') FROM inbox_item
                 WHERE principal='core' AND delegated_source=?1 AND json_extract(source_json,'$.' || ?2)=?3
                 ORDER BY insert_seq DESC LIMIT 1",
                params![family, key, value],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map(|facts| facts.flatten().and_then(|facts| serde_json::from_str(&facts).ok()))
        })
    }

    /// Whether a core producer already committed this notice, including notices
    /// whose bodies were later cleared. Producers use the durable key to recover
    /// an acknowledgement lost after the inbox accepted the notice.
    pub fn inbox_core_notice_recorded(
        &self,
        family: &str,
        idempotency_key: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                core_notice_key_sql!(family, "SELECT EXISTS(SELECT 1", ")"),
                params![family, idempotency_key],
                |row| row.get(0),
            )
        })
    }

    /// Module-start upgrade step for group (a): adopt the families' unsettled
    /// legacy notices, then settle what has already settled. Run before the
    /// inbox scheduler starts.
    pub fn inbox_adopt_group_a(&self, now: i64) -> Result<AdoptionReport, CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            let workers = adopt_worker_completions_tx(&tx, now)?;
            let consults = adopt_consult_completions_tx(&tx, now)?;
            let campaigns = adopt_campaign_notices_tx(&tx, now)?;
            let report = AdoptionReport {
                adopted: workers.adopted + consults.adopted + campaigns.adopted,
                unresolved: workers.unresolved + consults.unresolved + campaigns.unresolved,
                retired: 0,
            };
            reconcile_adopted_tx(&tx, now)?;
            tx.commit_input()?;
            Ok(report)
        })
    }

    /// Settle adopted group (a) items whose legacy intent settled since the
    /// last call. Returns how many items changed.
    pub fn inbox_reconcile_adopted_group_a(&self, now: i64) -> Result<usize, CoreStoreError> {
        let families = GROUP_A_FAMILIES
            .iter()
            .chain(super::adopt_b::GROUP_B_FAMILIES.iter())
            .chain([super::adopt_c::PEER_MESSAGE].iter())
            .chain(super::adopt_f::GROUP_F_FAMILIES.iter())
            .copied()
            .collect::<Vec<_>>();
        self.reconcile_adopted_items(
            "reconcile_adopted_a",
            &families,
            legacy_settlement,
            |tx, id, now| reconcile_adopted_selected_tx(tx, now, Some(id)),
            now,
        )
    }

    /// Test fixture: give every worker's parent session and every consult's
    /// caller session a live head agent, for rows recorded now and later in
    /// this store, unless the session already hosts one. Tests written against the legacy completion intent
    /// launched workers from bare session ids; an inbox completion notice
    /// needs a registered head there.
    #[cfg(any(test, feature = "test-support"))]
    pub fn register_inbox_test_heads_for_parents(&self) -> Result<(), CoreStoreError> {
        // Each fixture head gets its own project and name: a project has one
        // live head, and a name is claimed once per namespace.
        const HEAD: &str = "INSERT OR IGNORE INTO agent(agent_id,name,tag,role,project_id,
                residence_machine_id,residence_harness,residence_address_json,residence_epoch,
                residence_state,created_at_ms,updated_at_ms)
             SELECT 'head-'||{session},printf('Fixture head %d',(SELECT COALESCE(MAX(rowid),0)+1 FROM agent_identity_replica_agent)),'fixture','head','project-'||{session},(SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1),
                 'opencode',json_object('server','fixture','session',{session},'version',1),1,'live',1,1
             WHERE {session} IS NOT NULL AND {session}<>''
               AND NOT EXISTS (SELECT 1 FROM agent WHERE terminal_reason IS NULL
                 AND json_extract(residence_address_json,'$.session')={session})";
        self.with_board_write_for_test(|c| {
            c.execute(
                "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
                 VALUES('test-machine','local','local')",
                [],
            )?;
            let head = HEAD.replace("{session}", "NEW.parent_session_id");
            let caller = HEAD.replace("{session}", "NEW.caller_session");
            c.execute_batch(&format!(
                "CREATE TRIGGER IF NOT EXISTS inbox_test_parent_head AFTER INSERT ON manager_task
                 BEGIN {head}; END;
                 CREATE TRIGGER IF NOT EXISTS inbox_test_parent_head_update
                 AFTER UPDATE OF parent_session_id ON manager_task BEGIN {head}; END;
                 CREATE TRIGGER IF NOT EXISTS inbox_test_consult_caller_head AFTER INSERT ON consult
                 BEGIN {caller}; END;"
            ))?;
            let parents = c
                .prepare(
                    "SELECT DISTINCT parent_session_id FROM manager_task
                          UNION SELECT DISTINCT caller_session FROM consult",
                )?
                .query_map([], |row| row.get::<_, Option<String>>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for parent in parents.into_iter().flatten() {
                c.execute(&HEAD.replace("{session}", "?1"), [parent])?;
            }
            Ok(())
        })
    }

    /// Test fixture: register a live head agent whose residence session is
    /// `session`, so a worker launched from that session has an inbox parent.
    #[cfg(any(test, feature = "test-support"))]
    pub fn register_inbox_test_head(
        &self,
        agent_id: &str,
        harness: &str,
        session: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_board_write_for_test(|c| {
            // A session that already hosts a live agent keeps it: a second
            // agent would make the session ambiguous.
            let hosted: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent WHERE terminal_reason IS NULL
                 AND json_extract(residence_address_json,'$.session')=?1 AND agent_id<>?2)",
                params![session, agent_id],
                |row| row.get(0),
            )?;
            if hosted {
                return Ok(());
            }
            c.execute(
                "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
                 VALUES('test-machine','local','local')",
                [],
            )?;
            // The store's own local machine when it has one, so a store whose
            // machine row a fixture already named still takes the head.
            // `agent` is a view, which takes no upsert: update an existing
            // agent's residence, or insert a new head.
            let address = match harness {
                "pi" => json!({"v":1,"route":"pi_plugin","session":session,"registration_id":"fixture-registration",
                    "project_root":"/fixture","connection_epoch":1,"generation":7}),
                "opencode" => json!({"version":1,"server":"fixture","session":session}),
                _ => json!({"session":session}),
            }
            .to_string();
            let exists: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1)",
                [agent_id],
                |row| row.get(0),
            )?;
            if exists {
                c.execute(
                    "UPDATE agent SET residence_harness=?2,residence_address_json=?3 WHERE agent_id=?1",
                    params![agent_id, harness, address],
                )?;
                return Ok(());
            }
            c.execute(
                "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
                   residence_harness,residence_address_json,residence_epoch,residence_state,
                   created_at_ms,updated_at_ms)
                 VALUES(?1,printf('Fixture head %d',(SELECT COALESCE(MAX(rowid),0)+1 FROM agent_identity_replica_agent)),'fixture','head','project-'||?1,
                   COALESCE((SELECT machine_id FROM machine_binding WHERE binding_kind='local'
                     ORDER BY machine_id='test-machine' DESC LIMIT 1),'test-machine'),
                   ?2,?3,1,'live',1,1)",
                params![agent_id, harness, address],
            )?;
            Ok(())
        })
    }

    /// Test fixture: an agent mid-move, with no live residence, so core has
    /// nowhere to deliver its items.
    #[cfg(any(test, feature = "test-support"))]
    pub fn inbox_test_mark_not_live(&self, agent_id: &str) -> Result<(), CoreStoreError> {
        self.with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET residence_state='migrating' WHERE agent_id=?1",
                [agent_id],
            )?;
            Ok(())
        })
    }
}

pub(crate) const HAS_WORKER_WORK_SQL: &str = "SELECT EXISTS(SELECT 1 FROM inbox_item i
    INDEXED BY inbox_item_undelivered_state_idx
    WHERE i.target_kind='worker' AND i.state IN ('pending','in_flight','unconfirmed')
       AND (i.state IN ('pending','in_flight') OR EXISTS(
           SELECT 1 FROM inbox_attempt a WHERE a.attempt_id=i.attempt_id
             AND a.adapter='broca' AND a.phase='settled')))";

impl AlfonsoCoreStore {
    /// Whether any worker task has inbox items still to deliver or to follow:
    /// the module connects to Broca for its worker adapter only then.
    pub fn inbox_has_worker_work(&self) -> Result<bool, CoreStoreError> {
        self.with_inbox_reader("worker_exists", |c| {
            self.read_undelivered_inbox(HAS_WORKER_WORK_SQL, |sql| {
                c.prepare_cached(sql)?.query_row([], |row| row.get(0))
            })
        })
    }

    /// Runner placements with worker inbox items that need delivery or a receipt check.
    pub fn inbox_worker_placements(
        &self,
    ) -> Result<Vec<prefrontal_core::manager::substrate::WorkerPlacement>, CoreStoreError> {
        self.with_inbox_reader("worker_placements", |c| {
            let mut stmt = c.prepare_cached(
                "SELECT DISTINCT t.model_json,t.substrate
                FROM inbox_item i INDEXED BY inbox_item_undelivered_created_idx
                JOIN manager_task t ON t.background_task_id=i.target_id
                WHERE i.target_kind='worker' AND i.state IN ('pending','in_flight','unconfirmed')
                  AND (i.state IN ('pending','in_flight') OR EXISTS(
                      SELECT 1 FROM inbox_attempt a WHERE a.attempt_id=i.attempt_id
                         AND a.adapter='broca' AND a.phase='settled'))
                  AND coalesce(t.substrate,'broca') NOT IN ('opencode','pi')",
            )?;
            let mut placements = Vec::new();
            for row in stmt.query_map([], |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                ))
            })? {
                let (model, substrate) = row?;
                let placement = prefrontal_core::manager::substrate::WorkerPlacement::for_task(
                    model.as_deref(),
                    substrate.as_deref(),
                );
                if !placements.contains(&placement) {
                    placements.push(placement);
                }
            }
            Ok(placements)
        })
    }

    /// The source of the newest core notice of `family` posted to head
    /// `agent` whose source has `field` equal to `value`, whatever its state.
    /// A producer that posts once per change reads it to compare a new
    /// change with the last one it announced.
    pub fn inbox_latest_head_core_source(
        &self,
        family: &str,
        agent: &str,
        field: &str,
        value: &str,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_read(|c| {
            let source: Option<String> = c
                .prepare_cached(
                    "SELECT source_json FROM inbox_item
                      WHERE principal='core' AND delegated_source=?1
                        AND target_kind='head' AND target_id=?2
                        AND json_extract(source_json, '$.' || ?3) = ?4
                      ORDER BY insert_seq DESC LIMIT 1",
                )?
                .query_row(params![family, agent, field, value], |row| row.get(0))
                .optional()?;
            Ok(source.and_then(|source| serde_json::from_str(&source).ok()))
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
impl AlfonsoCoreStore {
    /// Test fixture: the newest core item of `family` whose source names
    /// `value` under `key` (for example a consult's `consult_id`).
    pub fn inbox_core_item_by_source(
        &self,
        family: &str,
        key: &str,
        value: &str,
    ) -> Result<Option<super::InboxItem>, CoreStoreError> {
        self.with_read(|c| {
            let id: Option<String> = c
                .query_row(
                    "SELECT item_id FROM inbox_item WHERE delegated_source=?1
                     AND json_extract(source_json, '$.' || ?2)=?3 ORDER BY insert_seq DESC LIMIT 1",
                    params![family, key, value],
                    |row| row.get(0),
                )
                .optional()?;
            id.map(|id| load_item(c, &id))
                .transpose()
                .map(Option::flatten)
        })
    }

    /// Test fixture: the core item of `family` posted under `idempotency_key`,
    /// whatever its target.
    pub fn inbox_core_item_by_key(
        &self,
        family: &str,
        idempotency_key: &str,
    ) -> Result<Option<super::InboxItem>, CoreStoreError> {
        self.with_read(|c| {
            let id: Option<String> = c
                .query_row(
                    core_notice_key_sql!(
                        family,
                        "SELECT item_id",
                        " ORDER BY insert_seq DESC LIMIT 1"
                    ),
                    params![family, idempotency_key],
                    |row| row.get(0),
                )
                .optional()?;
            id.map(|id| load_item(c, &id))
                .transpose()
                .map(Option::flatten)
        })
    }
}

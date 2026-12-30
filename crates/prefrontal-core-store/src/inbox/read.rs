//! Pull reads behind a head's own inbox tools: which items a head may list
//! and read, and the body view of a room fold. A head reading its own fixed
//! notice can cancel an unsent push. Reading its own waiting room digest
//! delivers the posts it shows; posts it leaves out still come with a digest.
//!
//! A head reads its own items and the items of every worker task in its
//! lineage: tasks it launched and tasks its workers launched, whatever
//! residence those tasks are bound to. Workers have no inbox tools, so the
//! head is the only reader of a worker's items.
//!
//! Lineage comes from the task's worker `session_scope` row: its `parent_ref`
//! is the scope ref of the head resolved from the task's parent session,
//! walking up through worker-launched workers
//! (`session_scope::resolve_worker_parent`). It is resolved when the scope
//! row is created; activation fills a `parent_ref` that is still null. A
//! head's scope ref belongs to that agent for life and is reused when the
//! head moves to a new session, so a worker launched before the head's last
//! host restart still names it. When a worker rebinds to a new session its
//! `parent_ref` is resolved again; if that names another head, the task
//! belongs to that head from then on, and if it names none, no head reads
//! the task's items. A task with no worker scope row falls back to its direct
//! parent: the live head whose current residence session is the task's
//! `parent_session_id`.

use cortexkit_role_agent_inbox::{post::Content, read::ItemState};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

use super::{attempt, decode, fold, load_item, FoldIdentity, FoldSnapshot, InboxItem, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// The worker tasks head `{agent}` may read, as a subquery template; the
/// caller substitutes the SQL parameter that holds the head's agent id. The
/// `parent_ref` branch seeks `session_scope`'s `(parent_ref, task_id)` index
/// (its rows are one per worker and head, kept as tombstones until retention
/// removes them); the fallback branch seeks `manager_task`'s
/// `parent_session_id` index and `session_scope`'s `task_id` index. Neither
/// branch filters on task state, so the set grows with every worker the head
/// has launched.
const READER_TASK_IDS: &str = "SELECT w.task_id FROM session_scope w
        WHERE w.kind='worker' AND w.task_id IS NOT NULL
          AND w.parent_ref=(SELECT h.scope_ref FROM session_scope h WHERE h.agent_id={agent})
     UNION
     SELECT t.background_task_id FROM manager_task t
        WHERE t.parent_session_id=(SELECT json_extract(residence_address_json,'$.session') FROM agent
            WHERE agent_id={agent} AND terminal_reason IS NULL)
          AND NOT EXISTS(SELECT 1 FROM session_scope s WHERE s.task_id=t.background_task_id)";

fn reader_task_ids(agent_parameter: &str) -> String {
    READER_TASK_IDS.replace("{agent}", agent_parameter)
}

/// The items head `?1` may list, from its own target and from every worker
/// task it may read: `pending`, `in_flight`, `unconfirmed`, and
/// `landed(summary)` not yet read. Split the disjoint target kinds so both
/// arms seek the partial index instead of walking each target's history.
pub fn inbox_listable_items_sql() -> &'static str {
    static SQL: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    SQL.get_or_init(|| {
        let listable = "(state IN ('pending','in_flight','unconfirmed')
                        OR (state='landed' AND landing_kind='summary' AND read_at_ms IS NULL))";
        format!(
            "SELECT item_id FROM inbox_item INDEXED BY inbox_item_listable_target_idx
             WHERE target_kind='head' AND target_id=?1 AND {listable}
             UNION ALL
             SELECT item_id FROM inbox_item INDEXED BY inbox_item_listable_target_idx
             WHERE target_kind='worker' AND target_id IN ({}) AND {listable}",
            reader_task_ids("?1")
        )
    })
}

/// A point membership check for one worker task. Both branches seek the task
/// first, so retained lineage size does not affect a single-item read. The
/// direct-parent fallback is available only when no worker scope exists: a
/// scope now owned by another head takes precedence over the old parent row.
const READER_OWNS_TASK: &str = "(EXISTS (SELECT 1 FROM session_scope w INDEXED BY session_scope_task_idx
             WHERE w.task_id={task} AND w.kind='worker'
               AND w.parent_ref=(SELECT h.scope_ref FROM session_scope h INDEXED BY session_scope_agent_idx
                   WHERE h.agent_id={agent}))
          OR EXISTS (SELECT 1 FROM manager_task t INDEXED BY sqlite_autoindex_manager_task_1
             WHERE t.background_task_id={task}
               AND t.parent_session_id=(SELECT json_extract(residence_address_json,'$.session') FROM agent
                   WHERE agent_id={agent} AND terminal_reason IS NULL)
               AND NOT EXISTS(SELECT 1 FROM session_scope s INDEXED BY session_scope_task_idx
                   WHERE s.task_id=t.background_task_id)))";

fn reader_owns_task(agent_parameter: &str, task_parameter: &str) -> String {
    READER_OWNS_TASK
        .replace("{agent}", agent_parameter)
        .replace("{task}", task_parameter)
}

/// Whether head `?1` may read worker task `?2`.
pub(crate) fn reads_task_sql() -> &'static str {
    static SQL: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    SQL.get_or_init(|| format!("SELECT {}", reader_owns_task("?1", "?2")))
}

/// Whether item `?1` targets head `?2` or a worker task that head may read.
/// The read's `read_at_ms` write repeats this predicate in its own statement.
pub(crate) fn owned_by_reader() -> String {
    format!(
        "((target_kind='head' AND target_id=?2)
         OR (target_kind='worker' AND {}))",
        reader_owns_task("?2", "inbox_item.target_id")
    )
}

/// One list entry: the item's row and whether DND holds it now.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InboxListEntry {
    pub item: InboxItem,
    /// The item targets the head, is `pending`, is not DND-exempt, and a DND
    /// layer applies to the head.
    pub held: bool,
}

/// Every listable item of a head's own target and of the worker tasks it may
/// read, in insert order.
#[derive(Clone, Debug, PartialEq)]
pub struct InboxListing {
    pub entries: Vec<InboxListEntry>,
}

/// The posts a read shows for a room-fold item. `further_unread` counts the
/// unread posts beyond the bound; it is zero for an attempt's snapshot,
/// which is the item's whole body.
#[derive(Clone, Debug, PartialEq)]
pub struct InboxFoldView {
    pub snapshot: FoldSnapshot,
    pub further_unread: usize,
    /// The empty fold's post is already covered by an active delivery attempt.
    pub bundled_for_delivery: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub enum InboxReadOutcome {
    /// No item with this id targets the reader or a worker task it parents.
    /// Another agent's item is reported the same way as a missing one.
    NotFound,
    /// A user DND layer applies to the head and holds this item, so its body
    /// is not readable by pull. Nothing was written.
    HeldByUserDnd,
    /// The item, with `read_at_ms` set (the first read's time is kept).
    Read {
        item: InboxItem,
        fold: Option<InboxFoldView>,
    },
}

/// A pending item held for this head. Its workers' items are never held.
fn held(item: &InboxItem, agent_id: &str, dnd: super::DndHold) -> bool {
    matches!(&item.target, InboxTarget::Head(id) if id == agent_id)
        && item.state == ItemState::Pending
        && !item.passes_dnd(dnd)
}

fn fold_identity(item: &InboxItem) -> Option<FoldIdentity> {
    item.source
        .get("room_fold")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

/// A room digest settles by the posts it showed, not by its item having been
/// read. A parent's inspection also does not stand in for delivery to a worker.
pub(super) fn read_satisfies_delivery(item: &InboxItem) -> bool {
    matches!(item.target, InboxTarget::Head(_))
        && item.read_at_ms.is_some()
        && !item.body_cleared
        && fold_identity(item).is_none()
}

pub(super) fn retire_read(
    tx: &Transaction<'_>,
    item: &InboxItem,
    now: i64,
) -> rusqlite::Result<()> {
    let read_at = item.read_at_ms.unwrap_or(now);
    if let InboxTarget::Head(agent) = &item.target {
        if item.family == super::adopt_c::PEER_MESSAGE {
            let ids = item.source["message_ids"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(serde_json::Value::as_str);
            super::adopt_c::settle_pulled_peer_deliveries(tx, agent, ids, read_at)?;
        }
    }
    // Close the awaited-work row's link to its pending notice: the head has
    // the result, but there is no push receipt to record.
    crate::awaited_work::delivery::landed(tx, item, read_at)?;
    attempt::retire(tx, item, "withdrawn", now)
}

fn retire_unsent_read(tx: &Transaction<'_>, item: &InboxItem, now: i64) -> rusqlite::Result<bool> {
    if !read_satisfies_delivery(item) {
        return Ok(false);
    }
    match (&item.state, item.attempt_id.as_deref()) {
        (ItemState::Pending, _) => retire_read(tx, item, now)?,
        (ItemState::InFlight, Some(id))
            if attempt::get_attempt(tx, id)?.is_some_and(|attempt| {
                matches!(
                    attempt.phase,
                    attempt::AttemptPhase::Claimed | attempt::AttemptPhase::Ready
                )
            }) =>
        {
            retire_read(tx, item, now)?;
            // Frozen bytes may still contain this notice. Reclaim and render
            // the unread siblings instead of sending that payload.
            attempt::abandon(tx, id, now)?;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// The body view of a room-fold item. An item that carries an attempt id
/// (`in_flight`, `unconfirmed`, landed) shows that attempt's snapshot. An
/// item without one (never claimed, or returned to `pending`) shows the
/// fold's available posts at read time, within the snapshot bound, and
/// counts the rest.
fn fold_view(tx: &Transaction<'_>, item: &InboxItem) -> rusqlite::Result<Option<InboxFoldView>> {
    let Some(identity) = fold_identity(item) else {
        return Ok(None);
    };
    if let Some(attempt_id) = &item.attempt_id {
        let stored: Option<String> = tx
            .query_row(
                "SELECT fold_snapshot_json FROM inbox_attempt_member WHERE attempt_id=?1 AND item_id=?2",
                params![attempt_id, item.item_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        // An attempt row past its retention has no snapshot left; the item
        // then reads with no posts rather than with posts it never carried.
        let snapshot = match stored {
            Some(stored) => decode(stored)?,
            None => FoldSnapshot {
                item_id: item.item_id.clone(),
                fold: identity,
                room_title: None,
                posts: Vec::new(),
                omitted_from_seq: 0,
                omitted_through_seq: 0,
                omitted_to_everyone: Vec::new(),
                covered_from_seq: 0,
                covered_through_seq: 0,
            },
        };
        return Ok(Some(InboxFoldView {
            snapshot,
            further_unread: 0,
            bundled_for_delivery: false,
        }));
    }
    fold::read_unclaimed(tx, item, identity)
}

impl AlfonsoCoreStore {
    /// Whether `agent_id` is a live head: the agents the inbox delivers to
    /// as heads and the only ones its tools serve.
    pub fn inbox_is_live_head(&self, agent_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND {} AND terminal_reason IS NULL)",
                    super::HEAD_ROLE_SQL
                ),
                [agent_id],
                |r| r.get(0),
            )
        })
    }

    /// Everything head `agent_id` may list at `now`, read in one snapshot.
    /// The caller has already resolved `agent_id` as the live head behind
    /// its attested route.
    pub fn inbox_listing(&self, agent_id: &str, now: i64) -> Result<InboxListing, CoreStoreError> {
        // Do not open a snapshot against stale rows and then see the marker
        // become current after the first refresh commits on the writer.
        let mail_assignments_current = self.mail_assignments_are_current();
        self.with_read(|c| {
            let dnd = super::claim::dnd_hold_for(
                c,
                &InboxTarget::Head(agent_id.into()),
                Some(now),
                true,
            )?;
            let listable =
                crate::startup_indexes::LISTABLE_INBOX.sql(c, inbox_listable_items_sql())?;
            let ids = c
                .prepare_cached(&listable)?
                .query_map([agent_id], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut entries = Vec::new();
            for item_id in ids {
                if let Some(item) = load_item(c, &item_id)? {
                    if !crate::mail_notice::check_item(
                        c,
                        &item,
                        mail_assignments_current && self.mail_assignments_are_current(),
                        now,
                        None,
                    )? {
                        continue;
                    }
                    let held = held(&item, agent_id, dnd);
                    entries.push(InboxListEntry { item, held });
                }
            }
            entries.sort_by_key(|entry| entry.item.insert_seq);
            Ok(InboxListing { entries })
        })
    }

    /// Whether head `agent_id` may read worker task `task_id`: the task was
    /// launched in the head's lineage. Any other id, including a missing
    /// task, is not.
    pub fn inbox_reads_task(&self, agent_id: &str, task_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached(reads_task_sql())?
                .query_row(params![agent_id, task_id], |r| r.get(0))
        })
    }

    /// Reads one item for head `agent_id`. The item must target that head or
    /// a worker task it parents. While a user layer applies to the head, an
    /// item DND holds is refused and nothing is written; under the head's own
    /// layer alone every body is readable. A successful read sets
    /// `read_at_ms` once, in a statement that repeats the ownership check.
    /// A fixed-body notice read by its recipient is retired if not yet sent.
    pub fn inbox_read_item(
        &self,
        agent_id: &str,
        item_id: &str,
        now: i64,
    ) -> Result<InboxReadOutcome, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let owned: bool = tx.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE item_id=?1 AND {})",
                    owned_by_reader()
                ),
                params![item_id, agent_id],
                |r| r.get(0),
            )?;
            let Some(item) = owned
                .then(|| load_item(&tx, item_id))
                .transpose()?
                .flatten()
            else {
                return Ok(InboxReadOutcome::NotFound);
            };
            if !crate::mail_notice::check_item(
                &tx,
                &item,
                self.mail_assignments_are_current(),
                now,
                Some(&tx),
            )? {
                tx.commit()?;
                return Ok(InboxReadOutcome::NotFound);
            }
            let dnd = super::claim::dnd_hold_for(
                &tx,
                &InboxTarget::Head(agent_id.into()),
                Some(now),
                true,
            )?;
            if dnd != super::DndHold::AgentSelf && held(&item, agent_id, dnd) {
                return Ok(InboxReadOutcome::HeldByUserDnd);
            }
            let fold = fold_view(&tx, &item)?;
            tx.execute(
                &format!(
                    "UPDATE inbox_item SET read_at_ms=COALESCE(read_at_ms,?3)
                     WHERE item_id=?1 AND {}",
                    owned_by_reader()
                ),
                params![item_id, agent_id, now],
            )?;
            let mut item = item;
            item.read_at_ms.get_or_insert(now);
            if retire_unsent_read(&tx, &item, now)? {
                item = load_item(&tx, item_id)?.unwrap_or(item);
            } else if fold
                .as_ref()
                .is_some_and(|view| !view.snapshot.posts.is_empty())
            {
                if let Some(reason) = fold::settled_reason(&tx, &item)? {
                    attempt::retire(&tx, &item, reason, now)?;
                    item = load_item(&tx, item_id)?.unwrap_or(item);
                }
            }
            tx.commit()?;
            Ok(InboxReadOutcome::Read { item, fold })
        })
    }

    /// Record the addressee's observation after the inbox tool renders the
    /// question. A stale notice or one containing only an excerpt cannot vouch
    /// for the current question.
    pub fn record_rendered_inbox_ask_read(
        &self,
        view: &InboxItem,
        caller_session: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        if !matches!(
            view.family.as_str(),
            "ask_wake" | "parent_question_reminder"
        ) || !matches!(view.target, InboxTarget::Head(_))
            || view.source["permission_unanswerable"] == true
        {
            return Ok(());
        }
        let (Content::Text(body), Some(id), Some(revision), Some(framing)) = (
            &view.notice.content,
            view.source["key"].as_str(),
            view.source["revision"].as_i64(),
            view.source["framing_key"].as_str(),
        ) else {
            return Ok(());
        };
        self.with_board_input(|conn| {
            let Some(ask) = crate::ask::get_ask_conn(conn, id)? else {
                return Ok(());
            };
            if ask.parent_session_id.as_deref() != Some(caller_session)
                || ask.question.is_empty()
                || !body.text.contains(&ask.question)
            {
                return Ok(());
            }
            if framing == crate::ask_reminder_framing_key(&ask, revision) {
                crate::ask::record_ask_owner_seen_conn(
                    conn,
                    id,
                    caller_session,
                    now,
                    Some(revision),
                )?;
            }
            Ok(())
        })
    }
}

//! A worker's request to run one command outside its sandbox, put to the Fonso
//! (head) that started the worker before it reaches the person.
//!
//! The shell provider owns the sandbox and decides when to ask. Core records
//! the request, files a question in the head's inbox, and keeps the head's
//! answer for the shell provider to collect. The rows live here; admission,
//! wording and waiting live in `prefrontal_base::worker_escape`.

use cortexkit_role_agent_inbox::post::{check_notice_len, Attention, Content, Notice};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::json;

use crate::inbox::{item::insert_tx, InboxContext, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const NAMESPACE: &str = "worker_escape";
/// The head's inbox family for an open request.
pub const INBOX_FAMILY: &str = "worker_escape";
/// Request ids start with this, so `work(action="prompt", id=…)` can tell an
/// escape request from a worker or work item.
pub const ID_PREFIX: &str = "esc_";
/// Closed requests are kept this long so a late retry can still find its
/// answer. Keys withdrawn by a live worker scope are kept until that scope ends.
const CLOSED_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const KEY_WITHDRAWN: &str = "key_withdrawn";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EscapeState {
    Pending,
    Ran,
    Declined,
    Forward,
    Cancelled,
}

impl EscapeState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Ran => "ran",
            Self::Declined => "declined",
            Self::Forward => "forward",
            Self::Cancelled => "cancelled",
        }
    }

    fn parse(text: &str) -> rusqlite::Result<Self> {
        Ok(match text {
            "pending" => Self::Pending,
            "ran" => Self::Ran,
            "declined" => Self::Declined,
            "forward" => Self::Forward,
            "cancelled" => Self::Cancelled,
            _ => return Err(rusqlite::Error::InvalidQuery),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EscapeRequest {
    pub request_id: String,
    pub worker_scope_ref: String,
    pub request_key: String,
    pub task_id: Option<String>,
    pub head_agent_id: Option<String>,
    pub head_scope_ref: Option<String>,
    pub shell: String,
    pub command: String,
    pub folder: String,
    pub reason: String,
    pub tool_call_id: Option<String>,
    pub inbox_item_id: Option<String>,
    pub state: EscapeState,
    pub output: Option<String>,
    pub note: Option<String>,
    /// Why the request closed: `answered`, `no_head`, `too_large`,
    /// `question_refused`, `head_gone`, `task_ended`, `worker_cancelled` or `key_withdrawn`.
    pub resolution: Option<String>,
    pub created_at_ms: i64,
    pub resolved_at_ms: Option<i64>,
}

impl EscapeRequest {
    pub fn key_withdrawn(&self) -> bool {
        self.resolution.as_deref() == Some(KEY_WITHDRAWN)
    }
}

/// What the shell provider sent, already validated.
pub struct NewEscape<'a> {
    pub worker_scope_ref: &'a str,
    pub request_key: &'a str,
    pub shell: &'a str,
    pub command: &'a str,
    pub folder: &'a str,
    pub reason: &'a str,
    pub tool_call_id: Option<&'a str>,
}

/// The worker execution and the live head its question goes to.
pub struct EscapeHead<'a> {
    pub task_id: &'a str,
    pub head_agent_id: &'a str,
    pub head_scope_ref: &'a str,
}

const SELECT: &str = "SELECT request_id, worker_scope_ref, request_key, task_id, head_agent_id,
    head_scope_ref, shell, command, folder, reason, tool_call_id, inbox_item_id, state, output,
    note, resolution, created_at_ms, resolved_at_ms FROM worker_escape_request";

fn row_to_request(row: &rusqlite::Row<'_>) -> rusqlite::Result<EscapeRequest> {
    Ok(EscapeRequest {
        request_id: row.get(0)?,
        worker_scope_ref: row.get(1)?,
        request_key: row.get(2)?,
        task_id: row.get(3)?,
        head_agent_id: row.get(4)?,
        head_scope_ref: row.get(5)?,
        shell: row.get(6)?,
        command: row.get(7)?,
        folder: row.get(8)?,
        reason: row.get(9)?,
        tool_call_id: row.get(10)?,
        inbox_item_id: row.get(11)?,
        state: EscapeState::parse(&row.get::<_, String>(12)?)?,
        output: row.get(13)?,
        note: row.get(14)?,
        resolution: row.get(15)?,
        created_at_ms: row.get(16)?,
        resolved_at_ms: row.get(17)?,
    })
}

fn by_id(c: &Connection, id: &str) -> rusqlite::Result<Option<EscapeRequest>> {
    c.prepare_cached(&format!("{SELECT} WHERE request_id=?1"))?
        .query_row([id], row_to_request)
        .optional()
}

fn by_key(c: &Connection, scope_ref: &str, key: &str) -> rusqlite::Result<Option<EscapeRequest>> {
    c.prepare_cached(&format!(
        "{SELECT} WHERE worker_scope_ref=?1 AND request_key=?2"
    ))?
    .query_row(params![scope_ref, key], row_to_request)
    .optional()
}

/// The head's inbox namespace for one request. Each request has its own
/// delegated source, so one request's question can never replace another's.
fn inbox_context(request_id: &str) -> InboxContext {
    InboxContext::namespaced(
        "core",
        INBOX_FAMILY,
        &format!("{INBOX_FAMILY}:{request_id}"),
        Attention::Wake,
        true,
    )
    .with_source(json!({"request_id": request_id}), false)
}

/// Retire the head's question once its request has closed. An item an agent
/// move is carrying or already handed off stays as it is: the move owns it.
pub(crate) fn cancel_for_task_conn(
    conn: &Connection,
    task_id: &str,
    resolution: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    let items = conn
        .prepare(
            "SELECT inbox_item_id FROM worker_escape_request WHERE task_id=?1 AND state='pending'",
        )?
        .query_map([task_id], |row| row.get::<_, Option<String>>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let cancelled = conn.execute(
        "UPDATE worker_escape_request SET state='cancelled', resolution=?2, resolved_at_ms=?3
         WHERE task_id=?1 AND state='pending'",
        params![task_id, resolution, now],
    )?;
    for item in items {
        withdraw_question(conn, item.as_deref(), now)?;
    }
    Ok(cancelled)
}

fn withdraw_question(c: &Connection, item_id: Option<&str>, now: i64) -> rusqlite::Result<()> {
    let Some(item_id) = item_id else {
        return Ok(());
    };
    if crate::agent_move::protected_item(c, item_id)? || crate::agent_move::kept_item(c, item_id)? {
        return Ok(());
    }
    c.execute(
        "UPDATE inbox_item SET state='retired', retired_reason='withdrawn', terminal_at_ms=?2
          WHERE item_id=?1 AND state='pending'",
        params![item_id, now],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn insert(
    tx: &Connection,
    id: &str,
    new: &NewEscape<'_>,
    head: Option<&EscapeHead<'_>>,
    state: EscapeState,
    resolution: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    tx.execute(
        "INSERT INTO worker_escape_request(request_id, worker_scope_ref, request_key, task_id,
           head_agent_id, head_scope_ref, shell, command, folder, reason, tool_call_id, state,
           resolution, created_at_ms, resolved_at_ms)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)",
        params![
            id,
            new.worker_scope_ref,
            new.request_key,
            head.map(|head| head.task_id),
            head.map(|head| head.head_agent_id),
            head.map(|head| head.head_scope_ref),
            new.shell,
            new.command,
            new.folder,
            new.reason,
            new.tool_call_id,
            state.as_str(),
            resolution,
            now,
            (state != EscapeState::Pending).then_some(now),
        ],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn worker_escape(&self, request_id: &str) -> Result<Option<EscapeRequest>, CoreStoreError> {
        self.with_read(|c| by_id(c, request_id))
    }

    pub fn worker_escape_by_key(
        &self,
        worker_scope_ref: &str,
        request_key: &str,
    ) -> Result<Option<EscapeRequest>, CoreStoreError> {
        self.with_read(|c| by_key(c, worker_scope_ref, request_key))
    }

    /// Record a request, or return the one already recorded under the same
    /// worker scope and request key. With a head, the request is pending and
    /// its question is filed in the head's inbox in the same transaction;
    /// `question` renders that text from the new request id. Without a head,
    /// or when the question does not fit in one inbox notice, the request is
    /// recorded as `forward` and nothing reaches any inbox.
    pub fn worker_escape_record(
        &self,
        new: &NewEscape<'_>,
        head: Option<&EscapeHead<'_>>,
        question: impl FnOnce(&str) -> String,
        now: i64,
    ) -> Result<EscapeRequest, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if let Some(existing) = by_key(&tx, new.worker_scope_ref, new.request_key)? {
                return Ok(existing);
            }
            tx.execute(
                "DELETE FROM worker_escape_request WHERE state!='pending' AND resolved_at_ms<?1
                   AND (resolution IS NOT ?2 OR NOT EXISTS (
                     SELECT 1 FROM session_scope
                      WHERE scope_ref=worker_escape_request.worker_scope_ref AND removed_at IS NULL
                   ))",
                params![now - CLOSED_RETENTION_MS, KEY_WITHDRAWN],
            )?;
            let id = crate::mint_id(&tx, ID_PREFIX.trim_end_matches('_'))?;
            let Some(head) = head else {
                insert(&tx, &id, new, None, EscapeState::Forward, Some("no_head"), now)?;
                let row = by_id(&tx, &id)?.expect("inserted escape request");
                tx.commit()?;
                return Ok(row);
            };
            let notice = Notice::new(id.clone(), Content::text(question(&id)), Attention::Wake)
                .with_replace_key(format!("{INBOX_FAMILY}:{id}"));
            // The head must see the whole command to run it, so a request too
            // large for one notice goes to the person instead of being cut.
            if check_notice_len(&notice).is_err() {
                insert(&tx, &id, new, Some(head), EscapeState::Forward, Some("too_large"), now)?;
                let row = by_id(&tx, &id)?.expect("inserted escape request");
                tx.commit()?;
                return Ok(row);
            }
            insert(&tx, &id, new, Some(head), EscapeState::Pending, None, now)?;
            let target = InboxTarget::Head(head.head_agent_id.to_owned());
            match insert_tx(&tx, &inbox_context(&id), &target, &notice, &[], now)? {
                Ok(reply) => {
                    tx.execute(
                        "UPDATE worker_escape_request SET inbox_item_id=?2 WHERE request_id=?1",
                        params![id, reply.item_id],
                    )?;
                }
                Err(refusal) => {
                    tracing::warn!(request_id = %id, code = %refusal.code.as_str(), "the head's inbox refused a worker escape question; forwarding it");
                    tx.execute(
                        "UPDATE worker_escape_request SET state='forward', resolution='question_refused',
                           resolved_at_ms=?2 WHERE request_id=?1",
                        params![id, now],
                    )?;
                }
            }
            let row = by_id(&tx, &id)?.expect("inserted escape request");
            tx.commit()?;
            Ok(row)
        })
    }

    /// Withdraw a key in the same transaction that checks for a request, so a
    /// concurrent registration either finds the withdrawal or is cancelled here.
    /// A request with a decision keeps its answer.
    pub fn worker_escape_cancel_by_key(
        &self,
        worker_scope_ref: &str,
        request_key: &str,
        now: i64,
    ) -> Result<EscapeRequest, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let id = match by_key(&tx, worker_scope_ref, request_key)? {
                Some(row) => {
                    if row.key_withdrawn()
                        || !matches!(row.state, EscapeState::Pending | EscapeState::Cancelled)
                    {
                        return Ok(row);
                    }
                    tx.execute(
                        "UPDATE worker_escape_request SET state='cancelled', resolution=?2,
                           resolved_at_ms=?3 WHERE request_id=?1",
                        params![row.request_id, KEY_WITHDRAWN, now],
                    )?;
                    withdraw_question(&tx, row.inbox_item_id.as_deref(), now)?;
                    row.request_id
                }
                None => {
                    let id = crate::mint_id(&tx, ID_PREFIX.trim_end_matches('_'))?;
                    // Shell and the empty text fields only satisfy the schema;
                    // an unseen key has no command or head to record.
                    tx.execute(
                        "INSERT INTO worker_escape_request(request_id, worker_scope_ref, request_key,
                           shell, command, folder, reason, state, resolution, created_at_ms, resolved_at_ms)
                         VALUES(?1,?2,?3,'bash','','','','cancelled',?4,?5,?5)",
                        params![id, worker_scope_ref, request_key, KEY_WITHDRAWN, now],
                    )?;
                    id
                }
            };
            let row = by_id(&tx, &id)?.expect("withdrawn escape key");
            tx.commit()?;
            Ok(row)
        })
    }

    /// Close a pending request and withdraw the head's question. A request
    /// that already closed keeps its first outcome. Returns whether this call
    /// closed it and the row as it is afterwards, or `None` for an unknown id.
    pub fn worker_escape_resolve(
        &self,
        request_id: &str,
        state: EscapeState,
        text: Option<&str>,
        resolution: &str,
        now: i64,
    ) -> Result<Option<(bool, EscapeRequest)>, CoreStoreError> {
        debug_assert!(state != EscapeState::Pending);
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let (output, note) = match state {
                EscapeState::Ran => (text, None),
                EscapeState::Declined => (None, text),
                _ => (None, None),
            };
            let closed = tx.execute(
                "UPDATE worker_escape_request SET state=?2, output=?3, note=?4, resolution=?5,
                   resolved_at_ms=?6 WHERE request_id=?1 AND state='pending'",
                params![request_id, state.as_str(), output, note, resolution, now],
            )? == 1;
            let row = by_id(&tx, request_id)?;
            if let Some(row) = row.as_ref().filter(|row| row.state != EscapeState::Pending) {
                withdraw_question(&tx, row.inbox_item_id.as_deref(), now)?;
            }
            tx.commit()?;
            Ok(row.map(|row| (closed, row)))
        })
    }

    /// Cancel every pending request of a worker execution that ended, and
    /// withdraw their questions. Returns how many were cancelled.
    pub fn worker_escape_cancel_for_task(
        &self,
        task_id: &str,
        resolution: &str,
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let cancelled = cancel_for_task_conn(&tx, task_id, resolution, now)?;
            tx.commit()?;
            Ok(cancelled)
        })
    }

    /// Withdraw the question of a request that closed without passing through
    /// [`Self::worker_escape_resolve`]: the schema trigger that forwards a
    /// request when its head's scope ends leaves inbox rows alone.
    pub fn worker_escape_withdraw_closed(
        &self,
        request_id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if let Some(row) = by_id(&tx, request_id)? {
                if row.state != EscapeState::Pending {
                    withdraw_question(&tx, row.inbox_item_id.as_deref(), now)?;
                }
            }
            tx.commit()?;
            Ok(())
        })
    }

    /// Whether `agent_id` is a live head whose residence is this computer and
    /// whose inbox delivers now: not retired, not held or archived elsewhere,
    /// and not under a move hold (the person's Sleep, a restart window or a move).
    pub fn worker_escape_head_live(
        &self,
        agent_id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND {} AND terminal_reason IS NULL
                        AND residence_state='live'
                        AND residence_machine_id IN (SELECT machine_id FROM machine_binding WHERE binding_kind='local'))
                      AND NOT EXISTS(SELECT 1 FROM entorhinal_residence claim WHERE claim.agent_id=?1
                        AND claim.status IN ('held_elsewhere','archived'))
                      AND NOT EXISTS(SELECT 1 FROM inbox_dnd_layer WHERE layer='move_hold' AND agent_id=?1
                        AND (until_ms IS NULL OR until_ms>?2))",
                    crate::inbox::HEAD_ROLE_SQL
                ),
                params![agent_id, now],
                |row| row.get(0),
            )
        })
    }

    /// Whether the worker execution is gone or finished, by the same rule that
    /// stops worker notices about a finished execution from reaching its head.
    pub fn worker_escape_task_ended(&self, task_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1)
                   OR EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1
                     AND (COALESCE(task_state,status_snapshot) IN ('completed','error','cancelled','timeout','interrupt')
                          OR finalized_at IS NOT NULL OR recovery_state='terminal'))
                   OR EXISTS(SELECT 1 FROM work_item_executions WHERE background_task_id=?1
                     AND adoption_state IS NULL AND terminal_state IS NOT NULL)",
                [task_id],
                |row| row.get(0),
            )
        })
    }

    /// Observe commits that can change a waiting request's answer: the request
    /// itself, its worker execution, and the scope, residence and holds of its head.
    pub fn subscribe_worker_escape_changes(&self) -> crate::change_feed::ChangeSubscription {
        self.change_feed().subscribe(Some(WAIT_INPUTS))
    }
}

/// Tables whose commits wake a waiting request. Each is observed by the
/// change feed (see `change_journal::feed_observed_tables`).
pub const WAIT_INPUTS: &[&str] = &[
    "worker_escape_request",
    "manager_task",
    "work_item_executions",
    "session_scope",
    "agent",
    "agent_residence",
    "agent_identity_replica_agent",
    "entorhinal_residence",
    "inbox_dnd_layer",
];

//! Session scopes: the durable record of the subc scope each session
//! prefrontal-core owns is registered under. A scope is the daemon's record of
//! one session, its owner and its agent; providers read it from the stamp on
//! routes opened under it.
//!
//! The scope set core sends with `scope.sync` is read from this table, never
//! held only in memory. Each row is one scope ref, bound for life to one
//! subject: a registry agent (a head), or a task or model-attempt session
//! (a worker). The row
//! keeps the ref's current `scope_epoch`, so a restart of core or of the daemon
//! re-sends exactly the epoch the daemon saw before.
//!
//! Epoch rules:
//! - a new subject gets a fresh random 128-bit ref at epoch 1;
//! - the epoch rises by one when the ref is reused for a new session: the
//!   subject's harness session changed, or the subject became live again
//!   after its scope was removed;
//! - a worker's epoch also rises when its checkout moves to another folder (a
//!   pool slot adopted at start), because the daemon fixes a scope's folder
//!   per epoch;
//! - a removal keeps the row and its epoch (`removed_at` set) and is committed
//!   before any sync leaves it out, because the daemon forgets tombstones when
//!   it restarts and core must never send a removed epoch again.
//!
//! A worker's parent is stored as its head's ref only; the parent's epoch is
//! read from the head's row each time the set is derived, so after the head
//! moves the worker names the new epoch, and while the head's scope is removed
//! the worker has no parent. A completed or errored worker that nobody settles
//! loses its scope after an idle window (see [`IdleExpiry`]).
//!
//! Worker scopes are written in the same transaction as the task row they
//! follow: the launch insert, the session bind, the terminal transition and
//! the finalize latch. Head scopes follow the agent registry: the Pi plugin
//! claim writes its head's scope in the claim's transaction, and
//! [`AlfonsoCoreStore::reconcile_session_scopes`], which the sync loop runs
//! before every sync, catches every other residence change (agent.create,
//! residence flips, releases, delete and merge) in one transaction of its own.

use rusqlite::{params, Connection, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub const NAMESPACE: &str = "session_scope";

// Generations usually track wall-clock milliseconds. Reserving ten minutes of
// values amortizes the floor write and limits how far a restart jumps ahead.
const SCOPE_GENERATION_LEASE_MS: i64 = 10 * 60 * 1_000;

pub(crate) struct ScopeGenerationLease {
    last: i64,
    ceiling: i64,
}
prefrontal_core::held_bytes!(none: ScopeGenerationLease);

fn read_scope_generation_floor(conn: &Connection, owner: &str) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT generation FROM scope_generation_floor WHERE owner_module_id = ?1",
        [owner],
        |row| row.get(0),
    )
    .optional()
}

// Keep this list beside reconciliation, not beside individual writers. SQL
// triggers also cover replica replacement, cascades, repair and direct SQL.
// Only authorization inputs belong here; progress payloads and publication
// receipts must not turn a read-only pass back into a writer.
// Drive from live scope keys, not the wide unfinalized task history.
pub(crate) const SESSION_DEADLINE_SQL: &str = "SELECT MIN(deadline) FROM (
           SELECT MAX(COALESCE(t.completed_at,0),t.time_updated)+?1 AS deadline
              FROM session_scope s INDEXED BY session_scope_live_deadline_idx
              CROSS JOIN manager_task t ON t.background_task_id=s.task_id
             WHERE s.removed_at IS NULL AND t.task_state IN ('completed','error','interrupt') AND t.finalized_at IS NULL
           UNION ALL SELECT b.expires_at_ms FROM session_scope s INDEXED BY session_scope_live_deadline_idx
             JOIN sidekick_session_binding b ON b.scope_ref=s.scope_ref WHERE s.removed_at IS NULL
         )";

pub(crate) const OTHER_DEADLINE_SQL: &str =
    "SELECT MIN(expires_at_ms) FROM codemode_run_scope WHERE lifecycle='running' AND expires_at_ms>?1";

/// The registration staged for a live head scope, still bound to the session it
/// was staged for. [`AlfonsoCoreStore::pending_head_scope_registration`] and the
/// scope sync's batched token read share it.
pub(crate) fn read_pending_head_scope_registration(
    connection: &Connection,
    scope_ref: &str,
) -> rusqlite::Result<Option<HeadScopeRegistration>> {
    connection
        .prepare_cached(
            "SELECT r.scope_epoch,r.bind_proof_sha256,r.replace_live FROM head_scope_registration r
             JOIN session_scope s ON s.scope_ref=r.scope_ref
             WHERE r.scope_ref=?1 AND s.scope_epoch=r.previous_epoch AND s.bound_session=r.bound_session AND s.removed_at IS NULL",
        )?
        .query_row([scope_ref], |row| {
            Ok(HeadScopeRegistration {
                scope_epoch: crate::sql_int::get(row, 0)?,
                bind_proof_sha256: row.get(1)?,
                replace_live: row.get(2)?,
            })
        })
        .optional()
}

/// The bind-proof verifier stored for a live head scope at `scope_epoch`; `None`
/// for a worker scope, an ended scope or another epoch.
pub(crate) fn read_head_scope_bind_proof_sha256(
    connection: &Connection,
    scope_ref: &str,
    scope_epoch: u64,
) -> rusqlite::Result<Option<String>> {
    connection
        .prepare_cached(
            "SELECT bind_proof_sha256 FROM session_scope
             WHERE scope_ref = ?1 AND scope_epoch = ?2 AND kind = 'head' AND removed_at IS NULL",
        )?
        .query_row(
            params![scope_ref, crate::sql_int::bind(scope_epoch)?],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()
        .map(Option::flatten)
}

fn session_deadline(connection: &Connection, window: i64) -> rusqlite::Result<Option<i64>> {
    connection.query_row(SESSION_DEADLINE_SQL, [window], |r| r.get(0))
}

impl AlfonsoCoreStore {
    /// A cheap committed-input fence, not a publication generation. Call before
    /// derivation and compare again under the publication lock after external I/O.
    pub fn scope_input_revision(&self) -> Result<i64, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT revision FROM scope_input_revision WHERE singleton=1",
                [],
                |r| r.get(0),
            )
        })
    }

    pub fn scope_expiry_deadline(
        &self,
        idle_window_ms: i64,
        now: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|c| {
            let session = session_deadline(c, idle_window_ms)?;
            let other: Option<i64> = c.query_row(OTHER_DEADLINE_SQL, [now], |r| r.get(0))?;
            Ok(session
                .filter(|end| *end > now)
                .into_iter()
                .chain(other)
                .min())
        })
    }
}

mod attempt;
mod sidekick;
pub use sidekick::{NewSidekickScope, SidekickScopeBinding};

/// Task states after which a task runs nothing more until a follow-up revives it.
const TERMINAL_TASK_STATES_SQL: &str = "('completed','error','cancelled','interrupt')";

/// How long a finished worker that nobody settles keeps its scope.
///
/// A completed or errored worker keeps its scope while its delivery waits for
/// review, but not forever: once it has been terminal with no activity for
/// `window_ms`, its scope is removed. Activity is measured the way the
/// worktree cleanup measures it for the same unsettled work: the later of
/// `completed_at` and `time_updated`. A follow-up that revives the worker
/// brings the scope back at the next epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdleExpiry {
    pub now: i64,
    pub window_ms: i64,
}

/// A worker keeps its scope from launch until it is settled, rejected or
/// discarded (each latches `finalized_at`) or cancelled. A pending runner abort
/// can keep an existing scope for cleanup, but cannot open a worker scope.
/// A completed worker keeps its scope during review so a follow-up can revive it.
/// With `expiry`, a completed, errored or interrupted worker idle past the
/// window no longer keeps it. Writers that only follow one task row pass `None`; the
/// reconcile pass, which knows the window, applies it.
fn task_keeps_scope_sql(alias: &str, expiry: Option<IdleExpiry>) -> String {
    let idle = match expiry {
        Some(IdleExpiry { now, window_ms }) => format!(
            " AND NOT ({alias}.task_state IN ('completed','error','interrupt') AND {now} - MAX(COALESCE({alias}.completed_at, 0), {alias}.time_updated) >= {window_ms})"
        ),
        None => String::new(),
    };
    format!(
        "({alias}.finalized_at IS NULL AND ({alias}.task_state IS NULL OR {alias}.task_state <> 'cancelled'){idle})"
    )
}

/// A scope is created (or a removed one revived) only for a task that is still
/// running or about to run. Tasks that finished before scopes existed keep
/// running nothing, so they are never registered.
fn task_may_open_scope_sql(alias: &str) -> String {
    format!(
        "({keeps} AND ({alias}.task_state IS NULL OR {alias}.task_state NOT IN {TERMINAL_TASK_STATES_SQL}))",
        keeps = task_keeps_scope_sql(alias, None)
    )
}

// Match the exact session the worker's existing scope covers. An orphan abort
// or an abort for a previous binding must not extend the worker's access.
fn cancelled_worker_abort_sql(task: &str, scope: &str) -> String {
    format!(
        "{task}.task_state IS 'cancelled'
         AND {scope}.kind IS 'worker' AND {scope}.removed_at IS NULL
         AND i.task_id = {task}.background_task_id
         AND i.target_session = {task}.session_id AND i.target_session = {scope}.bound_session
         AND i.effect_type = 'abort_session' AND i.transport = 'in_process'
         AND i.owner_provider = '{owner}'",
        owner = prefrontal_core::manager::substrate::BROCA_SUBSTRATE_OWNER,
    )
}

fn cancelled_worker_scope_has_pending_abort_sql(task: &str, scope: &str) -> String {
    format!(
        "EXISTS(SELECT 1 FROM effect_intent i WHERE {worker_abort}
           AND i.settled_at IS NULL AND i.status IN ('sent_pending','outcome_unknown'))",
        worker_abort = cancelled_worker_abort_sql(task, scope),
    )
}

/// A settled abort can change the next scope publication without writing the
/// task row. Invalidate reconciliation in the transaction that settles it.
pub(crate) fn invalidate_scope_after_runner_abort_tx(
    connection: &Connection,
    effect_id: &str,
) -> rusqlite::Result<()> {
    connection.execute(
        &format!(
            "UPDATE scope_input_revision SET revision=revision+1,session_revision=session_revision+1
             WHERE singleton=1 AND EXISTS(
               SELECT 1 FROM effect_intent i JOIN manager_task t ON t.background_task_id=i.task_id
               JOIN session_scope s ON s.task_id=t.background_task_id
               WHERE i.effect_id=?1 AND i.settled_at IS NOT NULL AND {worker_abort})",
            worker_abort = cancelled_worker_abort_sql("t", "s"),
        ),
        [effect_id],
    )?;
    Ok(())
}

pub(crate) fn reconcile_task_candidates_sql(expiry: Option<IdleExpiry>) -> String {
    format!(
        "SELECT d.task_id FROM session_scope_dirty_task d
         LEFT JOIN manager_task t ON t.background_task_id=d.task_id
         LEFT JOIN session_scope s ON s.task_id=d.task_id
         WHERE (t.background_task_id IS NULL AND s.removed_at IS NULL AND s.scope_ref IS NOT NULL)
            OR (t.background_task_id IS NOT NULL AND (
                   ((s.scope_ref IS NULL OR s.removed_at IS NOT NULL) AND {opens})
                 OR (s.scope_ref IS NOT NULL AND s.removed_at IS NULL AND NOT {keeps} AND NOT {aborting})
                OR (s.scope_ref IS NOT NULL AND s.removed_at IS NULL
                    AND t.session_id IS NOT NULL AND t.session_id<>'' AND s.bound_session IS NOT t.session_id)))
         UNION
         SELECT s.task_id FROM session_scope s
         JOIN manager_task t INDEXED BY session_scope_task_expiry_idx ON t.background_task_id=s.task_id
         WHERE s.kind='worker' AND s.removed_at IS NULL AND NOT {keeps} AND NOT {aborting}",
         keeps = task_keeps_scope_sql("t", expiry),
         opens = task_may_open_scope_sql("t"),
         aborting = cancelled_worker_scope_has_pending_abort_sql("t", "s"),
    )
}

struct SessionScopeReconcile {
    revision: i64,
    deadline: Option<i64>,
    agents: Vec<String>,
    tasks: Vec<String>,
    expired_sidekick: Vec<String>,
    ended_attempts: Vec<String>,
    dirty: bool,
}

impl SessionScopeReconcile {
    fn subjects(&self) -> usize {
        self.agents.len()
            + self.tasks.len()
            + self.expired_sidekick.len()
            + self.ended_attempts.len()
    }
}

/// The harness session a head's residence names, as `<harness>:<session>`.
/// OpenCode and Pi addresses name a `session`; a Broca address names a
/// `lineage`. A change of this value is a new session under the same ref.
/// A runner residence that holds only a project folder has no session yet.
fn head_bound_session_sql(alias: &str) -> String {
    format!(
        "(CASE WHEN {alias}.residence_harness IN ('opencode2', 'claude-code', 'antigravity', 'broca', 'pi')
            AND json_type({alias}.residence_address_json, '$.project_root') = 'text'
            AND json_remove({alias}.residence_address_json, '$.project_root') = '{{}}'
          THEN NULL
          ELSE {alias}.residence_harness || ':' || COALESCE(json_extract({alias}.residence_address_json,'$.session'), json_extract({alias}.residence_address_json,'$.lineage'), {alias}.residence_address_json)
          END)"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionScopeKind {
    Head,
    Worker,
}

impl SessionScopeKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Head => "head",
            Self::Worker => "worker",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "head" => Some(Self::Head),
            "worker" => Some(Self::Worker),
            _ => None,
        }
    }
}

/// A session's harness name. Runners may add worker harnesses without a core
/// release; head scopes still follow the set of supported residences.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScopeHarness {
    bytes: [u8; 32],
    len: usize,
}

// Keep the names of the built-in harness constants used by scope callers.
#[allow(non_upper_case_globals)]
impl ScopeHarness {
    pub const OpenCode: Self = Self::from_valid_name("opencode");
    pub const OpenCode2: Self = Self::from_valid_name("opencode2");
    pub const ClaudeCode: Self = Self::from_valid_name("claude-code");
    pub const Antigravity: Self = Self::from_valid_name("antigravity");
    pub const Pi: Self = Self::from_valid_name("pi");
    pub const Broca: Self = Self::from_valid_name("broca");

    const fn from_valid_name(value: &str) -> Self {
        let mut bytes = [0; 32];
        let mut i = 0;
        while i < value.len() {
            bytes[i] = value.as_bytes()[i];
            i += 1;
        }
        Self { bytes, len: i }
    }

    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).expect("scope harness names are ASCII")
    }

    fn parse(value: &str) -> Option<Self> {
        let (first, rest) = value.as_bytes().split_first()?;
        let alphanumeric = |b: &u8| b.is_ascii_lowercase() || b.is_ascii_digit();
        (value.len() <= 32
            && alphanumeric(first)
            && rest
                .iter()
                .all(|b| alphanumeric(b) || matches!(b, b'_' | b'-')))
        .then(|| Self::from_valid_name(value))
    }

    fn parse_worker(value: &str) -> rusqlite::Result<Self> {
        Self::parse(value).ok_or_else(|| {
            rusqlite::Error::ToSqlConversionFailure(
                format!(
                    "invalid worker scope harness {value:?}: expected [a-z0-9][a-z0-9_-]{{0,31}}"
                )
                .into(),
            )
        })
    }

    fn parse_head(value: &str) -> Option<Self> {
        crate::agent_registry::ResidenceHarness::parse(value)
            .and_then(|harness| Self::parse(harness.as_str()))
    }

    /// A task's `substrate` names where its worker runs; anything that is not
    /// Broca or Pi is hosted by the OpenCode plugin.
    fn from_task_substrate(substrate: Option<&str>) -> Self {
        match substrate {
            Some("broca") => Self::Broca,
            Some("pi") => Self::Pi,
            _ => Self::OpenCode,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeParentRef {
    pub scope_ref: String,
    pub scope_epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionScopeRow {
    pub scope_ref: String,
    pub kind: SessionScopeKind,
    pub scope_epoch: u64,
    pub harness: ScopeHarness,
    /// Set on heads only: the registry agent the head scope belongs to.
    pub agent_id: Option<String>,
    /// Set on workers only: the manager task the worker scope belongs to.
    pub task_id: Option<String>,
    pub bound_session: Option<String>,
    /// A worker's head at the head's CURRENT epoch, read from the head's own
    /// row every time. None when the worker has no head or the head's scope
    /// is removed: naming a parent epoch that is no longer live would make the
    /// daemon refuse the record.
    pub parent: Option<ScopeParentRef>,
    pub removed_at: Option<i64>,
}

impl SessionScopeRow {
    /// Heads bind `<harness>:<session>`; workers bind the native session directly.
    pub fn native_session(&self) -> Option<&str> {
        let bound = self.bound_session.as_deref()?;
        match self.kind {
            SessionScopeKind::Head => {
                let (harness, session) = bound.split_once(':')?;
                (harness == self.harness.as_str() && !session.is_empty()).then_some(session)
            }
            SessionScopeKind::Worker => Some(bound),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadScopeRegistration {
    pub scope_epoch: u64,
    pub bind_proof_sha256: Option<String>,
    pub replace_live: bool,
}

/// A scope row joined to its parent's row, so the parent is reported at the
/// head's current epoch, and only while the head's scope is live.
const ROW_SELECT: &str =
    "SELECT s.scope_ref, s.kind, s.scope_epoch, s.harness, s.agent_id, s.task_id,
        s.bound_session, p.scope_ref, p.scope_epoch, s.removed_at
   FROM session_scope s
   LEFT JOIN session_scope p ON p.scope_ref = s.parent_ref AND p.removed_at IS NULL";

fn row_to_scope(row: &rusqlite::Row<'_>) -> rusqlite::Result<SessionScopeRow> {
    let kind_text: String = row.get(1)?;
    let harness: String = row.get(3)?;
    let invalid = |index: usize, value: &str| {
        rusqlite::Error::FromSqlConversionFailure(
            index,
            rusqlite::types::Type::Text,
            format!("unknown session_scope value {value:?}").into(),
        )
    };
    let kind = SessionScopeKind::parse(&kind_text).ok_or_else(|| invalid(1, &kind_text))?;
    let harness = match kind {
        SessionScopeKind::Head => ScopeHarness::parse_head(&harness),
        SessionScopeKind::Worker => ScopeHarness::parse(&harness),
    }
    .ok_or_else(|| invalid(3, &harness))?;
    let parent_ref: Option<String> = row.get(7)?;
    let parent_epoch: Option<i64> = row.get(8)?;
    Ok(SessionScopeRow {
        scope_ref: row.get(0)?,
        kind,
        scope_epoch: row.get::<_, i64>(2)? as u64,
        harness,
        agent_id: row.get(4)?,
        task_id: row.get(5)?,
        bound_session: row.get(6)?,
        parent: parent_ref
            .zip(parent_epoch)
            .map(|(scope_ref, epoch)| ScopeParentRef {
                scope_ref,
                scope_epoch: epoch as u64,
            }),
        removed_at: row.get(9)?,
    })
}

/// A model as a head runs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadModel {
    pub provider: String,
    pub model_id: String,
    pub variant: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadModelRecord {
    pub agent_id: String,
    pub model: HeadModel,
    pub from_json: String,
    pub changed_at_ms: i64,
}

fn load_head_model(
    connection: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<HeadModelRecord>> {
    connection
        .query_row(
            "SELECT agent_id,provider,model_id,variant,from_json,changed_at_ms
               FROM head_model WHERE agent_id = ?1",
            params![agent_id],
            |row| {
                Ok(HeadModelRecord {
                    agent_id: row.get(0)?,
                    model: HeadModel {
                        provider: row.get(1)?,
                        model_id: row.get(2)?,
                        variant: row.get(3)?,
                    },
                    from_json: row.get(4)?,
                    changed_at_ms: row.get(5)?,
                })
            },
        )
        .optional()
}

/// The live scope bound to one `bound_session` value, read through
/// `session_scope_live_bound_session_idx`, in the order
/// `list_live_session_scopes` lists live scopes.
fn live_bound_session_sql() -> String {
    format!(
        "{ROW_SELECT} WHERE s.removed_at IS NULL AND s.bound_session = ?1
          ORDER BY CASE s.kind WHEN 'head' THEN 0 ELSE 1 END, s.scope_ref
          LIMIT 1"
    )
}

fn load_by(
    connection: &Connection,
    column: &str,
    id: &str,
) -> rusqlite::Result<Option<SessionScopeRow>> {
    connection
        .query_row(
            &format!("{ROW_SELECT} WHERE s.{column} = ?1"),
            params![id],
            row_to_scope,
        )
        .optional()
}

pub(crate) fn mark_removed(
    connection: &Connection,
    scope_ref: &str,
    now: i64,
) -> rusqlite::Result<()> {
    connection.execute(
        "UPDATE session_scope SET removed_at = ?2, updated_at = ?2
          WHERE scope_ref = ?1 AND removed_at IS NULL",
        params![scope_ref, now],
    )?;
    Ok(())
}

/// Assign the existing scope reference an epoch above all live or staged epochs.
/// A registration whose result was lost cannot then be reused for another session.
fn begin_next_epoch(
    connection: &Connection,
    scope_ref: &str,
    harness: ScopeHarness,
    bound_session: Option<&str>,
    parent_ref: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    connection.execute(
        "UPDATE session_scope
            SET scope_epoch = MAX(scope_epoch, epoch_floor, COALESCE((SELECT scope_epoch FROM head_scope_registration WHERE scope_ref = ?1), 0)) + 1,
                epoch_floor = MAX(scope_epoch, epoch_floor, COALESCE((SELECT scope_epoch FROM head_scope_registration WHERE scope_ref = ?1), 0)) + 1, harness = ?2, bound_session = ?3,
                parent_ref = ?4, removed_at = NULL, updated_at = ?5,
                bind_proof_sha256 = NULL
          WHERE scope_ref = ?1",
        params![scope_ref, harness.as_str(), bound_session, parent_ref, now],
    )?;
    connection.execute(
        "DELETE FROM head_scope_registration WHERE scope_ref = ?1",
        [scope_ref],
    )?;
    Ok(())
}

/// A local rollback can leave the runner ahead of the stored counter. After
/// advancing the head scope, raise its epoch and floor to wall-clock seconds.
pub(crate) fn raise_head_epoch_to_wall_clock_tx(
    connection: &Connection,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let updated = connection.execute(
        "UPDATE session_scope SET scope_epoch=MAX(scope_epoch, ?2), epoch_floor=MAX(epoch_floor, ?2)
          WHERE agent_id=?1 AND kind='head' AND removed_at IS NULL",
        params![agent, now.div_euclid(1_000)],
    )?;
    if updated != 1 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    Ok(())
}

/// Keep the scope reference when a restored head gets its new working folder.
pub(crate) fn begin_next_restored_head_epoch_tx(
    connection: &Connection,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let Some(row) = load_by(connection, "agent_id", agent)?
        .filter(|row| row.kind == SessionScopeKind::Head && row.removed_at.is_none())
    else {
        return Ok(());
    };
    begin_next_epoch(
        connection,
        &row.scope_ref,
        row.harness,
        row.bound_session.as_deref(),
        None,
        now,
    )?;
    raise_head_epoch_to_wall_clock_tx(connection, agent, now)
}

/// Start the next epoch of a task's live worker scope because the worker's
/// checkout moved to another folder, as when launch adopts a pool slot in
/// place of the predicted checkout. The daemon fixes a scope's `workdir` and
/// `project_id` per epoch, so a scope already published with the old folder
/// can only carry the new one under a higher epoch. The scope keeps its
/// harness, bound session and parent. A task without a live scope is left
/// alone: a scope opened later is decorated from the task row as it is then.
pub(crate) fn begin_next_task_scope_epoch_for_moved_checkout_tx(
    connection: &Connection,
    task_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let live: Option<(String, String, Option<String>, Option<String>)> = connection
        .query_row(
            "SELECT scope_ref, harness, bound_session, parent_ref FROM session_scope
              WHERE task_id = ?1 AND kind = 'worker' AND removed_at IS NULL",
            params![task_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let Some((scope_ref, harness, bound_session, parent_ref)) = live else {
        return Ok(());
    };
    let harness = ScopeHarness::parse(&harness).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            1,
            rusqlite::types::Type::Text,
            format!("unknown session_scope harness {harness:?}").into(),
        )
    })?;
    begin_next_epoch(
        connection,
        &scope_ref,
        harness,
        bound_session.as_deref(),
        parent_ref.as_deref(),
        now,
    )
}

/// Mint a new scope at epoch 1. The ref is 128 random bits from SQLite's
/// `randomblob`, which draws from the operating system's randomness source,
/// so no ref is ever derived from a predictable name.
fn insert_scope(
    connection: &Connection,
    kind: SessionScopeKind,
    harness: ScopeHarness,
    agent_id: Option<&str>,
    task_id: Option<&str>,
    bound_session: Option<&str>,
    parent_ref: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    connection.execute(
        "INSERT INTO session_scope
            (scope_ref, kind, scope_epoch, harness, agent_id, task_id, bound_session,
             parent_ref, removed_at, created_at, updated_at)
         VALUES (lower(hex(randomblob(16))), ?1, 1, ?2, ?3, ?4, ?5, ?6, NULL, ?7, ?7)",
        params![
            kind.as_str(),
            harness.as_str(),
            agent_id,
            task_id,
            bound_session,
            parent_ref,
            now
        ],
    )?;
    Ok(())
}

/// Bring one head's scope in line with its registry row: a live agent with a
/// session holds a live head scope bound to that residence's session.
pub(crate) fn refresh_agent_scope_tx(
    connection: &Connection,
    agent_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    // Export deliberately removed this head while its source residence is still live.
    if connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_move_freeze f JOIN agent_move_cut m USING(cut_id)
         LEFT JOIN agent_move_source_scope s USING(cut_id)
         WHERE f.agent_id=?1 AND m.step='exported' AND COALESCE(s.restoring,0)=0)",
        [agent_id],
        |r| r.get::<_, bool>(0),
    )? {
        return Ok(());
    }
    let residence: Option<(Option<String>, Option<String>)> = connection
        .query_row(
            &format!(
                "SELECT a.residence_harness, {bound} FROM agent a
                  WHERE a.agent_id = ?1 AND a.terminal_reason IS NULL",
                bound = head_bound_session_sql("a")
            ),
            params![agent_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let desired = if let Some((harness, bound)) = residence {
        let fallback = harness.zip(bound);
        match if fallback.is_some() {
            crate::runner_head::switch_harness::staged_scope(connection, agent_id)?
        } else {
            None
        } {
            Some(switch) => Some(switch),
            None => crate::import_run::import_scope(connection, agent_id)?.or(fallback),
        }
    } else {
        None
    };
    let existing = load_by(connection, "agent_id", agent_id)?;
    let Some((harness, bound)) = desired else {
        if let Some(row) = existing.filter(|row| row.removed_at.is_none()) {
            mark_removed(connection, &row.scope_ref, now)?;
        }
        return Ok(());
    };
    let Some(harness) = ScopeHarness::parse_head(&harness) else {
        return Ok(());
    };
    match existing {
        None => insert_scope(
            connection,
            SessionScopeKind::Head,
            harness,
            Some(agent_id),
            None,
            Some(&bound),
            None,
            now,
        ),
        Some(row) if row.removed_at.is_some() || row.bound_session.as_deref() != Some(&bound) => {
            begin_next_epoch(connection, &row.scope_ref, harness, Some(&bound), None, now)
        }
        Some(_) => Ok(()),
    }
}

/// The scope a head's session runs under now, as a move carries it.
pub(crate) fn live_head_scope(
    connection: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<crate::agent_move::HeadScope>> {
    Ok(load_by(connection, "agent_id", agent_id)?
        .filter(|row| row.kind == SessionScopeKind::Head && row.removed_at.is_none())
        .map(|row| crate::agent_move::HeadScope {
            scope_ref: row.scope_ref,
            epoch: row.scope_epoch,
        }))
}

/// Give a head that arrives here the scope its session came with. The head
/// keeps this computer's own scope when the ref has another shape than the
/// ones core mints, because the daemon would refuse every scope published
/// beside it, or when another scope here already holds it.
pub(crate) fn continue_head_scope(
    connection: &Connection,
    agent_id: &str,
    scope: &crate::agent_move::HeadScope,
    now: i64,
) -> rusqlite::Result<bool> {
    let minted_shape = scope.scope_ref.len() == 32
        && scope
            .scope_ref
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    Ok(minted_shape && rekey_head_scope(connection, agent_id, &scope.scope_ref, scope.epoch, now)?)
}

/// See [`AlfonsoCoreStore::adopt_frozen_head_scope`]. Call it inside a
/// transaction: the ref changes under rows that reference it, so foreign keys
/// are checked at commit.
fn rekey_head_scope(
    connection: &Connection,
    agent_id: &str,
    frozen_ref: &str,
    frozen_epoch: u64,
    now: i64,
) -> rusqlite::Result<bool> {
    let frozen_epoch = crate::sql_int::bind(frozen_epoch)?;
    let Some(row) = load_by(connection, "agent_id", agent_id)?
        .filter(|row| row.kind == SessionScopeKind::Head && row.removed_at.is_none())
    else {
        return Ok(false);
    };
    if row.scope_ref != frozen_ref
        && connection
            .query_row(
                "SELECT 1 FROM session_scope WHERE scope_ref=?1",
                [frozen_ref],
                |_| Ok(()),
            )
            .optional()?
            .is_some()
    {
        return Ok(false);
    }
    connection.pragma_update(None, "defer_foreign_keys", "ON")?;
    connection.execute(
        "UPDATE session_scope
            SET scope_epoch = MAX(scope_epoch, epoch_floor, ?3, COALESCE((SELECT scope_epoch FROM head_scope_registration WHERE scope_ref = ?1), 0)) + 1,
                epoch_floor = MAX(scope_epoch, epoch_floor, ?3, COALESCE((SELECT scope_epoch FROM head_scope_registration WHERE scope_ref = ?1), 0)) + 1,
                bind_proof_sha256 = NULL, updated_at = ?4
          WHERE scope_ref = ?1",
        params![row.scope_ref, frozen_ref, frozen_epoch, now],
    )?;
    connection.execute(
        "DELETE FROM head_scope_registration WHERE scope_ref = ?1",
        [&row.scope_ref],
    )?;
    if row.scope_ref != frozen_ref {
        connection.execute(
            "UPDATE session_scope SET scope_ref = ?2 WHERE scope_ref = ?1",
            params![row.scope_ref, frozen_ref],
        )?;
        connection.execute(
            "UPDATE session_scope SET parent_ref = ?2, updated_at = ?3 WHERE parent_ref = ?1",
            params![row.scope_ref, frozen_ref, now],
        )?;
    }
    Ok(true)
}

pub(crate) fn bound_session_conflicts(
    c: &Connection,
    agent_id: &str,
    harness: &str,
    native_session: &str,
) -> rusqlite::Result<bool> {
    let bound = format!("{harness}:{native_session}");
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM session_scope
            WHERE agent_id IS NOT ?1 AND removed_at IS NULL AND bound_session=?2
        UNION ALL SELECT 1 FROM agent WHERE agent_id<>?1 AND terminal_reason IS NULL
            AND residence_harness=?3 AND json_extract(residence_address_json,'$.session')=?4)",
        params![agent_id, bound, harness, native_session],
        |r| r.get(0),
    )
}

/// The head a worker launched from `parent_session` works for: the live agent
/// whose residence is that session, or, for a worker launched by another
/// worker, that worker's head. None when the chain reaches no head, as for
/// work launched from the operator path. Returns the head's scope ref, which
/// belongs to that agent for life; the parent's epoch is read from the head's
/// row whenever the set is derived, so a head that moves or ends is reflected
/// without touching the worker's row.
fn resolve_worker_parent(
    connection: &Connection,
    parent_session: Option<&str>,
    now: i64,
) -> rusqlite::Result<Option<String>> {
    let mut session = parent_session
        .filter(|session| !session.is_empty())
        .map(str::to_owned);
    // The launch depth cap keeps real chains short; the bound only stops a
    // corrupt parent loop from spinning.
    for _ in 0..16 {
        let Some(current) = session.take() else {
            return Ok(None);
        };
        let agents: Vec<String> = {
            let mut statement = connection.prepare(
                "SELECT agent_id FROM agent
                  WHERE terminal_reason IS NULL AND residence_harness IS NOT NULL
                    AND (json_extract(residence_address_json,'$.session') = ?1
                         OR json_extract(residence_address_json,'$.lineage') = ?1)
                  ORDER BY agent_id LIMIT 2",
            )?;
            let rows = statement
                .query_map(params![current], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows
        };
        if let [agent_id] = agents.as_slice() {
            refresh_agent_scope_tx(connection, agent_id, now)?;
            return Ok(load_by(connection, "agent_id", agent_id)?.map(|row| row.scope_ref));
        }
        if !agents.is_empty() {
            // Two live agents at one session is ambiguous; name no head rather
            // than pick one.
            return Ok(None);
        }
        session = connection
            .query_row(
                "SELECT parent_session_id FROM manager_task WHERE session_id = ?1",
                params![current],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten()
            .filter(|session| !session.is_empty());
    }
    Ok(None)
}

/// Activation repairs workers that were launched while identity was unavailable.
/// Resolve only null parents; a persisted parent remains the worker's lineage.
pub(crate) fn reconcile_worker_parents_tx(
    connection: &Connection,
    now: i64,
) -> rusqlite::Result<()> {
    let workers=connection.prepare("SELECT s.scope_ref,t.parent_session_id FROM session_scope s JOIN manager_task t ON t.background_task_id=s.task_id WHERE s.kind='worker' AND s.removed_at IS NULL AND s.parent_ref IS NULL")?.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (reference, parent_session) in workers {
        if let Some(parent) = resolve_worker_parent(connection, parent_session.as_deref(), now)? {
            connection.execute("UPDATE session_scope SET parent_ref=?2,updated_at=?3 WHERE scope_ref=?1 AND parent_ref IS NULL",params![reference,parent,now])?;
        }
    }
    Ok(())
}

/// Bring one worker's scope in line with its task row. The task writers call
/// this inside their own transactions; the reconcile pass calls
/// [`refresh_task_scope_with_expiry_tx`] to also apply the idle expiry.
pub(crate) fn refresh_task_scope_tx(
    connection: &Connection,
    task_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    crate::attribution::record_task(connection, task_id, None, now)?;
    refresh_task_scope_with_expiry_tx(connection, task_id, now, None)
}

pub(crate) fn refresh_closed_task_scope_tx(
    connection: &Connection,
    task_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    crate::owned_execution_stall::clear_finished_task_tool_wait(connection, task_id, now)?;
    refresh_task_scope_tx(connection, task_id, now)
}

fn refresh_task_scope_with_expiry_tx(
    connection: &Connection,
    task_id: &str,
    now: i64,
    expiry: Option<IdleExpiry>,
) -> rusqlite::Result<()> {
    let task: Option<(Option<String>, Option<String>, Option<String>, bool, bool, Option<String>, bool)> = connection
        .query_row(
            &format!(
                "SELECT t.session_id, t.parent_session_id, t.substrate, {keeps}, {opens}, t.model_json, {aborting}
                   FROM manager_task t LEFT JOIN session_scope s ON s.task_id=t.background_task_id
                   WHERE t.background_task_id = ?1",
                keeps = task_keeps_scope_sql("t", expiry),
                opens = task_may_open_scope_sql("t"),
                aborting = cancelled_worker_scope_has_pending_abort_sql("t", "s"),
            ),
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
                ))
            },
        )
        .optional()?;
    let existing = load_by(connection, "task_id", task_id)?;
    let Some((session, parent_session, substrate, keeps, opens, model_json, aborting)) = task
    else {
        if let Some(row) = existing.filter(|row| row.removed_at.is_none()) {
            mark_removed(connection, &row.scope_ref, now)?;
        }
        return Ok(());
    };
    // Keep the exact epoch recorded on the original send so abort can read its
    // receipt. Terminalizing the task must not rebind or replace that scope.
    if aborting {
        return Ok(());
    }
    let session = session.filter(|session| !session.is_empty());
    let placement = prefrontal_core::manager::substrate::WorkerPlacement::for_task(
        model_json.as_deref(),
        substrate.as_deref(),
    );
    let harness = match substrate.as_deref() {
        Some("pi" | "opencode") => ScopeHarness::from_task_substrate(substrate.as_deref()),
        _ => ScopeHarness::parse_worker(&placement.harness)?,
    };
    let runner =
        (!matches!(substrate.as_deref(), Some("pi" | "opencode"))).then_some(placement.module);
    match existing {
        None if opens => {
            let parent = resolve_worker_parent(connection, parent_session.as_deref(), now)?;
            insert_scope(
                connection,
                SessionScopeKind::Worker,
                harness,
                None,
                Some(task_id),
                session.as_deref(),
                parent.as_deref(),
                now,
            )
        }
        None => Ok(()),
        Some(row) if row.removed_at.is_none() && !keeps => {
            mark_removed(connection, &row.scope_ref, now)
        }
        Some(row) if row.removed_at.is_some() => {
            if !opens {
                return Ok(());
            }
            let parent = resolve_worker_parent(connection, parent_session.as_deref(), now)?;
            begin_next_epoch(
                connection,
                &row.scope_ref,
                harness,
                session.as_deref(),
                parent.as_deref(),
                now,
            )
        }
        Some(row) if row.harness != harness => {
            let parent = resolve_worker_parent(connection, parent_session.as_deref(), now)?;
            begin_next_epoch(
                connection,
                &row.scope_ref,
                harness,
                session.as_deref(),
                parent.as_deref(),
                now,
            )
        }
        Some(row) => match (row.bound_session.as_deref(), session.as_deref()) {
            // The worker moved to another harness session: a new session under its ref.
            (Some(bound), Some(current)) if bound != current => {
                let parent = resolve_worker_parent(connection, parent_session.as_deref(), now)?;
                begin_next_epoch(
                    connection,
                    &row.scope_ref,
                    row.harness,
                    Some(current),
                    parent.as_deref(),
                    now,
                )
            }
            // The launch's own session bind: the same session, so the same epoch.
            (None, Some(current)) => {
                connection.execute(
                    "UPDATE session_scope SET bound_session = ?2, updated_at = ?3
                      WHERE scope_ref = ?1",
                    params![row.scope_ref, current, now],
                )?;
                Ok(())
            }
            _ => Ok(()),
        },
    }?;
    connection.execute(
        "UPDATE session_scope SET worker_runner=?2 WHERE task_id=?1 AND worker_runner IS NOT ?2",
        params![task_id, runner],
    )?;
    Ok(())
}

fn raise_epoch(connection: &Connection, scope_ref: &str, next: u64) -> rusqlite::Result<()> {
    let next = crate::sql_int::bind(next)?;
    connection.execute(
        "UPDATE session_scope SET epoch_floor=?2 WHERE scope_ref=?1",
        params![scope_ref, next],
    )?;
    connection.execute(
        "UPDATE session_scope SET scope_epoch=?2 WHERE scope_ref=?1",
        params![scope_ref, next],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn worker_scope_runners(
        &self,
        scope_refs: &[&str],
    ) -> Result<std::collections::HashMap<String, String>, CoreStoreError> {
        let refs = serde_json::to_string(scope_refs)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        self.with_read(|conn| {
            conn.prepare("SELECT scope_ref,worker_runner FROM session_scope WHERE scope_ref IN (SELECT value FROM json_each(?1)) AND worker_runner IS NOT NULL")?
                .query_map([refs], |row| Ok((row.get(0)?, row.get(1)?)))?.collect()
        })
    }

    pub fn session_scope_workdir(&self, scope_ref: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT workdir FROM session_scope WHERE scope_ref=?1",
                    [scope_ref],
                    |row| row.get(0),
                )
                .optional()
                .map(Option::flatten)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// A head registration that was staged but not yet settled with the daemon.
    /// Nothing stages one any more; a store can still hold one, and the next
    /// full synchronization settles it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn stage_head_scope_registration(
        &self,
        row: &SessionScopeRow,
        scope_epoch: u64,
        hash: Option<&str>,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let staged = tx.execute(
                "INSERT OR IGNORE INTO head_scope_registration(scope_ref,previous_epoch,scope_epoch,bound_session,bind_proof_sha256,replace_live)
                 SELECT s.scope_ref,s.scope_epoch,?2,s.bound_session,?3,0 FROM session_scope s
                  WHERE s.scope_ref=?1 AND s.scope_epoch=?4 AND s.bound_session=?5 AND s.kind='head' AND s.removed_at IS NULL
                    AND ?2 > MAX(s.scope_epoch, s.epoch_floor)",
                params![row.scope_ref, crate::sql_int::bind(scope_epoch)?, hash, crate::sql_int::bind(row.scope_epoch)?, row.bound_session],
            )? == 1;
            if staged {
                tx.execute("UPDATE session_scope SET epoch_floor=?2 WHERE scope_ref=?1", params![row.scope_ref, crate::sql_int::bind(scope_epoch)?])?;
            }
            tx.commit()?;
            Ok(staged)
        })
    }

    /// The durable per-reference lower bound, including offers whose replies
    /// were refused or lost. Daemon describe responses are only observations.
    #[cfg(any(test, feature = "test-support"))]
    pub fn session_scope_epoch_floor(
        &self,
        scope_ref: &str,
    ) -> Result<Option<u64>, CoreStoreError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    "SELECT MAX(scope_epoch, epoch_floor) FROM session_scope WHERE scope_ref=?1",
                    [scope_ref],
                    |row| crate::sql_int::get(row, 0),
                )
                .optional()
        })
    }

    /// Advance a live head after the publisher finds a working folder for its
    /// folderless epoch. A concurrent rebind or staged registration wins.
    pub fn begin_next_head_scope_epoch_for_workdir(
        &self,
        scope_ref: &str,
        expected_epoch: u64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|connection| {
            let tx = rusqlite::Transaction::new_unchecked(
                connection,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let Some(row) = load_by(&tx, "scope_ref", scope_ref)?.filter(|row| {
                row.kind == SessionScopeKind::Head
                    && row.removed_at.is_none()
                    && row.scope_epoch == expected_epoch
            }) else {
                return Ok(false);
            };
            let parent_ref: Option<Option<String>> = tx
                .query_row(
                    "SELECT parent_ref FROM session_scope WHERE scope_ref = ?1
                       AND NOT EXISTS (SELECT 1 FROM head_scope_registration WHERE scope_ref = ?1)",
                    [scope_ref],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(parent_ref) = parent_ref else {
                return Ok(false);
            };
            begin_next_epoch(
                &tx,
                scope_ref,
                row.harness,
                row.bound_session.as_deref(),
                parent_ref.as_deref(),
                now,
            )?;
            if let Some(agent) = &row.agent_id {
                crate::user_notice::system::head_delivery_refusals::folder_changed(
                    &tx, agent, now,
                )?;
            }
            tx.commit()?;
            Ok(true)
        })
    }

    /// Re-key a moved head's live scope to the ref a runner froze for its
    /// session on the computer it came from, at an epoch above the frozen one
    /// and above every epoch this computer staged or offered for the old ref.
    ///
    /// A runner that already holds the moved head (Model Runner) admits writes
    /// only under the scope that session froze: the same owner and ref at a
    /// later epoch. This computer minted its own ref when the move installed
    /// the head, so the runner refuses it until the row carries the frozen ref.
    /// Workers that name the head as their parent follow it to the new ref. A
    /// staged head registration is dropped, as at every epoch advance: it was
    /// staged for the old ref's epochs and can never be finished.
    ///
    /// Answers false, writing nothing, when the agent has no live head scope,
    /// or another scope row already holds the frozen ref.
    pub fn adopt_frozen_head_scope(
        &self,
        agent_id: &str,
        frozen_ref: &str,
        frozen_epoch: u64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|connection| {
            let tx = rusqlite::Transaction::new_unchecked(
                connection,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let taken = rekey_head_scope(&tx, agent_id, frozen_ref, frozen_epoch, now)?;
            if taken {
                tx.commit()?;
            }
            Ok(taken)
        })
    }

    /// Re-register a running worker only after the daemon explicitly ended its
    /// offered epoch. Preserve its identity, parent, binding and all attributes.
    pub fn recover_ended_worker_scope(
        &self,
        scope_ref: &str,
        expected_epoch: u64,
    ) -> Result<Option<u64>, CoreStoreError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let next: Option<u64> = tx.query_row(
                "SELECT MAX(scope_epoch, epoch_floor) + 1 FROM session_scope s
                 WHERE s.scope_ref=?1 AND s.scope_epoch=?2 AND s.kind='worker' AND s.removed_at IS NULL
                   AND EXISTS (SELECT 1 FROM manager_task t WHERE t.background_task_id=s.task_id AND t.task_state='running')",
                params![scope_ref, crate::sql_int::bind(expected_epoch)?], |row| crate::sql_int::get(row, 0),
            ).optional()?;
            if let Some(next) = next {
                raise_epoch(&tx, scope_ref, next)?;
            }
            tx.commit()?;
            Ok(next)
        })
    }

    /// Raise a live scope whose epoch is below the one that the daemon holds or has already ended,
    /// as happens when this store was put back from a copy. The daemon doesn't name that epoch in
    /// a field of its refusal, so the step is simply larger than the number of epochs a scope gets
    /// in a day.
    pub fn raise_outdated_scope(
        &self,
        scope_ref: &str,
        expected_epoch: u64,
    ) -> Result<Option<u64>, CoreStoreError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let next: Option<u64> = tx
                .query_row(
                    "SELECT MAX(scope_epoch, epoch_floor) + 1000 FROM session_scope
                     WHERE scope_ref=?1 AND scope_epoch=?2 AND removed_at IS NULL",
                    params![scope_ref, crate::sql_int::bind(expected_epoch)?],
                    |row| crate::sql_int::get(row, 0),
                )
                .optional()?;
            if let Some(next) = next {
                raise_epoch(&tx, scope_ref, next)?;
            }
            tx.commit()?;
            Ok(next)
        })
    }

    pub fn pending_head_scope_registration(
        &self,
        scope_ref: &str,
    ) -> Result<Option<HeadScopeRegistration>, CoreStoreError> {
        self.with_read(|connection| read_pending_head_scope_registration(connection, scope_ref))
    }

    pub fn discard_head_scope_registration(
        &self,
        scope_ref: &str,
        epoch: u64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|connection| {
            Ok(connection.execute(
                "DELETE FROM head_scope_registration WHERE scope_ref=?1 AND scope_epoch=?2",
                params![scope_ref, crate::sql_int::bind(epoch)?],
            )? == 1)
        })
    }

    /// Commit only the exact candidate the daemon accepted, still bound to the
    /// same native head session. A concurrent residence move invalidates it.
    pub fn finish_head_scope_registration(
        &self,
        scope_ref: &str,
        epoch: u64,
        accepted: bool,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let pending = self.with_read(|connection| connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM head_scope_registration WHERE scope_ref=?1 AND scope_epoch=?2)",
            params![scope_ref, crate::sql_int::bind(epoch)?], |row| row.get::<_, bool>(0)))?;
        // A registration staged after this snapshot belongs to a later sync.
        // Ordinary acceptances of already-registered heads need no writer.
        if !pending {
            return Ok(false);
        }
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let changed = if accepted {
                tx.execute(
                    "UPDATE session_scope SET scope_epoch=?2, bind_proof_sha256=(SELECT bind_proof_sha256 FROM head_scope_registration WHERE scope_ref=?1),updated_at=?3
                     WHERE scope_ref=?1 AND kind='head' AND removed_at IS NULL AND EXISTS
                     (SELECT 1 FROM head_scope_registration r WHERE r.scope_ref=?1 AND r.scope_epoch=?2 AND r.previous_epoch=session_scope.scope_epoch AND r.bound_session=session_scope.bound_session)",
                    params![scope_ref, crate::sql_int::bind(epoch)?, now],
                )? == 1
            } else { false };
            tx.execute("DELETE FROM head_scope_registration WHERE scope_ref=?1 AND scope_epoch=?2", params![scope_ref, crate::sql_int::bind(epoch)?])?;
            tx.commit()?;
            Ok(changed)
        })
    }

    /// Read only the verifier for a live head epoch. Raw bind proofs never enter the store.
    pub fn head_scope_bind_proof_sha256(
        &self,
        scope_ref: &str,
        scope_epoch: u64,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|connection| {
            read_head_scope_bind_proof_sha256(connection, scope_ref, scope_epoch)
        })
    }

    /// Register the scope of a newly attached registry head before its host can
    /// read the identity. Other residence changes are also caught by the owner
    /// sync loop's reconciliation pass.
    pub fn register_head_session_scope(
        &self,
        agent_id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            refresh_agent_scope_tx(&tx, agent_id, now)?;
            tx.commit()
        })
    }

    /// A host session's own registered, live scope. Heads are bound as
    /// `<harness>:<session>`; workers use the native session id. Never follow a
    /// worker's parent: doing so would give its plugin the head's authority.
    /// Ambiguous bindings answer no scope instead of choosing an identity.
    pub fn session_scope_for_host_session(
        &self,
        harness: ScopeHarness,
        session: &str,
    ) -> Result<Option<SessionScopeRow>, CoreStoreError> {
        if harness == ScopeHarness::Broca {
            return Ok(None);
        }
        self.with_conn(|connection| {
            let mut statement = connection.prepare(&format!(
                "{ROW_SELECT} WHERE s.removed_at IS NULL AND s.harness = ?1
                   AND ((s.kind = 'head' AND s.bound_session = ?1 || ':' || ?2
                         AND EXISTS (SELECT 1 FROM agent a WHERE a.agent_id = s.agent_id
                           AND a.terminal_reason IS NULL AND a.residence_state = 'live'
                           AND {bound} = s.bound_session))
                     OR (s.kind = 'worker' AND s.bound_session = ?2
                         AND EXISTS (SELECT 1 FROM manager_task t WHERE t.background_task_id = s.task_id
                           AND t.session_id = ?2 AND {keeps})))
                   LIMIT 2",
                bound = head_bound_session_sql("a"),
                keeps = task_keeps_scope_sql("t", None),
            ))?;
            let mut rows = statement.query_map(params![harness.as_str(), session], row_to_scope)?;
            let first = rows.next().transpose()?;
            if rows.next().transpose()?.is_some() {
                return Ok(None);
            }
            Ok(first)
        })
    }

    /// Bring every scope in line with the agent registry and the task ledger,
    /// and return how many subjects it examined. Discovery uses a read snapshot;
    /// repairs recheck keyed rows in one short writer transaction. An unchanged
    /// checkpoint needs no writer, while a stale checkpoint with no repairs
    /// needs only a conditional checkpoint update. A completed or errored worker
    /// idle for `idle_window_ms` loses its scope here (see [`IdleExpiry`]).
    pub fn reconcile_session_scopes(
        &self,
        now: i64,
        idle_window_ms: i64,
    ) -> Result<usize, CoreStoreError> {
        loop {
            let Some(candidates) = self.session_scope_reconcile_candidates(now, idle_window_ms)?
            else {
                return Ok(0);
            };
            if let Some(examined) =
                self.apply_session_scope_reconcile(candidates, now, idle_window_ms)?
            {
                return Ok(examined);
            }
        }
    }

    fn session_scope_reconcile_candidates(
        &self,
        now: i64,
        idle_window_ms: i64,
    ) -> Result<Option<SessionScopeReconcile>, CoreStoreError> {
        let expiry = Some(IdleExpiry {
            now,
            window_ms: idle_window_ms,
        });
        self.with_read(|connection| {
            let (revision, current) = connection.query_row(
                "SELECT session_revision, session_revision=session_reconciled AND idle_window_ms IS ?1 AND (session_deadline IS NULL OR session_deadline>?2) FROM scope_input_revision WHERE singleton=1",
                params![idle_window_ms, now], |r| Ok((r.get(0)?, r.get::<_, bool>(1)?)))?;
            if current {
                return Ok(None);
            }
            if self.is_agent_identity_cut()
                && !connection.query_row(
                    "SELECT state='active' FROM agent_identity_cutover",
                    [],
                    |r| r.get::<_, bool>(0),
                )?
            {
                return Ok(None);
            }
            let agents: Vec<String> = {
                let mut statement = connection.prepare(&format!(
                    "SELECT a.agent_id FROM agent a
                       LEFT JOIN session_scope s ON s.agent_id = a.agent_id
                      WHERE a.terminal_reason IS NULL AND a.residence_harness IS NOT NULL
                         AND a.residence_address_json IS NOT NULL AND {bound} IS NOT NULL
                        AND (s.scope_ref IS NULL OR s.removed_at IS NOT NULL
                             OR s.bound_session IS NOT {bound})
                     UNION
                     SELECT s.agent_id FROM session_scope s
                       LEFT JOIN agent a ON a.agent_id = s.agent_id
                      WHERE s.kind = 'head' AND s.removed_at IS NULL
                        AND (a.agent_id IS NULL OR a.terminal_reason IS NOT NULL
                              OR a.residence_harness IS NULL OR a.residence_address_json IS NULL
                              OR {bound} IS NULL)",
                    bound = head_bound_session_sql("a")
                ))?;
                let rows = statement
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            };
            let tasks: Vec<String> = {
                let mut statement = connection.prepare(&reconcile_task_candidates_sql(expiry))?;
                let rows = statement
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            };
            let dirty: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_scope_dirty_task)",
                [],
                |row| row.get(0),
            )?;
            // A reader's scope cannot outlive the scope that admitted it.
            let expired_sidekick = sidekick::expired(connection, now)?;
            let ended_attempts = attempt::ended(connection)?;
            // Discovery can include scopes about to be removed. Their earlier
            // deadline is conservative: it can cause one extra read pass, never
            // postpone an expiry. New/revived task scopes are nonterminal.
            let deadline = session_deadline(connection, idle_window_ms)?;
            Ok(Some(SessionScopeReconcile { revision, deadline, agents, tasks,
                expired_sidekick, ended_attempts, dirty }))
        })
    }

    fn apply_session_scope_reconcile(
        &self,
        candidates: SessionScopeReconcile,
        now: i64,
        idle_window_ms: i64,
    ) -> Result<Option<usize>, CoreStoreError> {
        self.with_conn(|connection| {
            let SessionScopeReconcile { revision, deadline, agents, tasks,
                expired_sidekick, ended_attempts, dirty } = &candidates;
            if candidates.subjects() == 0 && !dirty {
                let updated = connection.execute(
                    "UPDATE scope_input_revision SET session_reconciled=session_revision,session_deadline=?1,idle_window_ms=?2 WHERE singleton=1 AND session_revision=?3",
                    params![deadline,idle_window_ms,revision])?;
                return Ok((updated == 1).then_some(0));
            }
            let tx = rusqlite::Transaction::new_unchecked(connection, rusqlite::TransactionBehavior::Immediate)?;
            let current: i64 = tx.query_row("SELECT session_revision FROM scope_input_revision WHERE singleton=1", [], |r| r.get(0))?;
            // A newly queued task must not be erased by discovery that never
            // examined it. Retry from a fresh read snapshot if any input changed.
            if current != *revision {
                return Ok(None);
            }
            let expiry = Some(IdleExpiry { now, window_ms: idle_window_ms });
            // Heads first, so a worker created in this pass finds its head's scope.
            for agent_id in agents {
                refresh_agent_scope_tx(&tx, agent_id, now)?;
            }
            for task_id in tasks {
                refresh_task_scope_with_expiry_tx(&tx, task_id, now, expiry)?;
            }
            for scope_ref in expired_sidekick {
                mark_removed(&tx, scope_ref, now)?;
            }
            for scope_ref in ended_attempts {
                tx.execute("UPDATE session_scope AS s SET removed_at=?2,updated_at=?2
                    WHERE scope_ref=?1 AND removed_at IS NULL AND attempt_session IS NOT NULL
                      AND NOT EXISTS(SELECT 1 FROM llm_attempt a WHERE a.session_id=s.attempt_session AND a.state IN ('prepared','sent','canceling'))", params![scope_ref,now])?;
            }
            tx.execute("DELETE FROM session_scope_dirty_task", [])?;
            tx.execute("UPDATE scope_input_revision SET session_reconciled=session_revision,session_deadline=?1,idle_window_ms=?2 WHERE singleton=1", params![deadline,idle_window_ms])?;
            tx.commit()?;
            Ok(Some(candidates.subjects()))
        })
    }

    /// Every live scope, heads first, then by ref, so equal stores produce
    /// byte-identical sets.
    pub fn list_live_session_scopes(&self) -> Result<Vec<SessionScopeRow>, CoreStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(&format!(
                "{ROW_SELECT} WHERE s.removed_at IS NULL
                  ORDER BY CASE s.kind WHEN 'head' THEN 0 ELSE 1 END, s.scope_ref"
            ))?;
            let rows = statement
                .query_map([], row_to_scope)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
    }

    /// The live scope whose `bound_session` is exactly `bound_session`, read
    /// through its index instead of listing every live scope. When more than
    /// one live row carries the value, the answer is the one
    /// [`Self::list_live_session_scopes`] would list first: heads before
    /// workers, then by ref.
    pub fn live_session_scope_for_bound_session(
        &self,
        bound_session: &str,
    ) -> Result<Option<SessionScopeRow>, CoreStoreError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    &live_bound_session_sql(),
                    params![bound_session],
                    row_to_scope,
                )
                .optional()
        })
    }

    /// Hand out a generation at least `at_least` and strictly above the last
    /// one issued for this owner. Persist the end of each lease before using
    /// any generation from it; a reopened store skips the unused tail.
    pub fn allocate_scope_generation(
        &self,
        owner_module_id: &str,
        at_least: u64,
    ) -> Result<u64, CoreStoreError> {
        let at_least = i64::try_from(at_least.max(1))
            .map_err(|_| CoreStoreError::new("scope generation exceeds the stored range".into()))?;
        let mut leases = self.scope_generation_leases.lock().unwrap();
        if !self.is_read_only() {
            if let Some(lease) = leases.get_mut(owner_module_id) {
                if lease.last < lease.ceiling {
                    let next = at_least.max(lease.last + 1);
                    if next <= lease.ceiling {
                        lease.last = next;
                        return Ok(next as u64);
                    }
                }
            }
        }

        let lease = self
            .with_conn_mut(|connection| {
                let tx = connection.transaction()?;
                let floor = read_scope_generation_floor(&tx, owner_module_id)?.unwrap_or(0);
                let Some(first) = floor.checked_add(1) else {
                    return Ok(None);
                };
                let generation = at_least.max(first);
                let ceiling = generation.saturating_add(SCOPE_GENERATION_LEASE_MS);
                tx.execute(
                    "INSERT INTO scope_generation_floor(owner_module_id, generation)
                 VALUES (?1, ?2)
                 ON CONFLICT(owner_module_id) DO UPDATE
                   SET generation = excluded.generation",
                    params![owner_module_id, ceiling],
                )?;
                tx.commit()?;
                Ok(Some(ScopeGenerationLease {
                    last: generation,
                    ceiling,
                }))
            })?
            .ok_or_else(|| {
                CoreStoreError::new("scope generation exceeds the stored range".into())
            })?;
        let generation = lease.last;
        leases.insert(owner_module_id.to_owned(), lease);
        Ok(generation as u64)
    }

    /// The highest generation reserved for a scope owner, or `None` before
    /// its first allocation. The next store instance must start above it.
    pub fn scope_generation_floor(
        &self,
        owner_module_id: &str,
    ) -> Result<Option<u64>, CoreStoreError> {
        self.with_read(|connection| read_scope_generation_floor(connection, owner_module_id))
            .map(|floor| floor.map(|generation| generation as u64))
    }

    /// The scope row of one worker, live or removed.
    pub fn session_scope_for_task(
        &self,
        task_id: &str,
    ) -> Result<Option<SessionScopeRow>, CoreStoreError> {
        self.with_read(|connection| load_by(connection, "task_id", task_id))
    }

    /// The scope row with this ref, live or removed. A ref core never
    /// registered answers `None`: only core's own scopes live in this table.
    pub fn session_scope_for_ref(
        &self,
        scope_ref: &str,
    ) -> Result<Option<SessionScopeRow>, CoreStoreError> {
        // Request admission runs before board/ask dispatch. It must not queue
        // behind maintenance on the writer just to authenticate a read.
        self.with_read(|connection| load_by(connection, "scope_ref", scope_ref))
    }

    /// The model a head last reported running. Nothing records one any more.
    pub fn head_model(&self, agent_id: &str) -> Result<Option<HeadModelRecord>, CoreStoreError> {
        self.with_conn(|connection| load_head_model(connection, agent_id))
    }

    /// Record that a head now runs `to`, reported as a change from `from_json`.
    /// A report naming the model already recorded, from the same model, writes
    /// nothing and answers the existing record with `changed: false`, so a
    /// runner may repeat it safely.
    #[cfg(any(test, feature = "test-support"))]
    pub fn record_head_model_change(
        &self,
        agent_id: &str,
        from_json: &str,
        to: &HeadModel,
        now_ms: i64,
    ) -> Result<(HeadModelRecord, bool), CoreStoreError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            crate::agent_move::refuse_released(&tx, agent_id)?;
            if let Some(existing) = load_head_model(&tx, agent_id)? {
                if existing.model == *to && existing.from_json == from_json {
                    tx.commit()?;
                    return Ok((existing, false));
                }
            }
            tx.execute(
                "INSERT INTO head_model(agent_id,provider,model_id,variant,from_json,changed_at_ms)
                 VALUES (?1,?2,?3,?4,?5,?6)
                 ON CONFLICT(agent_id) DO UPDATE SET provider=excluded.provider,
                   model_id=excluded.model_id, variant=excluded.variant,
                   from_json=excluded.from_json, changed_at_ms=excluded.changed_at_ms",
                params![
                    agent_id,
                    to.provider,
                    to.model_id,
                    to.variant,
                    from_json,
                    now_ms
                ],
            )?;
            let record = load_head_model(&tx, agent_id)?.expect("row just written");
            tx.commit()?;
            Ok((record, true))
        })
    }

    /// The scope row of one head, live or removed.
    pub fn session_scope_for_agent(
        &self,
        agent_id: &str,
    ) -> Result<Option<SessionScopeRow>, CoreStoreError> {
        self.with_read(|connection| load_by(connection, "agent_id", agent_id))
    }
}

#[cfg(test)]
mod tests {
    include!("session_scope/consult_follow_up_tests.rs");
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use prefrontal_core::manager::store::{FinalizeDisposition, ManagerTaskStore, TaskStateUpdate};
    use prefrontal_core::manager::task_record::RecordTaskInput;

    const MACHINE: &str = "machine-scope-test";
    /// The idle window core passes in production (12 hours).
    const WINDOW: i64 = 12 * 60 * 60 * 1000;

    #[test]
    fn worker_scope_harness_names_are_validated_without_a_head_allowlist() {
        for name in ["codex", "b_2-c", "0", &"a".repeat(32)] {
            assert_eq!(ScopeHarness::parse_worker(name).unwrap().as_str(), name);
            assert!(ScopeHarness::parse_head(name).is_none());
        }
        for name in [
            "",
            "Codex",
            "_codex",
            "-codex",
            "codex:worker",
            "á",
            &"a".repeat(33),
        ] {
            let error = ScopeHarness::parse_worker(name).unwrap_err();
            assert!(error.to_string().contains("invalid worker scope harness"));
        }
    }

    fn read_while_writer_held<T: Send>(
        store: &AlfonsoCoreStore,
        read: impl FnOnce() -> T + Send,
    ) -> T {
        let result = std::thread::scope(|threads| {
            store
                .with_conn(|_| {
                    let (send, receive) = std::sync::mpsc::channel();
                    threads.spawn(move || {
                        let _ = send.send(read());
                    });
                    Ok(receive.recv_timeout(std::time::Duration::from_secs(2)))
                })
                .unwrap()
        });
        result.expect("scope read must not wait for the writer mutex")
    }

    fn trace_scope_writer<T>(
        store: &AlfonsoCoreStore,
        run: impl FnOnce() -> T,
    ) -> (T, Vec<String>) {
        unsafe extern "C" fn profile(
            _: u32,
            context: *mut std::ffi::c_void,
            statement: *mut std::ffi::c_void,
            _: *mut std::ffi::c_void,
        ) -> i32 {
            let statements = &mut *context.cast::<Vec<String>>();
            statements.push(
                std::ffi::CStr::from_ptr(rusqlite::ffi::sqlite3_sql(statement.cast()))
                    .to_string_lossy()
                    .into_owned(),
            );
            0
        }
        struct Trace<'a> {
            store: &'a AlfonsoCoreStore,
            statements: Box<Vec<String>>,
        }
        impl Drop for Trace<'_> {
            fn drop(&mut self) {
                self.store
                    .with_conn(|c| {
                        unsafe {
                            rusqlite::ffi::sqlite3_trace_v2(
                                c.handle(),
                                0,
                                None,
                                std::ptr::null_mut(),
                            )
                        };
                        Ok(())
                    })
                    .unwrap();
            }
        }
        let mut trace = Trace {
            store,
            statements: Box::default(),
        };
        let context = (&mut *trace.statements as *mut Vec<String>).cast();
        store
            .with_conn(|c| {
                // The allocation remains stable until Drop uninstalls the callback,
                // including when the test unwinds.
                assert_eq!(
                    unsafe {
                        rusqlite::ffi::sqlite3_trace_v2(
                            c.handle(),
                            rusqlite::ffi::SQLITE_TRACE_PROFILE as u32,
                            Some(profile),
                            context,
                        )
                    },
                    rusqlite::ffi::SQLITE_OK
                );
                Ok(())
            })
            .unwrap();
        let result = run();
        let statements = std::mem::take(&mut *trace.statements);
        drop(trace);
        (result, statements)
    }

    #[test]
    fn stale_noop_scope_reconcile_only_checkpoints_on_writer() {
        let fixture = Fixture::new("stale-scope-checkpoint");
        let store = fixture.store();
        let (result, statements) =
            trace_scope_writer(store, || store.reconcile_session_scopes(10, WINDOW));
        assert_eq!(result.unwrap(), 0);
        assert_eq!(statements.len(), 1, "unexpected writer SQL: {statements:?}");
        assert!(statements[0].starts_with("UPDATE scope_input_revision"));
        assert!(statements[0].contains("AND session_revision=?3"));
        let (result, statements) =
            trace_scope_writer(store, || store.reconcile_session_scopes(10, WINDOW));
        assert_eq!(result.unwrap(), 0);
        assert!(
            statements.is_empty(),
            "current checkpoint entered writer: {statements:?}"
        );
    }

    #[test]
    fn live_scope_list_uses_read_pool() {
        let fixture = Fixture::new("live-scope-read-pool");
        fixture.add_head("head", "project", "session");
        let store = fixture.store();
        store.reconcile_session_scopes(5, WINDOW).unwrap();
        let expected = store.list_live_session_scopes().unwrap();
        assert!(!expected.is_empty());
        assert_eq!(
            read_while_writer_held(store, || store.list_live_session_scopes().unwrap()),
            expected
        );
    }

    #[test]
    fn head_verifier_and_pending_registration_use_read_pool() {
        let fixture = Fixture::new("head-verifier-read-pool");
        fixture.add_head("head", "project", "session");
        let store = fixture.store();
        store.reconcile_session_scopes(5, WINDOW).unwrap();
        let head = fixture.head("head");
        assert!(!read_while_writer_held(store, || store
            .finish_head_scope_registration(&head.scope_ref, head.scope_epoch, true, 6)
            .unwrap()));
        let hash = "a".repeat(64);
        store.with_conn(|c| c.execute(
            "UPDATE session_scope SET scope_epoch=scope_epoch+1,bind_proof_sha256=?2 WHERE scope_ref=?1",
            params![head.scope_ref, hash],
        )).unwrap();
        assert_eq!(
            read_while_writer_held(store, || {
                store
                    .head_scope_bind_proof_sha256(&head.scope_ref, head.scope_epoch + 1)
                    .unwrap()
            }),
            Some(hash)
        );
        assert_eq!(
            read_while_writer_held(store, || {
                store
                    .pending_head_scope_registration(&head.scope_ref)
                    .unwrap()
            }),
            None
        );
    }

    #[test]
    fn stable_scope_reconcile_does_not_scan_task_history_or_write() {
        use rusqlite::StatementStatus;
        let fixture = Fixture::new("history-cost");
        let store = fixture.store();
        store.with_conn(|conn| {
            conn.execute_batch(
                "WITH RECURSIVE history(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM history WHERE n<12000)
                 INSERT INTO manager_task(background_task_id,status_snapshot,task_state,finalized_at,prompt,time_created,time_updated)
                 SELECT 'history-'||n,'completed','completed',2,printf('%03000d',n),1,2 FROM history;
                 INSERT INTO manager_task(background_task_id,status_snapshot,task_state,time_created,time_updated)
                 VALUES('live','running','running',1,2);"
            )?;
            Ok(())
        }).unwrap();
        assert_eq!(store.reconcile_session_scopes(10, WINDOW).unwrap(), 1);
        store
            .with_conn(|conn| {
                let sql = reconcile_task_candidates_sql(Some(IdleExpiry {
                    now: 10,
                    window_ms: WINDOW,
                }));
                let mut statement = conn.prepare(&sql)?;
                assert!(!statement.query([])?.next()?.is_some());
                let steps = statement.get_status(StatementStatus::VmStep);
                assert!(steps < 150, "stable task candidates used {steps} VM steps");
                assert_eq!(statement.get_status(StatementStatus::FullscanStep), 0);
                Ok(())
            })
            .unwrap();
        let before = store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        assert_eq!(store.reconcile_session_scopes(10, WINDOW).unwrap(), 0);
        assert_eq!(
            store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
            before
        );
        assert_eq!(
            read_while_writer_held(store, || store
                .reconcile_session_scopes(10, WINDOW)
                .unwrap()),
            0
        );
    }

    #[test]
    fn stale_scope_discovery_uses_read_pool_and_changes_are_applied() {
        let fixture = Fixture::new("reconcile-read-discovery");
        fixture.add_head("head", "project", "session");
        let store = fixture.store();
        let candidates = read_while_writer_held(store, || {
            store
                .session_scope_reconcile_candidates(10, WINDOW)
                .unwrap()
                .unwrap()
        });
        assert_eq!(candidates.agents, ["head"]);
        assert_eq!(
            store
                .apply_session_scope_reconcile(candidates, 10, WINDOW)
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            fixture.head("head").bound_session.as_deref(),
            Some("opencode:session")
        );
    }

    #[test]
    fn stale_scope_candidates_cannot_drain_new_inputs_or_checkpoint_them() {
        let fixture = Fixture::new("reconcile-input-race");
        let store = fixture.store();
        let candidates = store
            .session_scope_reconcile_candidates(10, WINDOW)
            .unwrap()
            .unwrap();
        fixture.add_head("head", "project", "session");
        let before = store.with_conn(|c| Ok(c.total_changes())).unwrap();
        assert_eq!(
            store
                .apply_session_scope_reconcile(candidates, 10, WINDOW)
                .unwrap(),
            None
        );
        assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), before);

        let candidates = store
            .session_scope_reconcile_candidates(10, WINDOW)
            .unwrap()
            .unwrap();
        store.with_conn(|c| c.execute_batch(
            "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,time_created,time_updated)
             VALUES('new-task','running','running',1,2);"
        )).unwrap();
        let before = store.with_conn(|c| Ok(c.total_changes())).unwrap();
        assert_eq!(
            store
                .apply_session_scope_reconcile(candidates, 10, WINDOW)
                .unwrap(),
            None
        );
        assert_eq!(store.with_conn(|c| Ok(c.total_changes())).unwrap(), before);
        assert!(store
            .with_read(|c| c.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_scope_dirty_task WHERE task_id='new-task')",
                [],
                |r| r.get::<_, bool>(0)
            ))
            .unwrap());
        assert_eq!(store.reconcile_session_scopes(10, WINDOW).unwrap(), 2);
        assert!(fixture.worker("new-task").removed_at.is_none());
    }

    #[test]
    fn scope_expiry_rechecks_unwatched_task_activity_before_removing() {
        let fixture = Fixture::new("reconcile-task-activity-race");
        let store = fixture.store();
        store.with_conn(|c| c.execute_batch(
            "INSERT INTO manager_task(background_task_id,status_snapshot,task_state,time_created,time_updated)
             VALUES('task','running','running',1,2);"
        )).unwrap();
        store.reconcile_session_scopes(10, WINDOW).unwrap();
        store.with_conn(|c| c.execute_batch(
            "UPDATE manager_task SET task_state='completed',completed_at=4,time_updated=4 WHERE background_task_id='task';"
        )).unwrap();
        let now = WINDOW + 4;
        let candidates = store
            .session_scope_reconcile_candidates(now, WINDOW)
            .unwrap()
            .unwrap();
        assert_eq!(candidates.tasks, ["task"]);
        let revision = store.scope_input_revision().unwrap();
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE manager_task SET time_updated=?1 WHERE background_task_id='task'",
                    [now],
                )
            })
            .unwrap();
        assert_eq!(store.scope_input_revision().unwrap(), revision);
        assert_eq!(
            store
                .apply_session_scope_reconcile(candidates, now, WINDOW)
                .unwrap(),
            Some(1)
        );
        assert!(fixture.worker("task").removed_at.is_none());
        assert_eq!(store.reconcile_session_scopes(now + 1, WINDOW).unwrap(), 0);
        assert_eq!(
            store
                .reconcile_session_scopes(now + WINDOW, WINDOW)
                .unwrap(),
            1
        );
        assert!(fixture.worker("task").removed_at.is_some());
    }

    #[test]
    fn dirty_scope_inputs_survive_restart_and_expiry_follows_the_clock() {
        let mut fixture = Fixture::new("dirty-inputs");
        fixture.store().with_conn(|conn| {
            conn.execute_batch("INSERT INTO manager_task(background_task_id,status_snapshot,task_state,time_created,time_updated)
                VALUES('task','running','running',1,2);")
        }).unwrap();
        fixture.reopen();
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(10, WINDOW)
                .unwrap(),
            1
        );
        let first = fixture
            .store()
            .session_scope_for_task("task")
            .unwrap()
            .unwrap();
        fixture.store().with_conn(|conn| conn.execute_batch(
            "UPDATE manager_task SET progress_json='{}',time_updated=3 WHERE background_task_id='task';"
        )).unwrap();
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(10, WINDOW)
                .unwrap(),
            0
        );
        fixture.store().with_conn(|conn| conn.execute_batch(
            "BEGIN; UPDATE manager_task SET finalized_at=4 WHERE background_task_id='task'; ROLLBACK;
             UPDATE manager_task SET task_state='completed',completed_at=4 WHERE background_task_id='task';"
        )).unwrap();
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(10, WINDOW)
                .unwrap(),
            0
        );
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(WINDOW + 4, WINDOW)
                .unwrap(),
            1
        );
        let expired = fixture
            .store()
            .session_scope_for_task("task")
            .unwrap()
            .unwrap();
        assert!(expired.removed_at.is_some());
        assert_eq!(expired.scope_epoch, first.scope_epoch);
        fixture.store().with_conn(|conn| conn.execute_batch(
            "UPDATE manager_task SET task_state='running',session_id='next' WHERE background_task_id='task';"
        )).unwrap();
        fixture.reopen();
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(WINDOW + 5, WINDOW)
                .unwrap(),
            1
        );
        let revived = fixture
            .store()
            .session_scope_for_task("task")
            .unwrap()
            .unwrap();
        assert_eq!(revived.scope_epoch, first.scope_epoch + 1);
        assert!(revived.removed_at.is_none());
        fixture
            .store()
            .with_conn(|conn| {
                conn.execute_batch("DELETE FROM manager_task WHERE background_task_id='task';")
            })
            .unwrap();
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(WINDOW + 6, WINDOW)
                .unwrap(),
            1
        );
        assert!(fixture
            .store()
            .session_scope_for_task("task")
            .unwrap()
            .unwrap()
            .removed_at
            .is_some());
    }

    struct Fixture {
        scratch: ScratchDir,
        store: Option<AlfonsoCoreStore>,
    }

    #[test]
    fn the_scope_generation_floor_survives_a_restart_and_never_falls() {
        let mut fixture = Fixture::new("generation-floor");
        let store = fixture.store();
        assert_eq!(store.scope_generation_floor("core").unwrap(), None);
        let before = store.writer_access_call_count();
        for generation in 5_000..6_000 {
            // Repeat a lower request to model a clock that stopped advancing.
            assert_eq!(
                store.allocate_scope_generation("core", 5_000).unwrap(),
                generation
            );
        }
        assert_eq!(store.writer_access_call_count() - before, 1);
        let floor = store.scope_generation_floor("core").unwrap().unwrap();
        assert!(floor > 5_999, "the process did not use all of its lease");
        // Another owner keeps its own floor.
        assert_eq!(store.allocate_scope_generation("other", 10).unwrap(), 10);
        fixture.reopen();
        let store = fixture.store();
        assert_eq!(store.scope_generation_floor("core").unwrap(), Some(floor));
        assert_eq!(
            store.allocate_scope_generation("core", 10).unwrap(),
            floor + 1
        );
        let next_floor = store.scope_generation_floor("core").unwrap().unwrap();
        let before = store.writer_access_call_count();
        assert_eq!(
            store.allocate_scope_generation("core", next_floor).unwrap(),
            next_floor
        );
        assert_eq!(store.writer_access_call_count(), before);
        assert_eq!(
            store.allocate_scope_generation("core", 10).unwrap(),
            next_floor + 1
        );
        let later = next_floor + 2 * SCOPE_GENERATION_LEASE_MS as u64;
        assert_eq!(
            store.allocate_scope_generation("core", later).unwrap(),
            later
        );
        assert_eq!(store.writer_access_call_count() - before, 2);
        assert!(store.scope_generation_floor("core").unwrap().unwrap() >= later);
    }

    #[test]
    fn a_bound_session_lookup_finds_the_live_scope_without_scanning_the_others() {
        use rusqlite::StatementStatus;
        let fixture = Fixture::new("bound-session");
        for n in 0..40 {
            fixture.add_head(&format!("head-{n}"), &format!("p-{n}"), &format!("ses-{n}"));
        }
        fixture
            .store()
            .reconcile_session_scopes(10, WINDOW)
            .unwrap();
        let wanted = fixture.head("head-17");
        assert_eq!(wanted.bound_session.as_deref(), Some("opencode:ses-17"));
        assert_eq!(
            fixture
                .store()
                .live_session_scope_for_bound_session("opencode:ses-17")
                .unwrap(),
            Some(wanted)
        );
        assert_eq!(
            fixture
                .store()
                .live_session_scope_for_bound_session("opencode:ses-missing")
                .unwrap(),
            None
        );
        // A moved head's old binding no longer finds it.
        fixture.move_head("head-17", "ses-17b");
        fixture
            .store()
            .reconcile_session_scopes(11, WINDOW)
            .unwrap();
        assert_eq!(
            fixture
                .store()
                .live_session_scope_for_bound_session("opencode:ses-17")
                .unwrap(),
            None
        );
        fixture
            .store()
            .with_conn(|connection| {
                let mut statement = connection.prepare(&live_bound_session_sql())?;
                assert!(statement
                    .query(params!["opencode:ses-3"])?
                    .next()?
                    .is_some());
                assert_eq!(statement.get_status(StatementStatus::FullscanStep), 0);
                Ok(())
            })
            .unwrap();
    }

    impl Fixture {
        fn new(label: &str) -> Self {
            let scratch = ScratchDir::new(&format!("prefrontal-session-scope-{label}"));
            let mut fixture = Self {
                scratch,
                store: None,
            };
            fixture.reopen();
            fixture
                .store()
                .with_conn(|connection| {
                    connection.execute(
                        "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
                         VALUES (?1,'local','local')",
                        params![MACHINE],
                    )?;
                    Ok(())
                })
                .unwrap();
            fixture
        }

        fn store(&self) -> &AlfonsoCoreStore {
            self.store.as_ref().unwrap()
        }

        /// Close and reopen the same database file, as a core restart does.
        fn reopen(&mut self) {
            self.store = None;
            let path = self.scratch.path().join("core.sqlite");
            self.store = Some(
                open_migrated_for_tests(&dev_descriptor(
                    "session-scope-test",
                    path.to_string_lossy(),
                ))
                .unwrap(),
            );
        }

        fn add_head(&self, agent_id: &str, project: &str, session: &str) {
            self.store()
                .with_board_write_for_test(|connection| {
                    connection.execute(
                        "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
                           residence_harness,residence_address_json,residence_epoch,residence_state,
                           created_at_ms,updated_at_ms)
                         VALUES (?1,?1,'t','head',?2,?3,'opencode',?4,0,'live',1,1)",
                        params![
                            agent_id,
                            project,
                            MACHINE,
                            serde_json::json!({"version":1,"server":"srv","session":session})
                                .to_string()
                        ],
                    )?;
                    Ok(())
                })
                .unwrap();
        }

        fn move_head(&self, agent_id: &str, session: &str) {
            self.store()
                .with_board_write_for_test(|connection| {
                    connection.execute(
                        "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
                        params![
                            agent_id,
                            serde_json::json!({"version":1,"server":"srv","session":session})
                                .to_string()
                        ],
                    )?;
                    Ok(())
                })
                .unwrap();
        }

        fn launch(&self, task_id: &str, parent_session: &str, substrate: Option<&str>) {
            self.store()
                .record_task(
                    &RecordTaskInput {
                        background_task_id: task_id.into(),
                        parent_session_id: Some(parent_session.into()),
                        task_state: Some("pending".into()),
                        status_snapshot: "pending".into(),
                        substrate: substrate.map(str::to_owned),
                        ..Default::default()
                    },
                    10,
                )
                .unwrap();
        }

        fn row_version(&self, task_id: &str) -> i64 {
            self.store().get_task(task_id).unwrap().unwrap().row_version
        }

        fn bind(&self, task_id: &str, session: &str) {
            let version = self.row_version(task_id);
            self.store()
                .set_task_session(task_id, session, version, 20)
                .unwrap();
        }

        fn terminalize(&self, task_id: &str, state: &str) {
            let version = self.row_version(task_id);
            self.store()
                .terminalize_with_intents(
                    task_id,
                    &TaskStateUpdate {
                        task_state: Some(state.into()),
                        status_snapshot: Some(state.into()),
                        ..Default::default()
                    },
                    version,
                    &[],
                    false,
                    false,
                    30,
                )
                .unwrap();
        }

        fn worker(&self, task_id: &str) -> SessionScopeRow {
            self.store()
                .session_scope_for_task(task_id)
                .unwrap()
                .expect("worker scope row")
        }

        fn head(&self, agent_id: &str) -> SessionScopeRow {
            self.store()
                .session_scope_for_agent(agent_id)
                .unwrap()
                .expect("head scope row")
        }
    }

    #[test]
    fn restored_head_epoch_uses_wall_time_then_advances_from_it() {
        let fixture = Fixture::new("restored-head-epoch");
        fixture.add_head("agent-a", "project-a", "ses-a");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        let before = fixture.head("agent-a");
        let now = 1_800_000_000_123;
        let advance = || {
            fixture
                .store()
                .with_board_write_for_test(|connection| {
                    begin_next_restored_head_epoch_tx(connection, "agent-a", now)
                })
                .unwrap();
            fixture.head("agent-a")
        };

        let restored = advance();
        assert_eq!(restored.scope_ref, before.scope_ref);
        assert_eq!(restored.bound_session, before.bound_session);
        assert_eq!(restored.scope_epoch, 1_800_000_000);
        assert_eq!(advance().scope_epoch, 1_800_000_001);
    }

    /// The runner refused the messages because it couldn't open the old folder. Without a
    /// new try they'd wait until the runner restarts.
    #[test]
    fn a_new_folder_lets_the_refused_messages_out_again() {
        let fixture = Fixture::new("workdir-refusal");
        fixture.add_head("agent-a", "project-a", "ses-a");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        let held = |module: Option<&str>| {
            fixture
                .store()
                .with_conn(|c| {
                    c.execute(
                        "INSERT INTO runner_head_delivery_refusals
                            (agent_id,consecutive_refusals,first_refused_at_ms,host_refused,module_hold)
                         VALUES ('agent-a',1,1,1,?1)",
                        [module],
                    )
                    .map(|_| ())
                })
                .unwrap();
            let scope = fixture.head("agent-a");
            assert!(fixture
                .store()
                .begin_next_head_scope_epoch_for_workdir(&scope.scope_ref, scope.scope_epoch, 10)
                .unwrap());
            fixture
                .store()
                .with_conn(|c| {
                    c.query_row(
                        "SELECT count(*) FROM runner_head_delivery_refusals",
                        [],
                        |r| r.get::<_, i64>(0),
                    )
                })
                .unwrap()
        };
        assert_eq!(held(None), 0);
        assert_eq!(
            held(Some("word-guard")),
            1,
            "the person still has to allow it"
        );
    }

    #[test]
    fn a_head_and_its_worker_get_scopes_with_the_head_as_parent() {
        let fixture = Fixture::new("parent");
        fixture.add_head("agent_head", "pj-a", "ses_head");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        let head = fixture.head("agent_head");
        assert_eq!(head.kind, SessionScopeKind::Head);
        assert_eq!(head.scope_epoch, 1);
        assert_eq!(head.harness, ScopeHarness::OpenCode);
        assert_eq!(head.bound_session.as_deref(), Some("opencode:ses_head"));
        assert_eq!(head.scope_ref.len(), 32, "a 128-bit ref in hex");
        assert!(head.parent.is_none());

        // The worker's scope is written with its task row, before any reconcile.
        fixture.launch("bg_child", "ses_head", Some("broca"));
        let worker = fixture.worker("bg_child");
        assert_eq!(worker.kind, SessionScopeKind::Worker);
        assert_eq!(worker.scope_epoch, 1);
        assert_eq!(worker.harness, ScopeHarness::Broca);
        assert_eq!(
            worker.parent,
            Some(ScopeParentRef {
                scope_ref: head.scope_ref.clone(),
                scope_epoch: 1
            })
        );
        assert_ne!(worker.scope_ref, head.scope_ref);

        // A worker launched by that worker still works for the same head.
        fixture.bind("bg_child", "ses_child");
        fixture.launch("bg_grandchild", "ses_child", None);
        assert_eq!(
            fixture
                .worker("bg_grandchild")
                .parent
                .map(|parent| parent.scope_ref),
            Some(head.scope_ref)
        );

        let live = fixture.store().list_live_session_scopes().unwrap();
        assert_eq!(live.len(), 3);
        assert_eq!(live[0].kind, SessionScopeKind::Head, "heads come first");
    }

    #[test]
    fn a_worker_launched_with_no_head_has_no_parent() {
        let fixture = Fixture::new("operator");
        fixture.launch("bg_operator", "ses_operator_cli", None);
        let worker = fixture.worker("bg_operator");
        assert_eq!(worker.kind, SessionScopeKind::Worker);
        assert!(worker.parent.is_none());
    }

    #[test]
    fn reusing_a_ref_for_a_new_session_raises_the_epoch_exactly_once() {
        let fixture = Fixture::new("reuse");
        fixture.add_head("agent_head", "pj-a", "ses_one");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        let first = fixture.head("agent_head");

        fixture.move_head("agent_head", "ses_two");
        assert_eq!(
            fixture.store().reconcile_session_scopes(6, WINDOW).unwrap(),
            1
        );
        assert_eq!(
            fixture.store().reconcile_session_scopes(7, WINDOW).unwrap(),
            0
        );
        let moved = fixture.head("agent_head");
        assert_eq!(moved.scope_ref, first.scope_ref, "the ref is reused");
        assert_eq!(moved.scope_epoch, 2, "and its epoch rises once");
        assert_eq!(moved.bound_session.as_deref(), Some("opencode:ses_two"));

        // A worker's first bind is its own session: no new epoch. Moving it to
        // another session is a new session under the same ref.
        fixture.launch("bg_worker", "ses_two", None);
        fixture.bind("bg_worker", "ses_w1");
        assert_eq!(fixture.worker("bg_worker").scope_epoch, 1);
        fixture.bind("bg_worker", "ses_w1");
        assert_eq!(fixture.worker("bg_worker").scope_epoch, 1);
        fixture.bind("bg_worker", "ses_w2");
        let rebound = fixture.worker("bg_worker");
        assert_eq!(rebound.scope_epoch, 2);
        assert_eq!(rebound.bound_session.as_deref(), Some("ses_w2"));
        assert_eq!(
            fixture.store().reconcile_session_scopes(8, WINDOW).unwrap(),
            0
        );
        assert_eq!(fixture.worker("bg_worker").scope_epoch, 2);
    }

    #[test]
    fn a_restart_reads_back_the_same_refs_and_epochs() {
        let mut fixture = Fixture::new("restart");
        fixture.add_head("agent_head", "pj-a", "ses_one");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        fixture.move_head("agent_head", "ses_two");
        fixture.store().reconcile_session_scopes(6, WINDOW).unwrap();
        fixture.launch("bg_worker", "ses_two", None);
        let before = fixture.store().list_live_session_scopes().unwrap();

        fixture.reopen();
        assert_eq!(
            fixture.store().reconcile_session_scopes(9, WINDOW).unwrap(),
            0,
            "a restart changes nothing"
        );
        assert_eq!(fixture.store().list_live_session_scopes().unwrap(), before);
        assert_eq!(fixture.head("agent_head").scope_epoch, 2);
    }

    #[test]
    fn a_head_model_change_is_recorded_and_an_identical_repeat_writes_nothing() {
        let fixture = Fixture::new("head-model");
        let opus = HeadModel {
            provider: "anthropic".into(),
            model_id: "claude-opus-5".into(),
            variant: Some("max".into()),
        };
        assert_eq!(fixture.store().head_model("agent_head").unwrap(), None);
        let from = r#"{"id":"claude-sonnet-5","provider":"anthropic"}"#;
        let (first, changed) = fixture
            .store()
            .record_head_model_change("agent_head", from, &opus, 10)
            .unwrap();
        assert!(changed);
        assert_eq!(first.changed_at_ms, 10);
        let (repeat, changed) = fixture
            .store()
            .record_head_model_change("agent_head", from, &opus, 20)
            .unwrap();
        assert!(!changed, "an identical report is a no-op");
        assert_eq!(repeat, first, "changed_at stays at the first report");
        let sonnet = HeadModel {
            provider: "anthropic".into(),
            model_id: "claude-sonnet-5".into(),
            variant: None,
        };
        let back = r#"{"id":"claude-opus-5","provider":"anthropic","variant":"max"}"#;
        let (second, changed) = fixture
            .store()
            .record_head_model_change("agent_head", back, &sonnet, 30)
            .unwrap();
        assert!(changed);
        assert_eq!(second.model, sonnet);
        assert_eq!(second.changed_at_ms, 30);
        assert_eq!(
            fixture.store().head_model("agent_head").unwrap(),
            Some(second)
        );
    }

    #[test]
    fn a_scope_is_found_by_its_ref_and_an_unknown_ref_is_not() {
        let fixture = Fixture::new("by-ref");
        fixture.add_head("agent_head", "pj-a", "ses_one");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        fixture.launch("bg_worker", "ses_one", None);
        for row in [fixture.head("agent_head"), fixture.worker("bg_worker")] {
            assert_eq!(
                fixture
                    .store()
                    .session_scope_for_ref(&row.scope_ref)
                    .unwrap(),
                Some(row)
            );
        }
        assert_eq!(
            fixture
                .store()
                .session_scope_for_ref(&"0".repeat(32))
                .unwrap(),
            None
        );
    }

    #[test]
    fn cancel_removes_the_worker_scope_in_the_terminal_commit() {
        let fixture = Fixture::new("cancel");
        fixture.launch("bg_cancel", "ses_parent", None);
        fixture.bind("bg_cancel", "ses_cancel");
        fixture.terminalize("bg_cancel", "cancelled");
        let row = fixture.worker("bg_cancel");
        assert_eq!(row.removed_at, Some(30));
        assert_eq!(row.scope_epoch, 1, "removal keeps the epoch it ended");
        assert!(fixture
            .store()
            .list_live_session_scopes()
            .unwrap()
            .is_empty());
    }

    #[test]
    fn cancelled_worker_scope_survives_sync_until_its_runner_abort_settles() {
        use prefrontal_core::effects::{EffectStore, IntentOutcome, SettleOutcome};
        use prefrontal_core::manager::task_record::FinalizationIntentSpec;

        let fixture = Fixture::new("cancel-abort-scope");
        let store = fixture.store();
        let task = "bg_cancel";
        let session = "ses_cancel";
        fixture.launch(task, "ses_parent", Some("broca"));
        fixture.bind(task, session);
        let before = fixture.worker(task);
        let abort = |effect_id: &str, target: &str| FinalizationIntentSpec {
            effect_id: effect_id.into(),
            effect_type: "abort_session".into(),
            target_session: Some(target.into()),
            owner_provider: "substrate:broca".into(),
            intent_epoch: 1,
            transport: Some("in_process".into()),
            payload_json: serde_json::json!({"target_session_id": target}).to_string(),
            next_reconcile_at: 30,
            reconcile_deadline: None,
        };
        store
            .terminalize_with_intents(
                task,
                &TaskStateUpdate {
                    task_state: Some("cancelled".into()),
                    status_snapshot: Some("cancelled".into()),
                    ..Default::default()
                },
                fixture.row_version(task),
                &[
                    abort("abort-current", session),
                    abort("abort-other", "ses_old"),
                ],
                false,
                false,
                30,
            )
            .unwrap();

        // Take the daemon's next projection before dispatching the abort. Its
        // send receipt probe must be able to open the original scope and epoch.
        store.reconcile_session_scopes(31, WINDOW).unwrap();
        let live = store.list_live_session_scopes().unwrap();
        assert!(
            live.iter().any(|scope| scope.scope_ref == before.scope_ref
                && scope.scope_epoch == before.scope_epoch),
            "scope.sync before the abort probe must retain its scope: {live:?}"
        );

        assert_eq!(
            store
                .settle_intent(
                    "abort-current",
                    1,
                    &IntentOutcome::Completed {
                        result_json: "{}".into()
                    },
                    32,
                )
                .unwrap(),
            SettleOutcome::Applied,
        );
        store.reconcile_session_scopes(33, WINDOW).unwrap();
        assert!(
            store.list_live_session_scopes().unwrap().is_empty(),
            "the pending abort for a different session does not retain this scope"
        );
        assert_eq!(fixture.worker(task).scope_epoch, before.scope_epoch);
    }

    #[test]
    fn completing_a_run_keeps_the_scope_until_review() {
        let fixture = Fixture::new("complete");
        fixture.launch("bg_done", "ses_parent", None);
        fixture.terminalize("bg_done", "completed");
        assert_eq!(fixture.worker("bg_done").removed_at, None);
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(40, WINDOW)
                .unwrap(),
            0
        );
    }

    #[test]
    fn reject_and_discard_remove_the_worker_scope_in_the_latch_commit() {
        let fixture = Fixture::new("reject");
        for (task, disposition) in [
            (
                "bg_reject",
                FinalizeDisposition::Reject {
                    notes: "wrong".into(),
                    demand: None,
                },
            ),
            ("bg_discard", FinalizeDisposition::Discard),
            ("bg_accept", FinalizeDisposition::Accept),
        ] {
            fixture.launch(task, "ses_parent", None);
            fixture.terminalize(task, "completed");
            assert_eq!(fixture.worker(task).removed_at, None);
            fixture
                .store()
                .mark_finalized_if_terminal(task, disposition, 50)
                .unwrap();
            assert_eq!(fixture.worker(task).removed_at, Some(50), "{task}");
        }
    }

    #[test]
    fn a_removed_worker_that_runs_again_comes_back_at_the_next_epoch() {
        let fixture = Fixture::new("revive");
        fixture.launch("bg_revive", "ses_parent", None);
        fixture.bind("bg_revive", "ses_revive");
        fixture.terminalize("bg_revive", "cancelled");
        fixture
            .store()
            .with_conn(|connection| {
                connection.execute(
                    "UPDATE manager_task SET task_state='running' WHERE background_task_id='bg_revive'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(60, WINDOW)
                .unwrap(),
            1
        );
        let row = fixture.worker("bg_revive");
        assert_eq!(row.removed_at, None);
        assert_eq!(row.scope_epoch, 2, "a removed epoch is never sent again");
    }

    /// A task row opens a worker scope only while its task is unfinished, for every state
    /// token core writes.
    #[test]
    fn a_task_row_opens_a_scope_only_while_its_task_is_unfinished() {
        let fixture = Fixture::new("written-states");
        for state in crate::task_state_token_tests::core_written_states() {
            let task = format!("bg_scope_{}", state.label());
            fixture
                .store()
                .record_task(
                    &RecordTaskInput {
                        background_task_id: task.clone(),
                        parent_session_id: Some("ses_parent".into()),
                        task_state: Some(state.task_state.into()),
                        status_snapshot: state.status_snapshot.into(),
                        ..Default::default()
                    },
                    10,
                )
                .unwrap();
            fixture
                .store()
                .reconcile_session_scopes(20, WINDOW)
                .unwrap();
            let opened = fixture
                .store()
                .session_scope_for_task(&task)
                .unwrap()
                .is_some();
            assert_eq!(opened, !state.terminal(), "{task}");
        }
    }

    #[test]
    fn tasks_that_finished_before_scopes_existed_are_never_registered() {
        let fixture = Fixture::new("legacy");
        fixture
            .store()
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_legacy".into(),
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        assert_eq!(
            fixture.store().reconcile_session_scopes(2, WINDOW).unwrap(),
            0
        );
        assert!(fixture
            .store()
            .session_scope_for_task("bg_legacy")
            .unwrap()
            .is_none());
    }

    #[test]
    fn a_deleted_or_unhoused_head_loses_its_scope() {
        let fixture = Fixture::new("head-end");
        fixture.add_head("agent_head", "pj-a", "ses_head");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        fixture
            .store()
            .with_board_write_for_test(|connection| {

                connection.execute(
                    "UPDATE agent SET terminal_reason='deleted', terminal_at_ms=6 WHERE agent_id='agent_head'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            fixture.store().reconcile_session_scopes(7, WINDOW).unwrap(),
            1
        );
        assert_eq!(fixture.head("agent_head").removed_at, Some(7));
    }

    #[test]
    fn a_worker_names_its_heads_current_epoch_and_no_parent_once_the_head_ends() {
        let fixture = Fixture::new("parent-follows-head");
        fixture.add_head("agent_head", "pj-a", "ses_one");
        fixture.launch("bg_worker", "ses_one", None);
        let head_ref = fixture.head("agent_head").scope_ref;
        assert_eq!(
            fixture.worker("bg_worker").parent,
            Some(ScopeParentRef {
                scope_ref: head_ref.clone(),
                scope_epoch: 1
            })
        );

        // The head moves: the same ref at epoch 2, and the worker follows it
        // without a new epoch of its own.
        fixture.move_head("agent_head", "ses_two");
        fixture.store().reconcile_session_scopes(6, WINDOW).unwrap();
        let worker = fixture.worker("bg_worker");
        assert_eq!(
            worker.parent,
            Some(ScopeParentRef {
                scope_ref: head_ref.clone(),
                scope_epoch: 2
            })
        );
        assert_eq!(worker.scope_epoch, 1);
        let live = fixture.store().list_live_session_scopes().unwrap();
        assert_eq!(
            live[1].parent.as_ref().map(|parent| parent.scope_epoch),
            Some(2),
            "the synced set names the head's current epoch"
        );

        // The head ends: the worker stays live with no parent at all.
        fixture
            .store()
            .with_board_write_for_test(|connection| {
                connection.execute(
                    "UPDATE agent SET terminal_reason='deleted', terminal_at_ms=7 WHERE agent_id='agent_head'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        fixture.store().reconcile_session_scopes(8, WINDOW).unwrap();
        let worker = fixture.worker("bg_worker");
        assert_eq!(worker.removed_at, None);
        assert_eq!(
            worker.parent, None,
            "a removed head is never named as parent"
        );
        let live = fixture.store().list_live_session_scopes().unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].parent, None);
    }

    #[test]
    fn an_idle_unsettled_worker_loses_its_scope_after_the_window() {
        let fixture = Fixture::new("idle-expiry");
        for (task, state) in [("bg_completed", "completed"), ("bg_errored", "error")] {
            fixture.launch(task, "ses_parent", None);
            fixture.bind(task, &format!("ses_{task}"));
            fixture.terminalize(task, state);
        }
        fixture.launch("bg_running", "ses_parent", None);
        // Terminal at 30: one millisecond short of the window keeps both.
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(30 + WINDOW - 1, WINDOW)
                .unwrap(),
            0
        );
        assert_eq!(fixture.worker("bg_completed").removed_at, None);
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(30 + WINDOW, WINDOW)
                .unwrap(),
            2
        );
        for task in ["bg_completed", "bg_errored"] {
            let row = fixture.worker(task);
            assert_eq!(row.removed_at, Some(30 + WINDOW), "{task}");
            assert_eq!(row.scope_epoch, 1, "{task}");
        }
        assert_eq!(
            fixture.worker("bg_running").removed_at,
            None,
            "a running worker never expires"
        );
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(30 + 2 * WINDOW, WINDOW)
                .unwrap(),
            0,
            "an expired scope stays removed and is not touched again"
        );
    }

    #[test]
    fn an_idle_interrupted_worker_loses_its_scope_after_the_window() {
        let fixture = Fixture::new("idle-interrupt");
        fixture.launch("bg_interrupted", "ses_parent", None);
        fixture.bind("bg_interrupted", "ses_interrupted");
        fixture.terminalize("bg_interrupted", "interrupt");

        let within_window = 30 + WINDOW - 1;
        assert_eq!(
            fixture
                .store()
                .scope_expiry_deadline(WINDOW, within_window)
                .unwrap(),
            Some(30 + WINDOW)
        );
        assert_eq!(
            fixture
                .store()
                .reconcile_session_scopes(within_window, WINDOW)
                .unwrap(),
            0
        );
        assert_eq!(fixture.worker("bg_interrupted").removed_at, None);

        let later = 30 + 3 * WINDOW;
        fixture
            .store()
            .reconcile_session_scopes(later, WINDOW)
            .unwrap();
        assert_eq!(fixture.worker("bg_interrupted").removed_at, Some(later));
    }

    #[test]
    fn a_follow_up_revives_an_expired_worker_at_the_next_epoch() {
        use prefrontal_core::manager::store::TaskCasOutcome;
        use prefrontal_core::manager::task_record::FinalizationIntentSpec;

        let fixture = Fixture::new("idle-revive");
        fixture.launch("bg_revive", "ses_parent", None);
        fixture.bind("bg_revive", "ses_revive");
        fixture.terminalize("bg_revive", "completed");
        fixture
            .store()
            .reconcile_session_scopes(30 + WINDOW, WINDOW)
            .unwrap();
        assert!(fixture.worker("bg_revive").removed_at.is_some());

        let prompt = FinalizationIntentSpec {
            effect_id: "scope-revive-follow-up".into(),
            effect_type: "prompt_session".into(),
            target_session: Some("ses_revive".into()),
            owner_provider: "prov".into(),
            intent_epoch: 1,
            transport: Some("in_process".into()),
            payload_json: "{}".into(),
            next_reconcile_at: 40 + WINDOW,
            reconcile_deadline: None,
        };
        let version = fixture.row_version("bg_revive");
        assert!(matches!(
            fixture
                .store()
                .claim_follow_up("bg_revive", version, &prompt, 40 + WINDOW)
                .unwrap(),
            TaskCasOutcome::Applied { .. }
        ));
        // The follow-up's own commit brings the scope back.
        let row = fixture.worker("bg_revive");
        assert_eq!(row.removed_at, None);
        assert_eq!(row.scope_epoch, 2, "the expired epoch is never sent again");
    }

    #[test]
    fn ended_worker_recovery_changes_only_the_epoch_and_persists_the_floor() {
        let mut fixture = Fixture::new("ended-worker-floor");
        fixture.launch("bg_ended", "ses_parent", None);
        let before = fixture.worker("bg_ended");
        fixture.store().with_conn(|conn| {
            conn.execute("UPDATE manager_task SET task_state='running' WHERE background_task_id='bg_ended'", [])?;
            conn.execute("UPDATE session_scope SET epoch_floor=84 WHERE scope_ref=?1", [&before.scope_ref])?;
            Ok(())
        }).unwrap();
        assert_eq!(
            fixture
                .store()
                .recover_ended_worker_scope(&before.scope_ref, before.scope_epoch)
                .unwrap(),
            Some(85)
        );
        let mut expected = before.clone();
        expected.scope_epoch = 85;
        assert_eq!(fixture.worker("bg_ended"), expected);
        assert_eq!(
            fixture
                .store()
                .recover_ended_worker_scope(&before.scope_ref, before.scope_epoch)
                .unwrap(),
            None
        );
        fixture.reopen();
        assert_eq!(fixture.worker("bg_ended"), expected);
        assert_eq!(
            fixture
                .store()
                .session_scope_epoch_floor(&before.scope_ref)
                .unwrap(),
            Some(85)
        );
    }

    #[test]
    fn ended_worker_recovery_does_not_advance_a_starting_worker() {
        let fixture = Fixture::new("starting-worker-floor");
        fixture.launch("bg_starting", "ses_parent", None);
        fixture.store().with_conn(|conn| conn.execute("UPDATE manager_task SET task_state='starting' WHERE background_task_id='bg_starting'", [])).unwrap();
        let before = fixture.worker("bg_starting");
        assert_eq!(
            fixture
                .store()
                .recover_ended_worker_scope(&before.scope_ref, before.scope_epoch)
                .unwrap(),
            None
        );
        assert_eq!(fixture.worker("bg_starting"), before);
    }

    #[test]
    fn a_refused_head_registration_retains_its_epoch_floor_after_restart_and_move() {
        let mut fixture = Fixture::new("head-epoch-floor");
        fixture.add_head("head", "project", "session");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        let head = fixture.head("head");
        assert!(fixture
            .store()
            .stage_head_scope_registration(&head, 84, None)
            .unwrap());
        assert!(!fixture
            .store()
            .finish_head_scope_registration(&head.scope_ref, 84, false, 6)
            .unwrap());
        fixture.reopen();
        assert_eq!(
            fixture
                .store()
                .session_scope_epoch_floor(&head.scope_ref)
                .unwrap(),
            Some(84)
        );
        assert!(!fixture
            .store()
            .stage_head_scope_registration(&head, 84, None)
            .unwrap());
        assert!(fixture
            .store()
            .pending_head_scope_registration(&head.scope_ref)
            .unwrap()
            .is_none());
        fixture.move_head("head", "new-session");
        fixture.store().reconcile_session_scopes(7, WINDOW).unwrap();
        assert_eq!(fixture.head("head").scope_epoch, 85);
        assert_eq!(
            fixture
                .store()
                .session_scope_epoch_floor(&head.scope_ref)
                .unwrap(),
            Some(85)
        );
    }

    #[test]
    fn pending_head_registration_survives_restart_but_cannot_cross_a_residence_move() {
        let mut fixture = Fixture::new("pending-registration-move");
        fixture.add_head("head", "project", "session");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        let before = fixture.head("head");
        assert!(fixture
            .store()
            .stage_head_scope_registration(&before, before.scope_epoch + 1, Some(&"a".repeat(64)))
            .unwrap());
        assert_eq!(fixture.head("head"), before);
        fixture.reopen();
        assert!(fixture
            .store()
            .pending_head_scope_registration(&before.scope_ref)
            .unwrap()
            .is_some());
        fixture.move_head("head", "new-session");
        fixture.store().reconcile_session_scopes(6, WINDOW).unwrap();
        let moved = fixture.head("head");
        assert_eq!(moved.scope_epoch, before.scope_epoch + 2);
        assert!(fixture
            .store()
            .pending_head_scope_registration(&before.scope_ref)
            .unwrap()
            .is_none());
        assert!(!fixture
            .store()
            .finish_head_scope_registration(&before.scope_ref, before.scope_epoch + 1, true, 7)
            .unwrap());
        assert_eq!(fixture.head("head"), moved);
        assert_eq!(
            fixture
                .store()
                .head_scope_bind_proof_sha256(&moved.scope_ref, moved.scope_epoch)
                .unwrap(),
            None
        );
    }

    #[test]
    fn bind_proof_hash_rotates_only_with_a_new_head_epoch_and_survives_restart() {
        let mut fixture = Fixture::new("bind-proof-hash");
        fixture.add_head("head", "project", "session");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        let before = fixture.head("head");
        let first = "a".repeat(64);
        let second = "b".repeat(64);
        let rotate = |store: &AlfonsoCoreStore, hash: &str, advance: bool| {
            store.with_conn(|connection| connection.execute(
                "UPDATE session_scope SET scope_epoch = scope_epoch + ?2, bind_proof_sha256 = ?3 WHERE scope_ref = ?1",
                params![before.scope_ref, i64::from(advance), hash],
            ))
        };
        assert!(rotate(fixture.store(), &first, false).is_err());
        assert!(rotate(fixture.store(), "A", true).is_err());
        rotate(fixture.store(), &first, true).unwrap();
        let first_epoch = fixture.head("head").scope_epoch;
        assert_eq!(first_epoch, before.scope_epoch + 1);
        assert_eq!(
            fixture
                .store()
                .head_scope_bind_proof_sha256(&before.scope_ref, first_epoch)
                .unwrap(),
            Some(first.clone())
        );
        assert!(rotate(fixture.store(), &second, false).is_err());
        rotate(fixture.store(), &second, true).unwrap();
        fixture.reopen();
        assert_eq!(
            fixture
                .store()
                .head_scope_bind_proof_sha256(&before.scope_ref, first_epoch)
                .unwrap(),
            None
        );
        assert_eq!(
            fixture
                .store()
                .head_scope_bind_proof_sha256(&before.scope_ref, first_epoch + 1)
                .unwrap(),
            Some(second)
        );
        fixture.move_head("head", "other-session");
        fixture.store().reconcile_session_scopes(6, WINDOW).unwrap();
        assert_eq!(
            fixture
                .store()
                .head_scope_bind_proof_sha256(&before.scope_ref, first_epoch + 2)
                .unwrap(),
            None
        );
    }

    #[test]
    fn the_store_refuses_to_lower_an_epoch() {
        let fixture = Fixture::new("regress");
        fixture.launch("bg_regress", "ses_parent", None);
        fixture
            .store()
            .with_conn(|connection| {
                connection.execute(
                    "UPDATE session_scope SET scope_epoch = 3 WHERE task_id='bg_regress'",
                    [],
                )
            })
            .unwrap();
        let error = fixture
            .store()
            .with_conn(|connection| {
                connection.execute(
                    "UPDATE session_scope SET scope_epoch = 2 WHERE task_id='bg_regress'",
                    [],
                )
            })
            .unwrap_err();
        assert!(
            error.to_string().contains("session_scope_epoch_regressed"),
            "{error}"
        );
    }

    #[test]
    fn a_moved_head_takes_the_frozen_ref_above_every_epoch_and_its_workers_follow() {
        const FROZEN: &str = "f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0";
        let fixture = Fixture::new("frozen");
        fixture.add_head("agent_head", "pj-a", "ses_head");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        fixture.launch("bg_child", "ses_head", Some("broca"));
        let minted = fixture.head("agent_head");
        // A registration offered for the local ref raises the floor above the frozen epoch.
        assert!(fixture
            .store()
            .stage_head_scope_registration(&minted, 12, None)
            .unwrap());
        assert!(fixture
            .store()
            .adopt_frozen_head_scope("agent_head", FROZEN, 9, 20)
            .unwrap());
        let head = fixture.head("agent_head");
        assert_eq!(head.scope_ref, FROZEN);
        assert_eq!(head.scope_epoch, 13);
        assert_eq!(head.bound_session, minted.bound_session);
        assert_eq!(
            fixture.store().session_scope_epoch_floor(FROZEN).unwrap(),
            Some(13)
        );
        assert_eq!(
            fixture
                .store()
                .session_scope_epoch_floor(&minted.scope_ref)
                .unwrap(),
            None
        );
        assert!(fixture
            .store()
            .pending_head_scope_registration(FROZEN)
            .unwrap()
            .is_none());
        assert_eq!(
            fixture.worker("bg_child").parent,
            Some(ScopeParentRef {
                scope_ref: FROZEN.into(),
                scope_epoch: 13
            })
        );
        // Taking the same frozen scope again only raises the epoch.
        assert!(fixture
            .store()
            .adopt_frozen_head_scope("agent_head", FROZEN, 9, 21)
            .unwrap());
        assert_eq!(fixture.head("agent_head").scope_epoch, 14);
        // A ref another scope already holds is never taken.
        let worker_ref = fixture.worker("bg_child").scope_ref;
        assert!(!fixture
            .store()
            .adopt_frozen_head_scope("agent_head", &worker_ref, 1, 22)
            .unwrap());
        assert_eq!(fixture.head("agent_head").scope_ref, FROZEN);
        assert!(!fixture
            .store()
            .adopt_frozen_head_scope("no_such_agent", "e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0e0", 1, 22)
            .unwrap());
    }

    #[test]
    fn an_arriving_head_takes_only_a_ref_of_the_shape_core_mints() {
        const CARRIED: &str = "c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0";
        let fixture = Fixture::new("carried");
        fixture.add_head("agent_head", "pj-a", "ses_head");
        fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
        let minted = fixture.head("agent_head").scope_ref;
        let arrive = |scope_ref: &str| {
            let scope = crate::agent_move::HeadScope {
                scope_ref: scope_ref.into(),
                epoch: 9,
            };
            fixture
                .store()
                .with_conn(|connection| continue_head_scope(connection, "agent_head", &scope, 20))
                .unwrap()
        };
        for other in ["", "f0f0", &CARRIED.to_uppercase(), &format!("{CARRIED}0")] {
            assert!(!arrive(other), "{other}");
            assert_eq!(fixture.head("agent_head").scope_ref, minted, "{other}");
        }
        assert!(arrive(CARRIED));
        let head = fixture.head("agent_head");
        assert_eq!(head.scope_ref, CARRIED);
        assert_eq!(head.scope_epoch, 10);
    }
}

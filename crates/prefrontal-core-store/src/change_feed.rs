//! Post-commit change feed for core's store.
//!
//! The writer connection carries one TEMP trigger per observed table and
//! statement kind (insert, update, delete) that reports the table's name to a
//! function registered on that connection. TEMP triggers exist only on the
//! writer connection and are never stored in the database file. A trigger fires
//! for every changed row, including rows written by other (schema) triggers and
//! rows of WITHOUT ROWID tables, which SQLite's update hook skips. Because the
//! triggers sit on the connection rather than in store methods, writes from any
//! code that reaches the writer are seen, whichever module issued the SQL.
//!
//! Only the tables some watch reads are observed
//! (`change_journal::feed_observed_tables`). A per-row trigger costs a function
//! call on every row written, and a delete trigger makes SQLite delete row by
//! row instead of emptying a table in one step, so every other table carries no
//! trigger and pays nothing.
//!
//! A transaction's tables are buffered while it is open, dropped if it rolls
//! back, and published only after its COMMIT has returned, so the commit is
//! visible to new readers before any subscriber hears about it. Publishing
//! advances one process-local counter and hands the event to each subscriber
//! without waiting on any of them: a subscriber's pending state is a set of
//! table names and a sequence number, merged under a lock that its owner holds
//! only to take that state, so a subscriber that never reads cannot make a
//! writer wait or make its own pending state grow past the schema's table count.

use std::collections::{BTreeSet, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::Duration;

use rusqlite::Connection;

use crate::change_journal::JournalOp;
pub(crate) use app_keys::{app_input_is_keyed, AppCaptureGuard};
use app_keys::{AppCapture, AppCommitIds, AppIds, AppScope};

/// Called on the writer's thread right after an event is merged into a
/// subscription. It must return promptly and must not block; a typical waker
/// marks an async task runnable.
pub type ChangeWaker = Arc<dyn Fn() + Send + Sync>;

mod app_keys;
mod execution_changes;
mod inbox;
mod outbox_enqueues;
pub(crate) use execution_changes::observed_inputs as execution_observed_inputs;
pub use execution_changes::ExecutionFence;
pub use inbox::InboxMarks;

/// The row of `module_config` that keeps when the computer slept. It is no setting, and it is
/// written while nothing else happens, so its writes aren't reported: they would wake every
/// pass that reads the settings.
pub const COMPUTER_SLEEPS_KEY: &str = "computer_sleeps";

/// The row of `module_config` that keeps the store's own time. It is written every minute in
/// which anything else changed, so its writes aren't reported either.
pub const STORE_TIME_KEY: &str = "store_time";

/// Restore progress is startup bookkeeping, not a settings change.
pub(crate) const RESTORED_KEY: &str = "restored";
pub(crate) const ADMISSION_CONFIG_INPUT: &str = "fonso_admission_config";

pub(crate) const BOARD_REVIEW_TABLES: &[&str] = &[
    "work_item_executions",
    "work_items",
    "manager_task_result",
    "manager_task_evaluation",
    "work_dispatch_intent",
];

// The waiting query and its delivery selection both have to see the commit.
pub(crate) const WAITING_REVIEW_TABLES: &[&str] = &[
    "work_item_executions",
    "work_items",
    "work_owner",
    "manager_task",
    "manager_task_result",
    "work_dispatch_intent",
    "effect_intent",
];

/// One published commit: the tables it changed and its sequence number.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangeEvent {
    pub seq: u64,
    pub tables: Arc<BTreeSet<String>>,
}

/// What a subscription accumulated since its owner last took it: every table
/// any of those commits changed (restricted to the subscription's filter) and
/// the newest such commit's sequence number.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChangeWake {
    pub through_seq: u64,
    pub tables: BTreeSet<String>,
    pub(crate) app_ids: AppIds,
}

impl ChangeWake {
    pub(crate) fn merge(&mut self, other: Self) {
        self.through_seq = self.through_seq.max(other.through_seq);
        self.tables.extend(other.tables);
        self.app_ids.merge(&other.app_ids);
    }
}

/// Tables changed by transactions on the writer connection, as its TEMP
/// triggers and commit/rollback hooks report them. Only the writer thread
/// mutates this state, from SQLite callbacks or `ChangeFeed::publish_committed`
/// after a writer callback returns.
#[derive(Default)]
struct Capture {
    /// Tables changed by the transaction that is currently open.
    open: HashSet<String>,
    /// The commit hook fired for `open`. The commit completes after the hook
    /// returns, so `open` is moved to `committed` only once the connection is
    /// seen outside that transaction (back in autocommit, or writing a row of
    /// a later transaction). A COMMIT that fails and is then rolled back
    /// clears this through the rollback hook.
    commit_requested: bool,
    /// Completed commits not yet published, oldest first.
    committed: Vec<(BTreeSet<String>, AppCommitIds)>,
    committed_revision: u64,
    manager_task_revision: u64,
    worktree_launch_changed: bool,
    worktree_launch_revision: u64,
    board_review_revision: u64,
    waiting_review_revision: u64,
    fleet_residence_revision: u64,
    details_executions: execution_changes::ExecutionChanges,
    inbox: inbox::InboxCapture,
    app: AppCapture,
}

impl Capture {
    fn touch_table(&mut self, table: &str) {
        // A row change after a requested commit belongs to a later
        // transaction, so that commit has completed.
        self.finish_requested_commit();
        if table == WORKTREE_LAUNCH_INPUT {
            self.worktree_launch_changed = true;
        } else if !self.open.contains(table) {
            self.open.insert(table.to_owned());
        }
    }

    fn finish_requested_commit(&mut self) {
        if self.commit_requested {
            self.commit_requested = false;
            self.committed_revision += 1;
            let tables = std::mem::take(&mut self.open);
            self.details_executions
                .commit(&tables, self.committed_revision);
            let app_ids = std::mem::take(&mut self.app.open);
            self.inbox.commit(&tables);
            if tables.contains("manager_task") {
                self.manager_task_revision += 1;
            }
            if std::mem::take(&mut self.worktree_launch_changed) {
                self.worktree_launch_revision += 1;
            }
            if BOARD_REVIEW_TABLES
                .iter()
                .any(|table| tables.contains(*table))
            {
                self.board_review_revision += 1;
            }
            if WAITING_REVIEW_TABLES
                .iter()
                .any(|table| tables.contains(*table))
            {
                self.waiting_review_revision += 1;
            }
            if crate::fleet_status::residence_touched(&tables) {
                self.fleet_residence_revision += 1;
            }
            if !tables.is_empty() {
                self.committed.push((tables.into_iter().collect(), app_ids));
            }
        }
    }
}

struct SubscriptionShared {
    /// None subscribes to every table.
    filter: Option<BTreeSet<String>>,
    app_scope: Option<AppScope>,
    pending: Mutex<Option<ChangeWake>>,
    ready: Condvar,
    waker: Mutex<Option<ChangeWaker>>,
}

impl SubscriptionShared {
    fn offer(&self, event: &ChangeEvent, app_ids: &AppCommitIds) {
        let matched: BTreeSet<String> = match &self.filter {
            None => event.tables.iter().cloned().collect(),
            Some(filter) => event
                .tables
                .iter()
                .filter(|table| filter.contains(*table))
                .cloned()
                .collect(),
        };
        if matched.is_empty() {
            return;
        }
        {
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            let wake = pending.get_or_insert_with(ChangeWake::default);
            wake.through_seq = wake.through_seq.max(event.seq);
            if let Some(scope) = self.app_scope {
                app_keys::merge_wake_ids(&mut wake.app_ids, scope, &matched, app_ids);
            }
            wake.tables.extend(matched);
        }
        self.ready.notify_all();
        let waker = self.waker.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(waker) = waker {
            waker();
        }
    }
}

/// A registration with the feed. Dropping it unsubscribes.
pub struct ChangeSubscription {
    shared: Arc<SubscriptionShared>,
}

impl ChangeSubscription {
    /// Take everything accumulated since the last take, if anything.
    pub fn take(&self) -> Option<ChangeWake> {
        self.shared
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    /// Inspect owed changes without claiming that the reader has seen them.
    pub(crate) fn peek(&self) -> Option<ChangeWake> {
        self.shared
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Wait up to `timeout` for a matching commit, then take what accumulated.
    pub fn wait_timeout(&self, timeout: Duration) -> Option<ChangeWake> {
        let pending = self
            .shared
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (mut pending, _) = self
            .shared
            .ready
            .wait_timeout_while(pending, timeout, |pending| pending.is_none())
            .unwrap_or_else(|e| e.into_inner());
        pending.take()
    }

    /// Wait up to `timeout` for a matching commit without taking it, so the
    /// owner can take it under its own lock. True when one is waiting.
    pub fn wait_pending(&self, timeout: Duration) -> bool {
        let pending = self
            .shared
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (pending, _) = self
            .shared
            .ready
            .wait_timeout_while(pending, timeout, |pending| pending.is_none())
            .unwrap_or_else(|e| e.into_inner());
        pending.is_some()
    }

    /// Install the callback run after each matching publish. Replaces any
    /// earlier waker.
    pub fn set_waker(&self, waker: ChangeWaker) {
        *self.shared.waker.lock().unwrap_or_else(|e| e.into_inner()) = Some(waker);
    }

    /// True when this subscription would accept a change to `table`.
    pub fn watches(&self, table: &str) -> bool {
        self.shared
            .filter
            .as_ref()
            .is_none_or(|filter| filter.contains(table))
    }
}

#[derive(Default)]
struct Subscribers(Mutex<Vec<Weak<SubscriptionShared>>>);

impl Subscribers {
    fn subscribe(&self, tables: Option<&[&str]>) -> ChangeSubscription {
        self.subscribe_with_scope(tables, None)
    }

    fn subscribe_with_scope(
        &self,
        tables: Option<&[&str]>,
        app_scope: Option<AppScope>,
    ) -> ChangeSubscription {
        let shared = Arc::new(SubscriptionShared {
            filter: tables.map(|tables| tables.iter().map(|t| (*t).to_owned()).collect()),
            app_scope,
            pending: Mutex::new(None),
            ready: Condvar::new(),
            waker: Mutex::new(None),
        });
        let mut subscribers = self.0.lock().unwrap_or_else(|e| e.into_inner());
        subscribers.retain(|weak| weak.strong_count() > 0);
        subscribers.push(Arc::downgrade(&shared));
        ChangeSubscription { shared }
    }

    fn offer(&self, event: &ChangeEvent, app_ids: &AppCommitIds) {
        let live = {
            let mut subscribers = self.0.lock().unwrap_or_else(|e| e.into_inner());
            subscribers.retain(|weak| weak.strong_count() > 0);
            subscribers
                .iter()
                .filter_map(Weak::upgrade)
                .collect::<Vec<_>>()
        };
        for subscriber in live {
            subscriber.offer(event, app_ids);
        }
    }
}

/// The store's post-commit change feed. One per open store; in production that
/// is one per core process.
pub struct ChangeFeed {
    counter: AtomicU64,
    incarnation: String,
    capture: Arc<Mutex<Capture>>,
    subscribers: Subscribers,
    outbox_enqueues: outbox_enqueues::OutboxEnqueues,
}

impl Default for ChangeFeed {
    fn default() -> Self {
        Self::new()
    }
}

impl ChangeFeed {
    pub fn new() -> Self {
        Self {
            counter: AtomicU64::new(0),
            incarnation: mint_incarnation(),
            capture: Arc::default(),
            subscribers: Subscribers::default(),
            outbox_enqueues: outbox_enqueues::OutboxEnqueues::default(),
        }
    }

    /// The sequence number of the newest published commit (0 before any).
    /// The counter lives only in this process and is never read from or
    /// written to the store, so it restarts with the process.
    pub fn current_seq(&self) -> u64 {
        self.counter.load(Ordering::SeqCst)
    }

    /// A cache fence for manager-task reads. A relevant commit may already be
    /// visible to SQLite readers before the writer publishes it to subscribers.
    pub fn manager_task_revision(&self) -> Option<u64> {
        let capture = self.capture.lock().ok()?;
        if capture.commit_requested && capture.open.contains("manager_task") {
            return None;
        }
        Some(capture.manager_task_revision)
    }

    /// A fence for the pool ranking's launch time and repository inputs. A
    /// matching commit must make the fence unavailable before it is visible.
    pub fn worktree_launch_revision(&self) -> Option<u64> {
        let capture = self.capture.lock().ok()?;
        if capture.commit_requested && capture.worktree_launch_changed {
            return None;
        }
        Some(capture.worktree_launch_revision)
    }

    /// Like the manager-task fence, but only for the board-review list's other
    /// inputs. A subscriber alone cannot detect a commit before publication.
    pub(crate) fn board_review_revision(&self) -> Option<u64> {
        let capture = self.capture.lock().ok()?;
        if capture.commit_requested
            && BOARD_REVIEW_TABLES
                .iter()
                .any(|table| capture.open.contains(*table))
        {
            return None;
        }
        Some(capture.board_review_revision)
    }

    /// Like the board-review fence, but includes launch owners and revision prompts.
    pub(crate) fn waiting_review_revision(&self) -> Option<u64> {
        let capture = self.capture.lock().ok()?;
        if capture.commit_requested
            && WAITING_REVIEW_TABLES
                .iter()
                .any(|table| capture.open.contains(*table))
        {
            return None;
        }
        Some(capture.waiting_review_revision)
    }

    pub(crate) fn fleet_residence_revision(&self) -> Option<u64> {
        let capture = self.capture.lock().ok()?;
        if capture.commit_requested && crate::fleet_status::residence_touched(&capture.open) {
            return None;
        }
        Some(capture.fleet_residence_revision)
    }

    /// A random 128-bit id minted when this feed was created, as 32 lowercase
    /// hex characters. It is never read from the store, so a restart or a
    /// restored database always yields a different value.
    pub fn incarnation(&self) -> &str {
        &self.incarnation
    }

    /// Subscribe to commits touching any of `tables`, or to every commit when
    /// `tables` is None. Only observed tables (see the module docs) are ever
    /// reported.
    pub fn subscribe(&self, tables: Option<&[&str]>) -> ChangeSubscription {
        self.subscribers.subscribe(tables)
    }

    pub(crate) fn subscribe_journal(&self, op: JournalOp) -> ChangeSubscription {
        self.subscribers
            .subscribe_with_scope(Some(op.input_tables()), AppScope::for_op(op))
    }

    /// Dedicated signal for committed outbox enqueues, not stamps, prunes or other writes.
    /// Subscribe before draining so enqueues during or after the read leave a pending wake.
    pub fn subscribe_outbox_enqueues(&self) -> ChangeSubscription {
        self.outbox_enqueues.subscribe()
    }

    /// Install the recording function, the TEMP triggers for each of `tables`
    /// that exists, and the commit and rollback hooks on the writer
    /// connection. Replaces any commit, rollback or update hook already installed
    /// there. Every table is created by migrations at open, before the store
    /// calls this.
    pub(crate) fn install(
        &self,
        conn: &mut Connection,
        tables: &BTreeSet<&'static str>,
    ) -> rusqlite::Result<()> {
        let capture = Arc::clone(&self.capture);
        conn.create_scalar_function(
            CHANGE_FUNCTION,
            1,
            // Deterministic would let SQLite skip repeated calls; every row
            // must reach the function, so it is declared non-deterministic.
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            move |ctx| {
                // Borrow the name: this runs for every row written to an
                // observed table, so it allocates only for a table's first
                // row in a transaction.
                let table = ctx
                    .get_raw(0)
                    .as_str()
                    .map_err(|e| rusqlite::Error::UserFunctionError(Box::new(e)))?;
                capture
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .touch_table(table);
                Ok(rusqlite::types::Null)
            },
        )?;
        self.install_inbox_target_function(conn)?;
        self.install_app_touch(conn)?;
        // Views (such as `agent` on cut stores) are skipped: their writes land
        // in base tables, which carry their own triggers when observed.
        let existing = conn
            .prepare("SELECT name FROM main.sqlite_schema WHERE type = 'table'")?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<HashSet<_>>>()?;
        if existing.contains("bus_outbox") {
            self.outbox_enqueues.install(conn)?;
        }
        self.install_execution_changes(conn, &existing)?;
        let mut ddl = String::new();
        for table in tables.iter().filter(|table| existing.contains(**table)) {
            let quoted = quote_identifier(table);
            let literal = table.replace('\'', "''");
            for (suffix, event) in [("i", "INSERT"), ("u", "UPDATE"), ("d", "DELETE")] {
                let trigger = quote_identifier(&format!("{CHANGE_FUNCTION}_{suffix}_{table}"));
                let touch = inbox::target_touch_sql(table, event).unwrap_or_else(|| {
                    match app_keys::app_columns(table, event) {
                        Some((old, new)) => format!("{CHANGE_FUNCTION}('{literal}', {old}, {new})"),
                        None => format!("{CHANGE_FUNCTION}('{literal}')"),
                    }
                });
                let condition = match (*table, event) {
                    ("module_config", "DELETE") => {
                        format!("WHEN COALESCE(OLD.key,'') NOT IN ('{COMPUTER_SLEEPS_KEY}','{STORE_TIME_KEY}','{RESTORED_KEY}')")
                    }
                    ("module_config", _) => {
                        format!("WHEN COALESCE(NEW.key,'') NOT IN ('{COMPUTER_SLEEPS_KEY}','{STORE_TIME_KEY}','{RESTORED_KEY}')")
                    }
                    _ => String::new(),
                };
                ddl.push_str(&format!(
                    "CREATE TEMP TRIGGER IF NOT EXISTS {trigger} AFTER {event} ON main.{quoted}
                     {condition} BEGIN SELECT {touch}; END;\n"
                ));
                if *table == "module_config" && tables.contains(ADMISSION_CONFIG_INPUT) {
                    // Restore-marker writes do not wake inbox delivery, and
                    // ordinary settings changes do not affect fleet admission.
                    let relevant = |row| {
                        format!(
                        "{row}.key IN ('replaced_computer','{RESTORED_KEY}') OR {row}.key GLOB 'restore_head_folder:*'"
                    )
                    };
                    let when = match event {
                        "INSERT" => relevant("NEW"),
                        "DELETE" => relevant("OLD"),
                        _ => format!("{} OR {}", relevant("OLD"), relevant("NEW")),
                    };
                    ddl.push_str(&format!(
                        "CREATE TEMP TRIGGER IF NOT EXISTS {CHANGE_FUNCTION}_{suffix}_{ADMISSION_CONFIG_INPUT}
                         AFTER {event} ON main.{quoted} WHEN {when}
                         BEGIN SELECT {CHANGE_FUNCTION}('{ADMISSION_CONFIG_INPUT}'); END;\n"
                    ));
                }
            }
        }
        conn.execute_batch(&ddl)?;
        if tables.contains(crate::fleet_status::pauses::PAUSE_INPUT)
            && existing.contains("runner_head_observation")
        {
            crate::fleet_status::pauses::install_triggers(conn, CHANGE_FUNCTION)?;
        }
        if tables.contains(crate::room_hub::WAKE_TENURE_INPUT) {
            install_room_hub_tenure_triggers(conn, &existing)?;
        }
        let capture = Arc::clone(&self.capture);
        conn.commit_hook(Some(move || {
            crate::request::commit_requested();
            let mut capture = capture.lock().unwrap_or_else(|e| e.into_inner());
            if !capture.open.is_empty()
                || capture.worktree_launch_changed
                || capture.details_executions.pending_keys()
            {
                capture.commit_requested = true;
            }
            // Returning true would turn the COMMIT into a rollback; false lets
            // it proceed.
            false
        }))?;
        let capture = Arc::clone(&self.capture);
        conn.rollback_hook(Some(move || {
            let mut capture = capture.lock().unwrap_or_else(|e| e.into_inner());
            capture.open.clear();
            capture.inbox.discard_open();
            capture.app.open = AppCommitIds::default();
            capture.worktree_launch_changed = false;
            capture.details_executions.discard();
            capture.commit_requested = false;
        }))
    }

    pub(crate) fn install_worktree_launch_triggers(
        &self,
        conn: &Connection,
    ) -> rusqlite::Result<()> {
        // Match WORKTREE_POOL_RECENT_LAUNCH_REPOS_SQL's text-only repoRoot.
        // The cutoff moves over time, so record changes to any qualifying launch.
        let repo = |row| {
            format!(
                "(CASE WHEN json_valid({row}.worktree_json) THEN
                   CASE WHEN json_type({row}.worktree_json, '$.repoRoot') = 'text'
                        THEN json_extract({row}.worktree_json, '$.repoRoot') END END)"
            )
        };
        let old = repo("OLD");
        let new = repo("NEW");
        for (suffix, event, condition) in [
            ("i", "INSERT", format!("{new} IS NOT NULL")),
            (
                "u",
                "UPDATE OF time_created, worktree_json",
                format!("{old} IS NOT {new} OR ({new} IS NOT NULL AND OLD.time_created IS NOT NEW.time_created)"),
            ),
            ("d", "DELETE", format!("{old} IS NOT NULL")),
        ] {
            conn.execute_batch(&format!(
                "CREATE TEMP TRIGGER IF NOT EXISTS core_worktree_launch_{suffix}
                 AFTER {event} ON main.manager_task WHEN {condition}
                 BEGIN SELECT {CHANGE_FUNCTION}('{WORKTREE_LAUNCH_INPUT}'); END;"
            ))?;
        }
        Ok(())
    }

    /// Publish every commit that has completed on `conn`. Call on the writer
    /// connection after a writer callback returns, while still holding the
    /// writer: a commit's COMMIT statement has returned by then, so new
    /// readers already see it.
    pub(crate) fn publish_committed(&self, conn: &Connection) {
        let committed = {
            let mut capture = self.capture.lock().unwrap_or_else(|e| e.into_inner());
            if conn.is_autocommit() {
                capture.finish_requested_commit();
                // Back outside any transaction, recorded tables whose
                // transaction never reached the commit hook (so
                // `commit_requested` is false) were never committed; nothing
                // reached readers, so nothing is sent.
                capture.open.clear();
                capture.inbox.discard_open();
                capture.app.open = AppCommitIds::default();
                capture.worktree_launch_changed = false;
                capture.details_executions.discard();
            }
            std::mem::take(&mut capture.committed)
        };
        for (tables, app_ids) in committed {
            self.publish_with_app_ids(tables, &app_ids);
        }
        self.outbox_enqueues.publish_committed(conn);
    }

    pub(crate) fn publish(&self, tables: BTreeSet<String>) {
        self.publish_with_app_ids(tables, &AppCommitIds::default());
    }

    fn publish_with_app_ids(&self, tables: BTreeSet<String>, app_ids: &AppCommitIds) {
        let seq = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        let event = ChangeEvent {
            seq,
            tables: Arc::new(tables),
        };
        self.subscribers.offer(&event, app_ids);
    }
}

/// The SQL function the writer's TEMP triggers call with a changed table's name.
const CHANGE_FUNCTION: &str = "core_change_feed_touch";
const WORKTREE_LAUNCH_INPUT: &str = "worktree_launch_input";

fn install_room_hub_tenure_triggers(
    conn: &Connection,
    tables: &HashSet<String>,
) -> rusqlite::Result<()> {
    use crate::room_hub::WAKE_TENURE_INPUT;

    // Other subscribers still watch all writes to these tables. Only the tenure
    // census can ignore cursor updates and changes to transcript metadata.
    for (table, keys) in [
        ("rooms", &["room_id", "hub_mode"][..]),
        (
            "room_members",
            &["room_id", "agent_id", "member_key", "created_at"][..],
        ),
    ] {
        if !tables.contains(table) {
            continue;
        }
        let changed = keys
            .iter()
            .map(|key| format!("OLD.{key} IS NOT NEW.{key}"))
            .collect::<Vec<_>>()
            .join(" OR ");
        let keys = keys.join(", ");
        conn.execute_batch(&format!(
            "CREATE TEMP TRIGGER IF NOT EXISTS core_room_hub_tenure_i_{table} AFTER INSERT ON main.{table}
               BEGIN SELECT {CHANGE_FUNCTION}('{WAKE_TENURE_INPUT}'); END;
             CREATE TEMP TRIGGER IF NOT EXISTS core_room_hub_tenure_d_{table} AFTER DELETE ON main.{table}
               BEGIN SELECT {CHANGE_FUNCTION}('{WAKE_TENURE_INPUT}'); END;
             CREATE TEMP TRIGGER IF NOT EXISTS core_room_hub_tenure_u_{table} AFTER UPDATE OF {keys} ON main.{table}
               WHEN {changed}
               BEGIN SELECT {CHANGE_FUNCTION}('{WAKE_TENURE_INPUT}'); END;"
        ))?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "change_feed_revision_tests.rs"]
mod revision_tests;

fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// 128 random bits. std seeds `RandomState`'s hasher keys from the operating
/// system's randomness; four hashes from fresh hashers are mixed with the time,
/// the process id and a per-process count, so two feeds in one process differ
/// too.
fn mint_incarnation() -> String {
    use std::hash::{BuildHasher, Hasher};
    static MINTED: AtomicU64 = AtomicU64::new(0);
    let mut material = Vec::with_capacity(64);
    for lane in 0u8..4 {
        let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
        hasher.write_u8(lane);
        material.extend_from_slice(&hasher.finish().to_le_bytes());
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    material.extend_from_slice(&nanos.to_le_bytes());
    material.extend_from_slice(&std::process::id().to_le_bytes());
    material.extend_from_slice(&MINTED.fetch_add(1, Ordering::Relaxed).to_le_bytes());
    blake3::hash(&material).to_hex()[..32].to_owned()
}

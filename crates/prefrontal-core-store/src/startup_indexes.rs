//! Indexes whose source tables are too large to scan during store open.

use std::borrow::Cow;
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rusqlite::{ffi, Connection, Transaction, TransactionBehavior};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub(crate) struct StartupIndex {
    slot: u8,
    name: &'static str,
    table: &'static str,
    create: &'static str,
    fallback_hint: &'static str,
}

pub(crate) const CONSULT_FIRE: StartupIndex = StartupIndex {
    slot: 0,
    name: "consult_live_fire_state",
    table: "consult",
    create: include_str!("startup_indexes/754_consult_live_fire_state_index.sql"),
    fallback_hint: "",
};
pub(crate) const SETTLED_INTENTS: StartupIndex = StartupIndex {
    slot: 1,
    name: "effect_intent_prunable_settled_idx",
    table: "effect_intent",
    create: include_str!("startup_indexes/771_effect_intent_prunable_settled_index.sql"),
    fallback_hint: "",
};
pub(crate) const STRANDED_TASKS: StartupIndex = StartupIndex {
    slot: 2,
    name: "manager_task_stranded_repair_source_idx",
    table: "manager_task",
    create: include_str!("startup_indexes/772_stranded_execution_task_source.sql"),
    fallback_hint: "",
};
pub(crate) const LATE_VERDICT: StartupIndex = StartupIndex {
    slot: 3,
    name: "idx_llm_attempt_late_verdict_eligible",
    table: "llm_attempt",
    create: include_str!("startup_indexes/773_late_verdict_recovery_eligible.sql"),
    fallback_hint: "",
};
pub(crate) const SUPERSEDED_WAKE: StartupIndex = StartupIndex {
    slot: 4,
    name: "wake_fire_superseded_retention_idx",
    table: "wake_fire",
    create: include_str!("startup_indexes/775_wake_superseded_retention_index.sql"),
    fallback_hint: "",
};
pub(crate) const RUN_SCOPE_CATALOG: StartupIndex = StartupIndex {
    slot: 5,
    name: "codemode_run_scope_catalog_retention_idx",
    table: "codemode_run_scope",
    create: include_str!("startup_indexes/779_run_scope_catalog_retention.sql"),
    fallback_hint: "",
};
const PAUSE_HISTORY: StartupIndex = StartupIndex {
    slot: 6,
    name: "manager_task_pause_event_task_seq_idx",
    table: "manager_task_pause_event",
    create: include_str!("startup_indexes/782_manager_task_pause_event_task_seq.sql"),
    fallback_hint: "",
};
pub(crate) const PENDING_PAYLOAD_AGING: StartupIndex = StartupIndex {
    slot: 7,
    name: "idx_llm_attempt_pending_payload_aging",
    table: "llm_attempt",
    create: include_str!("startup_indexes/827_llm_attempt_pending_payload_aging_index.sql"),
    fallback_hint: "",
};
pub(crate) const SLOT_PROMPTS: StartupIndex = StartupIndex {
    slot: 8,
    name: "manager_task_slot_prompt_idx",
    table: "manager_task",
    create: include_str!("startup_indexes/791_manager_task_slot_prompt_index.sql"),
    fallback_hint: "",
};
pub(crate) const OPEN_WORK_STATUS_CREATOR: StartupIndex = StartupIndex {
    slot: 9,
    name: "work_items_work_status_open_creator_idx",
    table: "work_items",
    create: include_str!("startup_indexes/792_work_status_open_creator_index.sql"),
    fallback_hint: " INDEXED BY work_items_work_status_owner_idx",
};
const RETIRED_USER_ASKS: StartupIndex = StartupIndex {
    slot: 10,
    name: "ask_requests_retired_owner_pending_idx",
    table: "ask_requests",
    create: include_str!("startup_indexes/794_retired_user_ask_index.sql"),
    fallback_hint: "",
};
const RETIRED_SWITCH_RELEASE: StartupIndex = StartupIndex {
    slot: 11,
    name: "runner_head_harness_switch_retired_release_idx",
    table: "runner_head_harness_switch",
    create: include_str!("startup_indexes/795_retired_switch_release_index.sql"),
    fallback_hint: "",
};
pub(crate) const EXECUTION_ORIGIN_NULL_INDEX: &str = "work_execution_missing_origin_idx";
const EXECUTION_ORIGINS: StartupIndex = StartupIndex {
    slot: 12,
    name: EXECUTION_ORIGIN_NULL_INDEX,
    table: "work_item_executions",
    create: include_str!("startup_indexes/796_work_execution_missing_origin_index.sql"),
    fallback_hint: "",
};
pub(crate) const HEAD_ASK_SIDEKICKS: StartupIndex = StartupIndex {
    slot: 13,
    name: "agent_sidekick_work_session_idx",
    table: "agent_sidekick_work",
    create: include_str!("startup_indexes/803_agent_sidekick_work_session_index.sql"),
    fallback_hint: "",
};
pub(crate) const PEER_SETTLED_RETENTION: StartupIndex = StartupIndex {
    slot: 14,
    name: "peer_messages_settled_retention_idx",
    table: "peer_messages",
    create: include_str!("startup_indexes/804_peer_messages_settled_retention.sql"),
    fallback_hint: "",
};
pub(crate) const DELIVERY_BODY_RETENTION: StartupIndex = StartupIndex {
    slot: 15,
    name: "agent_delivery_body_retention_idx",
    table: "agent_delivery",
    create: include_str!("startup_indexes/805_agent_delivery_body_retention.sql"),
    fallback_hint: "",
};

pub(crate) const SCOPE_RETENTION_INDEXES: &[StartupIndex] = &[
    StartupIndex {
        slot: 16,
        name: "session_scope_removed_retention_idx",
        table: "session_scope",
        create: include_str!("startup_indexes/806_removed_session_scope_retention.sql"),
        fallback_hint: "",
    },
    StartupIndex {
        slot: 17,
        name: "session_scope_live_parent_idx",
        table: "session_scope",
        create: include_str!("startup_indexes/807_live_session_scope_parent.sql"),
        fallback_hint: "",
    },
    StartupIndex {
        slot: 18,
        name: "relay_record_open_scope_idx",
        table: "relay_record",
        create: include_str!("startup_indexes/808_open_relay_scope.sql"),
        fallback_hint: "",
    },
    StartupIndex {
        slot: 19,
        name: "held_worker_ask_live_scope_idx",
        table: "held_worker_ask",
        create: include_str!("startup_indexes/809_live_held_ask_scope.sql"),
        fallback_hint: "",
    },
    StartupIndex {
        slot: 20,
        name: "codemode_run_scope_unsettled_invoking_idx",
        table: "codemode_run_scope",
        create: include_str!("startup_indexes/810_unsettled_run_invoking_scope.sql"),
        fallback_hint: "",
    },
    StartupIndex {
        slot: 21,
        name: "module_config_open_seat_scope_idx",
        table: "module_config",
        create: include_str!("startup_indexes/811_open_seat_permission_scope.sql"),
        fallback_hint: "",
    },
];
pub(crate) const PARENT_ANSWER_REVIVAL: StartupIndex = StartupIndex {
    slot: 22,
    name: "ask_parent_answer_revival_candidates_idx",
    table: "ask_requests",
    create: include_str!("startup_indexes/812_parent_answer_revival_index.sql"),
    fallback_hint: "",
};
pub(crate) const STALE_RUNNING_OBSERVE: StartupIndex = StartupIndex {
    slot: 23,
    name: "observe_runs_stale_running_idx",
    table: "observe_runs",
    create: include_str!("startup_indexes/813_observe_stale_running_index.sql"),
    fallback_hint: "",
};
pub(crate) const TASK_OUTPUT_PARENT_DIRECTORY: StartupIndex = StartupIndex {
    slot: 24,
    name: "manager_task_output_parent_directory_idx",
    table: "manager_task",
    create: include_str!("startup_indexes/815_task_output_parent_directory_index.sql"),
    fallback_hint: "",
};
pub(crate) const TASK_PARENT_PROVISIONAL: StartupIndex = StartupIndex {
    slot: 25,
    name: "manager_task_parent_provisional_cover_idx",
    table: "manager_task",
    create: include_str!("startup_indexes/816_task_parent_provisional_cover_index.sql"),
    fallback_hint: " INDEXED BY manager_task_parent_provisional_identity_idx",
};
pub(crate) const USER_VETO_DEADLINE: StartupIndex = StartupIndex {
    slot: 26,
    name: "ask_user_veto_deadline_idx",
    table: "ask_requests",
    create: include_str!("startup_indexes/817_ask_user_veto_deadline_index.sql"),
    fallback_hint: "",
};
pub(crate) const SETTLED_EPHEMERAL_SESSIONS: StartupIndex = StartupIndex {
    slot: 27,
    name: "entorhinal_ephemeral_session_settled_retention_idx",
    table: "entorhinal_ephemeral_session",
    create: include_str!("startup_indexes/821_settled_ephemeral_session_retention_index.sql"),
    fallback_hint: "",
};
pub(crate) const CHECKOUT_ROLE_POINTERS: StartupIndex = StartupIndex {
    slot: 28,
    name: "role_newest_good_checkout_retention_idx",
    table: "role_newest_good",
    create: include_str!("startup_indexes/822_checkout_role_pointer_retention_index.sql"),
    fallback_hint: "",
};
pub(crate) const CHECKOUT_ROLE_REVISIONS: StartupIndex = StartupIndex {
    slot: 29,
    name: "role_good_revision_checkout_retention_idx",
    table: "role_good_revision",
    create: include_str!("startup_indexes/823_checkout_role_revision_retention_index.sql"),
    fallback_hint: "",
};
pub(crate) const CHECKOUT_ROLE_LEGACY: StartupIndex = StartupIndex {
    slot: 30,
    name: "role_good_revision_legacy_checkout_retention_idx",
    table: "role_good_revision_legacy",
    create: include_str!("startup_indexes/824_checkout_role_legacy_retention_index.sql"),
    fallback_hint: "",
};
pub(crate) const PENDING_NEXT_STEP_HEADS: StartupIndex = StartupIndex {
    slot: 31,
    name: "inbox_item_pending_next_step_heads",
    table: "inbox_item",
    create: include_str!("startup_indexes/829_inbox_pending_next_step_heads_index.sql"),
    fallback_hint: " INDEXED BY inbox_item_pending_targets",
};
pub(crate) const RUNNER_HEAD_JOURNAL_PENDING: StartupIndex = StartupIndex {
    slot: 32,
    name: "runner_head_journal_pending",
    table: "runner_head_journal",
    create: include_str!("startup_indexes/831_runner_head_journal_pending_index.sql"),
    fallback_hint: "",
};
const UNSETTLED_TASK_EFFECTS: StartupIndex = StartupIndex {
    slot: 33,
    name: "effect_intent_unsettled_task_idx",
    table: "effect_intent",
    create: include_str!("startup_indexes/832_effect_intent_unsettled_task_index.sql"),
    fallback_hint: "",
};
pub(crate) const LIVE_RUNNERS: StartupIndex = StartupIndex {
    slot: 34,
    name: "owned_execution_runner_live_idx",
    table: "owned_execution_runner",
    create: include_str!("startup_indexes/835_owned_execution_runner_live_index.sql"),
    fallback_hint: "",
};
const UNDELIVERED_INBOX_STATE: StartupIndex = StartupIndex {
    slot: 35,
    name: "inbox_item_undelivered_state_idx",
    table: "inbox_item",
    create: include_str!("startup_indexes/838_inbox_undelivered_state_index.sql"),
    fallback_hint: " INDEXED BY inbox_item_undelivered_created_idx",
};
pub(crate) const CAMPAIGN_SETTLED_WORK: StartupIndex = StartupIndex {
    slot: 36,
    name: "campaign_settled_work_cover",
    table: "campaign",
    create: include_str!("startup_indexes/839_campaign_settled_work_cover_index.sql"),
    fallback_hint: "",
};
pub(crate) const ENTORHINAL_OPEN_END: StartupIndex = StartupIndex {
    slot: 37,
    name: "entorhinal_session_sync_open_end",
    table: "entorhinal_session_sync",
    create: include_str!("startup_indexes/840_entorhinal_open_end_index.sql"),
    fallback_hint: "",
};
const REVIVAL_PROMPT_INTENT: StartupIndex = StartupIndex {
    slot: 38,
    name: "effect_intent_revival_prompt_idx",
    table: "effect_intent",
    create: include_str!("startup_indexes/841_revival_prompt_intent_index.sql"),
    fallback_hint: "",
};
const BOARD_OPEN_CAMPAIGN_WORK: StartupIndex = StartupIndex {
    slot: 39,
    name: "board_open_campaign_work_idx",
    table: "work_items",
    create: include_str!("startup_indexes/842_board_open_campaign_work_index.sql"),
    fallback_hint: "",
};
pub(crate) const CONSULT_RETENTION_PROOF: StartupIndex = StartupIndex {
    slot: 40,
    name: "consult_retention_proof_idx",
    table: "consult",
    create: include_str!("startup_indexes/843_consult_retention_proof_index.sql"),
    fallback_hint: "",
};
// The builder commits both inbox indexes together. The stamped index is the
// readiness sentinel for the pair.
pub(crate) const PEER_INBOX_STATE: StartupIndex = StartupIndex {
    slot: 41,
    name: "peer_inbox_stamped_state_idx",
    table: "peer_messages",
    create: include_str!("startup_indexes/845_peer_inbox_state_indexes.sql"),
    fallback_hint: "",
};
pub(crate) const LISTABLE_INBOX: StartupIndex = StartupIndex {
    slot: 42,
    name: "inbox_item_listable_target_idx",
    table: "inbox_item",
    create: include_str!("startup_indexes/868_inbox_listable_target_index.sql"),
    fallback_hint: " INDEXED BY inbox_item_due",
};
pub(crate) const INBOX_FILES: StartupIndex = StartupIndex {
    slot: 43,
    name: "inbox_item_files_idx",
    table: "inbox_item",
    create: include_str!("startup_indexes/907_inbox_file_items_index.sql"),
    fallback_hint: "",
};
// Replaces the partial `peer_messages_thread_idx` that a store starts with.
// No statement names either index, so reads need no fallback hint.
const PEER_MESSAGE_PAIR: StartupIndex = StartupIndex {
    slot: 44,
    name: "peer_messages_pair_idx",
    table: "peer_messages",
    create: include_str!("startup_indexes/908_peer_message_pair_index.sql"),
    fallback_hint: "",
};
/// Rows one read transaction covers while the inbox is read ahead of the build.
const READ_AHEAD_ROWS: i64 = 20_000;

pub(crate) const FINISHED_TASK_TEXTS: StartupIndex = StartupIndex {
    slot: 45,
    name: "manager_task_text_expiry_idx",
    table: "manager_task",
    create: include_str!("startup_indexes/911_finished_task_text_expiry_index.sql"),
    fallback_hint: "",
};

pub(crate) const CLOSED_ITEM_BRIEFS: StartupIndex = StartupIndex {
    slot: 46,
    name: "work_items_brief_expiry_idx",
    table: "work_items",
    create: include_str!("startup_indexes/912_closed_item_brief_expiry_index.sql"),
    fallback_hint: "",
};

const INDEXES: &[StartupIndex] = &[
    CONSULT_FIRE,
    SETTLED_INTENTS,
    STRANDED_TASKS,
    LATE_VERDICT,
    SUPERSEDED_WAKE,
    RUN_SCOPE_CATALOG,
    PAUSE_HISTORY,
    PENDING_PAYLOAD_AGING,
    SLOT_PROMPTS,
    OPEN_WORK_STATUS_CREATOR,
    RETIRED_USER_ASKS,
    RETIRED_SWITCH_RELEASE,
    EXECUTION_ORIGINS,
    HEAD_ASK_SIDEKICKS,
    PEER_SETTLED_RETENTION,
    DELIVERY_BODY_RETENTION,
    PARENT_ANSWER_REVIVAL,
    STALE_RUNNING_OBSERVE,
    TASK_OUTPUT_PARENT_DIRECTORY,
    TASK_PARENT_PROVISIONAL,
    USER_VETO_DEADLINE,
    SETTLED_EPHEMERAL_SESSIONS,
    CHECKOUT_ROLE_POINTERS,
    CHECKOUT_ROLE_REVISIONS,
    CHECKOUT_ROLE_LEGACY,
    PENDING_NEXT_STEP_HEADS,
    RUNNER_HEAD_JOURNAL_PENDING,
    UNSETTLED_TASK_EFFECTS,
    LIVE_RUNNERS,
    UNDELIVERED_INBOX_STATE,
    CAMPAIGN_SETTLED_WORK,
    ENTORHINAL_OPEN_END,
    REVIVAL_PROMPT_INTENT,
    BOARD_OPEN_CAMPAIGN_WORK,
    CONSULT_RETENTION_PROOF,
    PEER_INBOX_STATE,
    LISTABLE_INBOX,
    INBOX_FILES,
    PEER_MESSAGE_PAIR,
    FINISHED_TASK_TEXTS,
    CLOSED_ITEM_BRIEFS,
];

fn deferred_indexes() -> impl Iterator<Item = &'static StartupIndex> {
    INDEXES.iter().chain(SCOPE_RETENTION_INDEXES)
}

const _: () = {
    let mut bits = 0;
    let mut i = 0;
    while i < INDEXES.len() + SCOPE_RETENTION_INDEXES.len() {
        let index = if i < INDEXES.len() {
            &INDEXES[i]
        } else {
            &SCOPE_RETENTION_INDEXES[i - INDEXES.len()]
        };
        assert!(
            (index.slot as u32) < u64::BITS,
            "deferred index slot out of range"
        );
        assert!(bits & index.bit() == 0, "duplicate deferred index slot");
        bits |= index.bit();
        i += 1;
    }
};

/// Committed deferred indexes. A reopened store starts with no known bits.
#[derive(Default)]
pub(crate) struct Readiness(AtomicU64);

#[derive(Clone, Copy)]
struct Snapshot {
    connection: *mut ffi::sqlite3,
    ready: u64,
}

thread_local! {
    // Store closures run synchronously. Restrict the mask to the active
    // connection so a raw connection cannot inherit another snapshot's bits.
    static SNAPSHOT: Cell<Option<Snapshot>> = const { Cell::new(None) };
}

#[cfg(test)]
thread_local! {
    static READ_AHEAD_PARTS: Cell<usize> = const { Cell::new(0) };
}

impl Readiness {
    pub(crate) fn load(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    fn mark(&self, bits: u64) {
        self.0.fetch_or(bits, Ordering::Release);
    }

    /// `ready` must be sampled before this connection can pin its snapshot.
    pub(crate) fn in_snapshot<T>(
        &self,
        connection: *mut ffi::sqlite3,
        ready: u64,
        run: impl FnOnce() -> T,
    ) -> T {
        struct Restore<'a> {
            state: &'a Readiness,
            previous: Option<Snapshot>,
            initial: u64,
        }
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                let bits = SNAPSHOT.replace(self.previous).unwrap().ready & !self.initial;
                if bits != 0 {
                    self.state.mark(bits);
                }
            }
        }
        let _restore = Restore {
            state: self,
            previous: SNAPSHOT.replace(Some(Snapshot { connection, ready })),
            initial: ready,
        };
        run()
    }
}

pub(crate) fn index_present(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM pragma_index_info(?1, 'main'))")?
        .query_row([name], |row| row.get(0))
}

impl StartupIndex {
    const fn bit(&self) -> u64 {
        1 << self.slot
    }

    pub(crate) fn present(&self, conn: &Connection) -> rusqlite::Result<bool> {
        // SAFETY: the handle is live for this borrow. The snapshot only uses
        // the address as a key; it never dereferences a saved handle.
        let handle = unsafe { conn.handle() };
        let active = SNAPSHOT
            .get()
            .filter(|snapshot| snapshot.connection == handle);
        if active.is_some_and(|snapshot| snapshot.ready & self.bit() != 0) {
            return Ok(true);
        }
        let present = index_present(conn, self.name)?;
        if let Some(mut snapshot) = active {
            // Do not publish an index seen in a write transaction: its build
            // may still roll back. The builder marks it explicitly after commit.
            // SAFETY: SQLite receives a live handle and a static schema name.
            if present
                && unsafe { ffi::sqlite3_txn_state(handle, c"main".as_ptr()) }
                    != ffi::SQLITE_TXN_WRITE
            {
                snapshot.ready |= self.bit();
                SNAPSHOT.set(Some(snapshot));
            }
        }
        Ok(present)
    }

    pub(crate) fn sql<'a>(
        &self,
        conn: &Connection,
        indexed: &'a str,
    ) -> rusqlite::Result<Cow<'a, str>> {
        if self.present(conn)? {
            Ok(Cow::Borrowed(indexed))
        } else {
            // Until the build commits, remove or replace only the index hint.
            // The predicates and ordering are the same in both query plans.
            Ok(Cow::Owned(self.fallback_sql(indexed)))
        }
    }

    fn fallback_sql(&self, indexed: &str) -> String {
        indexed.replace(&format!(" INDEXED BY {}", self.name), self.fallback_hint)
    }
}

/// Apply the same optional index hints to statements extracted by the store probe.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub fn sql_for_deferred_indexes(conn: &Connection, mut sql: String) -> rusqlite::Result<String> {
    for index in deferred_indexes() {
        if sql.contains(index.name) {
            if let Cow::Owned(fallback) = index.sql(conn, &sql)? {
                sql = fallback;
            }
        }
    }
    Ok(sql)
}

pub(crate) fn prepare_index(
    conn: &Connection,
    name: &str,
    sql: &str,
) -> rusqlite::Result<Option<Duration>> {
    if index_present(conn, name)? {
        return Ok(None);
    }
    startup_writer_transaction(conn, |tx| tx.execute_batch(sql)).map(|(_, elapsed)| Some(elapsed))
}

pub(crate) fn prepare_payload_aging_index(conn: &Connection) -> rusqlite::Result<Option<Duration>> {
    if PENDING_PAYLOAD_AGING.present(conn)? {
        return Ok(None);
    }
    let (built, elapsed) = startup_writer_transaction(conn, |tx| {
        if PENDING_PAYLOAD_AGING.present(tx)? {
            return Ok(false);
        }
        // Existing stores aged payloads without marking the attempt. Mark that
        // history once; publishing the index commits the backfill with it.
        let backfill = "UPDATE llm_attempt AS a SET payload_aging_complete=1
                         WHERE a.payload_aging_complete=0
                           AND a.state IN ('replied','failed','canceled','dead','superseded')
                           AND NOT (EXISTS (SELECT 1 FROM llm_attempt_body b WHERE b.attempt_id=a.attempt_id)
                                 OR EXISTS (SELECT 1 FROM llm_attempt_send_journal j WHERE j.send_id=a.send_id))";
        tx.execute(backfill, [])?;
        tx.execute_batch(PENDING_PAYLOAD_AGING.create)?;
        Ok(true)
    })?;
    Ok(built.then_some(elapsed))
}

/// A post-startup pass gets one immediate transaction per unit of work.
pub(crate) fn startup_writer_transaction<T>(
    conn: &Connection,
    run: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<(T, Duration)> {
    let started = Instant::now();
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    let result = run(&tx)?;
    tx.commit()?;
    Ok((result, started.elapsed()))
}

impl AlfonsoCoreStore {
    pub(crate) fn read_undelivered_inbox<T>(
        &self,
        indexed: &str,
        read: impl Fn(&str) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        if self.deferred_index_readiness.load() & UNDELIVERED_INBOX_STATE.bit() != 0 {
            match read(indexed) {
                // A snapshot opened before the index build committed may still need the fallback query.
                Err(error)
                    if error
                        .to_string()
                        .contains("no such index: inbox_item_undelivered_state_idx") => {}
                result => return result,
            }
        }
        read(&UNDELIVERED_INBOX_STATE.fallback_sql(indexed))
    }

    pub fn retired_agent_cleanup_indexes_ready(&self) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            Ok(RETIRED_USER_ASKS.present(conn)? && RETIRED_SWITCH_RELEASE.present(conn)?)
        })
    }

    /// Retire the obsolete room-post delivery table only after the store is serving.
    pub fn drop_legacy_room_post_table(&self) -> Result<(), CoreStoreError> {
        if !self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='room_post_obligation')",
                [],
                |row| row.get::<_, bool>(0),
            )
        })? {
            return Ok(());
        }
        self.with_conn(|conn| {
            // SQLite removes the table's indexes, triggers and membership
            // foreign key with the table. No version record is needed: the
            // absence of the table is the completion marker.
            startup_writer_transaction(conn, |tx| {
                tx.execute_batch("DROP TABLE IF EXISTS room_post_obligation")
            })?;
            Ok(())
        })
    }

    /// Read every inbox item's source once, on a reader connection, before the file
    /// index is built. The build reads the same pages while it holds the writer. On
    /// an inbox of a million rows that takes most of a minute from disk, but only a
    /// few seconds when the system has the pages in memory already.
    ///
    /// Each part is a read transaction of its own, so the write-ahead log can still
    /// be checkpointed meanwhile. Returns the number of parts.
    fn read_inbox_ahead(&self, rows: i64) -> Result<usize, CoreStoreError> {
        let mut parts = 0;
        let mut after = 0;
        loop {
            let (last, _): (Option<i64>, i64) = self.with_read(|conn| {
                conn.query_row(
                    "SELECT MAX(insert_seq),COUNT(kind) FROM (
                         SELECT insert_seq,json_type(source_json,'$.file_parts') AS kind
                         FROM inbox_item WHERE insert_seq>?1 ORDER BY insert_seq LIMIT ?2)",
                    [after, rows],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
            })?;
            let Some(last) = last else {
                return Ok(parts);
            };
            parts += 1;
            after = last;
            #[cfg(test)]
            READ_AHEAD_PARTS.set(READ_AHEAD_PARTS.get() + 1);
        }
    }

    /// Run after startup on a blocking worker, returning the longest index build.
    pub fn prepare_deferred_migration_indexes(&self) -> Result<Duration, CoreStoreError> {
        let mut longest = Duration::ZERO;
        for index in deferred_indexes() {
            if self.deferred_index_readiness.load() & index.bit() != 0
                || self.with_read(|conn| index.present(conn))?
            {
                continue;
            }
            if index.name == INBOX_FILES.name {
                self.read_inbox_ahead(READ_AHEAD_ROWS)?;
            }
            // Release the writer between builds. A retry skips committed indexes.
            let elapsed = self.with_conn(|conn| {
                if index.name == PENDING_PAYLOAD_AGING.name {
                    prepare_payload_aging_index(conn)
                } else {
                    prepare_index(conn, index.name, index.create)
                }
            })?;
            self.deferred_index_readiness.mark(index.bit());
            if let Some(elapsed) = elapsed {
                // This build's duration is separate from the rate-limited writer
                // timing. The peer inbox pair shares one build transaction.
                let paired = if index.name == PEER_INBOX_STATE.name {
                    " paired_index=peer_inbox_legacy_state_idx"
                } else {
                    ""
                };
                eprintln!(
                    "deferred_migration_index_prepared index={} table={} duration_ms={}{paired}",
                    index.name,
                    index.table,
                    elapsed.as_millis(),
                );
                longest = longest.max(elapsed);
            }
        }
        Ok(longest)
    }
}

#[cfg(test)]
#[path = "startup_index_readiness_tests.rs"]
mod readiness_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drop_legacy_room_post_table_is_deferred_and_removes_rows_and_schema() {
        use prefrontal_core::rooms::{CreateRoomInput, RoomIdentity, RoomKind};

        let scratch = crate::ScratchDir::new("drop-legacy-room-post-table");
        let desc = crate::dev_descriptor(
            "drop-legacy-room-post-table",
            scratch.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&desc).unwrap();
        let chair = RoomIdentity::new("opencode", "chair");
        let mut input = CreateRoomInput::meeting("Legacy posts", Vec::new());
        input.room_id = Some("rm_legacy_post_table".into());
        input.mode = RoomKind::Channel;
        input.chair_agent_id = Some("legacy-chair".into());
        store
            .register_inbox_test_head("legacy-chair", "opencode", "chair")
            .unwrap();
        store.create_room_with_events(&chair, &input).unwrap();
        store.with_conn(|conn| {
            assert_eq!(conn.execute(
                "INSERT INTO room_post_obligation(room_id,seq,agent_id,member_key,harness,session_id,
                   posted_at,addressed,mention,chair_breakthrough,produced_at)
                 SELECT room_id,1,agent_id,member_key,harness,session_id,1,1,0,0,2
                 FROM room_members WHERE room_id='rm_legacy_post_table'",
                [],
            )?, 1);
            Ok(())
        }).unwrap();
        drop(store);

        let store = crate::open_migrated_for_tests(&desc).unwrap();
        assert_eq!(
            store
                .with_read(|conn| conn.query_row(
                    "SELECT COUNT(*) FROM room_post_obligation",
                    [],
                    |row| row.get::<_, i64>(0),
                ))
                .unwrap(),
            1,
            "opening the store must not drop the populated table"
        );
        store.drop_legacy_room_post_table().unwrap();
        drop(store);

        let store = crate::open_migrated_for_tests(&desc).unwrap();
        store
            .with_read(|conn| {
                let references: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE tbl_name='room_post_obligation'
                 OR instr(sql,'room_post_obligation')>0",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(references, 0);
                let members: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM room_members WHERE room_id='rm_legacy_post_table'",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(members, 1);
                Ok(())
            })
            .unwrap();
        store.drop_legacy_room_post_table().unwrap();
        store.inbox_adopt_group_d(3).unwrap();
    }

    #[test]
    fn boot_leaves_migration_indexes_for_the_startup_builder() {
        let scratch = crate::ScratchDir::new("deferred-indexes");
        let desc = crate::dev_descriptor(
            "deferred-indexes",
            scratch.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&desc).unwrap();
        let assert_all_present = |expected| {
            store
                .with_read(|conn| {
                    for index in deferred_indexes() {
                        assert_eq!(index_present(conn, index.name)?, expected, "{}", index.name);
                        if expected {
                            let table: String = conn.query_row(
                                "SELECT tbl_name FROM sqlite_schema WHERE type='index' AND name=?1",
                                [index.name],
                                |row| row.get(0),
                            )?;
                            assert_eq!(table, index.table, "{}", index.name);
                        }
                    }
                    Ok(())
                })
                .unwrap();
        };

        assert_all_present(false);
        assert_eq!(
            store
                .campaign_maintenance_next_action_at("owner", 1, 0)
                .unwrap(),
            None
        );
        store.prepare_deferred_migration_indexes().unwrap();
        assert_all_present(true);
        assert_eq!(
            store
                .campaign_maintenance_next_action_at("owner", 1, 0)
                .unwrap(),
            None
        );
        assert_eq!(
            store.prepare_deferred_migration_indexes().unwrap(),
            Duration::ZERO
        );
    }

    fn store_with_inbox_items(name: &str, items: usize) -> AlfonsoCoreStore {
        let scratch = crate::ScratchDir::new(name);
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            name,
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?1)
                     INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,
                         target_id,family,source_json,idempotency_key,notice_json,attention,
                         deliver_after_ms,created_at_ms,state,terminal_at_ms)
                     SELECT 'ii_'||i,'core','test','head','agent','test',
                         CASE i WHEN 3 THEN '{\"file_parts\":[{\"artifact_id\":\"art_1\"}]}' ELSE '{}' END,
                         'key_'||i,'{}','ride',0,0,'landed',1 FROM n",
                    [items as i64],
                )
            })
            .unwrap();
        store
    }

    #[test]
    fn the_inbox_is_read_ahead_while_another_write_holds_the_writer() {
        use std::sync::mpsc;

        let store = store_with_inbox_items("inbox-read-ahead-reader", 7);
        let (held, wait_until_held) = mpsc::channel();
        let (release, wait_for_release) = mpsc::channel::<()>();
        let store = &store;
        std::thread::scope(|scope| {
            let writer = scope.spawn(move || {
                store
                    .with_conn(|_| {
                        held.send(()).unwrap();
                        // Ends as soon as the read is done; the limit only keeps a
                        // read that waits for the writer from hanging the test.
                        Ok(wait_for_release
                            .recv_timeout(Duration::from_secs(20))
                            .is_ok())
                    })
                    .unwrap()
            });
            wait_until_held.recv().unwrap();
            assert_eq!(store.read_inbox_ahead(3).unwrap(), 3);
            let _ = release.send(());
            assert!(
                writer.join().unwrap(),
                "reading the inbox ahead waited for the writer"
            );
        });
    }

    #[test]
    fn the_inbox_is_read_ahead_only_when_its_file_index_is_missing() {
        let store = store_with_inbox_items("inbox-read-ahead-once", 7);
        let parts = || READ_AHEAD_PARTS.replace(0);
        parts();
        store.prepare_deferred_migration_indexes().unwrap();
        assert_eq!(parts(), 1);
        let files: Vec<String> = store
            .with_read(|conn| {
                assert!(INBOX_FILES.present(conn)?);
                conn.prepare(
                    "SELECT item_id FROM inbox_item INDEXED BY inbox_item_files_idx
                     WHERE json_type(source_json,'$.file_parts')='array'",
                )?
                .query_map([], |row| row.get(0))?
                .collect()
            })
            .unwrap();
        assert_eq!(files, ["ii_3"]);

        assert_eq!(
            store.prepare_deferred_migration_indexes().unwrap(),
            Duration::ZERO
        );
        assert_eq!(parts(), 0, "a finished index needs no read");
    }
}

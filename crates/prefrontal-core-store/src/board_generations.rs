//! Cache validators for serialized board replies, separate from public bv2 hashes.
//!
//! SQL triggers bump counters before a source row's old owner information is lost.
//! If a write changes which objects a board depends on, that board joins the
//! dirty-owner set, and every later write to any board input bumps it until its
//! subscriptions are rebuilt. The rebuild runs after the write commits, one
//! board at a time from a read snapshot. A write transaction publishes only the
//! changed subscriptions, and only if the board's validator still matches that snapshot.
//! Unknown ownership always bumps every owner rather than risking stale replies.
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};

use prefrontal_core::rooms::{board_room_id, RoomIdentity};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

mod agent;
#[cfg(any(test, feature = "test-support"))]
pub(crate) mod commit_guard;
pub(crate) use agent::{agent_generations, AgentGenerations};
pub use agent::{agent_validator, AGENT_INPUTS};

// Every input table has INSERT, UPDATE and DELETE triggers. Tests record the
// renderer's actual SQLite table reads and reject any unregistered physical table.
pub(crate) const INPUTS: &[&str] = &[
    "work_items",
    "work_item_deps",
    "work_item_executions",
    "work_dispatch_intent",
    "owned_execution_deadline",
    "manager_task",
    "manager_task_result",
    "manager_task_evaluation",
    "rooms",
    "room_events",
    "board_live_blocks",
    "room_members",
    "board_enforcement_state",
    "board_live_set_cleanup_state",
    "ask_requests",
    "ask_artifact",
    "review",
    "policy_parked_ask",
    "artifact",
    "consult",
    "campaign",
    "awaited_work",
    "peer_messages",
    "agent_identity_replica_agent",
    "agent_residence",
    "agent_runtime",
    "agent",
    "primary_session_evidence",
    "harness_instance",
    "flow_instance",
    "flow_template_instance",
    "flow_wait_end",
];

const FLOW_INPUTS: &[&str] = &["flow_instance", "flow_template_instance", "flow_wait_end"];

/// The `manager_task` columns any board reads. The board render reads
/// `task_state`, `status_snapshot`, `finalized_at`, `started_at` and
/// `time_created`, all in `work_graph::board_work_summary_sql` (with
/// `UNSETTLED_EXECUTION_PREDICATE`). Subscriptions and dependency
/// attribution key a board's task dependencies by `background_task_id`.
/// A `manager_task` UPDATE bumps boards only when one of these columns
/// changes, so a running task's progress writes leave every board cached.
/// A board render that starts reading another `manager_task` column must add
/// it here; the integration test
/// `board_render_reads_only_listed_manager_task_columns` records the columns
/// a render actually reads and fails until it is listed.
pub(crate) const MANAGER_TASK_BOARD_COLUMNS: &[&str] = &[
    "background_task_id",
    "task_state",
    "status_snapshot",
    "finalized_at",
    "started_at",
    "time_created",
];

/// `WHEN` clause of a table's BEFORE trigger: an UPDATE that changes none of
/// the columns boards read cannot change any board, dirty or not.
fn bump_condition(table: &str, op: &str) -> String {
    match (table, op) {
        ("manager_task", "UPDATE") => format!(
            " WHEN ({})",
            MANAGER_TASK_BOARD_COLUMNS
                .iter()
                .map(|column| format!("OLD.{column} IS NOT NEW.{column}"))
                .collect::<Vec<_>>()
                .join(" OR ")
        ),
        ("primary_session_evidence", "UPDATE") => {
            " WHEN (OLD.session_id IS NOT NEW.session_id OR OLD.directory IS NOT NEW.directory)"
                .into()
        }
        // A lane attachment falls back to the campaign's phase and update time
        // when there is no consult. Lease expiry is not part of that render.
        ("campaign", "UPDATE") => " WHEN (OLD.campaign_id IS NOT NEW.campaign_id OR OLD.phase IS NOT NEW.phase OR OLD.updated_at IS NOT NEW.updated_at)".into(),
        _ => String::new(),
    }
}

/// Owners whose subscriptions may be stale. The global flag stands for every
/// owner; it is set only when a database first gains these tables.
const DIRTY_OWNERS: &str = "(SELECT dependencies_dirty FROM board_generation_state WHERE singleton=1)=1 OR (harness,session_id) IN (SELECT harness,session_id FROM board_generation_dirty_owner)";

fn dependent(kind: &str, key: &str) -> String {
    format!("(harness,session_id) IN (SELECT owner_harness,owner_session FROM board_dependency WHERE kind='{kind}' AND object_key={key})")
}

fn directory(key: &str) -> String {
    format!("(harness,session_id) IN (SELECT owner_harness,owner_session FROM board_directory_subscriber WHERE directory={key})")
}

fn attribution(table: &str, row: &str) -> Option<String> {
    let field = |name: &str| format!("{row}.{name}");
    let dep = |kind, name| dependent(kind, &field(name));
    Some(match table {
        "rooms" => dep("room", "room_id"),
        "room_events" | "room_members" | "board_live_blocks" => dep("room", "room_id"),
        "board_enforcement_state" => format!("session_id={row}.session_id"),
        "ask_requests" => format!(
            "session_id={row}.asker_session_id OR {}",
            dep("ask", "request_id")
        ),
        "ask_artifact" => dep("ask", "request_id"),
        "review" => dep("ask", "ask_request_id"),
        "policy_parked_ask" => dep("ask", "ask_id"),
        "artifact" => dep("artifact", "artifact_id"),
        "peer_messages" => format!("{} OR {}", dep("pm", "id"), dep("pm", "reply_to_pmid")),
        "sidekick_detached_request" => dep("sidekick", "request_id"),
        "awaited_work" => format!("{row}.module_id='prefrontal' AND ({})", dep("sidekick", "work_key")),
        "work_items" => format!(
            "session_id IN ({row}.claimed_by,{row}.created_by) OR {} OR {} OR {}",
            dep("work", "id"),
            directory(&field("origin_directory")),
            directory(&format!("(SELECT caller_directory FROM consult WHERE consult_id={row}.campaign_id)"))
        ),
        "work_item_deps" => format!("{} OR {} OR session_id IN (SELECT created_by FROM work_items WHERE id IN ({row}.from_id,{row}.to_id) UNION SELECT claimed_by FROM work_items WHERE id IN ({row}.from_id,{row}.to_id))",dep("work","from_id"),dep("work","to_id")),
        "work_item_executions" => format!(
            "{} OR {} OR {}",
            dep("work", "work_item_id"),
            directory(&field("origin_directory")),
            directory(&format!("(SELECT c.caller_directory FROM work_items wi JOIN consult c ON c.consult_id=wi.campaign_id WHERE wi.id={row}.work_item_id)"))
        ),
        "work_dispatch_intent" => dep("work", "item_id"),
        "manager_task" => dep("task", "background_task_id"),
        "owned_execution_deadline" => format!(
            "({row}.kind='task' AND ({} OR (harness,session_id) IN (SELECT d.owner_harness,d.owner_session FROM work_item_executions x JOIN board_dependency d ON d.kind='work' AND d.object_key=x.work_item_id WHERE x.background_task_id={row}.execution_id))) OR ({row}.kind IN ('consult','spec_v2') AND {}) OR ({row}.kind='sidekick' AND {})",
            dep("task", "execution_id"), dep("consult", "execution_id"), dep("sidekick", "execution_id")
        ),
        "manager_task_result" | "manager_task_evaluation" => dep("task", "background_task_id"),
        "consult" => format!(
            "{} OR {}",
            dep("consult", "consult_id"),
            directory(&field("caller_directory"))
        ),
        "primary_session_evidence" | "harness_instance" => format!("session_id={row}.session_id"),
        // The board renders a campaign row only as a lane attachment whose id
        // (a consult id) the board names, and subscriptions record attachments
        // as consult dependencies. A write to an unattached campaign cannot
        // change the board.
        "campaign" => dep("consult", "campaign_id"),
        // Other identity writes can change a previously missing name or the
        // session hosting an agent. No rule yet says which boards those writes
        // reach, so they bump every board's counter.
        _ => return None,
    })
}

fn dirties(table: &str, op: &str) -> String {
    match table {
        "work_items" if op == "UPDATE" => "OLD.id IS NOT NEW.id OR OLD.type IS NOT NEW.type OR OLD.parent_id IS NOT NEW.parent_id OR OLD.claimed_by IS NOT NEW.claimed_by OR OLD.created_by IS NOT NEW.created_by OR OLD.origin_directory IS NOT NEW.origin_directory OR OLD.campaign_id IS NOT NEW.campaign_id OR OLD.campaign_role IS NOT NEW.campaign_role OR OLD.status IS NOT NEW.status OR OLD.completed_at IS NOT NEW.completed_at OR OLD.updated_at IS NOT NEW.updated_at".into(),
        "board_live_blocks" if op == "UPDATE" => "OLD.room_id IS NOT NEW.room_id OR OLD.lane IS NOT NEW.lane OR OLD.retired IS NOT NEW.retired OR json_extract(OLD.body_json,'$.props.items') IS NOT json_extract(NEW.body_json,'$.props.items') OR json_extract(OLD.body_json,'$.props.attach') IS NOT json_extract(NEW.body_json,'$.props.attach') OR json_extract(OLD.body_json,'$.props.requestId') IS NOT json_extract(NEW.body_json,'$.props.requestId') OR json_extract(OLD.body_json,'$.props.requestID') IS NOT json_extract(NEW.body_json,'$.props.requestID')".into(),
        "rooms" if op == "UPDATE" => "OLD.room_id IS NOT NEW.room_id OR OLD.created_by_harness IS NOT NEW.created_by_harness OR OLD.created_by_session_id IS NOT NEW.created_by_session_id OR OLD.mode IS NOT NEW.mode".into(),
        "ask_requests" if op == "UPDATE" => "OLD.request_id IS NOT NEW.request_id OR OLD.asker_session_id IS NOT NEW.asker_session_id OR OLD.recipient_kind IS NOT NEW.recipient_kind OR OLD.canceled_at IS NOT NEW.canceled_at OR OLD.consumed_at IS NOT NEW.consumed_at".into(),
        "consult" if op == "UPDATE" => "OLD.consult_id IS NOT NEW.consult_id OR OLD.caller_directory IS NOT NEW.caller_directory".into(),
        "primary_session_evidence" if op == "UPDATE" => "OLD.session_id IS NOT NEW.session_id OR OLD.directory IS NOT NEW.directory".into(),
        // Campaign rows are absent here: subscriptions never read them, so no
        // campaign write can change which rows a board depends on.
        "work_items" | "work_item_deps" | "work_item_executions" | "board_live_blocks" | "rooms" | "ask_requests" | "ask_artifact" | "consult" | "agent_identity_replica_agent" | "agent_residence" | "primary_session_evidence" | "harness_instance" => "1".into(),
        _ => "0".into(),
    }
}

fn triggers() -> String {
    // Historical board migrations run before awaited work is created.
    triggers_for(INPUTS.iter().map(|table| match *table {
        "awaited_work" => &"sidekick_detached_request",
        _ => table,
    }))
}

pub(crate) fn install_awaited_work(conn: &Connection) -> rusqlite::Result<()> {
    if agent::installed(conn)? {
        return agent::install_triggers(conn);
    }
    conn.execute_batch(&triggers_for([&"awaited_work"]))
}

fn triggers_for<'a>(tables: impl IntoIterator<Item = &'a &'a str>) -> String {
    let mut sql = String::new();
    for table in tables {
        if FLOW_INPUTS.contains(table) {
            continue;
        }
        if [
            "agent",
            "agent_identity_replica_agent",
            "agent_residence",
            "agent_runtime",
        ]
        .contains(table)
        {
            continue;
        }
        for op in ["INSERT", "UPDATE", "DELETE"] {
            let rows: &[&str] = match op {
                "INSERT" => &["NEW"],
                "DELETE" => &["OLD"],
                _ => &["OLD", "NEW"],
            };
            let attribution = rows
                .iter()
                .map(|row| attribution(table, row))
                .collect::<Option<Vec<_>>>();
            let owners = attribution
                .map(|predicates| format!("({})", predicates.join(") OR (")))
                .unwrap_or_else(|| "1".into());
            let predicate = format!("{DIRTY_OWNERS} OR ({owners})");
            let dirty = dirties(table, op);
            // An outer UPSERT/OR REPLACE can override a trigger's OR IGNORE.
            // Exclude existing keys before inserting, so counters cannot reset
            // and repeated queue entries cannot abort a legitimate source write.
            // A newly created board is seeded before its first cached render.
            let seed = if *table == "rooms" && op != "DELETE" {
                "INSERT INTO board_owner_generation(harness,session_id) SELECT NEW.created_by_harness,NEW.created_by_session_id WHERE NEW.mode='board' AND NOT EXISTS(SELECT 1 FROM board_owner_generation WHERE harness=NEW.created_by_harness AND session_id=NEW.created_by_session_id); INSERT INTO board_dependency SELECT 'room',NEW.room_id,NEW.created_by_harness,NEW.created_by_session_id WHERE NEW.mode='board' AND NOT EXISTS(SELECT 1 FROM board_dependency WHERE kind='room' AND object_key=NEW.room_id AND owner_harness=NEW.created_by_harness AND owner_session=NEW.created_by_session_id);"
            } else {
                ""
            };
            let pending = rows.iter().flat_map(|row| {
                let keys: &[(&str,&str)] = match *table {
                    "work_items" => &[("work","id")],
                    "work_item_deps" => &[("work","from_id"),("work","to_id")],
                    "work_item_executions" => &[("work","work_item_id"),("task","background_task_id")],
                    "manager_task" | "manager_task_result" | "manager_task_evaluation" => &[("task","background_task_id")],
                    _ => &[],
                };
                keys.iter().map(move |(kind,col)|format!("INSERT INTO board_generation_pending SELECT '{kind}',{row}.{col} WHERE NOT EXISTS(SELECT 1 FROM board_generation_pending WHERE kind='{kind}' AND object_key={row}.{col});"))
            }).collect::<String>();
            let condition = bump_condition(table, op);
            sql.push_str(&format!("\nDROP TRIGGER IF EXISTS board_generation_{table}_{op};\nCREATE TRIGGER board_generation_{table}_{op} BEFORE {op} ON {table}{condition} BEGIN {seed}
                UPDATE board_owner_generation SET generation=generation+1 WHERE {predicate}; END;\n"));
            if dirty == "0" {
                // A table whose writes cannot change subscriptions has no
                // subscription trigger; drop one an earlier version installed.
                sql.push_str(&format!(
                    "\nDROP TRIGGER IF EXISTS board_generation_subscription_{table}_{op};\n"
                ));
                continue;
            }
            // SQLite does not compile UPDATE OF triggers for unrelated columns.
            // Keep title/progress writes free of subscription-maintenance SQL.
            let update = if op == "UPDATE" {
                match *table {
                    "work_items" => {
                        "UPDATE OF id,type,parent_id,claimed_by,created_by,origin_directory,campaign_id,campaign_role,status,completed_at,updated_at"
                    }
                    "work_item_executions" => {
                        "UPDATE OF id,work_item_id,background_task_id,origin_directory,terminal_state,adoption_state"
                    }
                    "board_live_blocks" => "UPDATE OF body_json,room_id,lane,retired",
                    "rooms" => "UPDATE OF room_id,created_by_harness,created_by_session_id,mode",
                    "ask_requests" => "UPDATE OF request_id,asker_session_id,recipient_kind,canceled_at,consumed_at",
                    "consult" => "UPDATE OF consult_id,caller_directory",
                    "primary_session_evidence" => "UPDATE OF session_id,directory",
                    _ => op,
                }
            } else {
                op
            };
            sql.push_str(&format!("\nDROP TRIGGER IF EXISTS board_generation_subscription_{table}_{op};\nCREATE TRIGGER board_generation_subscription_{table}_{op} AFTER {update} ON {table} WHEN ({dirty}) BEGIN
                INSERT INTO board_generation_dirty_owner SELECT g.harness,g.session_id FROM board_owner_generation g WHERE ({owners}) AND NOT EXISTS(SELECT 1 FROM board_generation_dirty_owner q WHERE q.harness=g.harness AND q.session_id=g.session_id); {pending} END;\n"));
        }
    }
    sql
}

/// Rebuilding session evidence or room membership drops its table-bound triggers.
pub(crate) fn restore_rebuilt_input_triggers(conn: &Connection) -> rusqlite::Result<()> {
    let installed: bool = conn.query_row(
        "SELECT count(*)=4 FROM sqlite_schema WHERE type='trigger' AND name IN (
            'board_generation_primary_session_evidence_UPDATE',
            'board_generation_room_members_INSERT',
            'board_generation_room_members_UPDATE',
            'board_generation_room_members_DELETE')",
        [],
        |row| row.get(0),
    )?;
    if !installed {
        if agent::installed(conn)? {
            agent::install_triggers(conn)?;
        } else {
            conn.execute_batch(&triggers())?;
        }
    }
    Ok(())
}

/// The board renderer reads identity only through the `agent` view, in four
/// ways: by agent id (item targets, peer waits, message senders; recorded as
/// `agent` dependencies), by full-name scans that resolve plain peer names
/// (recorded as `peer_name` dependencies, or as an `agent` dependency whose key
/// is not an agent id), and by residence session, which decides the owner's
/// own primary status, project directory and outgoing messages. An identity
/// row therefore affects exactly: boards depending on its agent id, the boards
/// of the sessions it resides at (OLD and NEW), and, when an agent's id or name
/// appears, disappears or changes, boards that resolve peers by name. Those
/// boards are bumped and marked dirty; their subscriptions are rebuilt later.
/// Runs at every open, so existing databases pick up changed trigger bodies.
pub(crate) fn install_identity(conn: &Connection) -> rusqlite::Result<()> {
    if agent::installed(conn)? {
        return agent::install_triggers(conn);
    }
    let physical = |table: &str| -> rusqlite::Result<bool> {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
            [table],
            |r| r.get(0),
        )
    };
    let residence = physical("agent_residence")?;
    for table in [
        "agent",
        "agent_identity_replica_agent",
        "agent_residence",
        "agent_runtime",
    ] {
        if !physical(table)? {
            continue;
        }
        for op in ["INSERT", "UPDATE", "DELETE"] {
            let rows: &[&str] = match op {
                "INSERT" => &["NEW"],
                "DELETE" => &["OLD"],
                _ => &["OLD", "NEW"],
            };
            let affected = rows
                .iter()
                .map(|row| identity_owners(table, row, residence))
                .collect::<Vec<_>>()
                .join(") OR (");
            // Only these two tables carry agent ids and names; residence and
            // runtime rows change neither.
            let renames = match (table, op) {
                ("agent" | "agent_identity_replica_agent", "UPDATE") => {
                    "OLD.agent_id IS NOT NEW.agent_id OR OLD.name IS NOT NEW.name"
                }
                ("agent" | "agent_identity_replica_agent", _) => "1",
                _ => "0",
            };
            let by_name = if renames == "0" {
                String::new()
            } else {
                format!(" OR (({renames}) AND (g.harness,g.session_id) IN (SELECT owner_harness,owner_session FROM board_dependency WHERE kind='peer_name' OR (kind='agent' AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=board_dependency.object_key))))")
            };
            conn.execute_batch(&format!("DROP TRIGGER IF EXISTS board_generation_{table}_{op};
                CREATE TRIGGER board_generation_{table}_{op} BEFORE {op} ON {table} BEGIN
                INSERT INTO board_generation_dirty_owner SELECT g.harness,g.session_id FROM board_owner_generation g WHERE (({affected}){by_name}) AND NOT EXISTS(SELECT 1 FROM board_generation_dirty_owner q WHERE q.harness=g.harness AND q.session_id=g.session_id);
                UPDATE board_owner_generation SET generation=generation+1 WHERE {DIRTY_OWNERS}; END;"))?;
        }
    }
    Ok(())
}

/// Board owners (`g`) that an identity row `row` of `table` can affect through
/// its agent id or its residence session. Without a residence table to join,
/// an id-only row is attributed to every board.
fn identity_owners(table: &str, row: &str, residence: bool) -> String {
    let by_agent = format!("(g.harness,g.session_id) IN (SELECT owner_harness,owner_session FROM board_dependency WHERE kind='agent' AND object_key={row}.agent_id)");
    let by_session = match table {
        "agent" | "agent_residence" => {
            format!("g.session_id=json_extract({row}.residence_address_json,'$.session')")
        }
        _ if residence => format!("g.session_id IN (SELECT json_extract(r.residence_address_json,'$.session') FROM agent_residence r WHERE r.agent_id={row}.agent_id)"),
        _ => "1".into(),
    };
    format!("{by_agent} OR {by_session}")
}

/// The caller already holds the committed read snapshot used for rendering.
pub(crate) fn validator(
    conn: &Connection,
    owner: &RoomIdentity,
) -> rusqlite::Result<Option<String>> {
    conn.prepare_cached("SELECT s.incarnation || ':board-render-v2:' || g.generation FROM board_owner_generation g JOIN board_generation_state s ON s.singleton=1 WHERE g.harness=?1 AND g.session_id=?2")?
        .query_row(params![owner.harness, owner.session_id], |r| r.get(0)).optional()
}

pub(crate) fn transaction(conn: &Connection) -> rusqlite::Result<BoardTransaction<'_>> {
    transaction_with_behavior(conn, TransactionBehavior::Deferred)
}

pub(crate) fn transaction_with_behavior(
    conn: &Connection,
    behavior: TransactionBehavior,
) -> rusqlite::Result<BoardTransaction<'_>> {
    let agent_keyed = agent::installed(conn)?;
    Ok(BoardTransaction {
        tx: Transaction::new_unchecked(conn, behavior)?,
        agent_keyed,
        changes_at_start: conn.total_changes(),
        receipt_delete_end: None,
    })
}

impl crate::AlfonsoCoreStore {
    /// Preserve an existing autocommit writer before cutover. Afterwards its
    /// source changes and generation updates must share one transaction.
    #[track_caller]
    pub(crate) fn with_board_input<T>(
        &self,
        write: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, crate::CoreStoreError> {
        self.with_conn(|conn| {
            if !agent::installed(conn)? {
                return write(conn);
            }
            let tx = transaction(conn)?;
            let result = write(&tx)?;
            tx.commit()?;
            Ok(result)
        })
    }
}

/// A write transaction whose commit first bumps the owners that its graph and
/// execution changes newly reach. Dropping a failed transaction rolls back
/// both counters and registry.
pub struct BoardTransaction<'a> {
    tx: Transaction<'a>,
    agent_keyed: bool,
    changes_at_start: u64,
    receipt_delete_end: Option<u64>,
}
impl<'a> std::ops::Deref for BoardTransaction<'a> {
    type Target = Transaction<'a>;
    fn deref(&self) -> &Self::Target {
        &self.tx
    }
}
impl BoardTransaction<'_> {
    pub(crate) fn delete_expired_receipts(
        &mut self,
        cutoff: i64,
        limit: i64,
    ) -> rusqlite::Result<usize> {
        self.receipt_delete_end = None;
        let before = self.tx.total_changes();
        let clean = self.agent_keyed
            && before == self.changes_at_start
            && self
                .tx
                .prepare_cached(
                    "SELECT NOT EXISTS(SELECT 1 FROM board_generation_dirty_owner)
                AND NOT EXISTS(SELECT 1 FROM board_generation_pending)",
                )?
                .query_row([], |row| row.get::<_, bool>(0))?;
        let deleted = self.tx.execute(
            "DELETE FROM board_request_receipt WHERE (agent, send_id) IN (
               SELECT agent, send_id FROM board_request_receipt
               WHERE written_at <= ?1
                 AND NOT EXISTS (SELECT 1 FROM agent_move_freeze WHERE agent_id=board_request_receipt.agent)
                 AND NOT EXISTS (SELECT 1 FROM agent_move_incoming i WHERE i.agent_id=board_request_receipt.agent AND i.phase<>'done')
                 AND NOT EXISTS (SELECT 1 FROM agent_move_tombstone WHERE agent_id=board_request_receipt.agent)
               ORDER BY written_at, agent, send_id LIMIT ?2
             )",
            params![cutoff, limit],
        )?;
        if clean {
            let dirty: u64 = self
                .tx
                .prepare_cached("SELECT count(*) FROM board_generation_dirty_owner")?
                .query_row([], |row| crate::sql_int::get(row, 0))?;
            let after = self.tx.total_changes();
            // A receipt delete changes neither board ownership nor dependency edges.
            // Reconcile normally unless this DELETE and its dirty-owner inserts
            // account for all rows written, including trigger side effects.
            if dirty <= deleted as u64 && after - before == deleted as u64 + dirty {
                self.receipt_delete_end = Some(after);
            }
        }
        Ok(deleted)
    }

    pub(crate) fn commit(self) -> rusqlite::Result<()> {
        self.finish(crate::now_ms(), true, true)
    }

    /// A shared-input writer that previously committed a plain transaction.
    pub(crate) fn commit_input(self) -> rusqlite::Result<()> {
        self.finish(crate::now_ms(), false, false)
    }

    /// A writer that already flushed other change families at this timestamp.
    pub(crate) fn commit_at(self, now: i64) -> rusqlite::Result<()> {
        self.finish(now, false, true)
    }

    fn finish(self, now: i64, legacy_bump: bool, legacy_flush: bool) -> rusqlite::Result<()> {
        if !self.agent_keyed && !legacy_bump && !legacy_flush {
            return self.tx.commit();
        }
        crate::slow_room_write::step(crate::slow_room_write::Step::BoardGen);
        if self.agent_keyed {
            if self.receipt_delete_end == Some(self.tx.total_changes()) {
                agent::finish_receipt_deletes(&self.tx)?;
            } else {
                agent::finish(&self.tx)?;
            }
        } else if legacy_bump {
            bump_pending(&self.tx)?;
        }
        crate::change_seq::flush_board_changes(&self.tx, now)?;
        crate::slow_room_write::step(crate::slow_room_write::Step::Commit);
        self.tx.commit()
    }
    pub(crate) fn rollback(self) -> rusqlite::Result<()> {
        self.tx.rollback()
    }
}

/// Bump owners reached through the objects whose graph edges or executions
/// changed in this transaction, then clear that queue. Subscriptions are not
/// rebuilt here: a board whose subscriptions may have changed is in the dirty
/// set, and every write to any board input bumps it until
/// `rebuild_dirty_board_subscriptions` has re-subscribed it.
fn bump_pending(conn: &Connection) -> rusqlite::Result<()> {
    // Most commits queue nothing. Probe first so such a commit issues no
    // UPDATE or DELETE, which would take SQLite's write lock with no rows to change.
    let pending: bool = conn
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM board_generation_pending)")?
        .query_row([], |row| row.get(0))?;
    if !pending {
        return Ok(());
    }
    // Commits that deliver room posts to members usually have no graph changes.
    // Force the pending queue outermost so SQLite never scans every board
    // dependency for an empty queue; nonempty queues can probe the dependency key.
    conn.execute_batch("UPDATE board_owner_generation SET generation=generation+1 WHERE (harness,session_id) IN (
        SELECT d.owner_harness,d.owner_session FROM board_generation_pending p CROSS JOIN board_dependency d ON d.kind=p.kind AND d.object_key=p.object_key);
        DELETE FROM board_generation_pending;")
}

/// Rebuild the whole board-generation projection from its sources when it is
/// missing or inconsistent, in the caller's transaction, before `refresh`.
///
/// The six projection tables (`board_owner_generation`, `board_generation_state`,
/// `board_dependency`, `board_directory_subscriber`, `board_generation_dirty_owner`,
/// `board_generation_pending`) hold no state of their own: triggers on the board
/// input tables maintain them. A restore that leaves some of them empty while
/// rooms and the work graph keep their rows breaks that maintenance silently:
/// owner counters that are kept but have no subscriptions stop being bumped, so
/// a cached reply could be served after its inputs changed. The open path
/// therefore checks that each board room has its owner counter, that the state
/// singleton exists, and that every settled owner still has its subscriptions;
/// any gap rebuilds everything. The dirty and pending queues are normally empty
/// and cannot be checked on their own; they are only safe to drop together with
/// `board_generation_state`, whose absence triggers this rebuild.
///
/// The rebuild starts a new incarnation, so no validator issued before it can
/// match a counter afterwards, and marks every owner dirty for `refresh`.
/// Returns whether a rebuild ran.
pub(crate) fn rebuild_if_inconsistent(conn: &Connection) -> rusqlite::Result<bool> {
    if agent::installed(conn)? {
        return agent::rebuild_if_inconsistent(conn);
    }
    if consistent(conn)? {
        return Ok(false);
    }
    conn.execute_batch(
        "DELETE FROM board_dependency;
         DELETE FROM board_directory_subscriber;
         DELETE FROM board_generation_pending;
         DELETE FROM board_generation_dirty_owner;
         DELETE FROM board_generation_state;
         INSERT INTO board_generation_state VALUES(1, lower(hex(randomblob(16))), 1);
         INSERT INTO board_owner_generation(harness, session_id)
         SELECT DISTINCT r.created_by_harness, r.created_by_session_id FROM rooms r
         WHERE r.mode = 'board' AND NOT EXISTS(SELECT 1 FROM board_owner_generation g
             WHERE g.harness = r.created_by_harness AND g.session_id = r.created_by_session_id);",
    )?;
    Ok(true)
}

/// Whether the projection matches what its maintenance guarantees: the state
/// singleton exists, every board room's owner has a counter, and every owner not
/// awaiting a rebuild has at least its own board-room subscription and, when its
/// session has a project directory, its directory subscription.
fn consistent(conn: &Connection) -> rusqlite::Result<bool> {
    let structural: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM board_generation_state WHERE singleton=1)
            AND NOT EXISTS(SELECT 1 FROM rooms r WHERE r.mode='board' AND NOT EXISTS(
                SELECT 1 FROM board_owner_generation g
                WHERE g.harness=r.created_by_harness AND g.session_id=r.created_by_session_id))",
        [],
        |r| r.get(0),
    )?;
    if !structural {
        return Ok(false);
    }
    // While the global flag is set every owner is about to be re-subscribed.
    let all_dirty: bool = conn.query_row(
        "SELECT dependencies_dirty=1 FROM board_generation_state WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    if all_dirty {
        return Ok(true);
    }
    let settled = conn
        .prepare(
            "SELECT g.harness, g.session_id,
                EXISTS(SELECT 1 FROM board_dependency d
                    WHERE d.owner_harness=g.harness AND d.owner_session=g.session_id)
             FROM board_owner_generation g
             WHERE NOT EXISTS(SELECT 1 FROM board_generation_dirty_owner q
                 WHERE q.harness=g.harness AND q.session_id=g.session_id)",
        )?
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, bool>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (harness, session_id, subscribed) in settled {
        // `subscribe` always records the owner's own board room.
        if !subscribed {
            return Ok(false);
        }
        if let Some(path) = crate::peer_messages::directory_for_external_session(conn, &session_id)?
        {
            let present: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM board_directory_subscriber
                    WHERE directory=?1 AND owner_harness=?2 AND owner_session=?3)",
                params![path, harness, session_id],
                |r| r.get(0),
            )?;
            if !present {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Re-subscribe every dirty owner in the caller's transaction. Used at open and
/// when switching agent identity storage to its replica tables, before any read
/// is served; serving code collects from the read pool and conditionally
/// publishes the subscription changes instead.
pub(crate) fn refresh(conn: &Connection) -> rusqlite::Result<()> {
    if agent::installed(conn)? {
        return agent::finish(conn);
    }
    mark_all_dirty_if_flagged(conn)?;
    while rebuild_one_dirty_owner(conn)? {}
    bump_pending(conn)
}

/// The global flag means every owner is dirty. Expand it into the per-owner
/// set so the rebuild can proceed one owner at a time.
fn mark_all_dirty_if_flagged(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch("INSERT INTO board_generation_dirty_owner SELECT harness,session_id FROM board_owner_generation g
            WHERE (SELECT dependencies_dirty FROM board_generation_state WHERE singleton=1)=1
              AND NOT EXISTS(SELECT 1 FROM board_generation_dirty_owner q WHERE q.harness=g.harness AND q.session_id=g.session_id);
        UPDATE board_generation_state SET dependencies_dirty=0 WHERE singleton=1 AND dependencies_dirty=1;")
}

/// Rebuild one dirty owner's subscriptions and remove it from the dirty set.
/// Returns false when no owner is dirty. The owner stays dirty until this
/// commits, so every write before then still bumps its counter.
fn rebuild_one_dirty_owner(conn: &Connection) -> rusqlite::Result<bool> {
    let owner = conn
        .prepare_cached("SELECT harness,session_id FROM board_generation_dirty_owner LIMIT 1")?
        .query_row([], |r| {
            Ok(RoomIdentity::new(
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
            ))
        })
        .optional()?;
    let Some(owner) = owner else {
        return Ok(false);
    };
    conn.execute(
        "DELETE FROM board_dependency WHERE owner_harness=?1 AND owner_session=?2",
        params![owner.harness, owner.session_id],
    )?;
    conn.execute(
        "DELETE FROM board_directory_subscriber WHERE owner_harness=?1 AND owner_session=?2",
        params![owner.harness, owner.session_id],
    )?;
    // A dirty row can name a board whose owner row is gone; it has nothing to
    // subscribe.
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM board_owner_generation WHERE harness=?1 AND session_id=?2)",
        params![owner.harness, owner.session_id],
        |r| r.get(0),
    )?;
    if exists {
        subscribe(conn, &owner)?;
    }
    conn.execute(
        "DELETE FROM board_generation_dirty_owner WHERE harness=?1 AND session_id=?2",
        params![owner.harness, owner.session_id],
    )?;
    Ok(true)
}

/// The background rebuild only probes on startup, a dirty-set commit, or a
/// retry. The backstop also catches maintenance writes from another connection.
pub struct BoardSubscriptionRebuilder {
    store: std::sync::Arc<crate::AlfonsoCoreStore>,
    changes: crate::change_feed::ChangeSubscription,
    backstop: std::sync::Mutex<Option<std::time::Instant>>,
}

impl BoardSubscriptionRebuilder {
    pub fn new(store: std::sync::Arc<crate::AlfonsoCoreStore>) -> Self {
        let changes = store.change_feed().subscribe(Some(&[
            "board_generation_dirty_owner",
            "board_generation_state",
        ]));
        Self {
            store,
            changes,
            backstop: std::sync::Mutex::new(None),
        }
    }

    pub fn run(&self) -> Result<usize, crate::CoreStoreError> {
        self.run_at(std::time::Instant::now())
    }

    fn run_at(&self, now: std::time::Instant) -> Result<usize, crate::CoreStoreError> {
        let mut backstop = self.backstop.lock().unwrap_or_else(|e| e.into_inner());
        if self.changes.take().is_none() && backstop.is_some_and(|deadline| now < deadline) {
            return Ok(0);
        }
        *backstop = None; // A failed or panicking pass retries on the next turn.
        let (rebuilt, retry) = self
            .store
            .rebuild_dirty_board_subscriptions_with(collect_subscriptions)?;
        if !retry {
            *backstop = Some(now + std::time::Duration::from_secs(30));
        }
        Ok(rebuilt)
    }
}

impl crate::AlfonsoCoreStore {
    /// Re-subscribe every board whose subscriptions a write may have changed,
    /// collecting each board's dependencies in one read snapshot without holding
    /// the writer. Publish only the changed subscriptions when the validator
    /// still matches; otherwise leave the board dirty for the next pass. Every
    /// board-input write bumps a dirty board, so a concurrent change cannot be
    /// lost. Visit the initial dirty set once, rather than chasing new writes.
    /// Only one caller rebuilds at a time; a concurrent call returns 0 at once.
    /// Returns the number successfully published.
    pub fn rebuild_dirty_board_subscriptions(&self) -> Result<usize, crate::CoreStoreError> {
        self.rebuild_dirty_board_subscriptions_with(collect_subscriptions)
            .map(|(rebuilt, _)| rebuilt)
    }

    fn rebuild_dirty_board_subscriptions_with(
        &self,
        mut collect: impl FnMut(&Connection, &RoomIdentity) -> rusqlite::Result<Subscriptions>,
    ) -> Result<(usize, bool), crate::CoreStoreError> {
        if self
            .board_subscription_rebuild
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok((0, true));
        }
        struct Release<'a>(&'a AtomicBool);
        impl Drop for Release<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _release = Release(&self.board_subscription_rebuild);
        let pending = self.with_read(|conn| {
            if agent::installed(conn)? {
                return Ok(false);
            }
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM board_generation_dirty_owner) OR (SELECT dependencies_dirty FROM board_generation_state WHERE singleton=1)=1",
                [],
                |r| r.get::<_, bool>(0),
            )
        })?;
        if !pending {
            return Ok((0, false));
        }
        self.with_conn(mark_all_dirty_if_flagged)?;
        let owners = self.with_read(|conn| {
            let mut stmt =
                conn.prepare_cached("SELECT harness,session_id FROM board_generation_dirty_owner")?;
            let owners = stmt
                .query_map([], |r| {
                    Ok(RoomIdentity::new(
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(owners)
        })?;
        let mut rebuilt = 0;
        let mut retry = false;
        for owner in owners {
            let (version, removed, added) = self.with_read(|conn| {
                let version = validator(conn, &owner)?;
                let current = Subscriptions::load(conn, &owner)?;
                let next = if version.is_some() {
                    collect(conn, &owner)?
                } else {
                    Subscriptions::default()
                };
                Ok((
                    version,
                    current.difference(&next),
                    next.difference(&current),
                ))
            })?;
            let published = self.with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                // Check before touching subscriptions. Clearing a dirty row for
                // a stale snapshot would hide dependencies introduced meanwhile.
                if validator(&tx, &owner)? != version {
                    return Ok(false);
                }
                removed.delete(&tx, &owner)?;
                added.insert(&tx, &owner)?;
                if tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM board_generation_pending)",
                    [],
                    |r| r.get::<_, bool>(0),
                )? {
                    bump_pending(&tx)?;
                }
                tx.execute(
                    "DELETE FROM board_generation_dirty_owner WHERE harness=?1 AND session_id=?2",
                    params![owner.harness, owner.session_id],
                )?;
                tx.commit()?;
                Ok(true)
            })?;
            if published {
                rebuilt += 1;
            } else {
                retry = true;
            }
        }
        Ok((rebuilt, retry))
    }
}

#[cfg(feature = "test-support")]
impl crate::AlfonsoCoreStore {
    /// Install this build's board-input triggers, as the newest
    /// board-generation migration does, on a store opened without migrations,
    /// so a timing run can compare a live copy's triggers with this build's.
    #[doc(hidden)]
    pub fn install_board_generation_triggers_for_timing(
        &self,
    ) -> Result<(), crate::CoreStoreError> {
        self.with_conn(|conn| conn.execute_batch(&triggers()))
    }

    /// Execute benchmark writes through the same transaction/registry commit
    /// path as store graph writers, including the store's writer lock and ledger.
    pub fn with_board_write_for_test<T>(
        &self,
        write: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, crate::CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let result = write(&tx)?;
            tx.commit()?;
            Ok(result)
        })
    }
}

fn subscribe(conn: &Connection, owner: &RoomIdentity) -> rusqlite::Result<()> {
    collect_subscriptions(conn, owner)?.insert(conn, owner)
}

#[derive(Default)]
struct Subscriptions {
    refs: BTreeSet<(String, String)>,
    directories: BTreeSet<String>,
}

impl Subscriptions {
    fn load(conn: &Connection, owner: &RoomIdentity) -> rusqlite::Result<Self> {
        let refs = conn.prepare_cached("SELECT kind,object_key FROM board_dependency WHERE owner_harness=?1 AND owner_session=?2")?
            .query_map(params![owner.harness, owner.session_id], |r| Ok((r.get(0)?,r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let directories = conn.prepare_cached("SELECT directory FROM board_directory_subscriber WHERE owner_harness=?1 AND owner_session=?2")?
            .query_map(params![owner.harness, owner.session_id], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self { refs, directories })
    }

    fn difference(&self, other: &Self) -> Self {
        Self {
            refs: self.refs.difference(&other.refs).cloned().collect(),
            directories: self
                .directories
                .difference(&other.directories)
                .cloned()
                .collect(),
        }
    }

    fn insert(&self, conn: &Connection, owner: &RoomIdentity) -> rusqlite::Result<()> {
        let mut insert =
            conn.prepare_cached("INSERT OR IGNORE INTO board_dependency VALUES(?1,?2,?3,?4)")?;
        for (kind, key) in &self.refs {
            insert.execute(params![kind, key, owner.harness, owner.session_id])?;
        }
        let mut insert = conn
            .prepare_cached("INSERT OR IGNORE INTO board_directory_subscriber VALUES(?1,?2,?3)")?;
        for directory in &self.directories {
            insert.execute(params![directory, owner.harness, owner.session_id])?;
        }
        Ok(())
    }

    fn delete(&self, conn: &Connection, owner: &RoomIdentity) -> rusqlite::Result<()> {
        let mut delete = conn.prepare_cached("DELETE FROM board_dependency WHERE kind=?1 AND object_key=?2 AND owner_harness=?3 AND owner_session=?4")?;
        for (kind, key) in &self.refs {
            delete.execute(params![kind, key, owner.harness, owner.session_id])?;
        }
        let mut delete = conn.prepare_cached("DELETE FROM board_directory_subscriber WHERE directory=?1 AND owner_harness=?2 AND owner_session=?3")?;
        for directory in &self.directories {
            delete.execute(params![directory, owner.harness, owner.session_id])?;
        }
        Ok(())
    }
}

fn collect_subscriptions(
    conn: &Connection,
    owner: &RoomIdentity,
) -> rusqlite::Result<Subscriptions> {
    let mut refs = crate::board_versions::dependencies(conn, owner)?;
    refs.insert(("room".into(), board_room_id(owner)));
    let mut directories = BTreeSet::new();
    if let Some(path) =
        crate::peer_messages::directory_for_external_session(conn, &owner.session_id)?
    {
        let directory = prefrontal_core::directory_key(&path);
        directories.insert(directory.clone());
        // Directory subscriptions catch new/rearmed work. Keep task dependencies
        // for old work with unsettled executions: a result or task
        // finalization can still change awaitingSettle without a work-row write.
        let mut stmt = conn.prepare(crate::work_graph::BOARD_SUMMARY_WORK_SQL)?;
        for id in stmt.query_map([directory], |r| r.get::<_, String>(0))? {
            refs.insert(("work".into(), id?));
        }
    }
    let work = refs
        .iter()
        .filter(|(kind, _)| kind == "work")
        .map(|(_, key)| key.clone())
        .collect::<BTreeSet<_>>();
    let mut stmt =
        conn.prepare("SELECT background_task_id FROM work_item_executions WHERE work_item_id=?1")?;
    for id in work {
        for task in stmt.query_map([id], |r| r.get::<_, String>(0))? {
            refs.insert(("task".into(), task?));
        }
    }
    Ok(Subscriptions { refs, directories })
}

#[cfg(feature = "test-support")]
pub(crate) fn inventory<T>(
    conn: &Connection,
    render: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    use std::ffi::{c_char, c_void, CStr};
    unsafe extern "C" fn authorize(
        context: *mut c_void,
        action: i32,
        table: *const c_char,
        _column: *const c_char,
        _database: *const c_char,
        _source: *const c_char,
    ) -> i32 {
        if action == rusqlite::ffi::SQLITE_READ && !table.is_null() {
            let reads = unsafe { &mut *context.cast::<BTreeSet<String>>() };
            reads.insert(
                unsafe { CStr::from_ptr(table) }
                    .to_string_lossy()
                    .into_owned(),
            );
        }
        rusqlite::ffi::SQLITE_OK
    }
    struct Trace<'a>(&'a Connection);
    impl Drop for Trace<'_> {
        fn drop(&mut self) {
            unsafe {
                rusqlite::ffi::sqlite3_set_authorizer(self.0.handle(), None, std::ptr::null_mut());
            }
        }
    }
    let mut reads = BTreeSet::new();
    let rc = unsafe {
        rusqlite::ffi::sqlite3_set_authorizer(
            conn.handle(),
            Some(authorize),
            std::ptr::from_mut(&mut reads).cast(),
        )
    };
    assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
    let trace = Trace(conn);
    let result = render();
    drop(trace);
    let physical = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='table'")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    for table in reads.intersection(&physical) {
        assert!(
            INPUTS.contains(&table.as_str()),
            "unclassified board input table: {table}"
        );
    }
    for table in INPUTS.iter().filter(|table| physical.contains(**table)) {
        for op in ["INSERT", "UPDATE", "DELETE"] {
            let name = format!("board_generation_{table}_{op}");
            let present: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name=?1 AND tbl_name=?2)",params![name,table],|r|r.get(0))?;
            assert!(present, "missing board input boundary: {name}");
            if ![
                "agent",
                "agent_identity_replica_agent",
                "agent_residence",
                "agent_runtime",
            ]
            .contains(table)
                && dirties(table, op) != "0"
            {
                let name = format!("board_generation_subscription_{table}_{op}");
                let present: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='trigger' AND name=?1 AND tbl_name=?2)",params![name,table],|r|r.get(0))?;
                assert!(present, "missing board subscription boundary: {name}");
            }
        }
    }
    result
}

/// Run `render` and return the columns of `table` it reads, as SQLite's
/// authorizer reports them while compiling each statement. The prepared
/// statement cache is flushed first, so cached statements recompile and are
/// reported too.
#[cfg(feature = "test-support")]
pub(crate) fn column_reads<T>(
    conn: &Connection,
    table: &str,
    render: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<(T, BTreeSet<String>)> {
    use std::ffi::{c_char, c_void, CStr};
    struct Reads<'a> {
        table: &'a str,
        columns: BTreeSet<String>,
    }
    unsafe extern "C" fn authorize(
        context: *mut c_void,
        action: i32,
        table: *const c_char,
        column: *const c_char,
        _database: *const c_char,
        _source: *const c_char,
    ) -> i32 {
        if action == rusqlite::ffi::SQLITE_READ && !table.is_null() && !column.is_null() {
            let reads = unsafe { &mut *context.cast::<Reads<'_>>() };
            if unsafe { CStr::from_ptr(table) }.to_bytes() == reads.table.as_bytes() {
                reads.columns.insert(
                    unsafe { CStr::from_ptr(column) }
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
        rusqlite::ffi::SQLITE_OK
    }
    struct Trace<'a>(&'a Connection);
    impl Drop for Trace<'_> {
        fn drop(&mut self) {
            unsafe {
                rusqlite::ffi::sqlite3_set_authorizer(self.0.handle(), None, std::ptr::null_mut());
            }
        }
    }
    conn.flush_prepared_statement_cache();
    let mut reads = Reads {
        table,
        columns: BTreeSet::new(),
    };
    let rc = unsafe {
        rusqlite::ffi::sqlite3_set_authorizer(
            conn.handle(),
            Some(authorize),
            std::ptr::from_mut(&mut reads).cast(),
        )
    };
    assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
    let trace = Trace(conn);
    let result = render();
    drop(trace);
    Ok((result?, reads.columns))
}

/// The `manager_task` columns whose UPDATE bumps boards; see
/// `MANAGER_TASK_BOARD_COLUMNS`.
#[cfg(feature = "test-support")]
impl crate::AlfonsoCoreStore {
    #[doc(hidden)]
    pub fn manager_task_board_columns_for_test() -> &'static [&'static str] {
        MANAGER_TASK_BOARD_COLUMNS
    }
}

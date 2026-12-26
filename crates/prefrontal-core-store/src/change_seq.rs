//! Durable cursors for stored board changes and related event families.
use crate::{
    bus_outbox::{write_outbox, OutboxRow},
    AlfonsoCoreStore, CoreStoreError,
};
use rusqlite::{params, Connection, Transaction};

/// A sequence allocated by a writing transaction, shared by its event families.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChangeSeq(i64);

impl ChangeSeq {
    pub fn get(self) -> i64 {
        self.0
    }
}

/// Call once per transaction that emits board, agent or flow-install events.
/// Pass the returned value to every event helper in that transaction, including
/// helpers for other families, so all of its rows carry the same sequence.
///
/// Other programs keep the highest sequence they have seen. A store that was put back from a
/// backup doesn't know the ones it gave out since, so the clock is the least that a new one can be.
pub fn allocate_change_seq(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<ChangeSeq> {
    tx.query_row(
        "UPDATE change_seq SET seq=max(seq+1,?1) WHERE singleton=1 RETURNING seq",
        [now],
        |row| row.get(0).map(ChangeSeq),
    )
}

pub fn write_board_changed(
    tx: &Transaction<'_>,
    agent_id: &str,
    seq: ChangeSeq,
    now: i64,
) -> rusqlite::Result<()> {
    let payload =
        serde_jcs::to_string(&serde_json::json!({"agent_id": agent_id, "seq": seq.get()}))
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    write_outbox(
        tx,
        &OutboxRow {
            outbox_seq: 0,
            msg_id: format!("board:{agent_id}:{}", seq.get()),
            family: "board".into(),
            subject: None,
            object_kind: "board".into(),
            object_key: agent_id.into(),
            object_key2: None,
            context_json: None,
            payload_json: Some(payload),
            created_at: now,
            published_at: None,
            stream_seq: None,
            attempts: 0,
            last_error: None,
        },
    )?;
    tx.execute(
        "INSERT INTO board_change_seq(agent_id,seq) VALUES (?1,?2) ON CONFLICT(agent_id) DO UPDATE SET seq=excluded.seq",
        params![agent_id, seq.get()],
    )?;
    Ok(())
}

pub(crate) fn current_change_seq(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row("SELECT seq FROM change_seq WHERE singleton=1", [], |row| {
        row.get(0)
    })
}

pub(crate) fn queue_board_room(conn: &Connection, room: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO board_change_pending
        SELECT DISTINCT a.agent_id FROM agent a JOIN rooms r
        ON r.created_by_harness=a.residence_harness
        AND r.created_by_session_id=json_extract(a.residence_address_json,'$.session')
        WHERE r.room_id=?1 AND r.mode='board'
        AND NOT EXISTS (SELECT 1 FROM board_change_pending p WHERE p.agent_id=a.agent_id)",
        [room],
    )?;
    Ok(())
}

pub(crate) fn queue_agent_change(
    conn: &Connection,
    agent: &str,
    change: &str,
) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO agent_change_pending(agent_id,change)
        SELECT ?1,?2 WHERE NOT EXISTS (SELECT 1 FROM agent_change_pending WHERE agent_id=?1 AND change=?2)", params![agent,change])?;
    Ok(())
}

pub(crate) fn queue_agent_flow_status(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    conn.execute("INSERT INTO flow_install_change_pending(flow_id)
        SELECT DISTINCT flow_id FROM (
            SELECT flow_id FROM flow_instance WHERE agent_id=?1
            UNION SELECT flow_id FROM flow_template_instance WHERE agent_id=?1) candidate
        WHERE NOT EXISTS (SELECT 1 FROM flow_install_change_pending p WHERE p.flow_id=candidate.flow_id)", [agent])?;
    Ok(())
}

/// Replacing the legacy agent table creates separate replica and residence
/// tables. Install their triggers only after that replacement, including when a
/// test fixture starts with the legacy schema and replaces it during the test.
pub(crate) fn install_identity(conn: &Connection) -> rusqlite::Result<()> {
    let ready: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='agent_residence')
        AND EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='agent_change_pending')",
        [],
        |row| row.get(0),
    )?;
    if !ready {
        return Ok(());
    }
    conn.execute_batch("
        CREATE TRIGGER IF NOT EXISTS agent_change_residence_insert AFTER INSERT ON agent_residence
        WHEN NEW.residence_machine_id IS NOT NULL BEGIN
            INSERT INTO agent_change_pending SELECT NEW.agent_id,'residence_moved'
            WHERE NOT EXISTS (SELECT 1 FROM agent_change_pending WHERE agent_id=NEW.agent_id AND change='residence_moved');
        END;
        CREATE TRIGGER IF NOT EXISTS agent_change_residence_update
        AFTER UPDATE OF residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state ON agent_residence
        WHEN OLD.residence_machine_id IS NOT NEW.residence_machine_id OR OLD.residence_harness IS NOT NEW.residence_harness
        OR OLD.residence_address_json IS NOT NEW.residence_address_json OR OLD.residence_epoch IS NOT NEW.residence_epoch
        OR OLD.residence_state IS NOT NEW.residence_state BEGIN
            INSERT INTO agent_change_pending SELECT NEW.agent_id,'residence_moved'
            WHERE NOT EXISTS (SELECT 1 FROM agent_change_pending WHERE agent_id=NEW.agent_id AND change='residence_moved');
        END;
        CREATE TRIGGER IF NOT EXISTS agent_change_residence_delete AFTER DELETE ON agent_residence
        WHEN OLD.residence_machine_id IS NOT NULL BEGIN
            INSERT INTO agent_change_pending SELECT OLD.agent_id,'residence_moved'
            WHERE NOT EXISTS (SELECT 1 FROM agent_change_pending WHERE agent_id=OLD.agent_id AND change='residence_moved');
        END;
        CREATE TRIGGER IF NOT EXISTS flow_change_agent_liveness
        AFTER UPDATE OF terminal_reason ON agent_identity_replica_agent
        WHEN (OLD.terminal_reason IS NULL) IS NOT (NEW.terminal_reason IS NULL) BEGIN
            INSERT INTO flow_install_change_pending
            SELECT DISTINCT flow_id FROM (SELECT flow_id FROM flow_instance WHERE agent_id=NEW.agent_id
                UNION SELECT flow_id FROM flow_template_instance WHERE agent_id=NEW.agent_id) candidate
            WHERE NOT EXISTS (SELECT 1 FROM flow_install_change_pending p WHERE p.flow_id=candidate.flow_id);
        END;
    ")
}

fn write_change(
    tx: &Transaction<'_>,
    family: &str,
    id: &str,
    change: Option<&str>,
    seq: ChangeSeq,
    now: i64,
) -> rusqlite::Result<()> {
    let body = match change {
        Some(change) => serde_json::json!({"agent_id":id,"change":change,"seq":seq.get()}),
        None => serde_json::json!({"flow_id":id,"seq":seq.get()}),
    };
    let payload = serde_jcs::to_string(&body)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let msg_id = match change {
        Some(change) => format!("agent:{id}:{change}:{}", seq.get()),
        None => format!("flow_install:{id}:{}", seq.get()),
    };
    write_outbox(
        tx,
        &OutboxRow {
            outbox_seq: 0,
            msg_id,
            family: family.into(),
            subject: None,
            object_kind: family.into(),
            object_key: id.into(),
            object_key2: change.map(str::to_owned),
            context_json: None,
            payload_json: Some(payload),
            created_at: now,
            published_at: None,
            stream_seq: None,
            attempts: 0,
            last_error: None,
        },
    )?;
    Ok(())
}

/// Flush all change families together, including changes queued by database triggers.
/// Savepoint rollback removes queued changes along with their source writes.
pub(crate) fn flush_board_changes(tx: &Transaction<'_>, now: i64) -> rusqlite::Result<()> {
    let pending: bool = tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM board_change_pending)
        OR EXISTS(SELECT 1 FROM agent_change_pending) OR EXISTS(SELECT 1 FROM flow_install_change_pending)")?.query_row([], |row| row.get(0))?;
    if !pending {
        return Ok(());
    }
    let seq = allocate_change_seq(tx, now)?;
    write_pending_board_changes(tx, seq, now)
}

/// Drain every change family with an already allocated transaction sequence.
/// A subsequent normal flush finds empty queues and cannot allocate twice.
pub fn write_pending_board_changes(
    tx: &Transaction<'_>,
    seq: ChangeSeq,
    now: i64,
) -> rusqlite::Result<()> {
    let agents = tx
        .prepare("SELECT agent_id FROM board_change_pending ORDER BY agent_id")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for agent in agents {
        write_board_changed(tx, &agent, seq, now)?;
    }
    let changes = tx
        .prepare("SELECT agent_id,change FROM agent_change_pending ORDER BY agent_id,change")?
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let clear_agent_changes = !changes.is_empty();
    for (agent, change) in changes {
        write_change(tx, "agent", &agent, Some(&change), seq, now)?;
    }
    let flows = tx
        .prepare("SELECT flow_id FROM flow_install_change_pending ORDER BY flow_id")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let clear_flow_changes = !flows.is_empty();
    for flow in flows {
        write_change(tx, "flow_install", &flow, None, seq, now)?;
    }
    tx.execute("DELETE FROM board_change_pending", [])?;
    // SQLite writes the table and index roots even when an unconditional
    // DELETE finds an empty queue. Only clear the families we drained.
    if clear_agent_changes {
        tx.execute("DELETE FROM agent_change_pending", [])?;
    }
    if clear_flow_changes {
        tx.execute("DELETE FROM flow_install_change_pending", [])?;
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// Recover durable board, agent and flow changes still in the pending queues.
    pub fn recover_board_changes(&self) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            flush_board_changes(&tx, crate::now_ms())?;
            tx.commit()
        })
    }

    /// Capture the poll watermark and board stamps in one committed read snapshot,
    /// before rendering any boards. A later commit is above this watermark.
    pub fn board_change_snapshot(
        &self,
    ) -> Result<(i64, std::collections::BTreeMap<String, i64>), CoreStoreError> {
        self.with_read(|conn| {
            let seq = current_change_seq(conn)?;
            let mut statement = conn.prepare("SELECT agent_id,seq FROM board_change_seq")?;
            let stamps = statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?;
            Ok((seq, stamps))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core::rooms::{
        BoardPostInput, BoardRetireInput, BoardUpdateInput, BoardWriteLane, RoomIdentity,
    };
    use serde_json::{json, Value};

    fn store() -> AlfonsoCoreStore {
        // Under a stopped clock, each change takes the next number.
        std::mem::forget(crate::InjectedClock::set(crate::now_ms()));
        let dir = crate::ScratchDir::new("board-change-seq");
        crate::open_migrated_for_tests(&crate::dev_descriptor(
            "board-change-seq",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(dir)
    }

    fn agent(store: &AlfonsoCoreStore, session: &str) -> (String, RoomIdentity) {
        let machine = store.ensure_local_machine_binding().unwrap();
        let id = store
            .create_agent_row(&CreateAgentRow {
                name: session.into(),
                tag: "head".into(),
                role: AgentRole::Head,
                project_id: Some(format!("project-{session}")),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: json!({"server":"server","session":session,"version":1})
                        .to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        (id, RoomIdentity::new("opencode", session))
    }

    fn post(send: &str, block: &str) -> BoardPostInput {
        BoardPostInput {
            lane: BoardWriteLane::Artifacts,
            block_type: Some("artifact".into()),
            rev: None,
            props: Some(json!({"text":"stored"})),
            text: None,
            block_id: Some(block.into()),
            send_id: send.into(),
            now: Some(10),
        }
    }

    fn rows(store: &AlfonsoCoreStore) -> Vec<Value> {
        store
            .with_read(|conn| {
                conn.prepare(
                    "SELECT payload_json FROM bus_outbox WHERE family='board' ORDER BY outbox_seq",
                )?
                .query_map([], |row| row.get::<_, String>(0))?
                .map(|row| Ok(serde_json::from_str(&row?).unwrap()))
                .collect()
            })
            .unwrap()
    }

    #[test]
    fn board_writers_stamp_once_and_replays_and_refusals_write_nothing() {
        let store = store();
        let (id, owner) = agent(&store, "session");
        let start = store.board_change_snapshot().unwrap().0;
        let baseline = rows(&store).len();
        let input = post("post-1", "block");
        store.board_owner_post(&owner, &input).unwrap();
        assert_eq!(
            &rows(&store)[baseline..],
            [json!({"agent_id":id,"seq":start+1})]
        );
        store.board_owner_post(&owner, &input).unwrap();
        let update = BoardUpdateInput {
            ops: vec![
                json!({"op":"post","lane":"artifacts","kind":"artifact","blockId":"a","props":{},"sendId":"batch-a"}),
                json!({"op":"post","lane":"artifacts","kind":"artifact","blockId":"b","props":{},"sendId":"batch-b"}),
            ],
            now: Some(20),
        };
        let outcome = store.board_owner_update(&owner, &update).unwrap();
        assert_eq!(outcome.refused_count, 0);
        assert_eq!(rows(&store).len(), baseline + 2);
        assert_eq!(store.board_change_snapshot().unwrap().1[&id], start + 2);
        store.board_owner_update(&owner, &update).unwrap();
        assert_eq!(rows(&store).len(), baseline + 2);
        assert_eq!(store.board_change_snapshot().unwrap().1[&id], start + 2);
        let refused = BoardUpdateInput {
            ops: vec![json!({"op":"retire","blockId":"missing","sendId":"refused"})],
            now: Some(30),
        };
        assert_eq!(
            store
                .board_owner_update(&owner, &refused)
                .unwrap()
                .refused_count,
            1
        );
        let retire = BoardRetireInput {
            block_id: "block".into(),
            send_id: "retire-1".into(),
            now: Some(40),
        };
        store.board_owner_retire(&owner, &retire).unwrap();
        store.board_owner_retire(&owner, &retire).unwrap();
        assert_eq!(rows(&store).len(), baseline + 3);
        assert_eq!(store.board_change_snapshot().unwrap().1[&id], start + 3);
        let text = BoardPostInput {
            lane: BoardWriteLane::Status,
            block_type: None,
            rev: None,
            props: None,
            text: Some("working".into()),
            block_id: None,
            send_id: "text-post".into(),
            now: Some(50),
        };
        store.board_owner_post(&owner, &text).unwrap();
        store.board_owner_post(&owner, &text).unwrap();
        assert_eq!(rows(&store).len(), baseline + 4);
        assert_eq!(store.board_change_snapshot().unwrap().1[&id], start + 4);
    }

    #[test]
    fn two_boards_share_a_sequence_and_savepoint_rollback_and_repeat_are_silent() {
        let store = store();
        let (a, first) = agent(&store, "first");
        let (b, second) = agent(&store, "second");
        store.board_owner_post(&first, &post("a", "block")).unwrap();
        store
            .board_owner_post(&second, &post("b", "block"))
            .unwrap();
        let baseline = rows(&store).len();
        let before = store.board_change_snapshot().unwrap().0;
        store
            .with_conn(|conn| {
                let tx = crate::board_generations::transaction(conn)?;
                tx.execute(
                    "UPDATE board_block SET props=json_set(props,'$.text','changed')",
                    [],
                )?;
                tx.commit()
            })
            .unwrap();
        let changed = rows(&store);
        let mut ids = [a, b];
        ids.sort();
        assert_eq!(
            &changed[baseline..],
            [
                json!({"agent_id":ids[0],"seq":before+1}),
                json!({"agent_id":ids[1],"seq":before+1})
            ]
        );
        store.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            tx.execute_batch("SAVEPOINT rejected; UPDATE board_block SET retired_at=20; ROLLBACK TO rejected; RELEASE rejected;")?;
            tx.execute("UPDATE board_seen SET seen_seq=seen_seq", [])?;
            tx.commit()
        }).unwrap();
        assert_eq!(rows(&store), changed);
        assert_eq!(store.board_change_snapshot().unwrap().0, before + 1);
    }

    #[test]
    fn queued_agent_is_safe_under_outer_replace_and_abort_policies() {
        let store = store();
        let (agent, owner) = agent(&store, "session");
        store
            .board_owner_post(&owner, &post("seed", "block"))
            .unwrap();
        let baseline = rows(&store).len();
        store.with_board_write_for_test(|tx| {
            tx.execute("INSERT OR REPLACE INTO board_block SELECT * FROM board_block WHERE agent=?1", [&agent])?;
            tx.execute("UPDATE OR ABORT board_block SET props=json_set(props,'$.text','changed') WHERE agent=?1", [&agent])?;
            let count: i64 = tx.query_row("SELECT count(*) FROM board_generation_dirty_owner", [], |row| row.get(0))?;
            assert_eq!(count, 1);
            Ok(())
        }).unwrap();
        let events = rows(&store);
        assert_eq!(events.len(), baseline + 1);
        assert_eq!(
            events[baseline],
            json!({"agent_id":agent,"seq":store.board_change_snapshot().unwrap().1[&agent]})
        );
    }

    #[test]
    fn native_board_change_queue_cannot_be_left_unflushed() {
        let store = store();
        let (_, owner) = agent(&store, "session");
        store.board_owner_post(&owner, &post("a", "block")).unwrap();
        let baseline = rows(&store).len();
        let err = store
            .with_conn(|conn| {
                conn.execute("UPDATE board_block SET retired_at=20", [])?;
                Ok(())
            })
            .unwrap_err();
        assert!(err.to_string().contains("FOREIGN KEY"));
        assert_eq!(rows(&store).len(), baseline);
        store
            .with_board_write_for_test(|conn| {
                conn.execute("UPDATE board_block SET retired_at=20", [])
            })
            .unwrap();
        assert_eq!(rows(&store).len(), baseline + 1);
        store.recover_board_changes().unwrap();
        assert_eq!(rows(&store).len(), baseline + 1);
    }

    #[test]
    fn allocation_is_shared_by_board_and_another_family_and_rolls_back() {
        let store = store();
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let seq = allocate_change_seq(&tx, 1)?;
                write_board_changed(&tx, "ag_shared", seq, 10)?;
                let other = OutboxRow {
                    outbox_seq: 0,
                    msg_id: format!("agent:ag_shared:created:{}", seq.get()),
                    family: "agent".into(),
                    subject: None,
                    object_kind: "agent".into(),
                    object_key: "ag_shared".into(),
                    object_key2: None,
                    context_json: None,
                    payload_json: Some(format!(
                        r#"{{"agent_id":"ag_shared","change":"created","seq":{}}}"#,
                        seq.get()
                    )),
                    created_at: 10,
                    published_at: None,
                    stream_seq: None,
                    attempts: 0,
                    last_error: None,
                };
                write_outbox(&tx, &other)?;
                tx.commit()
            })
            .unwrap();
        store.with_read(|conn| {
            let sequences = conn.prepare("SELECT json_extract(payload_json,'$.seq') FROM bus_outbox WHERE family IN ('board','agent') ORDER BY outbox_seq")?
                .query_map([], |row| row.get::<_, i64>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(sequences, [2, 2]);
            Ok(())
        }).unwrap();
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let seq = allocate_change_seq(&tx, 1)?;
                write_board_changed(&tx, "ag_shared", seq, 11)?;
                tx.rollback()
            })
            .unwrap();
        assert_eq!(store.board_change_snapshot().unwrap().0, 2);
        assert_eq!(rows(&store).len(), 1);
    }

    #[test]
    fn native_board_change_stamp_survives_a_store_copy_and_restart() {
        let store = store();
        let (id, owner) = agent(&store, "session");
        store
            .board_owner_post(&owner, &post("seed", "block"))
            .unwrap();
        let before = store.board_change_snapshot().unwrap();
        let events = rows(&store);
        let dir = crate::ScratchDir::new("board-change-copy");
        let path = dir.join("copy.db");
        store
            .with_conn(|conn| conn.execute("VACUUM INTO ?1", [path.to_string_lossy().as_ref()]))
            .unwrap();
        let descriptor = crate::dev_descriptor("board-change-seq", path.to_string_lossy());
        let copy = crate::open_migrated_for_tests(&descriptor).unwrap();
        assert_eq!(copy.board_change_snapshot().unwrap(), before);
        assert_eq!(rows(&copy), events);
        copy.board_owner_post(&owner, &post("later", "another-block"))
            .unwrap();
        let after = copy.board_change_snapshot().unwrap();
        assert_eq!(after.1[&id], before.0 + 1);
        drop(copy);
        let reopened = crate::open_migrated_for_tests(&descriptor).unwrap();
        reopened.recover_board_changes().unwrap();
        assert_eq!(reopened.board_change_snapshot().unwrap(), after);
        assert_eq!(rows(&reopened).len(), events.len() + 1);
    }

    #[test]
    fn an_older_copy_of_the_store_never_repeats_a_change_number() {
        let store = store();
        let started = crate::now_ms();
        let (id, owner) = agent(&store, "session");
        let dir = crate::ScratchDir::new("board-change-older-copy");
        let path = dir.join("copy.db");
        store
            .with_conn(|conn| conn.execute("VACUUM INTO ?1", [path.to_string_lossy().as_ref()]))
            .unwrap();
        for send in ["first", "second", "third"] {
            store
                .board_owner_post(&owner, &post(send, "block"))
                .unwrap();
        }
        let given_out = store.board_change_snapshot().unwrap().1[&id];
        let _clock = crate::InjectedClock::set(started + 100);
        let descriptor = crate::dev_descriptor("board-change-seq", path.to_string_lossy());
        let copy = crate::open_migrated_for_tests(&descriptor).unwrap();
        copy.board_owner_post(&owner, &post("fourth", "block"))
            .unwrap();
        assert!(copy.board_change_snapshot().unwrap().1[&id] > given_out);
    }

    #[test]
    fn board_post_wal_overhead_is_bounded() {
        let [without, with] = [false, true].map(|publish| {
            let (store, owner) = steady_board_post_fixture(publish);
            board_post_wal_frames(&store, &owner, || {})
        });
        // Publication advances change_seq and the agent's board_change_seq (two
        // pages), writes the bus outbox row with its four indexes and sequence
        // (six), and enqueues/drains the board pending queue and its index (two).
        // The board record, receipt, operation log and generation are common to
        // both runs. A new publication page needs a reason, not a larger budget.
        assert!(
            without > 0 && with >= without && with - without <= 10,
            "native board publication exceeded its ten-page budget: without={without}, with={with}"
        );
    }

    #[test]
    fn board_post_wal_frame_count_survives_a_checkpoint() {
        let (store, owner) = steady_board_post_fixture(true);
        let checkpointer = store
            .with_read(|conn| Connection::open(conn.path().unwrap()))
            .unwrap();
        let mut pages = Vec::new();
        let frames = store.without_background_checkpoint_for_test(|| {
            truncate_wal(&checkpointer);
            board_post_wal_frames(&store, &owner, || {
                pages = board_post_wal_pages(&store);
                truncate_wal(&checkpointer);
            })
        });
        assert!(!pages.is_empty(), "the board post must write WAL pages");
        assert_eq!(
            frames,
            pages.len() as u64,
            "checkpoint hid pages: {pages:?}"
        );
    }

    #[test]
    fn board_post_does_not_write_empty_agent_or_flow_change_queue_pages() {
        let (store, owner) = steady_board_post_fixture(true);
        let pages = store.without_background_checkpoint_for_test(|| {
            store
                .with_conn(|conn| {
                    truncate_wal(conn);
                    Ok(())
                })
                .unwrap();
            store
                .board_owner_post(&owner, &post("measured", "block"))
                .unwrap();
            board_post_wal_pages(&store)
        });
        assert!(
            pages.iter().any(|(_, name)| name == "board_change_seq"),
            "fixture did not publish the board change"
        );
        for (page, name) in pages {
            assert!(
                !name.contains("agent_change_pending")
                    && !name.contains("flow_install_change_pending"),
                "board-only post wrote a page for an empty change family: {page} ({name})"
            );
        }
    }

    fn steady_board_post_fixture(publish: bool) -> (AlfonsoCoreStore, RoomIdentity) {
        let store = store();
        let (_, owner) = agent(&store, "session");
        store
            .board_owner_post(&owner, &post("warm", "block"))
            .unwrap();
        if !publish {
            store.with_conn(|conn| {
                // Keep the operation and generation update; discard only its
                // request to publish a board change.
                conn.execute_batch("DROP TABLE board_change_pending;
                    CREATE VIEW board_change_pending AS SELECT CAST(NULL AS TEXT) AS agent_id WHERE 0;
                    CREATE TRIGGER discard_board_changes INSTEAD OF INSERT ON board_change_pending BEGIN SELECT 1; END;")
            }).unwrap();
        }
        (store, owner)
    }

    fn board_post_wal_frames(
        store: &AlfonsoCoreStore,
        owner: &RoomIdentity,
        after_post: impl FnOnce(),
    ) -> u64 {
        crate::write_ledger::wal_frames_written(
            || store.writer_wal_frames_for_test(),
            || {
                store
                    .board_owner_post(owner, &post("measured", "block"))
                    .map(|_| after_post())
            },
        )
        .unwrap()
    }

    fn truncate_wal(conn: &Connection) {
        let status: (i32, i32, i32) = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .unwrap();
        assert_eq!(status, (0, 0, 0), "fixture WAL was not truncated");
    }

    fn board_post_wal_pages(store: &AlfonsoCoreStore) -> Vec<(u32, String)> {
        store
            .with_read(|conn| {
                let path = format!("{}-wal", conn.path().unwrap());
                let wal = std::fs::read(path)
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                let page_bytes = u32::from_be_bytes(wal[8..12].try_into().unwrap()) as usize;
                let mut names =
                    std::collections::BTreeMap::<u32, String>::from([(1, "sqlite_schema".into())]);
                // Root pages suffice for an empty queue. dbstat improves diagnostics
                // for tables that grow leaves or indexes beyond their roots.
                for sql in [
                    "SELECT rootpage,name FROM sqlite_schema WHERE rootpage>0",
                    "SELECT pageno,name FROM dbstat",
                ] {
                    if let Ok(mut stmt) = conn.prepare(sql) {
                        for entry in stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))? {
                            let (page, table) = entry?;
                            names.insert(page, table);
                        }
                    }
                }
                Ok(wal[32..]
                    .chunks_exact(24 + page_bytes)
                    .map(|frame| {
                        let page = u32::from_be_bytes(frame[..4].try_into().unwrap());
                        (
                            page,
                            names
                                .get(&page)
                                .cloned()
                                .unwrap_or_else(|| "unmapped".into()),
                        )
                    })
                    .collect())
            })
            .unwrap()
    }
    #[test]
    fn projected_work_task_and_ask_changes_coalesce_into_one_board_stamp() {
        let store = store();
        let (_, owner) = agent(&store, "session");
        store
            .board_owner_post(&owner, &post("seed", "block"))
            .unwrap();
        let before = store.board_change_snapshot().unwrap();
        let baseline = rows(&store).len();
        store.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            tx.execute_batch("INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at) VALUES('work','task','work','open','session',1,1);
                INSERT INTO manager_task(background_task_id,session_id,parent_session_id,owner_provider_id,launch_idempotency_key,substrate,agent,status_snapshot,task_state,recovery_state,time_created,time_updated,started_at)
                VALUES('task','session','session','broca','launch','broca','mason','running','running','live',1,1,1);
                INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at) VALUES('ask','user','session','question',1);
                UPDATE work_items SET status='done',updated_at=2 WHERE id='work';
                UPDATE manager_task SET task_state='completed',status_snapshot='completed',finalized_at=2 WHERE background_task_id='task';
                UPDATE ask_requests SET answered_at=2,answer='yes' WHERE request_id='ask';")?;
            tx.commit()
        }).unwrap();
        assert_eq!(store.board_change_snapshot().unwrap().0, before.0 + 1);
        assert_eq!(rows(&store).len(), baseline + 1);
    }
}

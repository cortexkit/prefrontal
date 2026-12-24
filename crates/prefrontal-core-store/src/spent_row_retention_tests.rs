use super::*;
use crate::entorhinal_session_sync::{EntorhinalSyncOutcome, EphemeralSessionKind};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
const NOW: i64 = 100 * DAY_MS;

fn fixture(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new(label);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}

fn ephemeral(store: &AlfonsoCoreStore, session: &str, registered: i64, settled: bool) {
    store
        .record_entorhinal_ephemeral_session(
            session,
            EphemeralSessionKind::Sidekick,
            "an-earlier-process",
            registered,
        )
        .unwrap();
    if settled {
        store
            .record_entorhinal_ephemeral_outcome(
                session,
                &EntorhinalSyncOutcome::Ended {
                    ended_at_ms: registered + 1,
                },
                None,
                registered + 1,
            )
            .unwrap();
    }
}

fn sessions(store: &AlfonsoCoreStore) -> Vec<String> {
    store
        .with_read(|c| {
            c.prepare("SELECT session FROM entorhinal_ephemeral_session ORDER BY session")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .unwrap()
}

#[test]
fn only_settled_ephemeral_sessions_past_thirty_days_are_deleted() {
    let (_dir, store) = fixture("spent-ephemeral");
    ephemeral(&store, "alfonso:old-settled", NOW - 31 * DAY_MS, true);
    ephemeral(&store, "alfonso:old-unsettled", NOW - 31 * DAY_MS, false);
    ephemeral(&store, "alfonso:recent-settled", NOW - 29 * DAY_MS, true);

    assert_eq!(store.prune_settled_ephemeral_sessions(NOW).unwrap(), 0);
    assert_eq!(
        sessions(&store).len(),
        3,
        "retention waits for the index build"
    );
    store.prepare_deferred_migration_indexes().unwrap();
    assert_eq!(store.prune_settled_ephemeral_sessions(NOW).unwrap(), 1);
    assert_eq!(
        sessions(&store),
        ["alfonso:old-unsettled", "alfonso:recent-settled"]
    );
}

#[test]
fn a_finished_sweep_waits_for_its_interval_before_reading_again() {
    let (_dir, store) = fixture("spent-ephemeral-interval");
    store.prepare_deferred_migration_indexes().unwrap();
    ephemeral(&store, "alfonso:first", NOW - 31 * DAY_MS, true);
    assert_eq!(store.prune_settled_ephemeral_sessions(NOW).unwrap(), 1);

    ephemeral(&store, "alfonso:second", NOW - 31 * DAY_MS, true);
    assert_eq!(store.prune_settled_ephemeral_sessions(NOW + 1).unwrap(), 0);
    assert_eq!(
        store
            .prune_settled_ephemeral_sessions(NOW + SWEEP_INTERVAL_MS)
            .unwrap(),
        1
    );
    assert!(sessions(&store).is_empty());
}

#[test]
fn ephemeral_sweep_seeks_only_due_rows_and_resumes_with_equal_timestamps() {
    let (_dir, store) = fixture("spent-ephemeral-bounded");
    let cutoff = NOW - EPHEMERAL_RETENTION_MS;
    store
        .with_conn(|conn| {
            conn.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<12000)
                 INSERT INTO entorhinal_ephemeral_session
                     (session, kind, incarnation, registered_at, outcome, updated_at)
                 SELECT printf('fresh-%05d', i), 'sidekick', 'old', ?1+i, 'ended', ?1 FROM n
                 UNION ALL
                 SELECT printf('pending-%05d', i), 'sidekick', 'old', ?1-1, NULL, ?1 FROM n",
                [cutoff],
            )?;
            Ok(())
        })
        .unwrap();
    ephemeral(&store, "boundary", cutoff, true);
    let due: Vec<_> = (0..6).map(|i| format!("due-{i}")).collect();
    for session in &due {
        ephemeral(&store, session, cutoff - 1, true);
    }
    store.prepare_deferred_migration_indexes().unwrap();

    let select = |after_at, after_session| {
        store
            .with_read(|conn| {
                let args = params![after_at, cutoff, after_session, SCAN_ROWS];
                let plan: Vec<String> = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {EPHEMERAL_PAGE_SQL}"))?
                    .query_map(args, |row| row.get(3))?
                    .collect::<rusqlite::Result<_>>()?;
                assert_eq!(plan.len(), 1, "{plan:?}");
                assert!(
                    plan[0].starts_with("SEARCH e USING ")
                        && plan[0]
                            .contains("INDEX entorhinal_ephemeral_session_settled_retention_idx"),
                    "{plan:?}"
                );
                assert!(plan[0].contains("registered_at<?"), "{plan:?}");
                let mut query = conn.prepare(EPHEMERAL_PAGE_SQL)?;
                let keys = query
                    .query_map(args, |row| row.get::<_, String>(1))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let steps = query.get_status(rusqlite::StatementStatus::VmStep);
                assert!(steps < 300, "{steps} VM steps for {} due rows", keys.len());
                Ok(keys)
            })
            .unwrap()
    };
    assert_eq!(select(i64::MIN, ""), due);
    assert_eq!(select(cutoff - 1, "due-3"), due[4..]);

    // A zero time budget guarantees one candidate per writer transaction.
    let prune = |now| {
        store
            .prune_settled_ephemeral_sessions_with_budget(now, Duration::ZERO)
            .unwrap()
    };
    assert_eq!(prune(NOW), WRITES_PER_PASS);
    assert_eq!(prune(NOW), 2);
    assert!(select(i64::MIN, "").is_empty());
    assert_eq!(sessions(&store).len(), 24_001);
    let writers = store.writer_access_call_count();
    // Keep the cutoff fixed but make a new sweep eligible.
    store
        .spent_row_retention
        .ephemeral
        .lock()
        .unwrap()
        .next_sweep_at = NOW;
    assert_eq!(prune(NOW), 0);
    assert_eq!(store.writer_access_call_count(), writers);
}

fn post_rows(store: &AlfonsoCoreStore) -> Vec<(String, i64)> {
    store
        .with_read(|c| {
            c.prepare(
                "SELECT agent_id, post_seq FROM inbox_room_mandatory_post
                 ORDER BY room_id, agent_id, post_seq",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
        .unwrap()
}

#[test]
fn mandatory_posts_at_or_below_the_member_cursor_are_deleted() {
    let (_dir, store) = fixture("spent-mandatory");
    store
        .register_inbox_test_head("head", "opencode", "session-head")
        .unwrap();
    store
        .with_conn(|c| {
            c.execute_batch(
                "INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
                    min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
                    max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at)
                 VALUES('room','meeting','room','opencode','chair','active',1,0,0,0,0,7200000,'start_without',1,1,1);
                 INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,
                    member_key,ack_cursor,inbox_delivered_seq)
                 VALUES('room','opencode','session-head','head','member','accepted',1,1,'agent:4:head',2,3);
                 INSERT INTO inbox_room_mandatory_post(room_id,agent_id,post_seq)
                 VALUES('room','head',2),('room','head',3),('room','head',4),('room','gone',1);",
            )
        })
        .unwrap();

    // The head's cursor is max(2, 3) = 3: posts 2 and 3 are spent, 4 still
    // waits, and a head with no member row keeps its row.
    assert_eq!(store.prune_spent_room_mandatory_posts(NOW).unwrap(), 2);
    assert_eq!(post_rows(&store), [("gone".into(), 1), ("head".into(), 4)]);
}

#[test]
fn mandatory_post_pages_seek_the_primary_key() {
    let (_dir, store) = fixture("spent-row-plans");
    let plan = |sql: &str, params: &[&dyn rusqlite::ToSql]| {
        store
            .with_read(|c| {
                c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(params, |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
            .join("\n")
    };
    let plan = plan(MANDATORY_PAGE_SQL, params!["", "", 0, 1]);
    assert!(plan.contains("SEARCH"), "{plan}");
    assert!(!plan.contains("TEMP B-TREE"), "{plan}");
}

/// A shared room with `posts` posts and the given seats, as
/// `(agent, ack_cursor, served_seq, inbox_delivered_seq)`.
fn shared_room(store: &AlfonsoCoreStore, posts: i64, seats: &[(&str, i64, i64, i64)]) {
    store
        .with_conn(|c| {
            c.execute_batch(
                "INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
                    min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
                    max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at,hub_mode)
                 VALUES('room','meeting','room','opencode','chair','active',1,0,0,0,0,7200000,'start_without',1,1,1,'hub');",
            )?;
            c.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?1)
                 INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at,hub_seq)
                 SELECT 'room',i,'post','agent','{}',1,i FROM n",
                [posts],
            )?;
            for (seat, (agent, ack, served, delivered)) in seats.iter().enumerate() {
                c.execute(
                    "INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,
                        updated_at,member_key,ack_cursor,served_seq,inbox_delivered_seq)
                     VALUES('room','opencode',?1,?2,'member','accepted',1,1,?1,?3,?4,?5)",
                    params![format!("seat-{seat}"), agent, ack, served, delivered],
                )?;
            }
            Ok(())
        })
        .unwrap();
}

/// One recipient row for each post in `seqs`.
fn recipients(store: &AlfonsoCoreStore, agent: &str, status: &str, seqs: [i64; 2]) {
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO room_hub_recipient(room_id,seq,agent_id,hub_seq,posted_at,deferred_at,
                    wake,break_through,urgent,urgent_user_mention,status)
                 SELECT 'room',seq,?1,seq,1,1,0,0,0,0,?2 FROM room_events
                 WHERE room_id='room' AND seq BETWEEN ?3 AND ?4 ORDER BY seq",
                params![agent, status, seqs[0], seqs[1]],
            )
        })
        .unwrap();
}

fn recipient_rows(store: &AlfonsoCoreStore) -> Vec<(String, i64)> {
    store
        .with_read(|c| {
            c.prepare("SELECT agent_id, seq FROM room_hub_recipient ORDER BY agent_id, seq")?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect()
        })
        .unwrap()
}

#[test]
fn approved_recipients_go_once_every_seat_has_passed_the_post() {
    let (_dir, store) = fixture("spent-recipients");
    shared_room(
        &store,
        4,
        &[
            ("acked", 2, 2, 0),
            ("delivered", 0, 0, 3),
            ("two-seats", 4, 4, 4),
            ("two-seats", 1, 1, 0),
        ],
    );
    for agent in ["acked", "delivered", "two-seats"] {
        recipients(&store, agent, "approved", [1, 4]);
    }

    assert_eq!(store.prune_spent_room_hub_recipients(NOW).unwrap(), 6);
    assert_eq!(
        recipient_rows(&store),
        [
            ("acked".into(), 3),
            ("acked".into(), 4),
            ("delivered".into(), 4),
            // One seat has read everything, the other only the first post.
            ("two-seats".into(), 2),
            ("two-seats".into(), 3),
            ("two-seats".into(), 4),
        ]
    );

    let writers = store.writer_access_call_count();
    let next = NOW + SWEEP_INTERVAL_MS;
    assert_eq!(store.prune_spent_room_hub_recipients(next).unwrap(), 0);
    assert_eq!(
        store.writer_access_call_count(),
        writers,
        "a pass with nothing to delete takes no writer"
    );
}

#[test]
fn a_post_that_was_only_served_keeps_its_recipient() {
    let (_dir, store) = fixture("spent-recipients-served");
    shared_room(&store, 1, &[("head", 0, 1, 0)]);
    recipients(&store, "head", "approved", [1, 1]);
    assert_eq!(store.prune_spent_room_hub_recipients(NOW).unwrap(), 0);
    assert_eq!(recipient_rows(&store), [("head".into(), 1)]);
}

#[test]
fn undecided_recipients_stay_however_far_the_seat_is() {
    let (_dir, store) = fixture("spent-recipients-undecided");
    shared_room(&store, 4, &[("head", 4, 4, 4)]);
    for (seq, status) in [
        (1, "unknown"),
        (2, "unclaimed"),
        (3, "waiting_registry"),
        (4, "approved"),
    ] {
        recipients(&store, "head", status, [seq, seq]);
        recipients(&store, "no-seat", status, [seq, seq]);
    }
    assert_eq!(store.prune_spent_room_hub_recipients(NOW).unwrap(), 2);
    let undecided = |agent: &str| [1, 2, 3].map(|seq| (agent.to_owned(), seq));
    assert_eq!(
        recipient_rows(&store),
        [undecided("head"), undecided("no-seat")].concat()
    );
}

#[test]
fn approved_recipients_without_a_seat_in_the_room_go() {
    let (_dir, store) = fixture("spent-recipients-no-seat");
    shared_room(&store, 2, &[("stays", 0, 0, 0)]);
    recipients(&store, "gone", "approved", [1, 2]);
    recipients(&store, "stays", "approved", [1, 2]);
    assert_eq!(store.prune_spent_room_hub_recipients(NOW).unwrap(), 2);
    assert_eq!(
        recipient_rows(&store),
        [("stays".into(), 1), ("stays".into(), 2)]
    );
}

#[test]
fn a_recipient_pass_is_bounded_and_the_next_one_goes_on() {
    let (_dir, store) = fixture("spent-recipients-bounded");
    let per_pass = SCAN_ROWS * READS_PER_PASS as i64;
    shared_room(
        &store,
        per_pass + 3,
        &[("reader", per_pass + 3, 0, 0), ("idle", 0, 0, 0)],
    );
    // The first pass reads only rows that stay.
    recipients(&store, "idle", "approved", [1, per_pass]);
    recipients(&store, "reader", "approved", [1, per_pass + 3]);

    let ample = Duration::from_secs(60);
    let prune = |budget| {
        store
            .prune_spent_room_hub_recipients_with_budget(NOW, budget)
            .unwrap()
    };
    assert_eq!(prune(ample), 0, "the first pass ends after its read limit");
    // Without time left, each writer transaction deletes one row.
    let writers = store.writer_access_call_count();
    assert_eq!(prune(Duration::ZERO), WRITES_PER_PASS);
    assert_eq!(store.writer_access_call_count() - writers, WRITES_PER_PASS);
    assert_eq!(prune(ample), per_pass as usize - 1);
    assert_eq!(recipient_rows(&store).len() as i64, per_pass);
    assert!(recipient_rows(&store)
        .iter()
        .all(|(agent, _)| agent == "idle"));
}

#[test]
fn recipient_pages_walk_the_row_id_and_seek_the_seats() {
    let (_dir, store) = fixture("spent-recipients-plan");
    let plan = |sql: &str, args: &[i64]| -> Vec<String> {
        store
            .with_read(|c| {
                c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(rusqlite::params_from_iter(args), |row| row.get(3))?
                    .collect()
            })
            .unwrap()
    };
    for plan in [
        plan(RECIPIENT_PAGE_SQL, &[0, 1]),
        plan(RECIPIENT_DELETE_SQL, &[1]),
    ] {
        assert!(
            plan[0].starts_with("SEARCH p USING INTEGER PRIMARY KEY"),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .any(|step| step.starts_with("SEARCH m USING INDEX ")
                    && step.ends_with("(room_id=? AND agent_id=?)")),
            "{plan:?}"
        );
    }
}

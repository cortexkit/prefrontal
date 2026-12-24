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

fn fold_post_rows(store: &AlfonsoCoreStore) -> Vec<(String, i64)> {
    store
        .with_read(|c| {
            c.prepare(
                "SELECT agent_id, post_seq FROM inbox_fold_post ORDER BY room_id, agent_id, post_seq",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
        .unwrap()
}

/// A settled attempt and one `delivered` fold post row for each post in `seqs`.
fn fold_posts(store: &AlfonsoCoreStore, agent: &str, attempt: &str, seqs: [i64; 2]) {
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,
                    address_json,residence_epoch,delivery_mode,phase,created_at_ms,settled_at_ms)
                 VALUES(?1,?1,'head',?2,'wake','pi','{}',1,'idle','settled',1,1)",
                [attempt, agent],
            )?;
            c.execute(
                "INSERT INTO inbox_fold_post(room_id,agent_id,post_seq,attempt_id,state)
                 SELECT 'room',?1,seq,?2,'delivered' FROM room_events
                 WHERE room_id='room' AND seq BETWEEN ?3 AND ?4 ORDER BY seq",
                params![agent, attempt, seqs[0], seqs[1]],
            )
        })
        .unwrap();
}

#[test]
fn fold_posts_behind_the_cursor_go_and_release_their_attempt() {
    let (_dir, store) = fixture("spent-fold-posts");
    shared_room(&store, 4, &[("head", 2, 4, 1), ("late", 0, 4, 0)]);
    fold_posts(&store, "head", "inbox-past", [1, 2]);
    fold_posts(&store, "head", "inbox-served", [3, 4]);
    fold_posts(&store, "late", "inbox-late", [1, 1]);
    fold_posts(&store, "gone", "inbox-gone", [1, 1]);
    assert_eq!(
        store.prune_spent_inbox_fold_posts(NOW).unwrap(),
        0,
        "waits for the background indexes"
    );
    store.prepare_inbox_delivery_retention_indexes().unwrap();
    assert_eq!(store.prune_spent_inbox_fold_posts(NOW).unwrap(), 3);
    // Served isn't delivered: posts 3 and 4 may still be told.
    assert_eq!(
        fold_post_rows(&store),
        [("head".into(), 3), ("head".into(), 4), ("late".into(), 1)]
    );
    let attempts: Vec<String> = store
        .with_read(|c| {
            c.prepare("SELECT attempt_id FROM inbox_attempt ORDER BY attempt_id")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .unwrap();
    assert_eq!(attempts, ["inbox-late", "inbox-served"]);
}

#[test]
fn fold_posts_stay_while_their_notice_travels_or_their_room_is_rebuilt() {
    let (_dir, store) = fixture("spent-fold-posts-open");
    store.prepare_inbox_delivery_retention_indexes().unwrap();
    shared_room(&store, 2, &[("head", 2, 2, 2)]);
    fold_posts(&store, "head", "inbox-open", [1, 1]);
    fold_posts(&store, "away", "inbox-away", [2, 2]);
    store
        .with_conn(|c| {
            c.execute_batch(
                "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                    idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms,attempt_id)
                 VALUES('open','core','room_post','head','head','room_post','open','{}','wake',0,
                    'unconfirmed',1,'inbox-open');
                 INSERT INTO room_hub_subject(room_id,subject) VALUES('room','subject');
                 INSERT INTO room_hub_repair(room_id,title,origin_box,generation,active)
                 VALUES('room','room','box',1,1);",
            )
        })
        .unwrap();
    assert_eq!(store.prune_spent_inbox_fold_posts(NOW).unwrap(), 0);
    store
        .with_conn(|c| c.execute("UPDATE room_hub_repair SET active=0", []))
        .unwrap();
    let next = NOW + SWEEP_INTERVAL_MS;
    assert_eq!(store.prune_spent_inbox_fold_posts(next).unwrap(), 1);
    assert_eq!(fold_post_rows(&store), [("head".into(), 1)]);
}

#[test]
fn fold_post_pages_seek_every_table_they_read() {
    let (_dir, store) = fixture("spent-fold-post-plan");
    for (sql, args) in [
        (FOLD_POST_PAGE_SQL, vec!["", "", "0", "1"]),
        (FOLD_POST_DELETE_SQL, vec!["", "", "0"]),
    ] {
        let plan: Vec<String> = store
            .with_read(|c| {
                c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(rusqlite::params_from_iter(args), |row| row.get(3))?
                    .collect()
            })
            .unwrap();
        for table in ["p", "m", "r", "i"] {
            assert!(
                plan.iter()
                    .any(|step| step.starts_with(&format!("SEARCH {table} USING "))),
                "{table}: {plan:?}"
            );
        }
        assert!(
            plan.iter()
                .all(|step| !step.starts_with("SCAN") && !step.contains("TEMP B-TREE")),
            "{plan:?}"
        );
    }
}

#[test]
fn a_run_link_goes_with_the_last_fact_of_its_run() {
    let (_dir, store) = fixture("spent-run-links");
    store
        .with_conn(|c| {
            c.execute_batch(
                "INSERT INTO attribution_fact(seq,fact_id,subject_key,body_json) VALUES(1,'attr:1','run-kept','{}');
                 INSERT INTO attribution_run_session(session_key,run_key) VALUES
                   ('session','run-kept'),('session','run-gone'),('other','run-gone');",
            )
        })
        .unwrap();
    assert_eq!(store.prune_spent_attribution_run_links(NOW).unwrap(), 2);
    let links: Vec<(String, String)> = store
        .with_read(|c| {
            c.prepare("SELECT session_key,run_key FROM attribution_run_session")?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect()
        })
        .unwrap();
    assert_eq!(links, [("session".into(), "run-kept".into())]);
}

#[test]
fn settled_deliveries_go_after_thirty_days_but_each_agents_newest_stays() {
    let (_dir, store) = fixture("spent-deliveries");
    let old = NOW - DELIVERY_RETENTION_MS - 1;
    store
        .with_conn(|c| {
            let mut add = c.prepare(
                "INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,
                    urgency,state,accepted_disposition,committed_order,queued_at_ms,expires_at_ms,
                    bounced_at_ms,failure_reason)
                 VALUES(?1,?2,?3,x'','normal','accepted_'||?4,?4,?5,?6,?6+1,?7,
                    CASE WHEN ?7 IS NULL THEN NULL ELSE 'delivery_ttl_expired' END)",
            )?;
            let hash = "a".repeat(64);
            for (agent, id, state, order, queued, bounced) in [
                ("busy", "delivered", "delivered", 0, Some(old), None),
                ("busy", "dropped", "queued", 1, Some(old), Some(old)),
                ("busy", "dropped-lately", "queued", 2, Some(old), Some(NOW)),
                ("busy", "waiting", "queued", 3, Some(old), None),
                ("busy", "copy-kept", "delivered", 4, Some(old), None),
                ("busy", "unannounced", "delivered", 5, Some(old), None),
                ("busy", "no-time", "delivered", 6, None, None),
                ("busy", "recent", "delivered", 7, Some(old + 1), None),
                ("quiet", "newest", "delivered", 0, Some(old), None),
            ] {
                add.execute(params![agent, id, hash, state, order, queued, bounced])?;
            }
            c.execute_batch(
                "INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id,delivered_at)
                 VALUES('copy-kept','sender','busy','text',1,'busy',1);
                 UPDATE bus_outbox SET published_at=1,stream_seq=outbox_seq,subject='subject';
                 INSERT INTO bus_outbox(msg_id,family,object_kind,object_key,object_key2,created_at)
                 VALUES(ck_peer_msg_id('busy','unannounced'),'peer','agent_delivery','busy','unannounced',1);",
            )
        })
        .unwrap();
    assert_eq!(store.prune_settled_agent_deliveries(NOW).unwrap(), 2);
    let kept: Vec<String> = store
        .with_read(|c| {
            c.prepare("SELECT delivery_id FROM agent_delivery ORDER BY agent_id, committed_order")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .unwrap();
    assert_eq!(
        kept,
        [
            "dropped-lately",
            "waiting",
            "copy-kept",
            "unannounced",
            "no-time",
            "recent",
            "newest"
        ]
    );
    let next: i64 = store
        .with_read(|c| {
            c.query_row(
                crate::agent_registry::NEXT_DELIVERY_ORDER_SQL,
                ["quiet"],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(next, 1, "the next message goes on from the newest row");
}

#[test]
fn run_link_and_delivery_pages_walk_their_keys_and_seek_the_rest() {
    let (_dir, store) = fixture("spent-link-delivery-plans");
    for (sql, args, tables) in [
        (RUN_LINK_PAGE_SQL, vec!["", "", "1"], &["p", "f"][..]),
        (RUN_LINK_DELETE_SQL, vec!["", ""], &["p", "f"]),
        (DELIVERY_PAGE_SQL, vec!["0", "0", "1"], &["d", "n", "p"]),
        (DELIVERY_DELETE_SQL, vec!["0", "0"], &["d", "n", "p", "b"]),
    ] {
        let plan: Vec<String> = store
            .with_conn(|c| {
                c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(rusqlite::params_from_iter(args), |row| row.get(3))?
                    .collect()
            })
            .unwrap();
        for table in tables {
            assert!(
                plan.iter()
                    .any(|step| step.starts_with(&format!("SEARCH {table} USING "))),
                "{table}: {plan:?}"
            );
        }
        // Moves are few, and a sweep's row check may read them all.
        assert!(
            plan.iter().all(|step| !step.contains("TEMP B-TREE")
                && (!step.starts_with("SCAN") || step.starts_with("SCAN i"))),
            "{plan:?}"
        );
    }
}

use super::*;
use rusqlite::types::Value as SqlValue;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const ROOM: &str = "rm_meeting_post_history";
const BOX: &str = "00000000000000000000000000000001";

fn seat(name: &str) -> RoomIdentity {
    RoomIdentity::new("opencode", name)
}

#[test]
fn hub_enter_presence_matches_the_full_replay_fold() {
    let (_dir, store, _, _) = fixture();
    let _scope = ReplayScope::enter(Replay::Tell);
    let watcher = seat("watcher");
    let chair = seat("chair");
    let old = RoomIdentity::new("codex", "watcher");
    let pending = RoomIdentity::new(
        prefrontal_core::rooms::PENDING_ROOM_SEAT_HARNESS,
        "agent-watcher",
    );
    let stable = json!({"memberKey":{"agent_id":"agent-watcher"}});
    let old_key = json!({"memberKey":{"harness":"codex","sessionId":"watcher","extra":1}});
    let pending_key = json!({"memberKey":target_json(&pending)});
    let chair_key = json!({"memberKey":target_json(&chair)});
    let cases = [
        ("enter", &old, json!({}), None, None, [true, false]),
        (
            "leave",
            &old,
            json!({}),
            Some("agent-watcher"),
            None,
            [true, false],
        ),
        ("leave", &chair, old_key.clone(), None, None, [false, false]),
        (
            "enter",
            &chair,
            json!({"memberKey":["codex","watcher"]}),
            None,
            None,
            [true, false],
        ),
        (
            "leave",
            &chair,
            json!({"memberKey":["codex","watcher"]}),
            None,
            None,
            [false, false],
        ),
        (
            "enter",
            &chair,
            old_key,
            Some("agent-chair"),
            None,
            [false, false],
        ),
        (
            "enter",
            &pending,
            json!({}),
            Some("agent-watcher"),
            None,
            [true, false],
        ),
        (
            "leave",
            &chair,
            pending_key,
            Some("agent-chair"),
            None,
            [false, false],
        ),
        (
            "enter",
            &chair,
            stable.clone(),
            Some("agent-chair"),
            None,
            [true, false],
        ),
        (
            "leave",
            &chair,
            stable,
            Some("agent-chair"),
            Some("pending"),
            [true, false],
        ),
        (
            "leave",
            &watcher,
            json!({"memberKey":{"agent_id":"agent-watcher","extra":1}}),
            None,
            None,
            [true, false],
        ),
        (
            "leave",
            &watcher,
            json!({"memberKey":null}),
            None,
            None,
            [true, false],
        ),
        ("enter", &watcher, chair_key, None, None, [true, true]),
        (
            "leave",
            &watcher,
            json!({"memberKey":{"harness":"opencode","sessionId":"chair","extra":1}}),
            None,
            None,
            [true, true],
        ),
        ("leave", &chair, json!({}), None, None, [true, false]),
        ("leave", &watcher, json!({}), None, None, [false, false]),
    ];
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO room_residence_alias VALUES (?1,?2,'agent-watcher')",
                params![pending.harness, pending.session_id],
            )?;
            let head = head_seq(conn, ROOM)?;
            for (i, (kind, author, body, agent, hub_state, expected)) in
                cases.into_iter().enumerate()
            {
                conn.execute(
                    "INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,
                    author_session_id,body_json,created_at,author_agent_id,hub_state)
                 VALUES(?1,?2,?3,'member',?4,?5,?6,2000,?7,?8)",
                    params![
                        ROOM,
                        head + i as i64 + 1,
                        kind,
                        author.harness,
                        author.session_id,
                        body.to_string(),
                        agent,
                        hub_state
                    ],
                )?;
                let events = load_presence_events(conn, ROOM)?;
                for (identity, expected) in [&watcher, &chair].into_iter().zip(expected) {
                    let member = require_member(conn, ROOM, identity)?;
                    let folded = identity_is_present(conn, ROOM, &events, identity)?;
                    assert_eq!(folded, expected, "old fold at step {i}, {identity:?}");
                    assert_eq!(
                        presence_read::hub_member_is_present(conn, ROOM, &member)?,
                        folded,
                        "step {i}, {identity:?}"
                    );
                }
            }
            Ok(())
        })
        .unwrap();
}

fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore, i64, i64) {
    let dir = crate::ScratchDir::new("hub-meeting-post-history");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "hub-meeting-post-history",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let chair = seat("chair");
    let mut input = CreateRoomInput::meeting("history fixture", vec![]);
    input.room_id = Some(ROOM.into());
    input.now = Some(1_000);
    input.min_quorum = Some(1);
    store.create_room(&chair, &input).unwrap();
    let (parent, grant) = store
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            for name in ["ancestor", "parent", "poster", "watcher"] {
                tx.execute(
                    "INSERT INTO room_members(room_id,member_key,harness,session_id,role,rsvp,
                   created_at,updated_at,agent_id)
                 VALUES(?1,'seat-'||?2,'opencode',?2,'member','accepted',1000,1000,'agent-'||?2)",
                    params![ROOM, name],
                )?;
            }
            append_event(
                &tx,
                ROOM,
                RoomEventKind::MeetingStarted,
                RoomEventAuthor::System,
                json!({}),
                1_100,
            )?;
            let grant = append_event(
                &tx,
                ROOM,
                RoomEventKind::StageGrant,
                RoomEventAuthor::member(&chair),
                json!({"target":{"harness":"opencode", "sessionId":"poster"}}),
                1_200,
            )?
            .seq;
            let root = append_event(
                &tx,
                ROOM,
                RoomEventKind::Post,
                RoomEventAuthor::member(&RoomIdentity::new("codex", "ancestor")),
                json!({"text": "a".repeat(1_024)}),
                1_300,
            )?
            .seq;
            tx.execute(
                "INSERT INTO room_residence_alias(harness,session_id,agent_id)
                 VALUES('codex','ancestor','agent-ancestor'),('codex','watcher','agent-watcher')",
                [],
            )?;
            let bridge = append_event(
                &tx,
                ROOM,
                RoomEventKind::Signal,
                RoomEventAuthor::member(&seat("watcher")),
                json!({"kind":"REQUEST_STAGE", "replyToSeq": root}),
                1_350,
            )?
            .seq;
            let sealed = append_event(
                &tx,
                ROOM,
                RoomEventKind::Post,
                RoomEventAuthor::member(&RoomIdentity::new("codex", "watcher")),
                json!({"text": "sealed participant", "replyToSeq": root}),
                1_375,
            )?
            .seq;
            // A post with a recorded agent ID keeps its original author identity
            // even when the session has an alias.
            tx.execute(
                "UPDATE room_events SET author_agent_id='agent-watcher' WHERE room_id=?1 AND seq=?2",
                params![ROOM, sealed],
            )?;
            let parent = append_event(
                &tx,
                ROOM,
                RoomEventKind::Post,
                RoomEventAuthor::member(&seat("parent")),
                json!({"text": "b".repeat(1_024), "replyToSeq": bridge}),
                1_400,
            )?
            .seq;
            append_event(
                &tx,
                ROOM,
                RoomEventKind::Signal,
                RoomEventAuthor::member(&seat("watcher")),
                json!({"kind":"ACK", "note":"on the preceding post"}),
                1_500,
            )?;
            tx.execute(
                "UPDATE rooms SET hub_mode='hub',hub_origin_box=?2 WHERE room_id=?1",
                params![ROOM, BOX],
            )?;
            tx.commit()?;
            Ok((parent, grant))
        })
        .unwrap();
    (dir, store, parent, grant)
}

fn post(event_id: &str, reply_to_seq: Option<i64>) -> HubRoomRecord {
    HubRoomRecord {
        event_id: event_id.into(),
        room_id: ROOM.into(),
        origin_box: BOX.into(),
        created_at: 2_000,
        payload: HubRoomPayload::Post {
            author: seat("poster"),
            author_agent_id: Some("agent-poster".into()),
            input: RoomPostInput {
                text: "A contribution from the stage".into(),
                reply_to_seq,
                lease_generation: Some(1),
                send_id: None,
                now: None,
            },
            operator: None,
            urgent: false,
            deliver: None,
            lane: None,
            verified: vec![],
            via_flow: None,
            reply_event_id: None,
            writer_sends_alerts: true,
        },
        reseed: None,
    }
}

#[test]
fn hub_meeting_post_writer_does_not_reload_control_history() {
    use crate::room_hub::{hub_room_subject, HubRoomDelivery, HubRoomOpen};

    const CONTROLS: i64 = 20_000;
    let (_dir, store, _, _) = fixture();
    store
        .with_conn(|conn| {
            let head = head_seq(conn, ROOM)?;
            conn.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?3)
                 INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,
                     author_session_id,body_json,created_at,author_agent_id)
                 SELECT ?1,?2+i,'signal','member','opencode','watcher',
                     '{\"kind\":\"ACK\"}',1600,'agent-watcher' FROM n",
                params![ROOM, head, CONTROLS],
            )
        })
        .unwrap();
    let steps = Arc::new(AtomicUsize::new(0));
    store
        .with_conn_mut(|conn| {
            let steps = steps.clone();
            conn.progress_handler(
                1_000,
                Some(move || {
                    steps.fetch_add(1, Ordering::Relaxed);
                    false
                }),
            )
        })
        .unwrap();
    let delivery = HubRoomDelivery {
        stream_seq: 1,
        subject: hub_room_subject(ROOM).unwrap(),
        wire: Vec::new(),
    };
    let record = post("post-after-control-backlog", None);
    let opened = HubRoomOpen::Opened(record.clear(1, 0), Box::new(record));
    store.take_max_writer_hold_for_rehearsal();
    let outcome = store.hub_room_intake(&delivery, &opened, 2_000);
    let hold = store.take_max_writer_hold_for_rehearsal();
    store
        .with_conn_mut(|conn| conn.progress_handler(0, None::<fn() -> bool>))
        .unwrap();
    assert_eq!(outcome.unwrap(), HubIntake::Applied);
    assert_eq!(store.hub_room_checkpoint().unwrap(), 1);
    let steps = steps.load(Ordering::Relaxed);
    println!("writer after {CONTROLS} controls: {hold:?}, {steps} thousand-step ticks");
    assert!(steps < 50, "one post used {steps} thousand writer VM steps");
}

#[test]
fn hub_meeting_backlog_commits_in_order_without_scanning_old_posts_under_writer() {
    use crate::room_hub::{hub_room_subject, HubRoomDelivery, HubRoomOpen};

    let (_dir, store, _, _) = fixture();
    store
        .with_read(|conn| {
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {DRIVER_EVENTS_SQL}"))?
                .query_map([ROOM], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for index in [
                "room_events_control_idx",
                "room_events_last_post_idx",
                "room_events_author_signal_idx",
            ] {
                assert!(
                    plan.iter()
                        .any(|step| step.starts_with("SEARCH ") && step.contains(index)),
                    "missing seek on {index}: {plan:?}"
                );
            }
            Ok(())
        })
        .unwrap();
    let before = store
        .with_conn(|conn| {
            let head = head_seq(conn, ROOM)?;
            conn.execute(
                "UPDATE rooms SET stage_timeout_ms=500000,max_meeting_lifetime_ms=500000,
             adjourn_deadline_ms=500 WHERE room_id=?1",
                [ROOM],
            )?;
            // The newest visible chair post by time is not the last post by sequence.
            // A later-timestamped inert post must not set the deadline either.
            conn.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<20000)
             INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,
                 author_session_id,body_json,created_at,author_agent_id,hub_state)
             SELECT ?1,?2+i,'post','member','opencode','chair','{}',
                 CASE i WHEN 1 THEN 80000 WHEN 20000 THEN 90000 ELSE 1800 END,'',
                 CASE i WHEN 20000 THEN 'inert' END FROM n",
                params![ROOM, head],
            )?;
            Ok(head + 20_000)
        })
        .unwrap();
    let steps = Arc::new(AtomicUsize::new(0));
    store
        .with_conn_mut(|conn| {
            let steps = steps.clone();
            conn.progress_handler(
                1_000,
                Some(move || {
                    steps.fetch_add(1, Ordering::Relaxed);
                    false
                }),
            )
        })
        .unwrap();
    let delivery = |seq| HubRoomDelivery {
        stream_seq: seq,
        subject: hub_room_subject(ROOM).unwrap(),
        wire: Vec::new(),
    };
    let opened = |seq| {
        let record = post(&format!("backlog-{seq}"), None);
        HubRoomOpen::Opened(record.clear(1, seq - 1), Box::new(record))
    };

    let writers = store.writer_access_call_count();
    let first = store.hub_room_intake(&delivery(1), &opened(1), 2_000);
    let first_writes = store.writer_access_call_count() - writers;
    store
        .with_conn_mut(|conn| conn.progress_handler(0, None::<fn() -> bool>))
        .unwrap();
    assert_eq!(first.unwrap(), HubIntake::Applied);
    assert_eq!(first_writes, 1);
    let steps = steps.load(Ordering::Relaxed);
    println!("writer VM steps for the meeting post: {steps} thousand-step ticks");
    assert!(steps < 50, "one post used {steps} thousand writer VM steps");

    const BACKLOG: u64 = 200;
    let writers = store.writer_access_call_count();
    for seq in 2..=BACKLOG {
        assert_eq!(
            store
                .hub_room_intake(&delivery(seq), &opened(seq), 2_000)
                .unwrap(),
            HubIntake::Applied
        );
        assert_eq!(store.hub_room_checkpoint().unwrap(), seq);
    }
    assert_eq!(
        store.writer_access_call_count() - writers,
        BACKLOG as usize - 1
    );
    assert_eq!(
        store
            .hub_room_intake(&delivery(BACKLOG), &opened(BACKLOG), 2_000)
            .unwrap(),
        HubIntake::Ignored
    );
    store
        .with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT e.seq,e.event_id,e.hub_seq,r.hub_seq FROM room_events e
             JOIN room_hub_receipt r USING(room_id,event_id)
             WHERE e.room_id=?1 ORDER BY e.seq",
            )?;
            let rows = stmt
                .query_map([ROOM], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        crate::sql_int::get::<u64>(row, 2)?,
                        crate::sql_int::get::<u64>(row, 3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let expected =
                (1..=BACKLOG).map(|seq| (before + seq as i64, format!("backlog-{seq}"), seq, seq));
            assert!(
                rows.into_iter().eq(expected),
                "one event and receipt per delivery, in hub order"
            );
            assert_eq!(head_seq(conn, ROOM)?, before + BACKLOG as i64);
            let deadline: i64 = conn.query_row(
                "SELECT next_driver_at FROM rooms WHERE room_id=?1",
                [ROOM],
                |row| row.get(0),
            )?;
            assert_eq!(deadline, 80_500);
            Ok(())
        })
        .unwrap();
}

fn recipients(c: &Connection, seq: i64) -> rusqlite::Result<Vec<(String, bool)>> {
    c.prepare("SELECT agent_id,wake FROM room_hub_recipient WHERE room_id=?1 AND seq=?2 ORDER BY agent_id")?
        .query_map(params![ROOM, seq], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect()
}

fn read_full(c: &Connection, record: &HubRoomRecord) -> rusqlite::Result<Option<PreparedHubPost>> {
    PreparedHubPost::read_with_history(c, record, |c, room, _, _, _, decode| {
        c.prepare_cached(
            "SELECT * FROM room_events WHERE room_id=?1 AND seq>0 AND hub_state IS NULL ORDER BY seq",
        )?
        .query_map([room], decode)?
        .collect()
    })
}

fn read_channel_before(
    c: &Connection,
    record: &HubRoomRecord,
) -> rusqlite::Result<Option<PreparedHubPost>> {
    PreparedHubPost::read_with_history(c, record, |c, room, _, _, reply, decode| {
        c.prepare_cached(
            "SELECT room_id,seq,kind,author_kind,author_harness,author_session_id,
                    body_json,created_at,lane,deliver,author_agent_id
             FROM room_events WHERE room_id=?1 AND kind!='post' AND hub_state IS NULL
             UNION ALL
             SELECT room_id,seq,kind,author_kind,author_harness,author_session_id,
                    '{}',created_at,lane,deliver,author_agent_id
             FROM room_events WHERE room_id=?1 AND kind='post' AND hub_state IS NULL AND seq IN (
                 SELECT MAX(seq) FROM room_events WHERE room_id=?1 AND kind='post' AND hub_state IS NULL
                 GROUP BY author_kind,author_harness,author_session_id
                 UNION SELECT ?2
             ) ORDER BY seq",
        )?
        .query_map(params![room, reply], decode)?
        .collect()
    })
}

fn stored_rows(c: &Connection, sql: &str) -> rusqlite::Result<Vec<Vec<SqlValue>>> {
    let mut stmt = c.prepare(sql)?;
    let columns = stmt.column_count();
    let rows = stmt
        .query_map([ROOM], |row| (0..columns).map(|i| row.get(i)).collect())?
        .collect();
    rows
}

fn compare_applies(
    c: &Connection,
    record: &HubRoomRecord,
    sparse: &mut PreparedHubPost,
    full: &mut PreparedHubPost,
) -> rusqlite::Result<Vec<(String, bool)>> {
    let seq = sparse.history.as_ref().unwrap().head + 1;
    let run = |prepared: &mut PreparedHubPost| {
        let tx = crate::board_generations::transaction(c)?;
        assert!(prepared.is_current(&tx, ROOM)?);
        assert_eq!(
            apply(&tx, record, 1, 2_000, Some(prepared))?,
            HubIntake::Applied
        );
        if prepared.meeting_driver.is_some() {
            let deadline = |conn: &Connection| {
                conn.query_row(
                    "SELECT next_driver_at FROM rooms WHERE room_id=?1",
                    [ROOM],
                    |row| row.get::<_, Option<i64>>(0),
                )
            };
            let planned = deadline(&tx)?;
            refresh_next_driver_at(&tx, ROOM, record.created_at, None)?;
            assert_eq!(planned, deadline(&tx)?);
        }
        let wakes = recipients(&tx, seq)?;
        let rows = [
            "SELECT * FROM rooms WHERE room_id=?1",
            "SELECT * FROM room_events WHERE room_id=?1 ORDER BY seq",
            "SELECT * FROM room_hub_recipient WHERE room_id=?1 ORDER BY seq,agent_id",
            "SELECT * FROM room_hub_receipt WHERE room_id=?1 ORDER BY event_id",
        ]
        .map(|sql| stored_rows(&tx, sql));
        tx.rollback()?;
        Ok::<_, rusqlite::Error>((
            wakes,
            rows.into_iter().collect::<rusqlite::Result<Vec<_>>>()?,
        ))
    };
    let full = run(full)?;
    let sparse = run(sparse)?;
    assert_eq!(sparse, full);
    Ok(sparse.0)
}

#[test]
fn top_level_meeting_post_preserves_stage_reactions_and_recipients_without_old_bodies() {
    let (_dir, store, parent, grant) = fixture();
    let record = post("new-root", None);
    store
        .with_conn(|c| {
            let mut trimmed = PreparedHubPost::read(c, &record)?.unwrap();
            let mut full = read_full(c, &record)?.unwrap();
            let trimmed_events = &trimmed.history.as_ref().unwrap().events;
            let full_events = &full.history.as_ref().unwrap().events;
            assert!(trimmed_events.len() < full_events.len());
            let posts = trimmed_events
                .iter()
                .filter(|e| e.kind == RoomEventKind::Post)
                .map(|e| (e.seq, e.body.clone()))
                .collect::<Vec<_>>();
            assert_eq!(posts, [(parent, json!({}))]);

            let snapshot = |events| {
                snapshot_from_records(c, require_room(c, ROOM)?, load_members(c, ROOM)?, events)
            };
            let projected = snapshot(trimmed_events)?;
            assert_eq!(projected, snapshot(full_events)?);
            let stage = projected.stage.as_ref().unwrap();
            assert_eq!(
                (stage.holder.clone(), stage.grant_seq),
                (seat("poster"), grant)
            );
            let reaction = projected.board[&seat("watcher")].reaction.as_ref().unwrap();
            assert_eq!(reaction.beat_anchor_seq, parent);

            assert_eq!(
                compare_applies(c, &record, &mut trimmed, &mut full)?,
                [
                    ("agent-ancestor".into(), false),
                    ("agent-parent".into(), false),
                    ("agent-watcher".into(), false)
                ]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn meeting_reply_still_addresses_the_parent_and_earlier_thread_participants() {
    let (_dir, store, parent, _) = fixture();
    let record = post("new-reply", Some(parent));
    store
        .with_conn(|c| {
            let mut prepared = PreparedHubPost::read(c, &record)?.unwrap();
            let mut full = read_full(c, &record)?.unwrap();
            let parent_body = &prepared
                .history
                .as_ref()
                .unwrap()
                .events
                .iter()
                .find(|e| e.seq == parent)
                .unwrap()
                .body;
            assert!(parent_body["replyToSeq"].is_i64());
            assert!(parent_body.get("text").is_none());
            assert_eq!(
                compare_applies(c, &record, &mut prepared, &mut full)?,
                [
                    ("agent-ancestor".into(), true),
                    ("agent-parent".into(), true),
                    ("agent-watcher".into(), false)
                ]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn channel_reply_addresses_only_the_immediate_parent() {
    let (_dir, store, parent, _) = fixture();
    let record = post("channel-reply", Some(parent));
    store
        .with_conn(|c| {
            c.execute("UPDATE rooms SET mode='channel' WHERE room_id=?1", [ROOM])?;
            let replay = ReplayScope::enter(Replay::Tell);
            append_event(
                c,
                ROOM,
                RoomEventKind::Enter,
                RoomEventAuthor::member(&seat("poster")),
                json!({}),
                1_600,
            )?;
            append_event(
                c,
                ROOM,
                RoomEventKind::Post,
                RoomEventAuthor::member(&seat("parent")),
                json!({"text":"more recent post by the same author"}),
                1_700,
            )?;
            drop(replay);
            let mut prepared = PreparedHubPost::read(c, &record)?.unwrap();
            let mut full = read_full(c, &record)?.unwrap();
            assert_eq!(
                compare_applies(c, &record, &mut prepared, &mut full)?,
                [
                    ("agent-ancestor".into(), false),
                    ("agent-parent".into(), true),
                    ("agent-watcher".into(), false),
                ]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn board_reply_does_not_address_thread_participants() {
    let (_dir, store, parent, _) = fixture();
    let record = post("board-reply", Some(parent));
    store
        .with_conn(|c| {
            // Boards don't go on the hub; exercise the writer's non-meeting,
            // non-channel path without changing the hub's room admission rules.
            c.execute("UPDATE rooms SET mode='board' WHERE room_id=?1", [ROOM])?;
            let mut prepared = PreparedHubPost::read(c, &record)?.unwrap();
            let mut full = read_full(c, &record)?.unwrap();
            assert_eq!(
                compare_applies(c, &record, &mut prepared, &mut full)?,
                [
                    ("agent-ancestor".into(), false),
                    ("agent-parent".into(), false),
                    ("agent-watcher".into(), false),
                ]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn meeting_reply_reads_sparse_history_in_a_5000_event_room() {
    const EVENTS: i64 = 5_000;
    let (_dir, store, parent, _) = fixture();
    let record = post("long-meeting-reply", Some(parent));
    store
        .with_conn(|c| {
            let head = head_seq(c, ROOM)?;
            c.execute(
                "WITH RECURSIVE n(i) AS (SELECT ?2+1 UNION ALL SELECT i+1 FROM n WHERE i<?3)
                 INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,
                     author_session_id,author_agent_id,body_json,created_at)
                 SELECT ?1,i,'post','member','opencode','watcher','agent-watcher',
                     json_object('text',?4,'replyToSeq',CASE WHEN i%100=0 THEN ?5 END),i+2000
                 FROM n",
                params![ROOM, head, EVENTS, "x".repeat(3_100), parent],
            )?;
            Ok(())
        })
        .unwrap();
    let (full, full_pages, full_time) = measure(&store, &record, read_full);
    let (sparse, sparse_pages, sparse_time) = measure(&store, &record, PreparedHubPost::read);
    let (full_rows, sparse_rows) = (full.len(), sparse.len());
    eprintln!(
        "5000 meeting events, cold SQLite cache: full {full_rows} rows / {full_pages} pages / \
         {full_time:?}; sparse {sparse_rows} rows / {sparse_pages} pages / {sparse_time:?}"
    );
    assert_eq!(full_rows, EVENTS as usize);
    assert!(sparse_rows <= 64, "decoded {sparse_rows} room history rows");
}

fn measure(
    store: &AlfonsoCoreStore,
    record: &HubRoomRecord,
    read: fn(&Connection, &HubRoomRecord) -> rusqlite::Result<Option<PreparedHubPost>>,
) -> (Vec<RoomEventRecord>, i32, Duration) {
    store
        .with_read(|c| {
            c.execute_batch("PRAGMA shrink_memory")?;
            let page_reads = |reset| {
                let (mut misses, mut high) = (0, 0);
                // The connection stays borrowed for the SQLite status call.
                let rc = unsafe {
                    rusqlite::ffi::sqlite3_db_status(
                        c.handle(),
                        rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                        &mut misses,
                        &mut high,
                        reset,
                    )
                };
                assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
                misses
            };
            page_reads(1);
            let start = Instant::now();
            let prepared = read(c, record)?.unwrap();
            let elapsed = start.elapsed();
            Ok((prepared.history.unwrap().events, page_reads(0), elapsed))
        })
        .unwrap()
}

#[test]
fn channel_post_history_seeks_visible_posts_in_a_20000_post_room() {
    const POSTS: i64 = 20_000;
    let (_dir, store, parent, _) = fixture();
    store
        .with_conn(|c| {
            c.execute("UPDATE rooms SET mode='channel' WHERE room_id=?1", [ROOM])?;
            let head = head_seq(c, ROOM)?;
            let existing: i64 = c.query_row(
                "SELECT count(*) FROM room_events WHERE room_id=?1 AND kind='post'",
                [ROOM],
                |row| row.get(0),
            )?;
            c.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?3)
                 INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,
                     author_session_id,body_json,created_at,hub_state)
                 SELECT ?1,?2+i,'post',CASE WHEN i%4=0 THEN 'system' ELSE 'member' END,
                     CASE WHEN i%4!=0 THEN 'opencode' END,
                     CASE WHEN i%4=1 THEN 'parent' WHEN i%4!=0 THEN 'author-'||(i%16) END,
                     json_object('text',?4),i+2000,CASE WHEN i>?3-20 THEN 'inert' END
                 FROM n",
                params![ROOM, head, POSTS - existing, "x".repeat(1_900)],
            )?;
            Ok(())
        })
        .unwrap();
    for (label, reply) in [("root", None), ("reply", Some(parent))] {
        let record = post("long-channel-post", reply);
        let (before, before_pages, before_time) = measure(&store, &record, read_channel_before);
        let (after, after_pages, after_time) = measure(&store, &record, PreparedHubPost::read);
        eprintln!(
            "20000 channel posts ({label}), cold SQLite cache: before {} rows / {before_pages} pages / \
             {before_time:?}; after {} rows / {after_pages} pages / {after_time:?}",
            before.len(), after.len()
        );
        assert_eq!(after, before);
        assert_eq!(after.iter().any(|e| e.seq == parent), reply.is_some());
        assert!(
            after_pages * 4 < before_pages,
            "new channel read fetched {after_pages} pages, old read fetched {before_pages}"
        );
    }
}

const CHANNEL_POST_HISTORY_DISTINCT_SQL: &str = "WITH authors AS (
         SELECT DISTINCT author_kind,author_harness,author_session_id
         FROM room_events INDEXED BY room_events_last_post_idx WHERE room_id=?1 AND kind='post'
     ), post_seqs(seq) AS (
         SELECT (SELECT e.seq FROM room_events e INDEXED BY room_events_last_post_idx
                 WHERE e.room_id=?1 AND e.kind='post' AND e.author_kind IS authors.author_kind
                   AND e.author_harness IS authors.author_harness
                   AND e.author_session_id IS authors.author_session_id AND e.hub_state IS NULL
                 ORDER BY e.seq DESC LIMIT 1)
         FROM authors
         UNION SELECT ?2
     )
     SELECT room_id,seq,kind,author_kind,author_harness,author_session_id,
            body_json,created_at,lane,deliver,author_agent_id
     FROM room_events INDEXED BY room_events_control_idx
     WHERE room_id=?1 AND kind!='post' AND hub_state IS NULL
     UNION ALL
     SELECT e.room_id,e.seq,e.kind,e.author_kind,e.author_harness,e.author_session_id,
            '{}',e.created_at,e.lane,e.deliver,e.author_agent_id
     FROM post_seqs CROSS JOIN room_events e
     WHERE e.room_id=?1 AND e.seq=post_seqs.seq AND e.kind='post' AND e.hub_state IS NULL
     ORDER BY seq";

fn channel_history_rows(
    c: &Connection,
    sql: &str,
    room: &str,
    reply: Option<i64>,
) -> rusqlite::Result<(Vec<Vec<SqlValue>>, i32)> {
    let mut stmt = c.prepare(sql)?;
    let columns = stmt.column_count();
    let rows = stmt
        .query_map(params![room, reply], |row| {
            (0..columns).map(|i| row.get(i)).collect()
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok((rows, stmt.get_status(rusqlite::StatementStatus::VmStep)))
}

#[test]
fn channel_post_history_author_seeks_stay_flat_as_posts_grow() {
    let (_dir, store, _, _) = fixture();
    store
        .with_conn(|c| {
            let run = |post_total| -> rusqlite::Result<_> {
                // Compare the same room and neighboring index keys at both scales.
                let room = "scale-channel";
                let tx = c.unchecked_transaction()?;
                tx.execute(
                    "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?2)
                     INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,
                         author_session_id,body_json,created_at,deliver,hub_state)
                     SELECT ?1,i,'post','member','broca','ses_'||(i%8),'{}',i,'desktop',
                         CASE WHEN i%13=0 THEN 'pending' END FROM n
                     UNION ALL SELECT ?1,?2+1,'post','system',NULL,NULL,'{}',?2+1,'none',NULL
                     UNION ALL SELECT ?1,?2+2,'enter','member','broca','ses_1','{}',?2+2,'none',NULL",
                    params![room, post_total],
                )?;
                let (old, old_steps) =
                    channel_history_rows(&tx, CHANNEL_POST_HISTORY_DISTINCT_SQL, room, None)?;
                let (new, new_steps) = channel_history_rows(&tx, CHANNEL_POST_HISTORY_SQL, room, None)?;
                tx.rollback()?;
                assert_eq!(new, old);
                assert_eq!(new.len(), 10);
                Ok((old_steps, new_steps))
            };
            let (old_short, new_short) = run(200)?;
            let (old_long, new_long) = run(20_000)?;
            eprintln!(
                "201 -> 20001 channel posts: DISTINCT {old_short} -> {old_long} VM steps; \
                 author seeks {new_short} -> {new_long} VM steps"
            );
            assert!(old_long > old_short * 40);
            assert_eq!(
                new_short, new_long,
                "history size changed the VM step count"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn channel_post_history_author_seeks_keep_raw_keys_and_visibility() {
    let (_dir, store, _, _) = fixture();
    store
        .with_conn(|c| {
            let compare = |room, reply| -> rusqlite::Result<_> {
                let (old, _) =
                    channel_history_rows(c, CHANNEL_POST_HISTORY_DISTINCT_SQL, room, reply)?;
                let (new, _) = channel_history_rows(c, CHANNEL_POST_HISTORY_SQL, room, reply)?;
                assert_eq!(new, old);
                Ok(new
                    .into_iter()
                    .map(|row| row[1].clone())
                    .collect::<Vec<_>>())
            };
            let room = "raw-channel";
            assert!(compare(room, None)?.is_empty());
            c.execute_batch(
                "WITH events(seq,kind,author_kind,harness,session,agent,state) AS (VALUES
                     (1,'post','member',NULL,NULL,NULL,NULL),
                     (2,'post','member',NULL,'',NULL,NULL),
                     (3,'post','member','',NULL,NULL,NULL),
                     (4,'post','member','','',NULL,NULL),
                     (5,'post','member','broca','ses_1',NULL,NULL),
                     (6,'post','member','opencode','ses_1','agent-1',NULL),
                     (7,'post','system',NULL,NULL,NULL,NULL),
                     (8,'post','member','broca','ses_1','agent-1',NULL),
                     (9,'post','member','broca','ses_1',NULL,'pending'),
                     (10,'post','member','broca','ses_1',NULL,'inert'),
                     (11,'post','member','broca','ses_hidden',NULL,'pending'),
                     (12,'enter','member','broca','ses_1',NULL,NULL),
                     (13,'enter','member','broca','ses_1',NULL,'inert'),
                     (14,'post','member','broca','ses_1',NULL,NULL)
                 )
                 INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,
                     author_session_id,author_agent_id,body_json,created_at,hub_state)
                 SELECT 'raw-channel',seq,kind,author_kind,harness,session,agent,'{}',seq,state
                 FROM events;
                 DELETE FROM room_events WHERE room_id='raw-channel' AND seq=14;",
            )?;
            let root = [1, 2, 3, 4, 6, 7, 8, 12].map(SqlValue::Integer);
            for reply in [
                None,
                Some(8),
                Some(9),
                Some(10),
                Some(11),
                Some(12),
                Some(14),
            ] {
                assert_eq!(compare(room, reply)?, root, "reply {reply:?}");
            }
            assert_eq!(
                compare(room, Some(5))?,
                [1, 2, 3, 4, 5, 6, 7, 8, 12].map(SqlValue::Integer)
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_shared_room_takes_events_only_from_the_hub() {
    let (_dir, store, _, _) = fixture();
    let append = |conn: &Connection| {
        append_event(
            conn,
            ROOM,
            RoomEventKind::Post,
            RoomEventAuthor::member(&seat("poster")),
            json!({"text":"written here"}),
            2_000,
        )
    };
    let head = |conn: &Connection| head_seq(conn, ROOM);
    let before = store.with_conn(head).unwrap();
    let refused = store
        .with_conn(|conn| Ok(append(conn).unwrap_err()))
        .unwrap();
    assert_eq!(
        sql_room_error_code(&refused),
        Some(RoomStoreErrorCode::InvalidState)
    );
    assert_eq!(store.with_conn(head).unwrap(), before);

    {
        let _replay = ReplayScope::enter(Replay::Tell);
        assert_eq!(store.with_conn(append).unwrap().seq, before + 1);
    }

    // The order of a local room is its own.
    store
        .with_conn(|conn| {
            conn.execute("UPDATE rooms SET hub_mode='local' WHERE room_id=?1", [ROOM])
        })
        .unwrap();
    assert_eq!(store.with_conn(append).unwrap().seq, before + 2);
}

/// Replaying a hand that was raised long ago creates no obligation for the
/// chair, whose notice is the same kind as a room post's.
#[test]
fn an_old_raised_hand_of_a_repaired_room_is_not_told_again() {
    let (_dir, store, _, _) = fixture();
    store
        .register_inbox_test_head("agent-parent", "opencode", "parent")
        .unwrap();
    let hands = |replay: Replay, at: i64| -> i64 {
        store
            .with_conn(|c| {
                c.execute(
                    "UPDATE room_members SET role=CASE agent_id WHEN 'agent-parent' THEN 'chair' ELSE 'member' END
                     WHERE room_id=?1",
                    [ROOM],
                )?;
                let _scope = ReplayScope::enter(replay);
                append_event(
                    c,
                    ROOM,
                    RoomEventKind::Signal,
                    RoomEventAuthor::member(&seat("watcher")),
                    json!({"kind":"REQUEST_STAGE"}),
                    at,
                )?;
                c.query_row(
                    "SELECT count(*) FROM room_hand_obligation WHERE agent_id='agent-parent'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap()
    };
    assert_eq!(hands(Replay::ToldBefore, 2_000), 0);
    assert_eq!(hands(Replay::Tell, 3_000), 1);
}

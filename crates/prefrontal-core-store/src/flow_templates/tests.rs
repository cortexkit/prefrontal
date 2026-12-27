use super::*;

fn complete_snapshot(instances: &[InstanceRecord]) -> InstanceSnapshot<'_> {
    InstanceSnapshot {
        instances,
        unreadable_ids: &[],
        has_unidentified_row: false,
    }
}
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::json;

fn fixture() -> (ScratchDir, AlfonsoCoreStore, Connection) {
    let dir = ScratchDir::new("template-instance-store");
    let path = dir.path().join("store.sqlite");
    let store =
        open_migrated_for_tests(&dev_descriptor("template-test", path.to_string_lossy())).unwrap();
    let conn = Connection::open(path).unwrap();
    store
        .seed_board_boot_agent_for_tests(
            "ag_test",
            "template-board",
            crate::agent_registry::AgentRole::Head,
        )
        .unwrap();
    (dir, store, conn)
}
fn record(id: &str, seq: i64) -> InstanceRecord {
    InstanceRecord {
        flow_id: id.into(),
        template: "watch".into(),
        version: 1,
        agent_id: "ag_test".into(),
        expires_at: Some(1000),
        seq,
        params: None,
        next_fire_at_ms: None,
        fire_is_due: false,
    }
}

#[test]
fn template_unchanged_reconcile_never_enters_writer() {
    let (_dir, store, _conn) = fixture();
    let mut live = record("live", 1);
    live.params = Some(json!({"path": "watch"}));
    live.next_fire_at_ms = Some(Some(123));
    live.fire_is_due = true;
    store
        .flow_template_apply_event(InstanceEvent::Created, &live, 10)
        .unwrap();
    store
        .flow_template_apply_event(InstanceEvent::Ended, &record("ended", 1), 10)
        .unwrap();

    let before = store.writer_access_call_count();
    store
        .flow_template_reconcile(
            Some(std::slice::from_ref(&live)),
            &[(InstanceEvent::Ended, live.clone())],
            20,
        )
        .unwrap();
    assert_eq!(store.writer_access_call_count(), before);
}

#[test]
fn template_reconcile_rechecks_watermarks_after_planning() {
    let (_dir, store, _conn) = fixture();
    let absent = record("absent", 1);
    let mut present = record("present", 1);
    for instance in [&absent, &present] {
        store
            .flow_template_apply_event(InstanceEvent::Created, instance, 10)
            .unwrap();
    }
    present.fire_is_due = true;
    let snapshot = [present];
    let changes = store
        .with_read(|c| ReconcileChanges::load(c, Some(complete_snapshot(&snapshot)), &[], 20))
        .unwrap();

    for id in ["absent", "present"] {
        store
            .flow_template_apply_event(InstanceEvent::Extended, &record(id, 2), 20)
            .unwrap();
    }
    store.write_template_reconcile(changes, 20, || {}).unwrap();

    for id in ["absent", "present"] {
        let row = store.flow_template_instance(id).unwrap().unwrap();
        assert_eq!(row.record, record(id, 2));
        assert_eq!(row.state, "live");
    }
}

#[test]
fn template_large_snapshot_and_buffered_events_commit_in_bounded_chunks() {
    let (_dir, store, conn) = fixture();
    let snapshot: Vec<_> = (0..(2 * RECONCILE_CHUNK + 1))
        .map(|i| record(&format!("watch-{i}"), 1))
        .collect();
    let buffered = [(InstanceEvent::Rescheduled, record("additional", 2))];

    let before = store.writer_access_call_count();
    let mut committed_sizes = Vec::new();
    store
        .reconcile_with_chunk_hook(Some(complete_snapshot(&snapshot)), &buffered, 20, || {
            committed_sizes.push(
                conn.query_row("SELECT count(*) FROM flow_template_instance", [], |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap(),
            );
        })
        .unwrap();
    assert_eq!(store.writer_access_call_count() - before, 3);
    assert_eq!(
        committed_sizes,
        [
            RECONCILE_CHUNK,
            2 * RECONCILE_CHUNK,
            snapshot.len() + buffered.len()
        ]
        .map(|n| n as i64)
    );
    for instance in snapshot
        .into_iter()
        .chain(buffered.into_iter().map(|(_, r)| r))
    {
        assert_eq!(
            store
                .flow_template_instance(&instance.flow_id)
                .unwrap()
                .unwrap()
                .record,
            instance,
        );
    }
}

#[test]
fn template_reconcile_repairs_large_expiry_batch_in_bounded_chunks() {
    let (_dir, store, _conn) = fixture();
    let snapshot: Vec<_> = (0..(2 * RECONCILE_CHUNK + 1))
        .map(|i| {
            let mut r = record(&format!("watch-{i}"), 1);
            r.agent_id = "no-longer-present".into();
            r
        })
        .collect();
    store.flow_template_snapshot(&snapshot, 20).unwrap();
    let before = store.writer_access_call_count();
    store.flow_template_snapshot(&snapshot, 2000).unwrap();
    assert_eq!(store.writer_access_call_count() - before, 3);
    for r in &snapshot {
        assert_eq!(
            store
                .flow_template_instance(&r.flow_id)
                .unwrap()
                .unwrap()
                .state,
            "expired"
        );
    }
    let after = store.writer_access_call_count();
    store.flow_template_snapshot(&snapshot, 2000).unwrap();
    assert_eq!(store.writer_access_call_count(), after);
}

#[test]
fn template_expiry_cannot_interleave_snapshot_and_buffered_chunks() {
    let (_dir, store, conn) = fixture();
    let mut snapshot = vec![record("extended", 1)];
    snapshot.extend((1..RECONCILE_CHUNK).map(|i| {
        let mut r = record(&format!("snapshot-{i}"), 1);
        r.expires_at = Some(4000);
        r
    }));
    let mut extension = record("extended", 2);
    extension.expires_at = Some(3000);
    let buffered = [(InstanceEvent::Extended, extension)];
    std::thread::scope(|scope| {
        let (committed, chunk_ready) = std::sync::mpsc::channel();
        let (resume, next_chunk) = std::sync::mpsc::channel();
        let store = &store;
        let reconcile = scope.spawn(move || {
            let mut first = true;
            store
                .reconcile_with_chunk_hook(
                    Some(complete_snapshot(&snapshot)),
                    &buffered,
                    2000,
                    || {
                        if std::mem::take(&mut first) {
                            committed.send(()).unwrap();
                            next_chunk.recv().unwrap();
                        }
                    },
                )
                .unwrap();
        });
        chunk_ready.recv().unwrap();
        let row = store.flow_template_instance("extended").unwrap().unwrap();
        assert_eq!((row.record.seq, row.state.as_str()), (1, "live"));
        // The SQLite writer is free, while the lifecycle gate still prevents
        // another template pass from observing the intermediate deadline.
        store
            .with_conn(|c| c.execute_batch("BEGIN IMMEDIATE; ROLLBACK;"))
            .unwrap();
        assert!(matches!(
            store.flow_template_lifecycle_gate.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ));
        let (entered, expiry_started) = std::sync::mpsc::channel();
        let (finished, expiry_result) = std::sync::mpsc::channel();
        scope.spawn(move || {
            entered.send(()).unwrap();
            finished
                .send(store.flow_template_expire(2000).unwrap())
                .unwrap();
        });
        expiry_started.recv().unwrap();
        let before_resume = expiry_result.recv_timeout(std::time::Duration::from_millis(100));
        resume.send(()).unwrap();
        reconcile.join().unwrap();
        assert_eq!(
            before_resume,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        );
        assert_eq!(expiry_result.recv().unwrap(), 0);
    });
    assert_eq!(
        store
            .flow_template_instance("extended")
            .unwrap()
            .unwrap()
            .record
            .seq,
        2
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM inbox_item WHERE family='flow_template_expiry'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
}

#[test]
fn template_snapshot_repairs_bound_params_at_the_same_sequence_and_invalidates_scopes() {
    let (_dir, store, conn) = fixture();
    let mut instance = record("watch_0123456789abcdef", 2);
    store
        .flow_template_apply_event(InstanceEvent::Created, &instance, 20)
        .unwrap();
    let revision = || {
        conn.query_row(
            "SELECT flow_revision FROM scope_input_revision WHERE singleton=1",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    let before = revision();
    instance.params = Some(json!({"module":"synapse"}));
    store
        .flow_template_snapshot(&[instance.clone()], 20)
        .unwrap();
    assert_eq!(
        store
            .flow_template_instance(&instance.flow_id)
            .unwrap()
            .unwrap()
            .record
            .params,
        instance.params
    );
    assert!(revision() > before);
    let after = revision();
    store
        .flow_template_snapshot(&[instance.clone()], 20)
        .unwrap();
    assert_eq!(revision(), after);
    instance.params = None;
    store.flow_template_snapshot(&[instance], 20).unwrap();
    assert_eq!(revision(), after);
    assert_eq!(
        store
            .flow_template_instance("watch_0123456789abcdef")
            .unwrap()
            .unwrap()
            .record
            .params,
        Some(json!({"module":"synapse"}))
    );
}

#[test]
fn template_fire_time_distinguishes_absent_null_and_stale_events() {
    let (_dir, store, _conn) = fixture();
    let mut value = serde_json::to_value(record("timer", 1)).unwrap();
    let absent: InstanceRecord = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(absent.next_fire_at_ms, None);
    value["next_fire_at_ms"] = json!(259201000);
    let mut scheduled: InstanceRecord = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(scheduled.next_fire_at_ms, Some(Some(259201000)));
    store
        .flow_template_apply_event(InstanceEvent::Created, &scheduled, 20)
        .unwrap();
    let fire_time = || {
        store
            .flow_template_instance("timer")
            .unwrap()
            .unwrap()
            .record
            .next_fire_at_ms
            .flatten()
    };
    assert_eq!(fire_time(), Some(259201000));
    for (seq, event) in [
        (2, InstanceEvent::Extended),
        (3, InstanceEvent::Ended),
        (4, InstanceEvent::Expired),
    ] {
        let mut absent = absent.clone();
        absent.seq = seq;
        store.flow_template_apply_event(event, &absent, 20).unwrap();
        assert_eq!(fire_time(), Some(259201000));
    }
    value["next_fire_at_ms"] = Value::Null;
    value["seq"] = json!(5);
    let cleared: InstanceRecord = serde_json::from_value(value).unwrap();
    assert_eq!(cleared.next_fire_at_ms, Some(None));
    store
        .flow_template_apply_event(InstanceEvent::Extended, &cleared, 20)
        .unwrap();
    assert_eq!(fire_time(), None);
    scheduled.seq = 4;
    assert!(!store
        .flow_template_apply_event(InstanceEvent::Created, &scheduled, 20)
        .unwrap());
    assert_eq!(fire_time(), None);
    scheduled.seq = 6;
    store
        .flow_template_snapshot(&[scheduled.clone()], 20)
        .unwrap();
    assert_eq!(fire_time(), Some(259201000));
    scheduled.next_fire_at_ms = Some(None);
    store.flow_template_snapshot(&[scheduled], 20).unwrap();
    assert_eq!(fire_time(), None);
}

#[test]
fn template_fire_is_due_follows_events_and_equal_sequence_snapshots() {
    let (_dir, store, _conn) = fixture();
    let mut instance = record("timer", 1);
    instance.next_fire_at_ms = Some(Some(259201000));
    for (seq, event) in [
        InstanceEvent::Created,
        InstanceEvent::Extended,
        InstanceEvent::Rescheduled,
        InstanceEvent::Ended,
        InstanceEvent::Expired,
    ]
    .into_iter()
    .enumerate()
    {
        instance.seq = seq as i64 + 1;
        instance.fire_is_due = seq % 2 == 0;
        store
            .flow_template_apply_event(event, &instance, 20)
            .unwrap();
        assert_eq!(
            store
                .flow_template_instance("timer")
                .unwrap()
                .unwrap()
                .record,
            instance
        );
    }
    instance.fire_is_due = false;
    assert!(!store
        .flow_template_apply_event(InstanceEvent::Rescheduled, &instance, 20)
        .unwrap());
    assert!(
        store
            .flow_template_instance("timer")
            .unwrap()
            .unwrap()
            .record
            .fire_is_due
    );
    store
        .flow_template_snapshot(&[instance.clone()], 20)
        .unwrap();
    assert!(
        !store
            .flow_template_instance("timer")
            .unwrap()
            .unwrap()
            .record
            .fire_is_due
    );
    instance.fire_is_due = true;
    store
        .flow_template_snapshot(&[instance.clone()], 20)
        .unwrap();
    instance.seq -= 1;
    instance.fire_is_due = false;
    store
        .flow_template_snapshot(&[instance.clone()], 20)
        .unwrap();
    assert!(
        store
            .flow_template_instance("timer")
            .unwrap()
            .unwrap()
            .record
            .fire_is_due
    );
    instance.seq += 2;
    let mut absent = serde_json::to_value(instance).unwrap();
    absent.as_object_mut().unwrap().remove("fire_is_due");
    let absent: InstanceRecord = serde_json::from_value(absent).unwrap();
    assert!(!absent.fire_is_due);
    store.flow_template_snapshot(&[absent.clone()], 20).unwrap();
    assert_eq!(
        store
            .flow_template_instance("timer")
            .unwrap()
            .unwrap()
            .record,
        absent
    );
}

#[test]
fn template_reconcile_invalidates_only_direct_and_indirect_waiters() {
    let (_dir, store, conn) = fixture();
    for (agent, session) in [
        ("ag_indirect", "indirect-board"),
        ("ag_unrelated", "other-board"),
    ] {
        store
            .seed_board_boot_agent_for_tests(agent, session, crate::agent_registry::AgentRole::Head)
            .unwrap();
    }
    store.with_conn(|conn| {
        let tx = crate::board_generations::transaction(conn)?;
        tx.execute_batch("INSERT INTO board(agent) VALUES('ag_test'),('ag_indirect');
            INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
            SELECT agent,'lane','Test','active',1,0,10,1 FROM board;
            INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,wait_ref,wait_on,wait_since)
            VALUES('ag_test','direct','lane',0,'Test','blocked',10,'flow:referenced','external',10),
                  ('ag_indirect','indirect','lane',0,'Test','blocked',10,'item:ag_test/direct','external',10);")?;
        tx.commit_at(10)
    }).unwrap();
    let generation = |agent: &str| {
        conn.query_row(
            "SELECT generation FROM board_owner_generation WHERE agent=?1",
            [agent],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    let agents = ["ag_test", "ag_indirect", "ag_unrelated"];
    let before = agents.map(generation);
    let unreferenced = record("unreferenced", 1);
    store
        .flow_template_snapshot(std::slice::from_ref(&unreferenced), 20)
        .unwrap();
    assert_eq!(agents.map(generation), before);

    store
        .flow_template_snapshot(&[unreferenced, record("referenced", 1)], 20)
        .unwrap();
    let after = agents.map(generation);
    assert!(after[0] > before[0] && after[1] > before[1]);
    assert_eq!(after[2], before[2]);
}

#[test]
fn template_unchanged_snapshot_writes_nothing_but_lifecycle_changes_invalidate() {
    use prefrontal_core::rooms::{BoardPostInput, BoardStateInput, BoardWriteLane, RoomIdentity};
    let (_dir, store, conn) = fixture();
    let owner = RoomIdentity::new("opencode", "template-board");
    let agent = "ag_test";
    store
        .board_owner_post(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                props: Some(json!({"text":"Working"})),
                block_id: Some("status.main".into()),
                send_id: "seed".into(),
                now: Some(1),
                rev: None,
                text: None,
            },
        )
        .unwrap();
    let live = record("live", 1);
    store
        .flow_template_apply_event(InstanceEvent::Created, &live, 10)
        .unwrap();
    store
        .flow_template_apply_event(InstanceEvent::Ended, &record("ended", 1), 10)
        .unwrap();
    store.with_conn(|conn| {
        let tx = crate::board_generations::transaction(conn)?;
        tx.execute_batch("INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
            VALUES('ag_test','test-lane','Test','active',1,0,10,1);
            INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,wait_ref,wait_on,wait_since)
            VALUES('ag_test','test-item','test-lane',0,'Test','blocked',10,'flow:live','external',10);")?;
        tx.commit_at(10)
    }).unwrap();
    let generation = || {
        conn.query_row(
            "SELECT generation FROM board_owner_generation WHERE agent=?1",
            [agent],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    let changes = || store.with_conn(|c| Ok(c.total_changes())).unwrap();
    let input = BoardStateInput {
        include_retired: false,
        now: Some(20),
        if_version: None,
    };
    let before_state =
        serde_json::to_vec(&store.board_agent_state(agent, &input).unwrap()).unwrap();
    let before_version = serde_json::to_vec(
        &store
            .board_agent_versions(&[agent])
            .unwrap()
            .pop()
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let before = (changes(), generation());
    store
        .flow_template_snapshot(std::slice::from_ref(&live), 20)
        .unwrap();
    assert_eq!(
        (changes(), generation()),
        before,
        "unchanged live and absent-ended rows must cause no writes"
    );
    assert_eq!(
        serde_json::to_vec(&store.board_agent_state(agent, &input).unwrap()).unwrap(),
        before_state
    );
    assert_eq!(
        serde_json::to_vec(
            &store
                .board_agent_versions(&[agent])
                .unwrap()
                .pop()
                .unwrap()
                .unwrap()
        )
        .unwrap(),
        before_version
    );

    store.flow_template_snapshot(&[], 30).unwrap();
    assert!(
        generation() > before.1,
        "a newly absent instance still ends"
    );
    assert_eq!(
        store.flow_template_instance("live").unwrap().unwrap().state,
        "ended"
    );
    assert_eq!(
        conn.query_row(
            "SELECT wait_resolution FROM board_item WHERE agent=?1 AND id='test-item'",
            [agent],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "ended_without_resolving"
    );
    store
        .flow_template_snapshot(std::slice::from_ref(&live), 40)
        .unwrap();
    store.flow_template_expire(1000).unwrap();
    assert_eq!(
        store.flow_template_instance("live").unwrap().unwrap().state,
        "expired"
    );
    let expired_generation = generation();
    let mut renewed = live.clone();
    renewed.seq = 2;
    renewed.expires_at = Some(3000);
    store
        .flow_template_snapshot(std::slice::from_ref(&renewed), 1100)
        .unwrap();
    assert!(
        generation() > expired_generation,
        "renewal of expired work still invalidates"
    );
    assert_eq!(
        store.flow_template_instance("live").unwrap().unwrap().state,
        "live"
    );
    // Equal-sequence snapshots may also restore a locally expired instance.
    store.flow_template_expire(3000).unwrap();
    let expired_generation = generation();
    store
        .flow_template_snapshot(std::slice::from_ref(&renewed), 1200)
        .unwrap();
    assert!(generation() > expired_generation);
    assert_eq!(
        store.flow_template_instance("live").unwrap().unwrap().state,
        "live"
    );
    let stale = record("live", 1);
    store.flow_template_snapshot(&[stale], 1400).unwrap();
    assert_eq!(
        store
            .flow_template_instance("live")
            .unwrap()
            .unwrap()
            .record
            .seq,
        2
    );
    assert_eq!(
        store.flow_template_instance("live").unwrap().unwrap().state,
        "live",
        "an older snapshot cannot undo the newer live instance"
    );
}

#[test]
fn template_rescheduled_event_updates_schedule_and_ignores_stale_or_equal_seq() {
    let (_dir, store, _) = fixture();
    let mut initial = record("timer", 1);
    initial.next_fire_at_ms = Some(Some(100));
    store
        .flow_template_apply_event(InstanceEvent::Created, &initial, 10)
        .unwrap();

    let mut rescheduled = record("timer", 2);
    rescheduled.expires_at = Some(2000);
    rescheduled.next_fire_at_ms = Some(Some(200));
    assert!(store
        .flow_template_apply_event(InstanceEvent::Rescheduled, &rescheduled, 10)
        .unwrap());
    let row = store.flow_template_instance("timer").unwrap().unwrap();
    assert_eq!(row.state, "live");
    assert_eq!(row.record, rescheduled);

    for seq in [1, 2] {
        let mut stale = record("timer", seq);
        stale.expires_at = Some(500);
        stale.next_fire_at_ms = Some(Some(50));
        assert!(!store
            .flow_template_apply_event(InstanceEvent::Rescheduled, &stale, 10)
            .unwrap());
        let row = store.flow_template_instance("timer").unwrap().unwrap();
        assert_eq!(row.state, "live");
        assert_eq!(row.record, rescheduled);
    }
}

#[test]
fn template_events_drop_at_or_below_last_seq_and_apply_above_per_instance() {
    let (_dir, store, _) = fixture();
    assert!(store
        .flow_template_apply_event(InstanceEvent::Created, &record("a", 3), 10)
        .unwrap());
    for seq in [3, 2, 0] {
        assert!(!store
            .flow_template_apply_event(InstanceEvent::Ended, &record("a", seq), 10)
            .unwrap());
        assert_eq!(
            store.flow_template_instance("a").unwrap().unwrap().state,
            "live"
        );
    }
    assert!(store
        .flow_template_apply_event(InstanceEvent::Ended, &record("a", 4), 10)
        .unwrap());
    assert_eq!(
        store.flow_template_instance("a").unwrap().unwrap().state,
        "ended"
    );
    assert!(store
        .flow_template_apply_event(InstanceEvent::Created, &record("b", 1), 10)
        .unwrap());
    assert_eq!(
        store
            .flow_template_instance("b")
            .unwrap()
            .unwrap()
            .record
            .seq,
        1
    );
    assert!(store
        .flow_template_apply_event(InstanceEvent::Created, &record("a", 5), 10)
        .unwrap());
    assert_eq!(
        store.flow_template_instance("a").unwrap().unwrap().state,
        "live"
    );
}

#[test]
fn template_expiry_files_one_ride_notice_and_never_for_ended() {
    let (_dir, store, conn) = fixture();
    let mut expired = record("expired", 1);
    expired.params = Some(json!({"path":"/work/inbox","note":"a\nb"}));
    store
        .flow_template_apply_event(InstanceEvent::Created, &expired, 10)
        .unwrap();
    expired.seq = 2;
    store
        .flow_template_apply_event(InstanceEvent::Expired, &expired, 1000)
        .unwrap();
    assert!(!store
        .flow_template_apply_event(InstanceEvent::Expired, &expired, 1001)
        .unwrap());
    assert_eq!(store.flow_template_expire(2000).unwrap(), 0);
    store
        .flow_template_apply_event(InstanceEvent::Ended, &record("ended", 1), 3000)
        .unwrap();
    let fires: i64 = conn
        .query_row("SELECT count(*) FROM wake_fire", [], |r| r.get(0))
        .unwrap();
    assert_eq!(fires, 0, "no legacy wake fire is minted");
    let items: Vec<(String, String, String)> = conn
        .prepare("SELECT target_id, attention, notice_json FROM inbox_item WHERE family='flow_template_expiry'")
        .unwrap()
        .query_map([], |r| {
            let notice: String = r.get(2)?;
            Ok((r.get(0)?, r.get(1)?, notice))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(items.len(), 1);
    let (agent, attention, notice) = &items[0];
    assert_eq!(agent, "ag_test");
    assert_eq!(attention, "ride");
    let item: Value = serde_json::from_str(notice).unwrap();
    let text = item["content"]["template"]["slots"]["text"]
        .as_str()
        .unwrap();
    assert!(text.starts_with("Your watch watch expired without firing: "));
    assert!(text.contains("/work/inbox"));
    assert!(!text.chars().any(char::is_control));
    assert_eq!(
        conn.query_row(
            "SELECT expiry_notice_seq FROM flow_template_instance WHERE flow_id='expired'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        2
    );
}

#[test]
fn an_expiry_tells_a_lost_reminder_from_a_watch_that_has_delivered() {
    let (_dir, store, conn) = fixture();
    for (flow, fire_is_due) in [("lost", true), ("news", false), ("quiet", false)] {
        let mut instance = record(flow, 1);
        instance.fire_is_due = fire_is_due;
        store
            .flow_template_apply_event(InstanceEvent::Created, &instance, 10)
            .unwrap();
    }
    conn.execute(
        "INSERT INTO flow_delivery_evidence(agent, flow) VALUES ('ag_test', 'news')",
        [],
    )
    .unwrap();
    assert_eq!(store.flow_template_expire(1000).unwrap(), 3);
    for (flow, attention, start) in [
        (
            "lost",
            "wake",
            "Your reminder (watch) was never delivered: ",
        ),
        ("news", "ride", "Your watch watch has reached its end. "),
        ("quiet", "ride", "Your watch watch expired without firing: "),
    ] {
        let (filed, notice): (String, String) = conn
            .query_row(
                "SELECT attention, notice_json FROM inbox_item WHERE idempotency_key=?1",
                [format!("flow_template_expiry:{flow}:1")],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(filed, attention, "{flow}");
        let notice: Value = serde_json::from_str(&notice).unwrap();
        let text = notice["content"]["template"]["slots"]["text"]
            .as_str()
            .unwrap();
        assert!(text.starts_with(start), "{flow}: {text}");
    }
}

#[test]
fn template_clock_and_snapshot_expiry_file_once_before_the_expiry_event() {
    let (_dir, store, conn) = fixture();
    store
        .flow_template_apply_event(InstanceEvent::Created, &record("clock", 1), 10)
        .unwrap();
    assert_eq!(store.flow_template_expire(999).unwrap(), 0);
    assert_eq!(store.flow_template_expire(1000).unwrap(), 1);
    store
        .flow_template_apply_event(InstanceEvent::Expired, &record("clock", 2), 1001)
        .unwrap();
    store
        .flow_template_snapshot(&[record("clock", 2), record("snapshot", 3)], 1002)
        .unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM inbox_item WHERE family='flow_template_expiry' AND state='pending'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        2
    );
    let text: String = conn
        .query_row(
            "SELECT notice_json FROM inbox_item WHERE family='flow_template_expiry' AND idempotency_key='flow_template_expiry:clock:1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&text).unwrap()["content"]["template"]["slots"]["text"],
        "Your watch watch expired without firing: watch"
    );
    let mut reopened = record("clock", 4);
    reopened.expires_at = Some(4000);
    store
        .flow_template_apply_event(InstanceEvent::Created, &reopened, 2000)
        .unwrap();
    assert_eq!(store.flow_template_expire(4000).unwrap(), 1);
}

#[test]
fn template_reconciliation_does_not_expire_a_snapshot_superseded_by_buffered_extension_or_end() {
    let (_dir, store, conn) = fixture();
    let mut extended = record("extended", 2);
    extended.expires_at = Some(3000);
    store
        .flow_template_reconcile(
            Some(&[record("extended", 1), record("ended", 1)]),
            &[
                (InstanceEvent::Extended, extended),
                (InstanceEvent::Ended, record("ended", 2)),
            ],
            2000,
        )
        .unwrap();
    assert_eq!(
        store
            .flow_template_instance("extended")
            .unwrap()
            .unwrap()
            .state,
        "live"
    );
    assert_eq!(
        store
            .flow_template_instance("ended")
            .unwrap()
            .unwrap()
            .state,
        "ended"
    );
    assert_eq!(
        conn.query_row("SELECT count(*) FROM wake_fire", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn template_snapshot_listing_an_instance_past_its_expiry_keeps_it_expired_without_writes() {
    let (_dir, store, _conn) = fixture();
    let instance = record("past", 1);
    store
        .flow_template_apply_event(InstanceEvent::Created, &instance, 10)
        .unwrap();
    store.flow_template_expire(1000).unwrap();
    assert_eq!(
        store.flow_template_instance("past").unwrap().unwrap().state,
        "expired"
    );
    let changes = || store.with_conn(|c| Ok(c.total_changes())).unwrap();
    for now in [1100, 1200] {
        let before = changes();
        let writer_before = store.writer_access_call_count();
        store
            .flow_template_snapshot(std::slice::from_ref(&instance), now)
            .unwrap();
        assert_eq!(store.writer_access_call_count(), writer_before);
        assert_eq!(
            changes(),
            before,
            "a still-listed expired instance is not revived"
        );
        assert_eq!(
            store.flow_template_instance("past").unwrap().unwrap().state,
            "expired"
        );
    }
}

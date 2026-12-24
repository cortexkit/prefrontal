use super::*;
use prefrontal_core::rooms::RoomStore;
use prefrontal_core_store::room_hub::HubRoomReseed;

#[tokio::test]
async fn sparse_and_empty_room_histories_reseed_without_faults() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "sparse-origin");
    let b_db = Database::new(&dir, "sparse-replica");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let old = Fleet::new();
    let cases: [(&str, &[i64]); 3] = [
        ("late-start", &[15]),
        ("holed", &[1, 2, 5, 9]),
        ("empty", &[]),
    ];

    a.hub_room_observe_hub(Some((OLD_HUB, 1)), 1).unwrap();
    for (room, _) in cases {
        channel(&a, room, None, vec![]);
    }
    old.drain(&a).await;
    assert_eq!(old.receive_new(&a).await, [HubIntake::Applied; 3]);
    for (room, seqs) in cases {
        let Some((&first, rest)) = seqs.split_first() else {
            a_db.sql
                .execute("DELETE FROM room_events WHERE room_id=?1", [room])
                .unwrap();
            continue;
        };
        // Keep the chair's enter event so live posts still pass the presence check.
        a_db.sql
            .execute(
                "UPDATE room_events SET seq=?2 WHERE room_id=?1 AND kind='enter'",
                params![room, first],
            )
            .unwrap();
        for seq in rest {
            a_db.sql.execute(
                "INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at,event_id,author_agent_id)
                 VALUES (?1,?2,'post','member','pi','chair','{\"text\":\"old history\"}',2000,'old-post-'||?2,'')",
                params![room, seq],
            ).unwrap();
        }
    }
    a_db.sql
        .execute(
            "UPDATE rooms SET state='adjourned' WHERE room_id='empty'",
            [],
        )
        .unwrap();

    a.hub_room_observe_hub(Some((NEW_HUB, 2)), 5_000).unwrap();
    let fleet = Fleet::new();
    fleet.drain(&a).await;
    for (room, _) in cases {
        assert_eq!(a_db.mode(room), "hub", "origin mode for {room}");
    }
    assert!(fleet
        .receive_new(&b)
        .await
        .iter()
        .all(|out| *out == HubIntake::Applied));
    assert!(fleet
        .receive_new(&a)
        .await
        .iter()
        .all(|out| *out == HubIntake::Ignored));

    for (room, seqs) in cases {
        assert_eq!(b_db.mode(room), "hub", "mirror mode for {room}");
        assert_eq!(
            a_db.records(room),
            b_db.records(room),
            "transcript for {room}"
        );
        assert_eq!(
            b_db.records(room)
                .iter()
                .map(|(seq, _, _)| *seq)
                .collect::<Vec<_>>(),
            seqs
        );
        assert_history(&fleet.records(room).await, &transcript(&a, room));
        let head = seqs.last().copied().unwrap_or(0);
        for db in [&a_db, &b_db] {
            let through: i64 = db
                .sql
                .query_row(
                    "SELECT hub_history_through_seq FROM rooms WHERE room_id=?1",
                    [room],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(through, head, "history boundary for {room}");
        }
        if seqs.is_empty() {
            assert_eq!(
                b.get_room(room).unwrap().unwrap().room.state.as_str(),
                "adjourned"
            );
        } else {
            let id = pending_id(post_at_fence(&a, room, "first live post", 120_000));
            assert!(fleet.publish(&a).await.unwrap());
            assert_eq!(fleet.receive_new(&a).await, vec![HubIntake::Applied]);
            assert_eq!(fleet.receive_new(&b).await, vec![HubIntake::Applied]);
            for db in [&a_db, &b_db] {
                assert_eq!(
                    db.records(room).last().map(|(seq, id, _)| (*seq, id)),
                    Some((head + 1, &id))
                );
            }
        }
    }
    for db in [&a_db, &b_db] {
        assert_eq!(
            db.count("SELECT count(*) FROM room_hub_subject WHERE fault IS NOT NULL"),
            0
        );
        assert_eq!(db.count("SELECT count(*) FROM room_hub_incident"), 0);
        assert_eq!(
            db.count("SELECT count(*) FROM user_notice WHERE key LIKE 'room_hub:%'"),
            0
        );
        assert_eq!(db.count("SELECT count(*) FROM room_hub_switch"), 0);
    }
}

#[tokio::test]
async fn missing_history_ordinal_or_backwards_seq_gaps_the_mirror() {
    let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let a_db = Database::new(&dir, "gap-origin");
    let b_db = Database::new(&dir, "gap-replica");
    let a = a_db.open(BOX);
    let b = b_db.open(REPLICA);
    let old = Fleet::new();
    let cases = [("missing-ordinal", 1, 2, 3), ("backwards-seq", 15, 14, 2)];
    a.hub_room_observe_hub(Some((OLD_HUB, 1)), 1).unwrap();
    for (room, ..) in cases {
        channel(&a, room, None, vec![]);
    }
    old.drain(&a).await;
    assert_eq!(old.receive_new(&a).await, [HubIntake::Applied; 2]);
    a.hub_room_observe_hub(Some((NEW_HUB, 2)), 5_000).unwrap();
    let fleet = Fleet::new();
    fleet.drain(&a).await;

    for (index, (room, first, second, ordinal)) in cases.into_iter().enumerate() {
        let records = fleet.records(room).await;
        let mut history = records[1].clone();
        let HubRoomPayload::History { event, .. } = &mut history.payload else {
            panic!("expected a history frame");
        };
        event.seq = first;
        let mut bad = history.clone();
        let HubRoomPayload::History { event, .. } = &mut bad.payload else {
            unreachable!();
        };
        event.seq = second;
        bad.event_id = hub_room_event_id(room, BOX, &format!("h:{NEW_HUB}"), &ordinal.to_string());
        let Some(HubRoomReseed::History {
            ordinal: number,
            event_id,
            ..
        }) = &mut bad.reseed
        else {
            panic!("expected reseed history metadata");
        };
        *number = ordinal;
        *event_id = format!("old-post-{second}");

        // Keep the subject chain intact so only the history checks can find the fault.
        let base = index as u64 * 3 + 1;
        for (record, seq, prev, expected) in [
            (&records[0], base, 0, HubIntake::Applied),
            (&history, base + 1, base, HubIntake::Applied),
            (&bad, base + 2, base + 1, HubIntake::Gapped),
        ] {
            let delivery = frame(&fleet.codec, &fleet.vault, record, seq, prev).await;
            let outcome = receive_room_delivery(&b, &fleet.vault, &fleet.codec, &delivery, 100_000)
                .await
                .unwrap();
            assert_eq!(outcome, expected, "{room} at stream seq {seq}");
        }
        assert_eq!(b_db.mode(room), "gapped");
        assert_eq!(
            b_db.records(room)
                .iter()
                .map(|(seq, _, _)| *seq)
                .collect::<Vec<_>>(),
            [first]
        );
    }
    assert_eq!(
        b_db.count("SELECT count(*) FROM room_hub_subject WHERE fault='gapped'"),
        2
    );
    assert_eq!(
        b_db.count("SELECT count(*) FROM user_notice WHERE key LIKE 'room_hub:%'"),
        2
    );
}

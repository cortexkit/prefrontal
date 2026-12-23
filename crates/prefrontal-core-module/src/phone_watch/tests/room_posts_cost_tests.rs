use super::*;

#[tokio::test]
async fn room_posts_watch_catchup_matches_eager_pages_without_rereading_the_tail() {
    use prefrontal_core::rooms::types::ReadRoomInput;

    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(162).await;
    for (room, count, text_bytes, limit) in [
        ("rm_large_catchup", 420_i64, 2_000, 2_000),
        ("rm_small_catchup", 180_i64, 12, 150),
    ] {
        seed_room(&state, room);
        let initial = rig
            .read(
                phone,
                "rooms.read_for_user",
                json!({"roomId":room,"sinceSeq":0}),
            )
            .await
            .unwrap()["servedSeq"]
            .as_i64()
            .unwrap();
        // Gaps in sequence numbers are legal and must not affect packing or the cursor.
        raw_sql(&rig, &format!(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<{count})
             INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
             SELECT '{room}',{initial}+i+i/23,'post','member','opencode','ses_room_host',
                    json_object('text', printf('%0*d',{text_bytes},i)),1800000060000+i FROM n;"
        ));

        let mut expected = Vec::new();
        let mut eager_rows = 0;
        let mut cursor = initial;
        loop {
            let input = ReadRoomInput {
                since_seq: cursor,
                limit: Some(limit),
            };
            let page = state
                .store
                .read_room_posts_for_app(room, &host(), &input, true)
                .unwrap();
            eager_rows += page.events.len();
            let reply = crate::dispatch::read_wire::app_posts_value(&state.store, page).unwrap();
            let Some((notice, served, backlog)) =
                room_posts::perf_tests::eager_notice(reply, limit as usize)
            else {
                break;
            };
            expected.push(encode(&notice));
            cursor = served;
            if !backlog {
                break;
            }
        }
        assert!(expected.len() > 1, "fixture must span more than one notice");

        let rows_before = state.store.room_event_rows_read();
        let corr = rig
            .send(
                phone,
                "rooms.posts_watch",
                json!({"roomId":room,"sinceSeq":initial,"limit":limit}),
            )
            .await;
        let mut delivered = Vec::new();
        let mut served = initial;
        let frames = expected.len();
        for expected in expected {
            let notice = rig.next(phone, corr).await.notice();
            assert!(
                encode(&notice) == expected,
                "wire notice differs at cursor {served}"
            );
            delivered.extend(
                notice["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|event| event["seq"].as_i64().unwrap()),
            );
            served = notice["servedSeq"].as_i64().unwrap();
        }
        assert_eq!(
            delivered,
            (1..=count)
                .map(|i| initial + i + i / 23)
                .collect::<Vec<_>>()
        );
        assert_eq!(served, initial + count + count / 23);
        let decoded = state.store.room_event_rows_read() - rows_before;
        let upper_bound = count as usize + frames - 1;
        assert!(
            (count as usize..=upper_bound).contains(&decoded),
            "decoded {decoded} rows for {count} events and {frames} frames"
        );
        if text_bytes == 2_000 {
            assert!(
                eager_rows > upper_bound,
                "large fixture must exercise the eager overfetch"
            );
        }
        rig.cancel(phone, corr).await;
        assert!(matches!(rig.next(phone, corr).await, Reply::End));
    }
    rig.module.shutdown().await;
}

#[tokio::test]
async fn posts_watch_pages_events_marks_oversize_events_and_ends_when_the_room_goes() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(41).await;
    seed_room(&state, "rm_posts");
    let start = rig
        .read(
            phone,
            "rooms.read_for_user",
            json!({"roomId": "rm_posts", "sinceSeq": 0}),
        )
        .await
        .unwrap()["servedSeq"]
        .as_i64()
        .unwrap();
    for text in ["one", "two", "three"] {
        post(&state, "rm_posts", text);
    }
    let corr = rig
        .send(
            phone,
            "rooms.posts_watch",
            json!({"roomId": "rm_posts", "sinceSeq": start, "limit": 1}),
        )
        .await;
    let read = rig
        .read(
            phone,
            "rooms.read_for_user",
            json!({"roomId": "rm_posts", "sinceSeq": start}),
        )
        .await
        .unwrap();
    let mut served = start;
    for (index, expected) in read["events"].as_array().unwrap().iter().enumerate() {
        let notice = rig.next(phone, corr).await.notice();
        assert_eq!(notice["kind"], "changes");
        assert_eq!(notice["events"].as_array().unwrap().len(), 1, "{notice}");
        // Each event is byte-identical to the read's event.
        assert_eq!(encode(&notice["events"][0]), encode(expected));
        assert!(notice["servedSeq"].as_i64().unwrap() > served);
        served = notice["servedSeq"].as_i64().unwrap();
        assert_eq!(notice["canPost"], read["canPost"]);
        if index == 0 {
            vector(WatchOp::RoomPosts, "changes", &notice);
        }
    }
    rig.quiet(phone, corr, Duration::from_millis(1500)).await;
    rig.cancel(phone, corr).await;
    rig.next(phone, corr).await;

    // An event too large for one notice is marked; the same watch then
    // delivers the next event exactly once.
    post(&state, "rm_posts", "to be enlarged");
    let big_seq = served + 1;
    raw_sql(
        &rig,
        &format!(
            "UPDATE room_events SET body_json = json_set(body_json, '$.text', '{}')
             WHERE room_id = 'rm_posts' AND seq = {big_seq};",
            "b".repeat(250 * 1024)
        ),
    );
    let corr = rig
        .send(
            phone,
            "rooms.posts_watch",
            json!({"roomId": "rm_posts", "sinceSeq": served}),
        )
        .await;
    let marker = rig.next(phone, corr).await.notice();
    assert_eq!(marker, json!({"kind": "resync", "servedSeq": big_seq}));
    vector(WatchOp::RoomPosts, "resync-oversize", &marker);
    post(&state, "rm_posts", "after the big one");
    let after = rig.next(phone, corr).await.notice();
    assert_eq!(after["events"].as_array().unwrap().len(), 1, "{after}");
    assert_eq!(after["servedSeq"].as_i64().unwrap(), big_seq + 1);
    rig.quiet(phone, corr, Duration::from_millis(1500)).await;

    // Deleting the room ends the watch with StreamEnd.
    delete_room(&rig, "rm_posts");
    seed_room(&state, "rm_wake");
    assert!(matches!(rig.next(phone, corr).await, Reply::End));
    rig.module.shutdown().await;
}

#[tokio::test]
async fn room_posts_watch_coalesces_feed_wakes_after_catching_up() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let room = "rm_posts_cost";
    seed_room(&state, room);
    post(&state, room, "initial");
    let phone = rig.phone(163).await;
    let corr = rig
        .send(phone, "rooms.posts_watch", json!({"roomId":room}))
        .await;
    let first = rig.next(phone, corr).await.notice();
    let first_seq = first["servedSeq"].as_i64().unwrap();

    post(&state, room, "second");
    post(&state, room, "third");
    rig.quiet(phone, corr, Duration::from_millis(250)).await;
    let after = rig.next(phone, corr).await.notice();
    assert_eq!(after["events"].as_array().unwrap().len(), 2);
    assert!(after["events"][0]["seq"].as_i64().unwrap() > first_seq);
    assert_eq!(after["servedSeq"], after["events"][1]["seq"]);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn room_posts_watch_reads_without_folding_the_room_snapshot() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let room = "rm_posts_no_fold";
    let elsewhere = "rm_posts_elsewhere";
    seed_room(&state, room);
    seed_room(&state, elsewhere);
    post(&state, room, "initial");
    let phone = rig.phone(164).await;
    // Every read the watch makes below, the first one included, would fold
    // the room's whole control history if it went through the full app read.
    let folds = state.store.room_snapshot_history_folds();
    let corr = rig
        .send(phone, "rooms.posts_watch", json!({"roomId": room}))
        .await;
    let first = rig.next(phone, corr).await.notice();
    assert_eq!(first["kind"], "changes", "{first}");
    // A commit in another room wakes the watch with nothing new to send.
    post(&state, elsewhere, "elsewhere");
    rig.quiet(phone, corr, Duration::from_millis(1500)).await;
    post(&state, room, "second");
    let after = rig.next(phone, corr).await.notice();
    assert_eq!(after["events"].as_array().unwrap().len(), 1, "{after}");
    assert_eq!(after["events"][0]["body"]["text"], "second", "{after}");
    assert_eq!(after["canPost"], first["canPost"]);
    assert_eq!(
        state.store.room_snapshot_history_folds(),
        folds,
        "the posts watch serves no snapshot, so its reads must not fold one"
    );
    rig.module.shutdown().await;
}

#[tokio::test]
async fn room_list_watch_lists_again_only_the_room_that_changed() {
    use prefrontal_core_store::change_journal::{JournalConfig, JournalOp};
    let mut rig = Rig::new().await;
    let state = rig.state();
    // The RoomList journal the watch holds lists rooms too. Let it make its
    // first evaluation and then pace it, so it lists only when the watch
    // brings it up to date: the watch reads its fingerprints from the
    // journal's listing, so a commit has the journal list the changed room
    // once before the watch lists that room for its own row.
    state.store.set_journal_config(JournalConfig {
        min_interval: Duration::from_secs(3600),
        retry_after: Duration::from_secs(3600),
        ..Default::default()
    });
    let rooms = ["rm_list_cost_a", "rm_list_cost_b", "rm_list_cost_c"];
    for room in rooms {
        seed_room(&state, room);
        post(&state, room, "first");
    }
    let journal = state.store.watch_journal(JournalOp::RoomList);
    while journal.floor().is_none() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let phone = rig.phone(165).await;
    let corr = rig.send(phone, "rooms.watch_for_user", json!({})).await;
    let first = rig.next(phone, corr).await.notice();
    assert_eq!(first["kind"], "resync", "{first}");
    let listed = prefrontal_core_store::room_list_rows_listed();

    post(&state, rooms[1], "second");
    let changed = rig.next(phone, corr).await.notice();
    assert_eq!(
        changed_ids(&changed),
        vec![rooms[1].to_string()],
        "{changed}"
    );
    assert_eq!(
        prefrontal_core_store::room_list_rows_listed() - listed,
        2,
        "only the room with the new post may be listed again, by the journal and by the watch"
    );
    // The changed row is byte-identical to the same room in a fresh listing.
    let read = rig
        .read(phone, "rooms.list_for_user", json!({}))
        .await
        .unwrap();
    let fresh = read["rooms"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["room"]["roomId"] == rooms[1])
        .unwrap();
    assert_eq!(encode(&changed["changed"][0]["row"]), encode(fresh));
    rig.module.shutdown().await;
}

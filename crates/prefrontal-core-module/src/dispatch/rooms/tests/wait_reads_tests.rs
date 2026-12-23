use super::*;

#[test]
fn room_wait_reads_no_seats_to_address_an_empty_batch() {
    use prefrontal_core_store::inbox::read_metrics::measure_inbox_reads;

    let (store, path) = fresh_store_with_path("wait_seat_reads");
    let agent = "ag_wait_reader";
    Connection::open(path)
        .unwrap()
        .execute(
            "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
             VALUES(?1,'Wait Reader','reader','assistant',1,1)",
            [agent],
        )
        .unwrap();
    let chair = RoomIdentity::new("opencode", "chair");
    let mut input = CreateRoomInput::meeting("quiet wait", vec![]);
    input.mode = RoomKind::Channel;
    input.chair_agent_id = Some(agent.into());
    let snapshot = store.create_room(&chair, &input).unwrap();
    let reader = snapshot
        .members
        .iter()
        .find(|m| m.identity == chair)
        .unwrap();
    assert_eq!(reader.agent_id.as_deref(), Some(agent));

    let key = (format!("head:{agent}"), "agent_row");
    let (addressed, reads) =
        measure_inbox_reads(|| wait_reads::addressed_post_seqs(&store, &snapshot, reader, &[]));
    assert!(addressed.unwrap().is_empty());
    assert_eq!(reads.get(&key).map_or(0, |m| m.calls), 0, "{reads:?}");

    let post = json!({
        "roomId": snapshot.room.room_id, "seq": snapshot.head_seq + 1, "kind": "post",
        "author": {"kind": "member", "harness": "opencode", "sessionId": "poster"},
        "body": {"text": "hello"}, "createdAt": 1,
    });
    let (addressed, reads) =
        measure_inbox_reads(|| wait_reads::addressed_post_seqs(&store, &snapshot, reader, &[post]));
    addressed.unwrap();
    assert_eq!(reads.get(&key).map_or(0, |m| m.calls), 1, "{reads:?}");
}

#[test]
fn wait_step_effects_advance_rows_once_and_replays_emit_nothing() {
    let store = fresh_store("wait_step_idempotent");
    let directory = active_meeting(&store, "rm_wait_step");
    dispatch(
        "read",
        json!({
            "harness": "opencode", "sessionId": "chair", "callerDirectory": directory,
            "roomId": "rm_wait_step", "sinceSeq": 0, "limit": 500
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    let first = dispatch(
        "wait_step",
        json!({
            "harness": "opencode", "sessionId": "chair",
            "callerDirectory": directory, "roomId": "rm_wait_step",
            "nowMs": 10_000, "budgetMs": 0, "deadlineMs": 10_000,
            "immediate": true, "ackThrough": 3
        }),
        &store,
        None,
        None,
    )
    .unwrap();
    let effects = first.value["emitted_effects"].as_array().unwrap();
    assert_eq!(effects.len(), 2);
    assert_eq!(effects[0]["operation"], "rooms.ack");
    assert_eq!(effects[1]["operation"], "rooms.enter");
    for effect in effects {
        let operation = effect["operation"]
            .as_str()
            .unwrap()
            .strip_prefix("rooms.")
            .unwrap();
        let mut params = effect["params"].clone();
        params["harness"] = json!("opencode");
        params["sessionId"] = json!("chair");
        params["callerDirectory"] = json!(directory);
        dispatch(operation, params, &store, None, None).unwrap();
    }
    let snapshot = store.get_room("rm_wait_step").unwrap().unwrap();
    let chair = snapshot
        .members
        .iter()
        .find(|member| member.identity.session_id == "chair")
        .unwrap();
    assert_eq!(chair.ack_cursor, 3);
    assert_eq!(chair.signal_watermark, 3);
    let replay_params = json!({
        "harness": "opencode", "sessionId": "chair",
        "callerDirectory": directory, "roomId": "rm_wait_step",
        "nowMs": 10_000, "budgetMs": 0, "deadlineMs": 10_000,
        "immediate": true, "ackThrough": 3,
        "continuation": first.value["continuation"]
    });
    let replay = dispatch("wait_step", replay_params.clone(), &store, None, None).unwrap();
    assert_eq!(replay.value["emitted_effects"], json!([]));
    assert!(replay.value["rendered_text"].as_str().is_some());
    let repeated = dispatch("wait_step", replay_params, &store, None, None).unwrap();
    assert_eq!(repeated.value["emitted_effects"], json!([]));
    assert_eq!(
        repeated.value["rendered_text"],
        replay.value["rendered_text"]
    );
    let repeated_snapshot = store.get_room("rm_wait_step").unwrap().unwrap();
    assert_eq!(repeated_snapshot.head_seq, snapshot.head_seq);
}

fn wait_room_with_reader(
    name: &str,
    mode: RoomKind,
) -> (SharedStore, Connection, RoomSnapshot, RoomIdentity) {
    let (store, path) = fresh_store_with_path(name);
    let conn = Connection::open(path).unwrap();
    conn.execute(
        "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
         VALUES('ag_wait_reader','Reader','reader','assistant',1,1),
               ('ag_wait_poster','Poster','poster','assistant',1,1)",
        [],
    )
    .unwrap();
    let chair = RoomIdentity::new("opencode", "chair");
    let mut poster = prefrontal_core::rooms::RoomInviteeInput::member("opencode", "poster");
    poster.agent_id = Some("ag_wait_poster".into());
    let mut input = CreateRoomInput::meeting("unread backlog", vec![poster]);
    input.mode = mode;
    input.chair_agent_id = Some("ag_wait_reader".into());
    input.chair_display_name = Some("Reader".into());
    let snapshot = prefrontal_core_store::bus_outbox::with_room_caller(&chair, || {
        store.create_room(&chair, &input)
    })
    .unwrap();
    (store, conn, snapshot, chair)
}

#[test]
fn room_wait_unaddressed_backlog_reads_per_page_not_per_post() {
    let (store, conn, snapshot, chair) =
        wait_room_with_reader("wait_unaddressed_reads", RoomKind::Channel);
    let room = &snapshot.room.room_id;
    let reader = snapshot
        .members
        .iter()
        .find(|m| m.identity == chair)
        .unwrap();
    let posts = 1001;
    conn.execute(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?3)
         INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
         SELECT ?1,?2+i,'post','member','opencode','poster','{\"text\":\"ordinary post\"}',i FROM n",
        params![room, snapshot.head_seq, posts],
    )
    .unwrap();
    let through = snapshot.head_seq + posts;
    let last = store.room_event(room, through).unwrap().unwrap();

    let before = store.connection_access_call_count();
    let (visible, addressed, tail) =
        wait_reads::select_unread_tail(&store, &snapshot, reader, vec![last]).unwrap();
    let reads = store.connection_access_call_count() - before;

    assert_eq!(visible.len(), 20);
    assert!(addressed.is_empty());
    assert_eq!(tail.covered_through, through);
    assert_eq!(
        reads, 6,
        "two seat reads, three post pages and one folded count"
    );
}

#[test]
fn room_wait_mixed_backlog_excludes_own_posts_by_resolved_author() {
    let (store, conn, snapshot, chair) =
        wait_room_with_reader("wait_mixed_author_reads", RoomKind::Channel);
    let room = &snapshot.room.room_id;
    let reader = snapshot
        .members
        .iter()
        .find(|m| m.identity == chair)
        .unwrap();
    let first = snapshot.head_seq + 1;
    conn.execute_batch(
        "INSERT INTO room_residence_alias(harness,session_id,agent_id) VALUES
          ('opencode','old-chair','ag_wait_reader'),
          ('opencode','stamped-chair','ag_wait_poster'),
          ('opencode','poster','ag_wait_reader');",
    )
    .unwrap();

    let append = |offset, session, stamp: Option<&str>, body: Value| {
        conn.execute(
            "INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,author_agent_id,body_json,created_at)
             VALUES(?1,?2,'post','member','opencode',?3,?4,?5,?2)",
            params![room, first + offset, session, stamp, body.to_string()],
        )
        .unwrap();
    };
    append(0, "chair", None, json!({"text":"question"}));
    append(1, "poster", None, json!({"text":"@Reader mention"}));
    append(2, "old-chair", None, json!({"text":"@Reader alias-owned"}));
    append(
        3,
        "stamped-chair",
        Some("ag_wait_reader"),
        json!({"text":"@Reader stamp-owned"}),
    );
    append(
        4,
        "poster",
        None,
        json!({"text":"direct reply", "replyToSeq":first}),
    );
    append(
        5,
        "poster",
        None,
        json!({"text":"reply to the reply", "replyToSeq":first+4}),
    );
    for offset in 6..26 {
        append(offset, "poster", None, json!({"text":"ordinary post"}));
    }
    let through = first + 25;
    let last = store.room_event(room, through).unwrap().unwrap();
    let (visible, addressed, tail) =
        wait_reads::select_unread_tail(&store, &snapshot, reader, vec![last]).unwrap();

    assert_eq!(addressed, vec![first + 4, first + 1]);
    assert_eq!(
        visible
            .iter()
            .map(|event| event["seq"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [first + 1, first + 4]
            .into_iter()
            .chain(first + 6..=through)
            .collect::<Vec<_>>()
    );
    assert_eq!(tail.covered_through, through);
    assert_eq!(
        serde_json::to_value(tail).unwrap()["folded"],
        json!([4, first, first + 5])
    );
}

fn assert_wait_shows_meeting_follow_up(
    name: &str,
    prior_posts: i64,
    intervening_posts: i64,
    reply_to_reader: bool,
) {
    let (store, conn, snapshot, chair) = wait_room_with_reader(name, RoomKind::Meeting);
    let room = snapshot.room.room_id.clone();
    let first = snapshot.head_seq + 1;
    let append = |seq: i64, session: &str, body: Value| {
        conn.execute(
            "INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
             VALUES(?1,?2,'post','member','opencode',?3,?4,?2)",
            params![room, seq, session, body.to_string()],
        )
        .unwrap();
    };
    let topic = first + prior_posts;
    let reader_reply = topic + 1;
    let follow_up = reader_reply + intervening_posts + 1;
    for seq in first..topic {
        append(seq, "poster", json!({"text":"ordinary post"}));
    }
    append(topic, "poster", json!({"text":"topic"}));
    append(
        reader_reply,
        "chair",
        json!({"text":"my view", "replyToSeq": topic}),
    );
    for seq in (reader_reply + 1)..follow_up {
        append(seq, "poster", json!({"text":"ordinary post"}));
    }
    // Unread: another reply in the same thread, then twenty ordinary posts,
    // so the reply is older than the posts room_wait always shows.
    append(
        follow_up,
        "poster",
        json!({"text":"follow-up in the thread", "replyToSeq": if reply_to_reader { reader_reply } else { topic }}),
    );
    for seq in (follow_up + 1)..=(follow_up + 20) {
        append(seq, "poster", json!({"text":"ordinary post"}));
    }
    conn.execute(
        "UPDATE room_members SET ack_cursor=?2 WHERE room_id=?1 AND session_id='chair'",
        params![room, follow_up - 1],
    )
    .unwrap();
    let snapshot = store.get_room(&room).unwrap().unwrap();
    let reader = snapshot
        .members
        .iter()
        .find(|m| m.identity == chair)
        .unwrap();
    assert_eq!(reader.ack_cursor, follow_up - 1);

    // The reader's own reply is older than the unread tail.
    let through = follow_up + 20;
    let last = store.room_event(&room, through).unwrap().unwrap();
    let (visible, addressed, _tail) =
        wait_reads::select_unread_tail(&store, &snapshot, reader, vec![last]).unwrap();
    let visible = visible
        .iter()
        .map(|event| event["seq"].as_i64().unwrap())
        .collect::<Vec<_>>();
    assert!(
        addressed.contains(&follow_up) && visible.contains(&follow_up),
        "room_wait folds away a reply that woke the reader: addressed={addressed:?} visible={visible:?}"
    );
    let event = store.room_event(&room, follow_up).unwrap().unwrap();
    assert_eq!(
        wait_reads::addressed_post_seqs(
            &store,
            &snapshot,
            reader,
            &[serde_json::to_value(event).unwrap()],
        )
        .unwrap(),
        vec![follow_up],
    );
}

#[test]
fn room_wait_reports_a_meeting_reply_addressed_by_earlier_thread_participation() {
    assert_wait_shows_meeting_follow_up("wait_meeting_sibling_reply", 0, 0, false);
}

#[test]
fn room_wait_reports_a_meeting_sibling_reply_in_a_busy_room() {
    assert_wait_shows_meeting_follow_up("wait_busy_meeting_sibling_reply", 300, 0, false);
}

#[test]
fn room_wait_keeps_meeting_ancestor_participation_outside_the_history_window() {
    assert_wait_shows_meeting_follow_up("wait_meeting_ancestor_reply", 0, 300, true);
}

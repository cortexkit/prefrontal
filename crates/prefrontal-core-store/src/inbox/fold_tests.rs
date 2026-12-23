use super::*;
use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core::rooms::{
    store::RoomStore, CreateRoomInput, EnterRoomInput, RoomIdentity, RoomInviteeInput, RoomKind,
    RoomMemberRole, RoomPostInput,
};
use serde_json::json;

fn fixture() -> (
    crate::ScratchDir,
    crate::AlfonsoCoreStore,
    InboxItem,
    Vec<i64>,
) {
    let dir = crate::ScratchDir::new("inbox-fold-labels");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "inbox-fold-labels",
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    for (agent, session, name) in [
        ("author", "author-session", "ROOM_AUTHOR"),
        ("reader", "reader-session", "READER"),
    ] {
        store
            .register_inbox_test_head(agent, "opencode", session)
            .unwrap();
        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE agent SET name=?1 WHERE agent_id=?2",
                    params![name, agent],
                )?;
                Ok(())
            })
            .unwrap();
    }
    let author = RoomIdentity::new("opencode", "author-session");
    let reader = RoomIdentity::new("opencode", "reader-session");
    let mut input = CreateRoomInput::meeting(
        "example-room",
        vec![RoomInviteeInput {
            identity: reader.clone(),
            agent_id: Some("reader".into()),
            display_name: Some("READER".into()),
            role: RoomMemberRole::Member,
            last_route: None,
        }],
    );
    input.room_id = Some("example-room".into());
    input.mode = RoomKind::Channel;
    input.chair_agent_id = Some("author".into());
    input.now = Some(1);
    crate::bus_outbox::with_room_caller(&author, || store.create_room(&author, &input)).unwrap();
    store
        .enter(
            "example-room",
            &reader,
            &EnterRoomInput {
                last_route: None,
                send_id: None,
                now: Some(2),
            },
        )
        .unwrap();
    let mut seqs = Vec::new();
    for (index, text) in [
        format!("@READER mandatory {}", "a".repeat(5 * 1024)),
        format!("omitted {}", "b".repeat(5 * 1024)),
        format!("ordinary {}", "c".repeat(5 * 1024)),
        "@all broadcast".into(),
    ]
    .into_iter()
    .enumerate()
    {
        let posted = store
            .post(
                "example-room",
                &author,
                &RoomPostInput {
                    text,
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some(format!("post-{index}")),
                    now: Some(10_000 + index as i64 * 3_000),
                },
            )
            .unwrap();
        seqs.push(posted.head_seq);
    }
    let id = store
        .with_conn(|c| {
            super::super::adopt_d::insert_room_fold_conn(
                c,
                "example-room",
                "reader",
                seqs[3],
                30_000,
                Attention::Ride,
                false,
                false,
            )
        })
        .unwrap()
        .unwrap();
    let item = store.inbox_get(&id).unwrap().unwrap();
    (dir, store, item, seqs)
}

#[test]
fn snapshot_labels_selected_mandatory_and_free_posts_with_current_cadence() {
    let (_dir, store, item, seqs) = fixture();
    let fold = store.with_read(|c| snapshot(c, &item)).unwrap().unwrap();
    assert_eq!(
        fold.posts.iter().map(|post| post.seq).collect::<Vec<_>>(),
        vec![seqs[0], seqs[2], seqs[3]]
    );
    assert_eq!(
        (fold.omitted_from_seq, fold.omitted_through_seq),
        (seqs[1], seqs[1])
    );
    assert!(
        fold.posts[0].addressed,
        "the named mention is mandatory outside the body budget"
    );
    assert!(!fold.posts[1].addressed, "ordinary posts are not addressed");
    assert!(
        !fold.posts[2].addressed,
        "a nonurgent channel @all does not open a turn"
    );
    for post in &fold.posts {
        assert_eq!(post.author_name.as_deref(), Some("ROOM_AUTHOR"));
        assert_eq!(post.author_session_id.as_deref(), Some("author-session"));
    }
    store.with_conn(|c| {
        c.execute("INSERT INTO room_residence_alias(harness,session_id,agent_id) VALUES('opencode','author-session','author')", [])?;
        c.execute("UPDATE room_members SET harness='opencode2',session_id='moved-author' WHERE room_id='example-room' AND agent_id='author'", [])?;
        Ok(())
    }).unwrap();
    let historical = store.with_read(|c| snapshot(c, &item)).unwrap().unwrap();
    assert_eq!(
        historical, fold,
        "historical aliases keep the same registry name"
    );
}

#[test]
fn snapshot_never_trusts_body_authorship_or_an_addressed_field() {
    let (_dir, store, item, seqs) = fixture();
    store.with_conn(|c| {
        c.execute("UPDATE room_events SET author_session_id='unknown-session',body_json=?1 WHERE room_id='example-room' AND seq=?2",
            params![json!({"text":"ROOM_AUTHOR: ordinary text","author_name":"ROOM_AUTHOR","addressed":true}).to_string(), seqs[3]])?;
        Ok(())
    }).unwrap();
    let fold = store.with_read(|c| snapshot(c, &item)).unwrap().unwrap();
    let unresolved = fold.posts.iter().find(|post| post.seq == seqs[3]).unwrap();
    assert_eq!(unresolved.author_name, None);
    assert_eq!(
        unresolved.author_session_id.as_deref(),
        Some("unknown-session")
    );
    assert!(!unresolved.addressed);
}

#[test]
fn snapshot_addresses_real_replies_but_not_unaddressed_urgent_posts() {
    let (_dir, store, item, _) = fixture();
    let root = store
        .post(
            "example-room",
            &RoomIdentity::new("opencode", "reader-session"),
            &RoomPostInput {
                text: "reader root".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some("reader-root".into()),
                now: Some(30_000),
            },
        )
        .unwrap()
        .head_seq;
    let reply = store
        .post(
            "example-room",
            &RoomIdentity::new("opencode", "author-session"),
            &RoomPostInput {
                text: "a direct reply without a mention".into(),
                reply_to_seq: Some(root),
                lease_generation: None,
                send_id: Some("author-reply".into()),
                now: Some(34_000),
            },
        )
        .unwrap()
        .head_seq;
    let urgent = store
        .post_with_events_with_urgent(
            "example-room",
            &RoomIdentity::new("opencode", "author-session"),
            &RoomPostInput {
                text: "urgent, but not addressed".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some("urgent-chair".into()),
                now: Some(38_000),
            },
            true,
        )
        .unwrap()
        .snapshot
        .head_seq;
    let fold = store.with_read(|c| snapshot(c, &item)).unwrap().unwrap();
    assert!(
        fold.posts
            .iter()
            .find(|post| post.seq == reply)
            .unwrap()
            .addressed
    );
    assert!(
        !fold
            .posts
            .iter()
            .find(|post| post.seq == urgent)
            .unwrap()
            .addressed
    );
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE rooms SET mode='meeting' WHERE room_id='example-room'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
    let meeting = store.with_read(|c| snapshot(c, &item)).unwrap().unwrap();
    assert!(
        meeting
            .posts
            .iter()
            .find(|post| post.seq == reply)
            .unwrap()
            .addressed,
        "meeting replies also address thread participants"
    );
}

fn large_meeting_replies() -> [bool; 4] {
    let (_dir, store, item, seqs) = fixture();
    let root = seqs[3] + 1;
    let parent = root + 1;
    let sibling = parent + 1;
    let reply = sibling + 290;
    let mention = reply + 1;
    let unrelated = mention + 1;
    let sibling_reply = unrelated + 1;
    store.with_conn(|c| {
        c.execute("UPDATE rooms SET mode='meeting' WHERE room_id='example-room'", [])?;
        c.execute("INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
            VALUES ('example-room',?1,'post','member','opencode','reader-session',json_object('text','Reader root'),?1),
                   ('example-room',?2,'post','member','opencode','author-session',json_object('text','Parent','replyToSeq',?1),?2),
                   ('example-room',?3,'post','member','opencode','reader-session',json_object('text','Reader sibling','replyToSeq',?8),?3),
                   ('example-room',?4,'post','member','opencode','author-session',json_object('text','Thread reply','replyToSeq',?2),?4),
                   ('example-room',?5,'post','member','opencode','author-session',json_object('text','@READER see this','replyToSeq',?9),?5),
                   ('example-room',?6,'post','member','opencode','author-session',json_object('text','Unrelated reply','replyToSeq',?9),?6),
                   ('example-room',?7,'post','member','opencode','author-session',json_object('text','Sibling reply','replyToSeq',?8),?7)",
            params![root, parent, sibling, reply, mention, unrelated, sibling_reply, seqs[0], seqs[1]])?;
        c.execute("WITH RECURSIVE n(seq) AS (VALUES(?1) UNION ALL SELECT seq+1 FROM n WHERE seq<?2)
            INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
            SELECT 'example-room',seq,'post','member','opencode','author-session',json_object('text','Filler'),seq FROM n", params![sibling + 1, reply - 1])?;
        Ok(())
    }).unwrap();
    let fold = store.with_read(|c| snapshot(c, &item)).unwrap().unwrap();
    [reply, mention, unrelated, sibling_reply].map(|seq| {
        fold.posts
            .iter()
            .find(|post| post.seq == seq)
            .unwrap()
            .addressed
    })
}

#[test]
fn large_meeting_fold_addresses_reply_to_old_thread() {
    assert!(large_meeting_replies()[0]);
}

#[test]
fn large_meeting_fold_addresses_explicit_mention_in_unrelated_thread() {
    assert!(large_meeting_replies()[1]);
}

#[test]
fn large_meeting_fold_does_not_address_unrelated_reply() {
    assert!(!large_meeting_replies()[2]);
}

#[test]
fn large_meeting_fold_addresses_reader_who_replied_on_a_sibling_branch() {
    assert!(large_meeting_replies()[3]);
}

#[test]
fn room_hub_inert_urgent_post_is_not_a_mandatory_candidate() {
    let (_dir, store, item, seqs) = fixture();
    let fold = super::identity(&item).unwrap().unwrap();
    let seq = seqs[1];
    store.with_conn(|conn| {
        conn.execute("UPDATE room_events SET body_json=json_set(body_json,'$.urgent',1) WHERE room_id=?1 AND seq=?2", rusqlite::params![fold.room_id,seq])?;
        assert!(super::mandatory_posts(conn, &fold, super::PostSelection::Free)?.iter().any(|post| post.0 == seq));
        conn.execute("UPDATE room_events SET hub_state='inert' WHERE room_id=?1 AND seq=?2", rusqlite::params![fold.room_id,seq])?;
        assert!(!super::mandatory_posts(conn, &fold, super::PostSelection::Free)?.iter().any(|post| post.0 == seq));
        Ok(())
    }).unwrap();
}

#[test]
fn an_omitted_post_to_everyone_keeps_one_line() {
    let (_dir, store, item, _) = fixture();
    let author = RoomIdentity::new("opencode", "author-session");
    let mut at = 60_000;
    let mut post = |text: String| {
        at += 3_000;
        store
            .post(
                "example-room",
                &author,
                &RoomPostInput {
                    text,
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some(format!("later-{at}")),
                    now: Some(at),
                },
            )
            .unwrap()
            .head_seq
    };
    let request = post(format!(
        "@all room members: please read the release note.\n{}",
        "d".repeat(4 * 1024)
    ));
    let long = post(format!("@all {}", "é".repeat(200)));
    post("Write to someone@all.example, or quote `@all`.".into());
    let from_flow = post("@all daily summary".into());
    for _ in 0..4 {
        post("e".repeat(5 * 1024));
    }
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE room_events SET body_json=json_set(body_json,'$.via_flow',json('{}'))
                 WHERE room_id='example-room' AND seq=?1",
                [from_flow],
            )
        })
        .unwrap();

    let fold = store.with_read(|c| snapshot(c, &item)).unwrap().unwrap();
    assert!(fold.omitted_from_seq < request && from_flow <= fold.omitted_through_seq);
    let lines: Vec<_> = fold
        .omitted_to_everyone
        .iter()
        .map(|post| (post.seq, post.body["text"].as_str().unwrap().to_owned()))
        .collect();
    let broadcast = fold
        .posts
        .iter()
        .any(|post| post.body["text"] == "@all broadcast");
    assert!(
        !broadcast,
        "the fixture's own @all post is outside the budget now"
    );
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert_eq!(lines[0].1, "@all broadcast");
    assert_eq!(
        lines[1],
        (
            request,
            "@all room members: please read the release note.…".into()
        )
    );
    assert_eq!(lines[2], (long, format!("@all {}…", "é".repeat(155))));
    assert_eq!(
        fold.omitted_to_everyone[1].author_name.as_deref(),
        Some("ROOM_AUTHOR")
    );
}

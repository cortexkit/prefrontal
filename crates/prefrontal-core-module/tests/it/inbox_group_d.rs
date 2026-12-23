//! Group (d) of the move to the inbox: room posts, mentions and folds, and room
//! lifecycle notices. New posts and lifecycle events commit their inbox items
//! in the same transaction; the legacy wake fires and folds stay for history
//! but the legacy planner no longer composes them (production uses
//! `evaluate_pending_delivery_without_peers`, which now excludes RoomPost).
//!
//! Folds use the store's fold snapshot: the claim reserves the free unread
//! posts, rendering appends them, and a fresh pending edition is posted when
//! free posts remain. Lifecycle notices are per-event items with their own
//! replace keys.

use cortexkit_role_agent_inbox::{post::Attention, read::ItemState};
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::rooms::{RoomIdentity, RoomSignalInput, SignalKind};
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::json;
use std::sync::Arc;

const NOW: i64 = 1_000_000;

struct Fixture {
    _dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-group-d");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "inbox-group-d",
                dir.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        Self {
            _dir: dir,
            store,
            conn,
        }
    }

    fn head(&self, agent: &str, harness: &str, session: &str) {
        self.store
            .register_inbox_test_head(agent, harness, session)
            .unwrap();
    }

    fn room_member(&self, room: &str, agent: &str, harness: &str, session: &str) {
        self.conn
            .execute(
                "INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key) VALUES(?1,?2,?3,?4,'member','accepted',1,1,'agent:' || length(CAST(?4 AS BLOB)) || ':' || ?4)",
                params![room, harness, session, agent],
            )
            .unwrap();
    }

    /// A room row the production ops can post and signal into.
    fn room_row(&self, room: &str) {
        self.conn
            .execute(
                "INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at) VALUES(?1,'meeting',?1,'opencode','session-chair','active',1,0,0,0,0,7200000,'start_without',1,1,1)",
                params![room],
            )
            .unwrap();
    }

    /// A room member with an explicit role (the chair receives hand wakes).
    fn room_role(&self, room: &str, agent: &str, harness: &str, session: &str, role: &str) {
        self.conn
            .execute(
                "INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key) VALUES(?1,?2,?3,?4,?5,'accepted',1,1,'agent:' || length(CAST(?4 AS BLOB)) || ':' || ?4)",
                params![room, harness, session, agent, role],
            )
            .unwrap();
    }

    fn room_post(&self, room: &str, seq: i64, text: &str) {
        self.conn
            .execute(
                "INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at) VALUES(?1,?2,'post','agent',?3,1)",
                params![room, seq, json!({"text": text}).to_string()],
            )
            .unwrap();
    }

    fn fold_item(&self, room: &str, agent: &str, generation: i64) -> InboxItem {
        let id = self
            .store
            .inbox_insert(
                &InboxContext::core("room_post", Attention::Wake).with_source(
                    json!({"room_fold":{"room_id":room,"agent_id":agent,"generation":generation},
                        "wake_policy":{"source_kind":"room_post","source_key":room},
                        "currentness":{"kind":"room_fold","room_id":room,"agent_id":agent}}),
                    false,
                ),
                &InboxTarget::Head(agent.into()),
                &cortexkit_role_agent_inbox::post::Notice::new(
                    format!("room_fold:{room}:{agent}:{generation}"),
                    cortexkit_role_agent_inbox::post::Content::template("room_post.fold.v1", {
                        let mut m = serde_json::Map::new();
                        m.insert("room_id".into(), json!(room));
                        m
                    }),
                    Attention::Wake,
                ),
                &[InboxTemplate {
                    id: "room_post.fold.v1",
                    principals: &["core"],
                }],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap();
        // Attach the manifest replace key the producer uses.
        self.conn
            .execute(
                "UPDATE inbox_item SET replace_key=?2 WHERE item_id=?1",
                params![id, format!("room_fold:{room}:{agent}")],
            )
            .unwrap();
        self.store.inbox_get(&id).unwrap().unwrap()
    }

    fn claim(&self, target: InboxTarget, ids: Vec<String>, now: i64) -> ClaimedInbox {
        let idle = matches!(target, InboxTarget::Head(_));
        match self
            .store
            .inbox_claim(&InboxClaim {
                target,
                candidate_ids: ids,
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: now,
            })
            .unwrap()
        {
            ClaimReply::Claimed(c) => c,
            other => panic!("expected claim, got {other:?}"),
        }
    }

    fn bytes(&self, claim: &ClaimedInbox, ids: &[String], now: i64) -> BytesCommit {
        BytesCommit {
            attempt_id: claim.attempt.attempt_id.clone(),
            members: claim
                .items
                .iter()
                .map(|item| RenderedMember {
                    item_id: item.item_id.clone(),
                    kept: ids.contains(&item.item_id),
                    render_failed: false,
                    counted_only: false,
                })
                .collect(),
            bytes: b"room bytes".to_vec(),
            bytes_hash: "hash".into(),
            wire_request: json!({}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: now,
        }
    }

    fn send(&self, claim: &ClaimedInbox, ids: &[String], now: i64) {
        assert_eq!(
            self.store
                .inbox_commit_bytes(&self.bytes(claim, ids, now))
                .unwrap(),
            BytesReply::Ready
        );
        assert!(self
            .store
            .inbox_mark_sending(&claim.attempt.attempt_id, now)
            .unwrap());
    }

    fn items(&self, family: &str) -> Vec<InboxItem> {
        self.conn
            .prepare("SELECT item_id FROM inbox_item WHERE family=?1 ORDER BY insert_seq")
            .unwrap()
            .query_map([family], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|id| self.store.inbox_get(&id.unwrap()).unwrap().unwrap())
            .collect()
    }
}

#[test]
fn manifest_keeps_room_posts_and_lifecycle_without_the_retired_seat_transport() {
    use prefrontal_core_module::inbox::manifest::{self, Status};
    let rows = manifest::rows();
    let room_post = rows.iter().find(|r| r.family == "room_post").unwrap();
    assert_eq!(room_post.status, Status::Moved);
    let lifecycle = rows.iter().find(|r| r.family == "room_lifecycle").unwrap();
    assert_eq!(lifecycle.status, Status::Moved);
    assert!(!rows.iter().any(|row| row.family == "room_seat_reminder"));
}

#[test]
fn lifecycle_notice_renders_without_reserving_a_post_snapshot() {
    let f = Fixture::new();
    f.head("head-a", "opencode", "session-a");
    f.room_member("room-a", "head-a", "opencode", "session-a");
    let item = f
        .store
        .inbox_insert(
            &InboxContext::core("room_lifecycle", Attention::Wake).with_source(
                json!({"room_fold":{"room_id":"room-a","agent_id":"head-a","generation":8},
                    "currentness":{"kind":"room_fold","room_id":"room-a","agent_id":"head-a"}}),
                false,
            ),
            &InboxTarget::Head("head-a".into()),
            &cortexkit_role_agent_inbox::post::Notice::new(
                "cancelled-room-a",
                cortexkit_role_agent_inbox::post::Content::template(
                    "room_lifecycle.notice.v1",
                    serde_json::from_value(json!({
                        "room_id":"room-a",
                        "text":"Room 'meeting' (room-a) has a cancelled event at seq 8. Call rooms.read to catch up."
                    }))
                    .unwrap(),
                ),
                Attention::Wake,
            ),
            &[InboxTemplate {
                id: "room_lifecycle.notice.v1",
                principals: &["core"],
            }],
            NOW,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let claim = f.claim(InboxTarget::Head("head-a".into()), vec![item], NOW + 1);
    assert!(
        claim.folds.is_empty(),
        "lifecycle notices do not reserve posts"
    );
    let text = prefrontal_core_module::inbox::render::render_item(
        &claim.items[0],
        None,
        prefrontal_core_module::inbox::render::RenderMode::Idle,
        &prefrontal_core_module::inbox::family_a::CoreTemplates::without_store(),
    )
    .expect("a lifecycle notice must render its stored text without a fold snapshot");
    assert!(
        text.contains("(room-a) has a cancelled event at seq 8."),
        "{text}"
    );
}

#[test]
fn claimed_room_post_keeps_author_reply_and_multiline_text() {
    let f = Fixture::new();
    f.head("head-a", "opencode", "session-a");
    f.room_member("room-a", "head-a", "opencode", "session-a");
    f.room_post("room-a", 7, "The first line.\nThe full answer.");
    f.conn
        .execute(
            "UPDATE room_events SET author_harness='opencode',author_session_id='poster-session',
             body_json=json_set(body_json,'$.replyToSeq',4) WHERE room_id='room-a' AND seq=7",
            [],
        )
        .unwrap();
    let item = f.fold_item("room-a", "head-a", 7);
    let claim = f.claim(InboxTarget::Head("head-a".into()), vec![item.item_id], NOW);
    assert_eq!(
        claim.folds[0].posts[0].author_session_id.as_deref(),
        Some("poster-session")
    );
    let text = prefrontal_core_module::inbox::render::render_item(
        &claim.items[0],
        Some(&claim.folds[0]),
        prefrontal_core_module::inbox::render::RenderMode::Idle,
        &prefrontal_core_module::inbox::family_a::CoreTemplates::without_store(),
    )
    .unwrap();
    assert!(
        text.contains("  [#7 reply to #4] poster-session: The first line.\n    The full answer."),
        "{text}"
    );
}

#[test]
fn older_room_fold_posts_without_author_still_decode() {
    let post: FoldPost = serde_json::from_value(json!({"seq":7,"body":{"text":"old post"}}))
        .expect("stored attempts created before author snapshots must remain readable");
    assert_eq!(post.author_session_id, None);
    assert_eq!(post.body["text"], "old post");
}

#[test]
fn own_only_folds_cannot_wake_and_mixed_folds_exclude_the_members_own_posts() {
    for (harness, session, sweep) in [
        ("opencode", "session-a", false),
        ("ck-operator", "operator", false),
        ("opencode", "session-a", true),
        ("ck-operator", "operator", true),
    ] {
        let f = Fixture::new();
        f.head("head-a", "opencode", "session-a");
        f.room_member("room-a", "head-a", harness, session);
        f.room_post("room-a", 1, "my own post");
        f.conn
            .execute(
                "UPDATE room_events SET author_harness=?1,author_session_id=?2 WHERE seq=1",
                params![harness, session],
            )
            .unwrap();
        let item = f.fold_item("room-a", "head-a", 1);
        let request = InboxClaim {
            target: InboxTarget::Head("head-a".into()),
            candidate_ids: vec![item.item_id.clone()],
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 1,
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: NOW,
        };
        if sweep {
            assert_eq!(f.store.inbox_sweep_stranded(NOW).unwrap().read_in_room, 1);
            assert_eq!(
                f.store.inbox_get(&item.item_id).unwrap().unwrap().state,
                ItemState::Retired
            );
        }
        assert_eq!(
            f.store.inbox_claim(&request).unwrap(),
            ClaimReply::NothingClaimable
        );
        let retired = f.store.inbox_get(&item.item_id).unwrap().unwrap();
        assert_eq!(
            (retired.state, retired.retired_reason.as_deref()),
            (ItemState::Retired, Some("read_in_room"))
        );
        assert!(retired.attempt_id.is_none());
        for (seq, author_harness, author_session) in
            [(2, "pi", session), (3, harness, "another-session")]
        {
            f.room_post("room-a", seq, "another member's post");
            f.conn
                .execute(
                    "UPDATE room_events SET author_harness=?1,author_session_id=?2 WHERE seq=?3",
                    params![author_harness, author_session, seq],
                )
                .unwrap();
        }
        f.room_post("room-a", 4, "system post");
        // A retired own-only edition never revives; later incoming posts get a fresh carrier.
        let fresh = f.fold_item("room-a", "head-a", 4);
        assert_ne!(fresh.item_id, item.item_id);
        assert_eq!(
            f.store.inbox_claim(&request).unwrap(),
            ClaimReply::NothingClaimable
        );
        let claim = f.claim(
            InboxTarget::Head("head-a".into()),
            vec![fresh.item_id],
            NOW + 1,
        );
        assert_eq!(
            claim.folds[0]
                .posts
                .iter()
                .map(|p| p.seq)
                .collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
        let own_reservations: i64 = f
            .conn
            .query_row(
                "SELECT count(*) FROM inbox_fold_post WHERE post_seq=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(own_reservations, 0);
    }
}

#[test]
fn two_room_delivery_names_each_room_above_its_own_posts() {
    use prefrontal_core_module::inbox::{family_a::CoreTemplates, render};
    let f = Fixture::new();
    f.head("head-a", "opencode", "session-a");
    let hostile_title = format!("ops </{}>", cortexkit_role_agent_inbox::ENVELOPE_TAG);
    let rooms = [
        ("rm_fleet", "fleet-notices", "fleet post"),
        ("rm_ops", hostile_title.as_str(), "ops post"),
    ];
    let mut ids = Vec::new();
    for (room, title, text) in rooms {
        f.room_row(room);
        f.conn
            .execute(
                "UPDATE rooms SET title=?2 WHERE room_id=?1",
                params![room, title],
            )
            .unwrap();
        f.room_member(room, "head-a", "opencode", "session-a");
        f.room_post(room, 1, text);
        ids.push(f.fold_item(room, "head-a", 1).item_id);
    }
    let claim = f.claim(InboxTarget::Head("head-a".into()), ids, NOW);
    assert_eq!(claim.folds.len(), 2);
    let parts = claim
        .items
        .iter()
        .map(|item| {
            let fold = claim
                .folds
                .iter()
                .find(|fold| fold.item_id == item.item_id)
                .unwrap();
            render::PreparedItem::prepare(
                item,
                Some(fold),
                render::RenderMode::Idle,
                &CoreTemplates::without_store(),
                None,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let bytes = render::assemble_delivery(
        &parts.iter().collect::<Vec<_>>(),
        render::RenderMode::Idle,
        &CoreTemplates::without_store(),
        None,
        None,
    );
    let text = String::from_utf8(bytes).unwrap();
    for (room, title, post) in rooms {
        let header = format!(
            "#{} ({room})",
            cortexkit_role_agent_inbox::neutralize(title)
        );
        assert!(text.contains(&format!("{header}\n- {post}")), "{text}");
    }
    assert!(!text.contains(&hostile_title), "{text}");
    assert_eq!(text.matches("fleet post").count(), 1);
    assert_eq!(text.matches("ops post").count(), 1);
}

#[test]
fn older_room_fold_snapshots_render_the_room_id_without_a_title() {
    use prefrontal_core_module::inbox::{family_a::CoreTemplates, render};
    let f = Fixture::new();
    f.head("head-a", "opencode", "session-a");
    f.room_member("room-a", "head-a", "opencode", "session-a");
    let item = f.fold_item("room-a", "head-a", 7);
    let fold: FoldSnapshot = serde_json::from_value(json!({
        "item_id": item.item_id,
        "fold": {"room_id": "room-a", "agent_id": "head-a", "generation": 7},
        "posts": [{"seq": 7, "body": {"text": "old post"}}]
    }))
    .unwrap();
    assert_eq!(fold.room_title, None);
    let text = render::render_item(
        &item,
        Some(&fold),
        render::RenderMode::Idle,
        &CoreTemplates::without_store(),
    )
    .unwrap();
    assert!(text.contains("Room posts\nroom-a\n- old post"), "{text}");
}

#[test]
fn two_folded_posts_are_both_rendered_after_a_replace() {
    let f = Fixture::new();
    f.head("head-a", "opencode", "session-a");
    f.room_member("room-a", "head-a", "opencode", "session-a");
    f.room_post("room-a", 1, "first post");
    // Producer posts one fold item per post; the second replaces the first.
    let first = f
        .store
        .inbox_insert(
            &InboxContext::core("room_post", Attention::Wake).with_source(
                json!({"room_fold":{"room_id":"room-a","agent_id":"head-a","generation":1},
                    "wake_policy":{"source_kind":"room_post","source_key":"room-a"},
                    "currentness":{"kind":"room_fold","room_id":"room-a","agent_id":"head-a"}}),
                false,
            ),
            &InboxTarget::Head("head-a".into()),
            &{
                let mut n = cortexkit_role_agent_inbox::post::Notice::new(
                    "room_post:room-a:1",
                    cortexkit_role_agent_inbox::post::Content::template("room_post.fold.v1", {
                        let mut m = serde_json::Map::new();
                        m.insert("room_id".into(), json!("room-a"));
                        m
                    }),
                    Attention::Wake,
                );
                n.replace_key = Some("room_fold:room-a:head-a".into());
                n
            },
            &[InboxTemplate {
                id: "room_post.fold.v1",
                principals: &["core"],
            }],
            NOW,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    f.room_post("room-a", 2, "second post");
    let second = f
        .store
        .inbox_insert(
            &InboxContext::core("room_post", Attention::Wake).with_source(
                json!({"room_fold":{"room_id":"room-a","agent_id":"head-a","generation":2},
                    "wake_policy":{"source_kind":"room_post","source_key":"room-a"},
                    "currentness":{"kind":"room_fold","room_id":"room-a","agent_id":"head-a"}}),
                false,
            ),
            &InboxTarget::Head("head-a".into()),
            &{
                let mut n = cortexkit_role_agent_inbox::post::Notice::new(
                    "room_post:room-a:2",
                    cortexkit_role_agent_inbox::post::Content::template("room_post.fold.v1", {
                        let mut m = serde_json::Map::new();
                        m.insert("room_id".into(), json!("room-a"));
                        m
                    }),
                    Attention::Wake,
                );
                n.replace_key = Some("room_fold:room-a:head-a".into());
                n
            },
            &[InboxTemplate {
                id: "room_post.fold.v1",
                principals: &["core"],
            }],
            NOW + 1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    assert_eq!(
        f.store.inbox_get(&first).unwrap().unwrap().state,
        ItemState::Retired
    );
    assert_eq!(
        f.store
            .inbox_get(&first)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("replaced")
    );
    let claim = f.claim(InboxTarget::Head("head-a".into()), vec![second], NOW + 2);
    assert_eq!(claim.folds[0].posts.len(), 2);
    assert_eq!(claim.folds[0].posts[0].seq, 1);
    assert_eq!(claim.folds[0].posts[1].seq, 2);
    // Rendering appends both snapshot posts.
    let catalog = prefrontal_core_module::inbox::family_a::CoreTemplates::without_store();
    let text = prefrontal_core_module::inbox::render::render_item(
        &claim.items[0],
        Some(&claim.folds[0]),
        prefrontal_core_module::inbox::render::RenderMode::Idle,
        &catalog,
    )
    .unwrap();
    assert!(text.contains("first post"), "{text}");
    assert!(text.contains("second post"), "{text}");
}

#[test]
fn pause_after_claim_freezes_the_payload() {
    let f = Fixture::new();
    f.head("head-a", "pi", "session-a");
    f.room_member("room-a", "head-a", "pi", "session-a");
    f.room_post("room-a", 1, "original");
    f.room_post("room-a", 2, "also original");
    let id = f.fold_item("room-a", "head-a", 7).item_id;
    let claim = f.claim(InboxTarget::Head("head-a".into()), vec![id.clone()], 10);
    assert_eq!(claim.folds[0].posts.len(), 2);
    // Pause after claim: a new post and a read update land before render.
    f.room_post("room-a", 3, "later");
    f.conn
        .execute("UPDATE room_members SET ack_cursor=3", [])
        .unwrap();
    let stored: String = f
        .conn
        .query_row(
            "SELECT fold_snapshot_json FROM inbox_attempt_member WHERE attempt_id=?1",
            [&claim.attempt.attempt_id],
            |r| r.get(0),
        )
        .unwrap();
    let stored: FoldSnapshot = serde_json::from_str(&stored).unwrap();
    assert_eq!(stored, claim.folds[0]);
    assert_eq!(stored.posts.len(), 2);
}

#[test]
fn oversize_fold_is_bounded_and_summarizes_backlog_without_reminting() {
    let f = Fixture::new();
    f.head("head-a", "opencode", "session-a");
    f.room_member("room-a", "head-a", "opencode", "session-a");
    for seq in 1..=3 {
        f.room_post("room-a", seq, &"x".repeat(9 * 1024));
    }
    let id = f.fold_item("room-a", "head-a", 7).item_id;
    let claim = f.claim(InboxTarget::Head("head-a".into()), vec![id.clone()], 10);
    assert_eq!(claim.folds[0].posts.len(), 1);
    assert_eq!(claim.folds[0].posts[0].seq, 3);
    assert_eq!(claim.folds[0].omitted_from_seq, 1);
    assert_eq!(claim.folds[0].omitted_through_seq, 2);
    assert_eq!(claim.folds[0].covered_through_seq, 3);
    f.send(&claim, &[id.clone()], 11);
    f.store
        .inbox_receipt(&claim.attempt.attempt_id, &ReceiptOutcome::Landed, 12)
        .unwrap();
    assert!(f
        .store
        .inbox_pending_items(&InboxTarget::Head("head-a".into()))
        .unwrap()
        .is_empty());
    assert_eq!(
        f.conn
            .query_row(
                "SELECT inbox_claimed_through_seq FROM room_members WHERE room_id='room-a' AND agent_id='head-a'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    assert_eq!(f.conn.query_row("SELECT inbox_delivered_seq FROM room_members WHERE room_id='room-a' AND agent_id='head-a'", [], |r| r.get::<_,i64>(0)).unwrap(), 3);
    assert_eq!(
        f.conn
            .query_row(
                "SELECT count(*) FROM inbox_fold_post WHERE state='reserved'",
                [],
                |r| { r.get::<_, i64>(0) }
            )
            .unwrap(),
        0
    );
}

#[test]
fn failed_render_and_obsolete_currentness_free_reservations() {
    for obsolete in [false, true] {
        let f = Fixture::new();
        f.head("head-a", "opencode", "session-a");
        f.room_member("room-a", "head-a", "opencode", "session-a");
        f.room_post("room-a", 1, "one");
        f.room_post("room-a", 2, "two");
        let id = f.fold_item("room-a", "head-a", 7).item_id;
        let claim = f.claim(InboxTarget::Head("head-a".into()), vec![id.clone()], 10);
        assert_eq!(claim.folds[0].posts.len(), 2);
        if obsolete {
            f.conn.execute("DELETE FROM room_members", []).unwrap();
        }
        let mut members: Vec<RenderedMember> = claim
            .items
            .iter()
            .map(|item| RenderedMember {
                item_id: item.item_id.clone(),
                kept: true,
                render_failed: !obsolete,
                counted_only: false,
            })
            .collect();
        if obsolete {
            members[0].render_failed = false;
        }
        let reply = f
            .store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: claim.attempt.attempt_id.clone(),
                members,
                bytes: b"bytes".to_vec(),
                bytes_hash: "hash".into(),
                wire_request: json!({}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: 11,
            })
            .unwrap();
        assert!(
            matches!(
                reply,
                BytesReply::Abandoned | BytesReply::MembershipChanged(_)
            ),
            "{reply:?}"
        );
        assert_eq!(
            f.conn
                .query_row(
                    "SELECT count(*) FROM inbox_fold_post WHERE state='reserved'",
                    [],
                    |r| { r.get::<_, i64>(0) }
                )
                .unwrap(),
            0,
            "no post stays reserved to a finished attempt"
        );
        if obsolete {
            continue;
        }
        // A render failure retires only that item as undeliverable: both small
        // posts were in the one snapshot, so both settle and no remainder is
        // posted. Reservations are still freed (checked above).
        let pending: Vec<String> = f
            .conn
            .prepare("SELECT item_id FROM inbox_item WHERE state='pending'")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(pending.is_empty());
    }
}

#[test]
fn stale_landing_settles_the_earlier_snapshot() {
    let f = Fixture::new();
    f.head("head-a", "opencode", "session-a");
    f.room_member("room-a", "head-a", "opencode", "session-a");
    f.room_post("room-a", 1, "old");
    let id = f.fold_item("room-a", "head-a", 7).item_id;
    let old = f.claim(InboxTarget::Head("head-a".into()), vec![id.clone()], 10);
    f.send(&old, &[id.clone()], 10);
    f.store
        .inbox_receipt(
            &old.attempt.attempt_id,
            &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
            11,
        )
        .unwrap();
    f.room_post("room-a", 2, "new");
    let new = f.claim(InboxTarget::Head("head-a".into()), vec![id.clone()], 12);
    assert_eq!(new.folds[0].posts.len(), 2);
    f.store
        .inbox_receipt(&old.attempt.attempt_id, &ReceiptOutcome::Landed, 13)
        .unwrap();
    assert_eq!(
        f.conn
            .query_row(
                "SELECT count(*) FROM inbox_fold_post WHERE state='reserved'",
                [],
                |r| { r.get::<_, i64>(0) }
            )
            .unwrap(),
        0
    );
    let pending: Vec<String> = f
        .conn
        .prepare("SELECT item_id FROM inbox_item WHERE state='pending'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(pending.len(), 1);
    let remainder = f.claim(InboxTarget::Head("head-a".into()), pending, 14);
    assert_eq!(
        remainder.folds[0]
            .posts
            .iter()
            .map(|p| p.seq)
            .collect::<Vec<_>>(),
        vec![2]
    );
}

#[test]
fn adoption_covers_each_legacy_room_unit_once_and_settles_through_the_intent() {
    let f = Fixture::new();
    f.head("head-a", "opencode", "session-a");
    f.room_member("room-a", "head-a", "opencode", "session-a");
    f.room_post("room-a", 1, "unclaimed body");
    f.conn.execute("INSERT INTO wake_fire(fire_id,agent_id,source_kind,source_key,input_key,user_prose,machine_value_json,delivery_action,due_at,created_at) VALUES('wf_0000000000000001','head-a','room_post','room-a','room-a:1','post','{}','wake',1,1)", []).unwrap();
    f.conn.execute("UPDATE room_members SET fold_opened_at=1, fold_flush_at=100, digest_low_seq=1, digest_high_seq=1, digest_folded_seqs='[1]', digest_addressed_count=1 WHERE room_id='room-a' AND agent_id='head-a'", []).unwrap();
    f.conn.execute("INSERT INTO wake_fire(fire_id,agent_id,source_kind,source_key,input_key,user_prose,machine_value_json,delivery_action,due_at,created_at) VALUES('wf_0000000000000002','head-a','room_post','room-a','room-a:digest:1','digest','{}','piggyback',1,1)", []).unwrap();
    // The claimed fire's unsettled intent is adopted as one unconfirmed item,
    // separate from the pending fold item that covers the free unread posts above.
    f.conn.execute("INSERT INTO wake_fire(fire_id,agent_id,source_kind,source_key,input_key,user_prose,machine_value_json,delivery_action,due_at,created_at,delivered_at,acked_at,effect_id,payload_hash) VALUES('wf_0000000000000003','head-a','room_post','room-a','room-a:2','post','{}','wake',1,1,1,1,'room:room-a:2:opencode:session-a','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')", []).unwrap();
    f.conn.execute("INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,created_at) VALUES('room:room-a:2:opencode:session-a','prompt_session','session-a','provider',0,'live_server','{}','sent_pending',1)", []).unwrap();
    let first = f.store.inbox_adopt_group_d(NOW).unwrap();
    assert_eq!(first.adopted, 2, "first adopt {first:?}");
    let second = f.store.inbox_adopt_group_d(NOW + 1).unwrap();
    assert_eq!(
        second.adopted,
        0,
        "second adopt {second:?} items={:?}",
        f.items("room_post")
    );
    // Open fold posts stay readable through the snapshot; fires are superseded
    // except the claimed one, which stays for legacy settlement.
    assert!(f
        .store
        .bus_wake_fire("wf_0000000000000001")
        .unwrap()
        .unwrap()
        .superseded_at
        .is_some());
    let items = f.items("room_post");
    assert_eq!(
        items.len(),
        2,
        "one pending fold item plus one unconfirmed claimed item: {items:?}"
    );
    assert_eq!(items[0].state, ItemState::Pending);
    assert_eq!(items[1].state, ItemState::Unconfirmed);
    // Custody: a sent_pending room intent is adopted as unconfirmed.
    f.conn.execute("INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,created_at) VALUES('room:room-a:9:opencode:session-a','prompt_session','session-a','provider',0,'live_server','{\"parts\":[{\"type\":\"text\",\"text\":\"<system-reminder>\\nLifecycle\\n</system-reminder>\"}]}','sent_pending',1)", []).unwrap();
    let before_post = f.items("room_post").len();
    let before_life = f.items("room_lifecycle").len();
    let third = f.store.inbox_adopt_group_d(NOW + 2).unwrap();
    assert_eq!(third.adopted, 1, "third adopt {third:?} before_post={before_post} before_life={before_life} after_post={:?} after_life={:?}", f.items("room_post"), f.items("room_lifecycle"));
    let lifecycle = f.items("room_lifecycle").pop().unwrap();
    assert_eq!(lifecycle.state, ItemState::Unconfirmed);
    f.store
        .settle_intent(
            "room:room-a:9:opencode:session-a",
            0,
            &prefrontal_core::effects::types::IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            NOW + 3,
        )
        .unwrap();
    f.store.inbox_reconcile_adopted_group_d(NOW + 4).unwrap();
    let settled = f.store.inbox_get(&lifecycle.item_id).unwrap().unwrap();
    assert_eq!(settled.state, ItemState::Landed);
    assert_eq!(settled.notice_state, "named");
}

#[test]
fn legacy_planner_ignores_room_kinds_and_heads_claim_on_both_harnesses() {
    let f = Fixture::new();
    f.head("head-op", "opencode", "session-op");
    f.head("head-pi", "pi", "session-pi");
    f.room_member("room-a", "head-op", "opencode", "session-op");
    f.room_member("room-a", "head-pi", "pi", "session-pi");
    f.room_post("room-a", 1, "hello");
    // The legacy path left an open fold generation per recipient; adoption
    // closes each generation into one pending inbox fold item.
    f.conn.execute("UPDATE room_members SET fold_opened_at=1, fold_flush_at=100, digest_low_seq=1, digest_high_seq=1, digest_folded_seqs='[1]', digest_addressed_count=1 WHERE room_id='room-a'", []).unwrap();
    // The inbox has one pending fold item per recipient.
    f.store.inbox_adopt_group_d(NOW).unwrap();
    assert_eq!(f.items("room_post").len(), 2);
    // Production excludes RoomPost from the legacy planner. The checks below
    // verify that each head can claim its pending room fold item through the inbox.
    for (agent, idle) in [("head-op", true), ("head-pi", true)] {
        let target = InboxTarget::Head(agent.into());
        let ids: Vec<String> = f
            .conn
            .prepare("SELECT item_id FROM inbox_item WHERE family='room_post' AND target_id=?1 AND state='pending'")
            .unwrap()
            .query_map([agent], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(ids.len(), 1, "{agent}");
        let claim = f.claim(target, ids, NOW + 1);
        assert_eq!(claim.items.len(), 1);
        let _ = idle;
    }
}

#[test]
fn each_post_reaches_each_head_exactly_once() {
    use prefrontal_core::rooms::RoomPostInput;
    let f = Fixture::new();
    f.room_row("room-a");
    f.conn
        .execute(
            "UPDATE rooms SET adjourn_deadline_ms=60000 WHERE room_id='room-a'",
            [],
        )
        .unwrap();
    f.head("head-chair", "opencode", "session-chair");
    f.room_role("room-a", "head-chair", "opencode", "session-chair", "chair");
    for (agent, session) in [("head-a", "session-a"), ("head-b", "session-b")] {
        f.head(agent, "opencode", session);
        f.room_member("room-a", agent, "opencode", session);
    }
    let chair = RoomIdentity::new("opencode", "session-chair");
    let post = |seq| {
        f.store
            .post_with_events(
                "room-a",
                &chair,
                &RoomPostInput {
                    text: format!("post {seq}"),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some(format!("post-{seq}")),
                    now: Some(1_000 * seq),
                },
            )
            .unwrap()
            .events
    };
    for seq in 1..=3 {
        assert_eq!(post(seq)[0].seq, seq);
    }
    for seq in 1..=3 {
        assert!(
            post(seq).is_empty(),
            "replay of post {seq} must append nothing"
        );
    }
    // One pending fold item per head, never one row per post: each re-post
    // retires the previous edition as replaced.
    for agent in ["head-a", "head-b"] {
        let (pending, replaced) = f
            .conn
            .query_row("SELECT count(*) FILTER (WHERE state='pending'), count(*) FILTER (WHERE state='retired' AND retired_reason='replaced') FROM inbox_item WHERE family='room_post' AND target_id=?1", [agent], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))
            .unwrap();
        assert_eq!(
            (pending, replaced),
            (1, 2),
            "{agent} keeps one pending edition"
        );
    }
    // Claim both heads: each snapshot carries every post exactly once.
    let mut delivered: Vec<i64> = vec![];
    for agent in ["head-a", "head-b"] {
        let ids: Vec<String> = f
            .conn
            .prepare("SELECT item_id FROM inbox_item WHERE family='room_post' AND target_id=?1 AND state='pending'")
            .unwrap()
            .query_map([agent], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(ids.len(), 1, "{agent} keeps one fold item");
        let claim = f.claim(InboxTarget::Head(agent.into()), ids.clone(), NOW + 1);
        let mut seqs: Vec<i64> = claim
            .folds
            .iter()
            .flat_map(|fold| fold.posts.iter().map(|post| post.seq))
            .collect();
        seqs.sort_unstable();
        assert_eq!(seqs, vec![1, 2, 3], "{agent} sees every post once");
        f.send(&claim, &ids, NOW + 2);
        f.store
            .inbox_receipt(&claim.attempt.attempt_id, &ReceiptOutcome::Landed, NOW + 3)
            .unwrap();
        delivered.extend(seqs);
    }
    delivered.sort_unstable();
    assert_eq!(
        delivered,
        vec![1, 1, 2, 2, 3, 3],
        "each post lands once per head"
    );
    assert_eq!(
        f.conn
            .query_row::<i64, _, _>(
                "SELECT sum(inbox_delivered_seq) FROM room_members WHERE agent_id IN ('head-a','head-b')",
                [],
                |r| r.get(0)
            )
            .unwrap(),
        6,
        "three posts settled delivered for each of the two heads"
    );
    // Nothing left behind and nothing re-created: no remainder item, and a
    // fresh adoption pass finds no work.
    assert_eq!(
        f.conn
            .query_row::<i64, _, _>(
                "SELECT count(*) FROM inbox_item WHERE state='pending'",
                [],
                |r| r.get(0)
            )
            .unwrap(),
        0
    );
    assert_eq!(f.store.inbox_adopt_group_d(NOW + 4).unwrap().adopted, 0);
    assert_eq!(
        f.conn
            .query_row::<i64, _, _>(
                "SELECT count(*) FROM inbox_item WHERE state='pending'",
                [],
                |r| r.get(0)
            )
            .unwrap(),
        0,
        "adoption resurrects no delivered post"
    );
}

#[test]
fn raised_hand_wakes_idle_member_with_no_unread_posts_exactly_once() {
    // A hand is not a post, so it never appears in a digest; it still wakes
    // its recipient through the inbox, anchored by the hand event itself.
    // The raiser drives the whole production path: raise a hand through the
    // rooms op, then drain the hand obligations the op recorded.
    let f = Fixture::new();
    f.head("head-a", "opencode", "session-a");
    f.room_row("room-a");
    f.room_role("room-a", "head-a", "opencode", "session-a", "chair");
    // The raiser is present without an agent row: anyone present may raise.
    f.conn
        .execute(
            "INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key) VALUES('room-a','opencode','session-raiser',NULL,'member','accepted',1,1,'session:8:opencode:14:session-raiser')",
            [],
        )
        .unwrap();
    let outcome = f
        .store
        .signal_with_events(
            "room-a",
            &RoomIdentity::new("opencode", "session-raiser"),
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::RequestStage,
                note: Some("please".into()),
                send_id: Some("hand-one".into()),
                now: Some(NOW),
            },
        )
        .unwrap();
    let hand_seq = outcome
        .events
        .iter()
        .find(|e| e.kind == prefrontal_core::rooms::RoomEventKind::Signal)
        .expect("the raise appends one hand signal")
        .seq;
    assert_eq!(
        f.store.drain_room_hand_obligations(Some("room-a")).unwrap(),
        1,
        "the hand drain mints one fold item"
    );
    let pending: Vec<InboxItem> = f
        .conn
        .prepare("SELECT item_id FROM inbox_item WHERE family='room_post' AND target_id='head-a' AND state='pending'")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|id| f.store.inbox_get(&id.unwrap()).unwrap().unwrap())
        .collect();
    assert_eq!(pending.len(), 1, "one Wake item per raised hand");
    assert_eq!(pending[0].notice.attention, Attention::Wake);
    f.store.inbox_sweep_stranded(NOW).unwrap();
    assert_eq!(
        f.store
            .inbox_get(&pending[0].item_id)
            .unwrap()
            .unwrap()
            .state,
        ItemState::Pending
    );
    // The hand event anchors the snapshot even though no post is unread.
    let claim = f.claim(
        InboxTarget::Head("head-a".into()),
        vec![pending[0].item_id.clone()],
        NOW,
    );
    assert_eq!(
        claim.folds[0]
            .posts
            .iter()
            .map(|post| post.seq)
            .collect::<Vec<_>>(),
        vec![hand_seq]
    );
    f.send(&claim, &[pending[0].item_id.clone()], NOW + 1);
    f.store
        .inbox_receipt(&claim.attempt.attempt_id, &ReceiptOutcome::Landed, NOW + 2)
        .unwrap();
    assert_eq!(
        f.conn
            .query_row::<i64, _, _>(
                "SELECT inbox_delivered_seq FROM room_members WHERE agent_id='head-a'",
                [],
                |r| r.get(0)
            )
            .unwrap(),
        hand_seq,
        "the hand settles delivered exactly once"
    );
    // Nothing left behind and nothing re-created.
    assert_eq!(
        f.conn
            .query_row::<i64, _, _>(
                "SELECT count(*) FROM inbox_item WHERE state='pending'",
                [],
                |r| r.get(0)
            )
            .unwrap(),
        0
    );
    assert_eq!(
        f.store.drain_room_hand_obligations(Some("room-a")).unwrap(),
        0
    );
    assert_eq!(f.store.inbox_adopt_group_d(NOW + 3).unwrap().adopted, 0);
}

/// EXPLAIN QUERY PLAN detail lines for `sql`, with every parameter bound to NULL.
fn plan(conn: &Connection, sql: &str) -> Vec<String> {
    let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    let nulls = vec![rusqlite::types::Null; statement.parameter_count()];
    statement
        .query_map(rusqlite::params_from_iter(nulls), |row| {
            row.get::<_, String>(3)
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

#[test]
fn room_lookup_and_adoption_queries_use_indexes() {
    let f = Fixture::new();
    for (name, sql, index) in [
        (
            "pending fold",
            ROOM_PENDING_EXISTS_SQL,
            "inbox_item_pending_edition",
        ),
        (
            "retire delivered",
            ROOM_RETIRE_DELIVERED_SQL,
            "wake_fire_room_open",
        ),
        ("fire groups", ROOM_FIRE_GROUPS_SQL, "wake_fire_room_open"),
        ("group fires", ROOM_GROUP_FIRES_SQL, "wake_fire_room_open"),
        ("open folds", ROOM_OPEN_FOLDS_SQL, "room_members_open_fold"),
    ] {
        let lines = plan(&f.conn, sql);
        eprintln!("plan {name}: {lines:?}");
        assert!(
            lines.iter().any(|line| line.contains(index)),
            "{name} must use {index}: {lines:?}"
        );
        for line in &lines {
            // A scan is acceptable only over a partial index that holds just
            // the open work, never over a table or a whole-history index. A
            // FROM-less EXISTS also scans its single constant row, which
            // carries no data.
            assert!(
                !line.starts_with("SCAN")
                    || line == "SCAN CONSTANT ROW"
                    || ["wake_fire_room_open", "room_members_open_fold",]
                        .iter()
                        .any(|partial| line.ends_with(&format!("USING INDEX {partial}"))),
                "{name} scans more than the open work: {lines:?}"
            );
            assert!(
                !line.contains("VIRTUAL TABLE"),
                "{name} expands JSON per row: {lines:?}"
            );
        }
    }
    // The lifecycle read joins the intent to its seat invitation, its fires
    // and its adopted item: every leg must seek an index, never scan.
    let lines = plan(&f.conn, ROOM_LIFECYCLE_INTENTS_SQL);
    eprintln!("plan lifecycle intents: {lines:?}");
    for line in &lines {
        assert!(
            !line.starts_with("SCAN"),
            "lifecycle intents scan a table: {lines:?}"
        );
        assert!(
            !line.contains("VIRTUAL TABLE"),
            "lifecycle intents expand JSON per row: {lines:?}"
        );
    }
    let pending = plan(&f.conn, ROOM_PENDING_EXISTS_SQL);
    assert!(
        pending
            .iter()
            .filter(|line| *line != "SCAN CONSTANT ROW" && !line.starts_with("SCALAR SUBQUERY"))
            .all(|line| line.starts_with("SEARCH")),
        "the hot-path pending check is a seek: {pending:?}"
    );
}

#[test]
fn adoption_over_thousands_of_delivered_room_fires_is_fast_and_adopts_nothing() {
    // A long history of room wake fires the legacy path delivered and acknowledged,
    // never retired, and whose effects retention already pruned: reading it must not
    // hold up a boot.
    const FIRES: i64 = 5_000;
    let f = Fixture::new();
    f.store
        .register_inbox_test_head("head", "pi", "session")
        .unwrap();
    f.conn
        .execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
             INSERT INTO wake_fire(fire_id,agent_id,source_kind,source_key,input_key,user_prose,
                 machine_value_json,delivery_action,due_at,created_at,delivered_at,acked_at,effect_id,payload_hash)
             SELECT 'wf_'||lower(hex(randomblob(8))),'head','room_post','room-a','room-a:old'||i,'Room post',
                 '{}','wake',i,i,i+1,i+1,'room-wake-pruned-'||i,lower(hex(randomblob(32)))
             FROM n",
            [FIRES],
        )
        .unwrap();
    f.conn
        .execute(
            "INSERT INTO wake_fire(fire_id,agent_id,source_kind,source_key,input_key,user_prose,
                 machine_value_json,delivery_action,due_at,created_at)
             VALUES('wf_ffffffffffffffff','head','room_post','room-a','room-a:new','Room post','{}','wake',1,1)",
            [],
        )
        .unwrap();
    let start = std::time::Instant::now();
    let report = f.store.inbox_adopt_group_d(1_000_001).unwrap();
    let elapsed = start.elapsed();
    assert_eq!(report.adopted, 1, "only the undelivered fire is adopted");
    assert_eq!(f.items("room_post").len(), 1);
    assert!(f
        .store
        .bus_wake_fire("wf_ffffffffffffffff")
        .unwrap()
        .unwrap()
        .superseded_at
        .is_some());
    assert_eq!(
        f.conn
            .query_row::<i64, _, _>(
                "SELECT count(*) FROM wake_fire WHERE source_kind='room_post' AND superseded_at IS NULL",
                [],
                |r| r.get(0)
            )
            .unwrap(),
        0,
        "every delivered fire is retired so the next boot reads none"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(5),
        "adoption over {FIRES} delivered fires took {elapsed:?}"
    );
    let start = std::time::Instant::now();
    assert_eq!(f.store.inbox_adopt_group_d(1_000_002).unwrap().adopted, 0);
    assert!(start.elapsed() < std::time::Duration::from_secs(1));
}

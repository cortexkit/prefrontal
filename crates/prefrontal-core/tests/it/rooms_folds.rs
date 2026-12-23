use prefrontal_core::rooms::{
    fold_board, fold_lease_generation, fold_live_blocks, fold_net_presence, fold_room_state,
    fold_stage_holder, BoardLane, RoomEventAuthor, RoomEventKind, RoomEventRecord, RoomIdentity,
    RoomKind, RoomState, SignalKind,
};
use serde_json::json;

fn member(id: &str) -> RoomIdentity {
    RoomIdentity::new("opencode", id)
}

fn ev(
    seq: i64,
    kind: RoomEventKind,
    author: RoomEventAuthor,
    body: serde_json::Value,
) -> RoomEventRecord {
    RoomEventRecord {
        deliver: None,
        room_id: "rm_1".into(),
        seq,
        kind,
        author,
        lane: None,
        body,
        created_at: seq * 1000,
    }
}

#[test]
fn room_state_lifecycle_fold_is_terminal_sticky() {
    let events = vec![
        ev(
            1,
            RoomEventKind::Starting,
            RoomEventAuthor::system(),
            json!({}),
        ),
        ev(
            2,
            RoomEventKind::MeetingStarted,
            RoomEventAuthor::system(),
            json!({}),
        ),
        ev(
            3,
            RoomEventKind::Cancelled,
            RoomEventAuthor::system(),
            json!({"reason":"dead_quorum"}),
        ),
        ev(
            4,
            RoomEventKind::MeetingStarted,
            RoomEventAuthor::system(),
            json!({}),
        ),
    ];

    assert_eq!(
        fold_room_state(RoomKind::Meeting, &events),
        RoomState::Cancelled
    );
}

#[test]
fn kind_aware_meeting_fold_preserves_pre_channel_fixture_state() {
    let fixture = vec![
        ev(
            1,
            RoomEventKind::Rsvp,
            RoomEventAuthor::member(&member("chair")),
            json!({"rsvp":"accepted"}),
        ),
        ev(
            2,
            RoomEventKind::Starting,
            RoomEventAuthor::system(),
            json!({}),
        ),
        ev(
            3,
            RoomEventKind::MeetingStarted,
            RoomEventAuthor::system(),
            json!({}),
        ),
        ev(
            4,
            RoomEventKind::Post,
            RoomEventAuthor::member(&member("chair")),
            json!({"text":"legacy"}),
        ),
    ];
    let legacy_state = fixture.iter().fold(RoomState::Convened, |state, event| {
        if state.is_terminal() {
            state
        } else {
            match event.kind {
                RoomEventKind::Starting => RoomState::Starting,
                RoomEventKind::MeetingStarted => RoomState::Active,
                RoomEventKind::Adjourn => RoomState::Adjourned,
                RoomEventKind::Cancelled => RoomState::Cancelled,
                _ => state,
            }
        }
    });

    assert_eq!(fold_room_state(RoomKind::Meeting, &fixture), legacy_state);
}

#[test]
fn channel_state_starts_active_and_close_is_terminal() {
    let events = vec![
        ev(
            1,
            RoomEventKind::Post,
            RoomEventAuthor::member(&member("creator")),
            json!({"text":"hello"}),
        ),
        ev(
            2,
            RoomEventKind::Adjourn,
            RoomEventAuthor::member(&member("creator")),
            json!({"reason":"manual"}),
        ),
        ev(
            3,
            RoomEventKind::Starting,
            RoomEventAuthor::system(),
            json!({}),
        ),
    ];

    assert_eq!(fold_room_state(RoomKind::Channel, &[]), RoomState::Active);
    assert_eq!(
        fold_room_state(RoomKind::Channel, &events),
        RoomState::Adjourned
    );
}

#[test]
fn channel_board_folds_reactions_from_event_zero() {
    let author = member("a");
    let events = vec![ev(
        1,
        RoomEventKind::Signal,
        RoomEventAuthor::member(&author),
        json!({"kind":"ACK_AGREE"}),
    )];

    let board = fold_board(RoomKind::Channel, &events);
    assert_eq!(
        board
            .get(&author)
            .and_then(|cell| cell.reaction.as_ref())
            .map(|cell| cell.kind),
        Some(SignalKind::AckAgree)
    );
}

#[test]
fn net_presence_is_a_set_not_a_counter() {
    let a = member("a");
    let events = vec![
        ev(
            1,
            RoomEventKind::Enter,
            RoomEventAuthor::member(&a),
            json!({}),
        ),
        ev(
            2,
            RoomEventKind::Enter,
            RoomEventAuthor::member(&a),
            json!({}),
        ),
        ev(
            3,
            RoomEventKind::Leave,
            RoomEventAuthor::member(&a),
            json!({}),
        ),
        ev(
            4,
            RoomEventKind::Enter,
            RoomEventAuthor::member(&a),
            json!({}),
        ),
    ];

    let present = fold_net_presence(&events, |_, member| member.clone());
    assert_eq!(present.len(), 1);
    assert_eq!(present.get(&a), Some(&a));
}

#[test]
fn rotated_member_reentry_replaces_the_stale_residence_mutation_proof() {
    let residence_a = member("residence-a");
    let residence_b = member("residence-b");
    let events = vec![
        ev(
            1,
            RoomEventKind::Enter,
            RoomEventAuthor::member(&residence_a),
            json!({"memberKey": {"agent_id": "agent-1"}}),
        ),
        ev(
            2,
            RoomEventKind::Enter,
            RoomEventAuthor::member(&residence_b),
            json!({"memberKey": {"agent_id": "agent-1"}}),
        ),
    ];

    let present = fold_net_presence(&events, |event, member| {
        event
            .body
            .get("memberKey")
            .cloned()
            .unwrap_or_else(|| json!({"harness": member.harness, "sessionId": member.session_id}))
            .to_string()
    });
    assert_eq!(present.len(), 1);
    assert_eq!(present.values().next(), Some(&residence_b));
}

#[test]
fn board_has_latest_reaction_and_sticky_floor_request() {
    let a = member("a");
    let events = vec![
        ev(
            1,
            RoomEventKind::MeetingStarted,
            RoomEventAuthor::system(),
            json!({}),
        ),
        ev(
            2,
            RoomEventKind::Post,
            RoomEventAuthor::member(&member("chair")),
            json!({"text":"beat"}),
        ),
        ev(
            3,
            RoomEventKind::Signal,
            RoomEventAuthor::member(&a),
            json!({"kind":"REQUEST_STAGE"}),
        ),
        ev(
            4,
            RoomEventKind::Signal,
            RoomEventAuthor::member(&a),
            json!({"kind":"ACK", "note":"ok"}),
        ),
    ];

    let board = fold_board(RoomKind::Meeting, &events);
    let cell = board.get(&a).expect("member has board cell");
    assert!(
        cell.floor_request,
        "ACK must not clear the sticky floor request"
    );
    assert_eq!(cell.floor_request_seq, Some(3));
    assert_eq!(cell.reaction.as_ref().unwrap().kind, SignalKind::Ack);
    assert_eq!(cell.reaction.as_ref().unwrap().beat_anchor_seq, 2);
}

#[test]
fn stage_grant_clears_request_and_release_clears_holder() {
    let a = member("a");
    let events = vec![
        ev(
            1,
            RoomEventKind::MeetingStarted,
            RoomEventAuthor::system(),
            json!({}),
        ),
        ev(
            2,
            RoomEventKind::Signal,
            RoomEventAuthor::member(&a),
            json!({"kind":"REQUEST_STAGE"}),
        ),
        ev(
            3,
            RoomEventKind::StageGrant,
            RoomEventAuthor::member(&member("chair")),
            json!({"target":{"harness":"opencode", "sessionId":"a"}}),
        ),
        ev(
            4,
            RoomEventKind::StageRelease,
            RoomEventAuthor::member(&a),
            json!({"reason":"done"}),
        ),
    ];

    assert!(
        !fold_board(RoomKind::Meeting, &events)
            .get(&a)
            .unwrap()
            .floor_request
    );
    assert_eq!(fold_lease_generation(&events), 1);
    assert_eq!(fold_stage_holder(&events), None);
}

#[test]
fn stage_holder_is_max_grant_not_followed_by_release_or_terminal() {
    let a = member("a");
    let b = member("b");
    let events = vec![
        ev(
            1,
            RoomEventKind::MeetingStarted,
            RoomEventAuthor::system(),
            json!({}),
        ),
        ev(
            2,
            RoomEventKind::StageGrant,
            RoomEventAuthor::member(&member("chair")),
            json!({"target":{"harness":"opencode", "sessionId":"a"}}),
        ),
        ev(
            3,
            RoomEventKind::StageRelease,
            RoomEventAuthor::member(&a),
            json!({"reason":"done"}),
        ),
        ev(
            4,
            RoomEventKind::StageGrant,
            RoomEventAuthor::member(&member("chair")),
            json!({"target":{"harness":"opencode", "sessionId":"b"}}),
        ),
    ];

    let holder = fold_stage_holder(&events).unwrap();
    assert_eq!(holder.holder, b);
    assert_eq!(holder.generation, 2);
}

#[test]
fn terminal_clears_holder_and_floor_requests() {
    let a = member("a");
    let events = vec![
        ev(
            1,
            RoomEventKind::MeetingStarted,
            RoomEventAuthor::system(),
            json!({}),
        ),
        ev(
            2,
            RoomEventKind::Signal,
            RoomEventAuthor::member(&a),
            json!({"kind":"REQUEST_STAGE"}),
        ),
        ev(
            3,
            RoomEventKind::StageGrant,
            RoomEventAuthor::member(&member("chair")),
            json!({"target":{"harness":"opencode", "sessionId":"a"}}),
        ),
        ev(
            4,
            RoomEventKind::Adjourn,
            RoomEventAuthor::member(&member("chair")),
            json!({"reason":"done"}),
        ),
    ];

    assert_eq!(fold_stage_holder(&events), None);
    assert!(
        !fold_board(RoomKind::Meeting, &events)
            .get(&a)
            .unwrap()
            .floor_request
    );
}

#[test]
fn live_block_fold_uses_highest_sequence_and_retains_tombstones() {
    let mut newest = ev(
        30,
        RoomEventKind::BlockPost,
        RoomEventAuthor::member(&member("chair")),
        serde_json::json!({
            "blockId": "status",
            "blockType": "status",
            "props": { "text": "newest" },
            "supersedes": 20,
            "retired": false,
        }),
    );
    newest.lane = Some(BoardLane::Status);
    let mut oldest = ev(
        10,
        RoomEventKind::BlockPost,
        RoomEventAuthor::member(&member("chair")),
        serde_json::json!({
            "blockId": "status",
            "blockType": "status",
            "props": { "text": "oldest" },
            "retired": false,
        }),
    );
    oldest.lane = Some(BoardLane::Status);
    let mut retired = ev(
        40,
        RoomEventKind::BlockPost,
        RoomEventAuthor::member(&member("chair")),
        serde_json::json!({
            "blockId": "status",
            "blockType": "status",
            "props": { "text": "newest" },
            "supersedes": 30,
            "retired": true,
        }),
    );
    retired.lane = Some(BoardLane::Status);

    let folded = fold_live_blocks(&[newest, oldest, retired]);
    let status = folded.get("status").unwrap();
    assert_eq!(status.last_seq, 40);
    assert_eq!(status.props["text"], "newest");
    assert!(status.retired);
}

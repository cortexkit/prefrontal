//! Deterministic transcript folds for Rooms.
//!
//! These functions are deliberately SQLite-free so the lifecycle, board, presence,
//! and stage invariants can be tested as pure state machines.

use std::collections::BTreeMap;

use super::types::{
    BoardCell, LiveBoardBlock, OpenPoll, RaiseQueueEntry, ReactionCell, RoomEventKind,
    RoomEventRecord, RoomIdentity, RoomKind, RoomState, SignalKind, StageLease,
};

fn event_member(event: &RoomEventRecord) -> Option<RoomIdentity> {
    event.author.as_member_key()
}

fn signal_kind(event: &RoomEventRecord) -> Option<SignalKind> {
    event
        .body
        .get("kind")
        .and_then(|v| v.as_str())
        .and_then(SignalKind::parse)
}

fn signal_note(event: &RoomEventRecord) -> Option<String> {
    event
        .body
        .get("note")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

fn target_member(event: &RoomEventRecord) -> Option<RoomIdentity> {
    let target = event.body.get("target")?;
    Some(RoomIdentity::new(
        target.get("harness")?.as_str()?.to_string(),
        target.get("sessionId")?.as_str()?.to_string(),
    ))
}

fn poll_id(event: &RoomEventRecord) -> Option<&str> {
    event.body.get("pollId")?.as_str()
}

fn poll_option(event: &RoomEventRecord) -> Option<&str> {
    event.body.get("option")?.as_str()
}

fn poll_options(event: &RoomEventRecord) -> Option<Vec<String>> {
    event
        .body
        .get("options")?
        .as_array()?
        .iter()
        .map(|value| value.as_str().map(str::to_string))
        .collect::<Option<Vec<_>>>()
}

pub fn fold_room_state(kind: RoomKind, events: &[RoomEventRecord]) -> RoomState {
    let mut state = match kind {
        RoomKind::Meeting => RoomState::Convened,
        RoomKind::Channel | RoomKind::Board => RoomState::Active,
    };
    for event in events {
        if state.is_terminal() {
            continue;
        }
        match event.kind {
            RoomEventKind::Starting => state = RoomState::Starting,
            RoomEventKind::MeetingStarted => state = RoomState::Active,
            RoomEventKind::Adjourn => state = RoomState::Adjourned,
            RoomEventKind::Cancelled => state = RoomState::Cancelled,
            _ => {}
        }
    }
    state
}

/// Keep the latest residence for each durable member key supplied by the caller.
pub fn fold_net_presence<K: Ord>(
    events: &[RoomEventRecord],
    mut member_key: impl FnMut(&RoomEventRecord, &RoomIdentity) -> K,
) -> BTreeMap<K, RoomIdentity> {
    let mut present = BTreeMap::new();
    for event in events {
        match event.kind {
            RoomEventKind::Enter => {
                if let Some(member) = event_member(event) {
                    present.insert(member_key(event, &member), member);
                }
            }
            RoomEventKind::Leave => {
                if let Some(member) = event_member(event) {
                    present.remove(&member_key(event, &member));
                }
            }
            _ => {}
        }
    }
    present
}

pub fn fold_board(kind: RoomKind, events: &[RoomEventRecord]) -> BTreeMap<RoomIdentity, BoardCell> {
    let mut board = BTreeMap::new();
    let mut after_meeting_started = kind != RoomKind::Meeting;
    let mut latest_beat_anchor = 0;
    advance_board(
        kind,
        events,
        &mut board,
        &mut after_meeting_started,
        &mut latest_beat_anchor,
    );
    board
}

/// Resume the board fold with its hidden meeting-start and reaction-anchor state.
pub fn advance_board(
    kind: RoomKind,
    events: &[RoomEventRecord],
    board: &mut BTreeMap<RoomIdentity, BoardCell>,
    after_meeting_started: &mut bool,
    latest_beat_anchor: &mut i64,
) {
    for event in events {
        if kind == RoomKind::Meeting && event.kind == RoomEventKind::MeetingStarted {
            *after_meeting_started = true;
            *latest_beat_anchor = event.seq;
            continue;
        }

        if !*after_meeting_started {
            continue;
        }

        match event.kind {
            RoomEventKind::Signal => {
                let Some(member) = event_member(event) else {
                    continue;
                };
                let Some(kind) = signal_kind(event) else {
                    continue;
                };
                let cell = board.entry(member).or_default();
                if kind.is_reaction() {
                    cell.reaction = Some(ReactionCell {
                        kind,
                        seq: event.seq,
                        target_seq: event.body["targetSeq"].as_i64(),
                        beat_anchor_seq: *latest_beat_anchor,
                        note: signal_note(event),
                    });
                } else if kind == SignalKind::RequestStage {
                    cell.floor_request = true;
                    cell.floor_request_seq = Some(event.seq);
                } else if kind == SignalKind::RaiseWithdraw {
                    cell.floor_request = false;
                    cell.floor_request_seq = None;
                }
            }
            RoomEventKind::StageGrant => {
                if let Some(target) = target_member(event) {
                    let cell = board.entry(target).or_default();
                    cell.floor_request = false;
                    cell.floor_request_seq = None;
                }
            }
            RoomEventKind::Leave => {
                if let Some(member) = event_member(event) {
                    let cell = board.entry(member).or_default();
                    cell.floor_request = false;
                    cell.floor_request_seq = None;
                }
            }
            _ if event.kind.is_terminal() => {
                for cell in board.values_mut() {
                    cell.floor_request = false;
                    cell.floor_request_seq = None;
                }
            }
            _ => {}
        }

        if event.kind.is_beat_anchor() {
            *latest_beat_anchor = event.seq;
        }
    }
}

pub fn fold_live_blocks(events: &[RoomEventRecord]) -> BTreeMap<String, LiveBoardBlock> {
    let mut blocks = BTreeMap::new();
    for event in events {
        if event.kind != RoomEventKind::BlockPost {
            continue;
        }
        let Some(block_id) = event
            .body
            .get("blockId")
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        let Some(lane) = event.lane else {
            continue;
        };
        // Chat spans remain durable events, but they are transcript history rather
        // than current board state. Keeping this pure fallback aligned with the
        // SQLite projection prevents an unprojected legacy board from resurfacing
        // chat as live blocks.
        if lane == super::types::BoardLane::Chat {
            continue;
        }
        let Some(kind) = event
            .body
            .get("kind")
            .or_else(|| event.body.get("blockType"))
            .and_then(serde_json::Value::as_str)
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        if blocks
            .get(block_id)
            .is_some_and(|current: &LiveBoardBlock| current.last_seq >= event.seq)
        {
            continue;
        }
        let fallback_rev = blocks
            .get(block_id)
            .map_or(1, |current: &LiveBoardBlock| current.rev.saturating_add(1));
        blocks.insert(
            block_id.to_string(),
            LiveBoardBlock {
                block_id: block_id.to_string(),
                lane,
                kind: kind.to_string(),
                rev: event
                    .body
                    .get("rev")
                    .and_then(serde_json::Value::as_i64)
                    .filter(|rev| *rev > 0)
                    .unwrap_or(fallback_rev),
                updated_at_ms: event.created_at,
                props: event
                    .body
                    .get("props")
                    .cloned()
                    .unwrap_or(serde_json::Value::Null),
                digest: event
                    .body
                    .get("digest")
                    .cloned()
                    .and_then(|value| serde_json::from_value(value).ok()),
                last_seq: event.seq,
                retired: event
                    .body
                    .get("retired")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false),
            },
        );
    }
    blocks
}

pub fn fold_raise_queue(events: &[RoomEventRecord]) -> Vec<RaiseQueueEntry> {
    let mut queue: Vec<_> = fold_board(RoomKind::Meeting, events)
        .into_iter()
        .filter_map(|(member, cell)| {
            cell.floor_request_seq.map(|requested_seq| RaiseQueueEntry {
                member,
                requested_seq,
            })
        })
        .collect();
    queue.sort_by(|left, right| {
        left.requested_seq
            .cmp(&right.requested_seq)
            .then_with(|| left.member.cmp(&right.member))
    });
    queue
}

pub fn fold_open_poll(events: &[RoomEventRecord]) -> Option<OpenPoll> {
    let mut open = None;
    advance_open_poll(&mut open, events);
    open
}

/// Resume poll validation and vote replacement from the current open poll.
pub fn advance_open_poll(open: &mut Option<OpenPoll>, events: &[RoomEventRecord]) {
    for event in events {
        match event.kind {
            RoomEventKind::PollOpen if open.is_none() => {
                let Some(poll_id) = poll_id(event) else {
                    continue;
                };
                let Some(question) = event.body.get("question").and_then(|value| value.as_str())
                else {
                    continue;
                };
                let Some(options) = poll_options(event) else {
                    continue;
                };
                *open = Some(OpenPoll {
                    poll_id: poll_id.to_string(),
                    question: question.to_string(),
                    options,
                    opened_seq: event.seq,
                    votes: BTreeMap::new(),
                });
            }
            RoomEventKind::PollVote => {
                let Some(open) = open.as_mut() else {
                    continue;
                };
                if poll_id(event) != Some(open.poll_id.as_str()) {
                    continue;
                }
                let Some(option) = poll_option(event) else {
                    continue;
                };
                if !open.options.iter().any(|candidate| candidate == option) {
                    continue;
                }
                if let Some(member) = event_member(event) {
                    open.votes.insert(member, option.to_string());
                }
            }
            RoomEventKind::PollClose => {
                if open
                    .as_ref()
                    .is_some_and(|open_poll| poll_id(event) == Some(open_poll.poll_id.as_str()))
                {
                    *open = None;
                }
            }
            _ if event.kind.is_terminal() => *open = None,
            _ => {}
        }
    }
}

pub fn fold_stage_holder(events: &[RoomEventRecord]) -> Option<StageLease> {
    let mut generation = 0;
    let mut holder = None;
    advance_stage_holder(&mut generation, &mut holder, events);
    holder
}

/// Resume stage grants, including the generation of previously released leases.
pub fn advance_stage_holder(
    generation: &mut i64,
    holder: &mut Option<StageLease>,
    events: &[RoomEventRecord],
) {
    for event in events {
        match event.kind {
            RoomEventKind::StageGrant => {
                *generation += 1;
                if let Some(target) = target_member(event) {
                    *holder = Some(StageLease {
                        holder: target,
                        generation: *generation,
                        grant_seq: event.seq,
                        granted_at: event.created_at,
                    });
                }
            }
            RoomEventKind::StageRelease => *holder = None,
            _ if event.kind.is_terminal() => *holder = None,
            _ => {}
        }
    }
}

pub fn fold_lease_generation(events: &[RoomEventRecord]) -> i64 {
    events
        .iter()
        .filter(|event| event.kind == RoomEventKind::StageGrant)
        .count() as i64
}

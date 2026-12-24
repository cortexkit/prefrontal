//! Rooms domain data model.
//!
//! This crate defines the serializable types, fold inputs, and store trait, while
//! `prefrontal-core-store` provides SQLite persistence.

use serde::{Deserialize, Serialize};

pub const DEFAULT_MIN_QUORUM: i64 = 2;
pub const DEFAULT_START_DEADLINE_MS: i64 = 30 * 60_000;
pub const DEFAULT_ENTRY_GRACE_MS: i64 = 600_000;
pub const DEFAULT_STAGE_TIMEOUT_MS: i64 = 5 * 60_000;
pub const DEFAULT_ADJOURN_DEADLINE_MS: i64 = 30 * 60_000;
pub const DEFAULT_MAX_MEETING_LIFETIME_MS: i64 = 2 * 60 * 60_000;

pub const POST_TEXT_MAX_BYTES: usize = 16 * 1024;
pub const SIGNAL_NOTE_MAX_BYTES: usize = 200;
pub const MINUTES_MAX_BYTES: usize = 64 * 1024;
pub const POLL_OPTION_MIN_COUNT: usize = 2;
pub const POLL_OPTION_MAX_COUNT: usize = 8;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomKind {
    #[default]
    Meeting,
    Channel,
    Board,
}

impl RoomKind {
    pub fn as_str(self) -> &'static str {
        match self {
            RoomKind::Meeting => "meeting",
            RoomKind::Channel => "channel",
            RoomKind::Board => "board",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "meeting" => Some(RoomKind::Meeting),
            "channel" => Some(RoomKind::Channel),
            "board" => Some(RoomKind::Board),
            _ => None,
        }
    }
}

pub fn board_room_id(identity: &RoomIdentity) -> String {
    let session = identity
        .session_id
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
                ch
            } else {
                '-'
            }
        })
        .collect::<String>();
    format!("rm_board_{session}")
}

/// Build a room effect id from unrestricted external identity components. Each component is
/// byte-length framed because room ids, harnesses, and session ids have no shared excluded
/// delimiter; raw concatenation would let two different identity tuples produce the same key.
pub fn framed_room_effect_id(prefix: &str, components: &[&str]) -> String {
    use std::fmt::Write as _;

    let mut effect_id = prefix.to_string();
    for component in components {
        write!(&mut effect_id, ":{}:{component}", component.len())
            .expect("writing to a String cannot fail");
    }
    effect_id
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinPolicy {
    #[default]
    InviteOnly,
    Open,
}

impl JoinPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            JoinPolicy::InviteOnly => "invite_only",
            JoinPolicy::Open => "open",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "invite_only" => Some(JoinPolicy::InviteOnly),
            "open" => Some(JoinPolicy::Open),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomIdentity {
    pub harness: String,
    pub session_id: String,
}

/// A pending hub seat uses the agent ID in place of a session assigned by its runner.
pub const PENDING_ROOM_SEAT_HARNESS: &str = "ck-room-seat";

impl RoomIdentity {
    pub fn new(harness: impl Into<String>, session_id: impl Into<String>) -> Self {
        Self {
            harness: harness.into(),
            session_id: session_id.into(),
        }
    }

    pub fn is_pending_seat(&self) -> bool {
        self.harness == PENDING_ROOM_SEAT_HARNESS
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomState {
    Convened,
    Starting,
    Active,
    Adjourned,
    Cancelled,
}

impl RoomState {
    pub fn as_str(self) -> &'static str {
        match self {
            RoomState::Convened => "convened",
            RoomState::Starting => "starting",
            RoomState::Active => "active",
            RoomState::Adjourned => "adjourned",
            RoomState::Cancelled => "cancelled",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "convened" => Some(RoomState::Convened),
            "starting" => Some(RoomState::Starting),
            "active" => Some(RoomState::Active),
            "adjourned" => Some(RoomState::Adjourned),
            "cancelled" => Some(RoomState::Cancelled),
            _ => None,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, RoomState::Adjourned | RoomState::Cancelled)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomMemberRole {
    Chair,
    Member,
    Human,
}

impl RoomMemberRole {
    pub fn as_str(self) -> &'static str {
        match self {
            RoomMemberRole::Chair => "chair",
            RoomMemberRole::Member => "member",
            RoomMemberRole::Human => "human",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "chair" => Some(RoomMemberRole::Chair),
            "member" => Some(RoomMemberRole::Member),
            "human" => Some(RoomMemberRole::Human),
            _ => None,
        }
    }

    pub fn can_post_without_stage(self) -> bool {
        matches!(self, RoomMemberRole::Chair | RoomMemberRole::Human)
    }

    pub fn can_control_room(self) -> bool {
        matches!(self, RoomMemberRole::Chair | RoomMemberRole::Human)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomRsvp {
    Invited,
    Accepted,
    Declined,
}

impl RoomRsvp {
    pub fn as_str(self) -> &'static str {
        match self {
            RoomRsvp::Invited => "invited",
            RoomRsvp::Accepted => "accepted",
            RoomRsvp::Declined => "declined",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "invited" => Some(RoomRsvp::Invited),
            "accepted" => Some(RoomRsvp::Accepted),
            "declined" => Some(RoomRsvp::Declined),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartPolicy {
    #[default]
    StartWithout,
    Cancel,
}

impl StartPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            StartPolicy::StartWithout => "start_without",
            StartPolicy::Cancel => "cancel",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "start_without" => Some(StartPolicy::StartWithout),
            "cancel" => Some(StartPolicy::Cancel),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomEventKind {
    Invite,
    Rsvp,
    Joined,
    Post,
    StageGrant,
    StageRelease,
    AgendaAdvance,
    Starting,
    MeetingStarted,
    Adjourn,
    Minutes,
    Cancelled,
    Enter,
    Leave,
    Signal,
    PollOpen,
    PollVote,
    PollClose,
    BlockPost,
    SeatFailed,
}

impl RoomEventKind {
    pub fn as_str(self) -> &'static str {
        match self {
            RoomEventKind::Invite => "invite",
            RoomEventKind::Rsvp => "rsvp",
            RoomEventKind::Joined => "joined",
            RoomEventKind::Post => "post",
            RoomEventKind::StageGrant => "stage_grant",
            RoomEventKind::StageRelease => "stage_release",
            RoomEventKind::AgendaAdvance => "agenda_advance",
            RoomEventKind::Starting => "starting",
            RoomEventKind::MeetingStarted => "meeting_started",
            RoomEventKind::Adjourn => "adjourn",
            RoomEventKind::Minutes => "minutes",
            RoomEventKind::Cancelled => "cancelled",
            RoomEventKind::Enter => "enter",
            RoomEventKind::Leave => "leave",
            RoomEventKind::Signal => "signal",
            RoomEventKind::PollOpen => "poll_open",
            RoomEventKind::PollVote => "poll_vote",
            RoomEventKind::PollClose => "poll_close",
            RoomEventKind::BlockPost => "block_post",
            RoomEventKind::SeatFailed => "seat_failed",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "invite" => Some(RoomEventKind::Invite),
            "rsvp" => Some(RoomEventKind::Rsvp),
            "joined" => Some(RoomEventKind::Joined),
            "post" => Some(RoomEventKind::Post),
            "stage_grant" => Some(RoomEventKind::StageGrant),
            "stage_release" => Some(RoomEventKind::StageRelease),
            "agenda_advance" => Some(RoomEventKind::AgendaAdvance),
            "starting" => Some(RoomEventKind::Starting),
            "meeting_started" => Some(RoomEventKind::MeetingStarted),
            "adjourn" => Some(RoomEventKind::Adjourn),
            "minutes" => Some(RoomEventKind::Minutes),
            "cancelled" => Some(RoomEventKind::Cancelled),
            "enter" => Some(RoomEventKind::Enter),
            "leave" => Some(RoomEventKind::Leave),
            "signal" => Some(RoomEventKind::Signal),
            "poll_open" => Some(RoomEventKind::PollOpen),
            "poll_vote" => Some(RoomEventKind::PollVote),
            "poll_close" => Some(RoomEventKind::PollClose),
            "block_post" => Some(RoomEventKind::BlockPost),
            "seat_failed" => Some(RoomEventKind::SeatFailed),
            _ => None,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, RoomEventKind::Adjourn | RoomEventKind::Cancelled)
    }

    pub fn is_beat_anchor(self) -> bool {
        matches!(
            self,
            RoomEventKind::Post
                | RoomEventKind::StageGrant
                | RoomEventKind::StageRelease
                | RoomEventKind::AgendaAdvance
                | RoomEventKind::Starting
                | RoomEventKind::MeetingStarted
                | RoomEventKind::Adjourn
                | RoomEventKind::Minutes
                | RoomEventKind::Cancelled
                | RoomEventKind::Joined
                | RoomEventKind::Enter
                | RoomEventKind::Leave
                | RoomEventKind::PollOpen
                | RoomEventKind::PollClose
                | RoomEventKind::BlockPost
                // A terminal seat failure changes the meeting's roster outcome; wake
                // every member through the ordinary transcript lifecycle path.
                | RoomEventKind::SeatFailed
        )
    }

    pub fn resets_adjourn_deadline_when_chair_authored(self) -> bool {
        matches!(
            self,
            RoomEventKind::Post
                | RoomEventKind::Signal
                | RoomEventKind::StageGrant
                | RoomEventKind::StageRelease
                | RoomEventKind::AgendaAdvance
                | RoomEventKind::PollOpen
                | RoomEventKind::PollClose
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SignalKind {
    Ack,
    AckAgree,
    AckDisagree,
    AckAbstain,
    RequestStage,
    RaiseWithdraw,
}

impl SignalKind {
    pub fn as_str(self) -> &'static str {
        match self {
            SignalKind::Ack => "ACK",
            SignalKind::AckAgree => "ACK_AGREE",
            SignalKind::AckDisagree => "ACK_DISAGREE",
            SignalKind::AckAbstain => "ACK_ABSTAIN",
            SignalKind::RequestStage => "REQUEST_STAGE",
            SignalKind::RaiseWithdraw => "RAISE_WITHDRAW",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "ACK" | "ack" => Some(SignalKind::Ack),
            "ACK_AGREE" | "ack_agree" => Some(SignalKind::AckAgree),
            "ACK_DISAGREE" | "ack_disagree" => Some(SignalKind::AckDisagree),
            "ACK_ABSTAIN" | "ack_abstain" => Some(SignalKind::AckAbstain),
            "REQUEST_STAGE" | "request_stage" => Some(SignalKind::RequestStage),
            "RAISE_WITHDRAW" | "raise_withdraw" => Some(SignalKind::RaiseWithdraw),
            _ => None,
        }
    }

    pub fn is_reaction(self) -> bool {
        matches!(
            self,
            SignalKind::Ack
                | SignalKind::AckAgree
                | SignalKind::AckDisagree
                | SignalKind::AckAbstain
        )
    }

    pub fn is_floor_cell(self) -> bool {
        matches!(self, SignalKind::RequestStage | SignalKind::RaiseWithdraw)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum RoomEventAuthor {
    System,
    // The enum-level snake_case exists for the TAG values ("system"/"member"); without a
    // variant-level override it also renamed this field, breaking the camelCase-everywhere
    // wire contract: clients would decode authors without a sessionId.
    #[serde(rename_all = "camelCase")]
    Member {
        harness: String,
        #[serde(alias = "session_id")]
        session_id: String,
    },
}

impl RoomEventAuthor {
    pub fn system() -> Self {
        RoomEventAuthor::System
    }

    pub fn member(identity: &RoomIdentity) -> Self {
        RoomEventAuthor::Member {
            harness: identity.harness.clone(),
            session_id: identity.session_id.clone(),
        }
    }

    pub fn as_member_key(&self) -> Option<RoomIdentity> {
        match self {
            RoomEventAuthor::System => None,
            RoomEventAuthor::Member {
                harness,
                session_id,
            } => Some(RoomIdentity::new(harness.clone(), session_id.clone())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomEventRecord {
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub deliver: Option<String>,
    pub room_id: String,
    pub seq: i64,
    pub kind: RoomEventKind,
    pub author: RoomEventAuthor,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub lane: Option<BoardLane>,
    pub body: serde_json::Value,
    pub created_at: i64,
}
crate::held_bytes!(serialized: RoomEventRecord);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoardLane {
    Chat,
    Asks,
    Status,
    Artifacts,
    Work,
    Lanes,
}

impl BoardLane {
    pub fn as_str(self) -> &'static str {
        match self {
            BoardLane::Chat => "chat",
            BoardLane::Asks => "asks",
            BoardLane::Status => "status",
            BoardLane::Artifacts => "artifacts",
            BoardLane::Work => "work",
            BoardLane::Lanes => "lanes",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "chat" => Some(BoardLane::Chat),
            "asks" => Some(BoardLane::Asks),
            "status" => Some(BoardLane::Status),
            "artifacts" => Some(BoardLane::Artifacts),
            "work" => Some(BoardLane::Work),
            "lanes" => Some(BoardLane::Lanes),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoardWriteLane {
    Asks,
    Status,
    Artifacts,
    Work,
    Lanes,
}

impl BoardWriteLane {
    pub fn as_str(self) -> &'static str {
        match self {
            BoardWriteLane::Asks => "asks",
            BoardWriteLane::Status => "status",
            BoardWriteLane::Artifacts => "artifacts",
            BoardWriteLane::Work => "work",
            BoardWriteLane::Lanes => "lanes",
        }
    }

    pub fn board_lane(self) -> BoardLane {
        match self {
            BoardWriteLane::Asks => BoardLane::Asks,
            BoardWriteLane::Status => BoardLane::Status,
            BoardWriteLane::Artifacts => BoardLane::Artifacts,
            BoardWriteLane::Work => BoardLane::Work,
            BoardWriteLane::Lanes => BoardLane::Lanes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoardAskStatus {
    Pending,
    Answered,
    Canceled,
    AutoProceeded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardAskState {
    pub status: BoardAskStatus,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub answer: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardDigest {
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub line2: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub badge: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub urgency: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveBoardBlock {
    #[serde(rename = "blockId")]
    pub block_id: String,
    pub lane: BoardLane,
    pub kind: String,
    pub rev: i64,
    pub props: serde_json::Value,
    /// Wall-clock time represented by this block revision. Event-backed blocks
    /// use the source room event's created_at value.
    #[serde(default)]
    pub updated_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub digest: Option<BoardDigest>,
    #[serde(skip)]
    pub last_seq: i64,
    #[serde(skip)]
    pub retired: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardPostInput {
    pub lane: BoardWriteLane,
    #[serde(
        rename = "kind",
        alias = "blockType",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub block_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub rev: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub props: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub text: Option<String>,
    #[serde(rename = "blockId", skip_serializing_if = "Option::is_none", default)]
    pub block_id: Option<String>,
    #[serde(rename = "sendId")]
    pub send_id: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardPostOutcome {
    pub seq: i64,
    #[serde(rename = "blockId", skip_serializing_if = "Option::is_none", default)]
    pub block_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub rev: Option<i64>,
    #[serde(default)]
    pub superseded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardRetireInput {
    #[serde(rename = "blockId")]
    pub block_id: String,
    #[serde(rename = "sendId")]
    pub send_id: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardRetireOutcome {
    pub seq: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardUpdateInput {
    pub ops: Vec<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardUpdateOutcome {
    pub results: Vec<serde_json::Value>,
    #[serde(rename = "refused_count")]
    pub refused_count: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardDetailInput {
    #[serde(rename = "blockIds")]
    pub block_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardDetailBlock {
    #[serde(flatten)]
    pub block: LiveBoardBlock,
    #[serde(rename = "lastSeq")]
    pub last_seq: i64,
    pub retired: bool,
    #[serde(rename = "revisionLineage")]
    pub revision_lineage: Vec<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardDetailOutcome {
    pub blocks: Vec<BoardDetailBlock>,
    pub missing: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardAskOutcome {
    #[serde(rename = "requestID")]
    pub request_id: String,
    #[serde(rename = "blockId")]
    pub block_id: String,
    pub seq: i64,
}

pub const BOARD_VERSIONS_MAX_SESSIONS: usize = 64;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardStateInput {
    #[serde(default)]
    pub include_retired: bool,
    pub now: Option<i64>,
    pub if_version: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum BoardStateReply {
    Unchanged { unchanged: bool, version: String },
    State(BoardState),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardHealthBlock {
    pub kind: String,
    pub props: serde_json::Value,
}

pub const BOARD_WAIT_ROT_MS: i64 = 60 * 60_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoardLaneItemState {
    Pending,
    Active,
    Done,
    Blocked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoardLaneRefState {
    Pending,
    Terminal,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoardLaneRefEnd {
    Settled,
    Delivered,
    Cancelled,
    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardLaneWaitVia {
    pub item_id: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardLaneWaitTarget {
    pub state: BoardLaneItemState,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub eta_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardLaneWait {
    pub on: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub via: Option<BoardLaneWaitVia>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub root: Option<BoardLaneWaitRoot>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub resolution: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub resolution_note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub declined_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub declined_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub declined_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub r#ref: Option<String>,
    pub since_ms: i64,
    pub ref_state: BoardLaneRefState,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ref_end: Option<BoardLaneRefEnd>,
    /// Last state of an unfinished item whose lane retirement ended this wait.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub target_item_state: Option<BoardLaneItemState>,
    /// State and due time of the locally resolved item named by `ref`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub target_item: Option<BoardLaneWaitTarget>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ref_terminal_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub last_idle_transition_ms: Option<i64>,
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub rotten: bool,
    /// Set on a pending `ask:` wait when the board's owner can't read that ask
    /// with its ask tool, for example because another session or agent filed it.
    /// The owner can neither see nor follow up such an ask. Omitted when false.
    #[serde(skip_serializing_if = "std::ops::Not::not", default)]
    pub ref_unreadable: bool,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub display_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub sender: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub excerpt: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoardLaneWaitRootKind {
    Ask,
    Peer,
    Work,
    Consult,
    Flow,
    External,
    Ended,
    Unresolved,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardLaneWaitRoot {
    pub kind: BoardLaneWaitRootKind,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub agent_id: Option<String>,
    pub r#ref: String,
    pub since_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ask: Option<BoardLaneWaitRootAsk>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub target_item_state: Option<BoardLaneItemState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardLaneWaitRootAsk {
    pub id: String,
    pub question: String,
    pub asked_at_ms: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoardEtaSource {
    #[default]
    Manual,
    Wait,
    WaitUnresolved,
    WaitItemNoEta,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardLaneItem {
    pub id: String,
    pub text: String,
    pub state: BoardLaneItemState,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub wait: Option<BoardLaneWait>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub eta_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub eta_source: Option<BoardEtaSource>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub eta_pushback_count: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub changed_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub content_changed_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub follow_up: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub note_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardLaneAttachment {
    pub id: String,
    pub kind: String,
    pub status: String,
    pub terminal: bool,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardLaneBlock {
    pub id: String,
    pub title: String,
    pub status: String,
    pub updated_at_ms: i64,
    pub items: Vec<BoardLaneItem>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub attached: Vec<BoardLaneAttachment>,
}

/// Lane arrays decode per element so one future or malformed lane does not hide
/// the valid lanes beside it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum BoardLaneElement {
    Lane(BoardLaneBlock),
    Opaque(serde_json::Value),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardState {
    #[serde(rename = "roomId")]
    pub room_id: String,
    #[serde(rename = "sessionId")]
    pub session_id: String,
    pub vocabulary: String,
    pub served_seq: i64,
    pub version: String,
    /// Board V1 write-lane vocabulary. This key predates lane blocks and is a
    /// typed `[String]` on the phone SDK and the plugin decoder, so it keeps
    /// serving the vocabulary; lane blocks ride `laneBlocks` beside it.
    pub lanes: Vec<BoardLane>,
    #[serde(default)]
    pub lane_blocks: Vec<BoardLaneElement>,
    pub blocks: Vec<LiveBoardBlock>,
    pub served_blocks: i64,
    pub total_blocks: i64,
    pub health: BoardHealthBlock,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_summary: Option<BoardWorkSummary>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardWorkSummary {
    pub running: usize,
    pub awaiting_settle: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardQuestionLeakInput {
    #[serde(rename = "sendId")]
    pub send_id: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardEnforcementCountersInput {
    #[serde(default)]
    pub turn_final_questions_without_ask: i64,
    #[serde(default)]
    pub rung3_nudges: i64,
    #[serde(rename = "sendId")]
    pub send_id: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardEnforcementCountersOutcome {
    pub seq: i64,
    /// False on a send-id replay, so the module does not re-nudge an old plugin request.
    pub question_leak_recorded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardOpenAsk {
    #[serde(rename = "requestID")]
    pub request_id: String,
    pub asked_at: i64,
    pub urgency: String,
    pub blocking: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomRecord {
    pub room_id: String,
    pub mode: RoomKind,
    pub join_policy: JoinPolicy,
    pub title: String,
    pub created_by: RoomIdentity,
    pub state: RoomState,
    /// Durable positive evidence from the plugin that owns this Alfonso primary session.
    pub is_primary: bool,
    pub agenda_json: Option<String>,
    pub min_quorum: i64,
    pub start_deadline_at: i64,
    pub entry_grace_ms: i64,
    pub stage_timeout_ms: i64,
    pub adjourn_deadline_ms: i64,
    pub max_meeting_lifetime_ms: i64,
    pub start_policy: StartPolicy,
    pub created_at: i64,
    pub updated_at: i64,
    pub state_changed_at: i64,
    pub starting_at: Option<i64>,
    pub meeting_started_at: Option<i64>,
    pub adjourn_deadline_anchor_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomMemberRecord {
    pub room_id: String,
    pub identity: RoomIdentity,
    /// Durable registry identity for a member known to the registry. External and
    /// legacy members remain `None` and are keyed by their residence pair.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub agent_id: Option<String>,
    pub display_name: Option<String>,
    pub role: RoomMemberRole,
    pub rsvp: RoomRsvp,
    pub ack_cursor: i64,
    pub signal_watermark: i64,
    pub served_seq: i64,
    pub last_route: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReactionCell {
    pub kind: SignalKind,
    pub seq: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_seq: Option<i64>,
    pub beat_anchor_seq: i64,
    pub note: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardCell {
    pub reaction: Option<ReactionCell>,
    pub floor_request: bool,
    pub floor_request_seq: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StageLease {
    pub holder: RoomIdentity,
    pub generation: i64,
    pub grant_seq: i64,
    pub granted_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenPoll {
    pub poll_id: String,
    pub question: String,
    pub options: Vec<String>,
    pub opened_seq: i64,
    pub votes: std::collections::BTreeMap<RoomIdentity, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PollTallyOption {
    pub option: String,
    pub count: i64,
    pub voters: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PollTally {
    pub options: Vec<PollTallyOption>,
    pub non_voters: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RaiseQueueEntry {
    pub member: RoomIdentity,
    pub requested_seq: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomSnapshot {
    pub room: RoomRecord,
    pub members: Vec<RoomMemberRecord>,
    pub entered_members: Vec<RoomIdentity>,
    pub head_seq: i64,
    pub board: std::collections::BTreeMap<RoomIdentity, BoardCell>,
    pub stage: Option<StageLease>,
    pub lease_generation: i64,
    pub open_poll: Option<OpenPoll>,
    pub raise_queue: Vec<RaiseQueueEntry>,
    #[serde(default)]
    pub minutes: Option<RoomMinutes>,
    #[serde(default)]
    pub unserved_at_adjourn: Vec<RaiseQueueEntry>,
}
crate::held_bytes!(serialized: RoomSnapshot);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomInviteeInput {
    pub identity: RoomIdentity,
    /// The resolved registry identity is stored separately from the historical
    /// residence recorded in room events.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub agent_id: Option<String>,
    pub display_name: Option<String>,
    pub role: RoomMemberRole,
    pub last_route: Option<String>,
}

impl RoomInviteeInput {
    pub fn member(harness: impl Into<String>, session_id: impl Into<String>) -> Self {
        Self {
            identity: RoomIdentity::new(harness, session_id),
            agent_id: None,
            display_name: None,
            role: RoomMemberRole::Member,
            last_route: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateRoomInput {
    pub room_id: Option<String>,
    #[serde(default)]
    pub mode: RoomKind,
    #[serde(default)]
    pub join_policy: JoinPolicy,
    pub title: String,
    pub chair_display_name: Option<String>,
    /// Registry identity for the chair when the caller is a registered agent.
    /// It is persisted on the member row, not appended to the create event body.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub chair_agent_id: Option<String>,
    pub chair_last_route: Option<String>,
    pub agenda_json: Option<String>,
    pub invitees: Vec<RoomInviteeInput>,
    pub min_quorum: Option<i64>,
    pub start_policy: Option<StartPolicy>,
    pub start_deadline_ms: Option<i64>,
    pub entry_grace_ms: Option<i64>,
    pub stage_timeout_ms: Option<i64>,
    pub adjourn_deadline_ms: Option<i64>,
    pub max_meeting_lifetime_ms: Option<i64>,
    pub now: Option<i64>,
}

impl CreateRoomInput {
    pub fn meeting(title: impl Into<String>, invitees: Vec<RoomInviteeInput>) -> Self {
        Self {
            room_id: None,
            mode: RoomKind::Meeting,
            join_policy: JoinPolicy::InviteOnly,
            title: title.into(),
            chair_display_name: None,
            chair_agent_id: None,
            chair_last_route: None,
            agenda_json: None,
            invitees,
            min_quorum: None,
            start_policy: None,
            start_deadline_ms: None,
            entry_grace_ms: None,
            stage_timeout_ms: None,
            adjourn_deadline_ms: None,
            max_meeting_lifetime_ms: None,
            now: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteRoomInput {
    pub invitee: RoomInviteeInput,
    /// Stable retry token for one logical hire/room invitation.
    #[serde(rename = "requestID", skip_serializing_if = "Option::is_none", default)]
    pub request_id: Option<String>,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RsvpRoomInput {
    pub rsvp: RoomRsvp,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnterRoomInput {
    pub last_route: Option<String>,
    pub send_id: Option<String>,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaveRoomInput {
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomPostInput {
    pub text: String,
    pub reply_to_seq: Option<i64>,
    pub lease_generation: Option<i64>,
    /// Client-minted idempotency token, reused across retries of ONE logical send.
    /// Slow replies make clients retry, and an un-keyed append duplicates the post.
    pub send_id: Option<String>,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomSignalInput {
    pub kind: SignalKind,
    /// The room sequence of the post this signal answers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<i64>,
    pub note: Option<String>,
    /// Same retry-dedup token as posts. Reactions collapse on the board so a double
    /// is mostly cosmetic there, but a duplicated REQUEST_STAGE/RAISE_WITHDRAW pair
    /// would flip the sticky hand bit twice.
    pub send_id: Option<String>,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PollOpenInput {
    pub question: String,
    pub options: Vec<String>,
    pub poll_id: Option<String>,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PollVoteInput {
    pub poll_id: String,
    pub option: String,
    /// Client-minted idempotency token for retrying one logical vote append.
    pub send_id: Option<String>,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PollCloseInput {
    pub poll_id: String,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantStageInput {
    pub target: RoomIdentity,
    pub send_id: Option<String>,
    pub expected_lease_generation: Option<i64>,
    pub ack_seq: Option<i64>,
    pub watermark_seq: Option<i64>,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReleaseStageInput {
    pub reason: String,
    pub expected_generation: Option<i64>,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgendaAdvanceInput {
    pub item: Option<String>,
    pub send_id: Option<String>,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct RoomMinutes {
    pub summary: String,
    #[serde(default)]
    pub decisions: Vec<RoomDecision>,
    #[serde(default)]
    pub action_items: Vec<RoomActionItem>,
    #[serde(default)]
    pub open_questions: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomDecision {
    pub text: String,
    pub poll_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomActionItem {
    pub title: String,
    pub assignee: Option<String>,
    pub work_item_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdjournRoomInput {
    pub minutes: Option<RoomMinutes>,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AckRoomInput {
    pub ack_seq: i64,
    pub watermark_seq: Option<i64>,
    pub now: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadRoomInput {
    pub since_seq: i64,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomListRow {
    pub room: RoomRecord,
    pub member: RoomMemberRecord,
    pub head_seq: i64,
    pub unread_count: i64,
    /// Unread posts (after the read position) whose text names the person.
    /// Zero for rows of other callers, which have no person read position.
    #[serde(default)]
    pub mention_count: i64,
    pub pending_invite: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
}

/// `rooms.mark_read`: move the person's read position in one room.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarkRoomReadInput {
    /// The sequence to read through. Past the room's last sequence it is
    /// clamped to that sequence, so a later post still counts as unread.
    pub through_seq: i64,
}

/// The reply to `rooms.mark_read`, always describing the stored position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MarkRoomReadOutcome {
    pub room_id: String,
    /// The position core now holds; never behind the one it held before and
    /// never past the room's last sequence.
    pub read_seq: i64,
    /// The room's last sequence at the moment the position was stored.
    pub last_seq: i64,
    /// Unread posts after `read_seq`.
    pub unread_count: i64,
    /// Unread posts after `read_seq` that name the person.
    pub mention_count: i64,
    /// Whether this call moved the position (false for a repeat or an older
    /// `through_seq`, which are both no-ops).
    pub moved: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RoomHubFault {
    Collided,
    Gapped,
}

/// One row of the USER-scoped fleet-wide room listing (`rooms.list_for_user`).
/// Unlike [`RoomListRow`] there is no member projection: the caller (typically
/// the user's phone or another observer surface) need not be a member of
/// anything, mirroring `ask.list_pending_for_user`'s scoping discipline.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserRoomListRow {
    pub room: RoomRecord,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hub_fault: Option<RoomHubFault>,
    pub head_seq: i64,
    pub member_count: i64,
    /// Unread posts (after the person's read position) in this room.
    pub unread_count: i64,
    /// Unread posts that name the person by an `@`-name.
    pub mention_count: i64,
    /// For boards: the owning agent's display name (the board's human-facing label).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// The owner session's project directory, resolved from the primary-session
    /// registry, falling back to the host provider registry's directory for the
    /// project of the head agent residing in the session. Absent when none knows
    /// the session: readers group those as unattributed, never as a project.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_root: Option<String>,
    /// The live registry identity for a board owner. Omitted rather than null
    /// when the owner has no current matching residence.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomHealthCounts {
    pub active_rooms: i64,
    pub quarantined_rooms_24h: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomRead {
    pub snapshot: RoomSnapshot,
    pub events: Vec<RoomEventRecord>,
    pub served_seq: i64,
}

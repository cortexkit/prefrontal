//! The rooms store trait (pure; SQLite implementation lives in prefrontal-core-store).

use super::types::{
    AckRoomInput, AdjournRoomInput, AgendaAdvanceInput, CreateRoomInput, EnterRoomInput,
    GrantStageInput, InviteRoomInput, LeaveRoomInput, MarkRoomReadOutcome, PollCloseInput,
    PollOpenInput, PollVoteInput, ReadRoomInput, ReleaseStageInput, RoomEventRecord,
    RoomHealthCounts, RoomIdentity, RoomListRow, RoomPostInput, RoomRead, RoomSignalInput,
    RoomSnapshot, RsvpRoomInput, UserRoomListRow,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoomStoreErrorCode {
    NotFound,
    AlreadyExists,
    Forbidden,
    InvalidState,
    Terminal,
    UnknownMember,
    PayloadTooLarge,
    RateLimited,
    StaleLease,
    DriverCapExceeded,
    Quarantined,
    InvalidRequest,
    Validation,
    Storage,
    PollAlreadyOpen,
    PollNotOpen,
    InvalidOption,
    WrongKind,
    SignalTargetNotPost,
    JoinPolicyDenied,
    TargetNotPresent,
    UnknownBlock,
    ChatLaneRetired,
    ItemNotFound,
    NotWaitedOn,
    NotAPeerWait,
    EtaBeyondCap,
    LaneEmptyingRefused,
    BoardUpdateSplitRequired,
    WaitFlowNotOwned,
    WaitHolderUnreachable,
}

impl RoomStoreErrorCode {
    pub fn as_str(self) -> &'static str {
        match self {
            RoomStoreErrorCode::NotFound => "not_found",
            RoomStoreErrorCode::AlreadyExists => "already_exists",
            RoomStoreErrorCode::Forbidden => "forbidden",
            RoomStoreErrorCode::InvalidState => "invalid_state",
            RoomStoreErrorCode::Terminal => "terminal",
            RoomStoreErrorCode::UnknownMember => "unknown_member",
            RoomStoreErrorCode::PayloadTooLarge => "payload_too_large",
            RoomStoreErrorCode::RateLimited => "rate_limited",
            RoomStoreErrorCode::StaleLease => "stale_lease",
            RoomStoreErrorCode::DriverCapExceeded => "driver_cap_exceeded",
            RoomStoreErrorCode::Quarantined => "quarantined",
            RoomStoreErrorCode::InvalidRequest => "invalid_request",
            RoomStoreErrorCode::Validation => "validation",
            RoomStoreErrorCode::Storage => "storage_error",
            RoomStoreErrorCode::PollAlreadyOpen => "poll_already_open",
            RoomStoreErrorCode::PollNotOpen => "poll_not_open",
            RoomStoreErrorCode::InvalidOption => "invalid_option",
            RoomStoreErrorCode::WrongKind => "wrong_kind",
            RoomStoreErrorCode::SignalTargetNotPost => "signal_target_not_post",
            RoomStoreErrorCode::JoinPolicyDenied => "join_policy_denied",
            RoomStoreErrorCode::TargetNotPresent => "target_not_present",
            RoomStoreErrorCode::UnknownBlock => "unknown_block",
            RoomStoreErrorCode::ChatLaneRetired => "chat_lane_retired",
            RoomStoreErrorCode::ItemNotFound => "item_not_found",
            RoomStoreErrorCode::NotWaitedOn => "not_waited_on",
            RoomStoreErrorCode::NotAPeerWait => "not_a_peer_wait",
            RoomStoreErrorCode::EtaBeyondCap => "eta_beyond_cap",
            RoomStoreErrorCode::LaneEmptyingRefused => "lane_emptying_refused",
            RoomStoreErrorCode::BoardUpdateSplitRequired => "board_update_split_required",
            RoomStoreErrorCode::WaitFlowNotOwned => "board_wait_flow_not_owned",
            RoomStoreErrorCode::WaitHolderUnreachable => "board_wait_holder_unreachable",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantStageOutcome {
    pub target: RoomIdentity,
    pub generation: i64,
    pub grant_seq: i64,
    pub deduped: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RoomMutationOutcome {
    pub snapshot: RoomSnapshot,
    pub events: Vec<RoomEventRecord>,
    pub grant: Option<GrantStageOutcome>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RoomMutationError {
    pub error: RoomStoreError,
    /// Lifecycle events can be committed by the deadline driver before the user
    /// operation is rejected. Callers must deliver these events even though the
    /// operation returns the original error.
    pub committed: Option<RoomMutationOutcome>,
}

pub type RoomMutationResult = Result<RoomMutationOutcome, RoomMutationError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomStoreError {
    pub code: RoomStoreErrorCode,
    pub message: String,
    pub retry_after_ms: Option<i64>,
    pub detail: Option<serde_json::Value>,
}

impl RoomStoreError {
    pub fn new(code: RoomStoreErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retry_after_ms: None,
            detail: None,
        }
    }

    pub fn rate_limited(message: impl Into<String>, retry_after_ms: i64) -> Self {
        Self {
            code: RoomStoreErrorCode::RateLimited,
            message: message.into(),
            retry_after_ms: Some(retry_after_ms),
            detail: None,
        }
    }

    pub fn with_detail(mut self, detail: serde_json::Value) -> Self {
        self.detail = Some(detail);
        self
    }
}

impl std::fmt::Display for RoomStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.retry_after_ms {
            Some(retry) => write!(
                f,
                "rooms store [{}]: {} (retry_after_ms={})",
                self.code.as_str(),
                self.message,
                retry
            ),
            None => write!(f, "rooms store [{}]: {}", self.code.as_str(), self.message),
        }
    }
}

impl std::error::Error for RoomStoreError {}

pub type RoomStoreResult<T> = Result<T, RoomStoreError>;

pub trait RoomStore {
    fn create_room(
        &self,
        chair: &RoomIdentity,
        input: &CreateRoomInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn invite(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &InviteRoomInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn rsvp(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RsvpRoomInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn enter(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &EnterRoomInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn leave(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &LeaveRoomInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn post(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomPostInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn signal(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomSignalInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn poll_open(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollOpenInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn poll_vote(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollVoteInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn poll_close(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollCloseInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn grant_stage(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &GrantStageInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn release_stage(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &ReleaseStageInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn agenda_advance(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AgendaAdvanceInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn adjourn(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AdjournRoomInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn ack(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AckRoomInput,
    ) -> RoomStoreResult<RoomSnapshot>;
    fn read(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &ReadRoomInput,
    ) -> RoomStoreResult<RoomRead>;
    /// Read a room for an observer without requiring membership or advancing a
    /// member-local delivery cursor.
    fn read_for_user(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &ReadRoomInput,
    ) -> RoomStoreResult<RoomRead>;
    fn get_room(&self, room_id: &str) -> RoomStoreResult<Option<RoomSnapshot>>;
    fn list_rooms_for_member(&self, caller: &RoomIdentity) -> RoomStoreResult<Vec<RoomListRow>> {
        self.list_rooms_for_member_kind(caller, None)
    }
    /// Fleet-wide, USER-scoped room listing: every room regardless of the
    /// caller's membership (observer surfaces such as the user's phone; access
    /// control lives at the federation expose layer, not here). `kind: None`
    /// mirrors `list_rooms_for_member`'s convention of excluding boards.
    fn list_rooms_for_user(
        &self,
        kind: Option<super::types::RoomKind>,
    ) -> RoomStoreResult<Vec<UserRoomListRow>>;
    fn list_rooms_for_member_kind(
        &self,
        caller: &RoomIdentity,
        kind: Option<super::types::RoomKind>,
    ) -> RoomStoreResult<Vec<RoomListRow>>;
    fn list_room_events(&self, room_id: &str) -> RoomStoreResult<Vec<RoomEventRecord>>;
    fn room_event(&self, room_id: &str, seq: i64) -> RoomStoreResult<Option<RoomEventRecord>>;
    /// Move the person's read position forward (never backward, clamped to the
    /// room's last sequence); a no-op reports `moved: false` instead of failing.
    fn mark_room_read(
        &self,
        room_id: &str,
        through_seq: i64,
    ) -> RoomStoreResult<MarkRoomReadOutcome>;
    /// Latest post at or before a wake watermark, using the room/kind/sequence index.
    fn latest_room_post_before(
        &self,
        room_id: &str,
        through: i64,
    ) -> RoomStoreResult<Option<RoomEventRecord>>;
    fn refresh_room_member_route(
        &self,
        caller: &RoomIdentity,
        room_id: Option<&str>,
        last_route: &str,
        now: i64,
    ) -> RoomStoreResult<usize>;
    fn rooms_with_due_deadlines(&self, now: i64) -> RoomStoreResult<Vec<String>>;
    fn room_health_counts(&self, now: i64) -> RoomStoreResult<RoomHealthCounts>;
    fn apply_due_room_transitions(&self, room_id: &str, now: i64) -> RoomStoreResult<RoomSnapshot>;
}

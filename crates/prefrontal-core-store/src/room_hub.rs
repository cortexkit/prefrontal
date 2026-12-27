//! Shared room message records and the durable hub inbox and outbox.

pub(crate) mod inbox;
mod incidents;
mod link;
pub(crate) mod notices;
pub(crate) mod numbering;
pub(crate) mod outbox;
pub(crate) mod pending;
pub(crate) mod repair;
pub(crate) mod request_retention;
pub(crate) mod reseed;
pub(crate) mod wakes;

use prefrontal_core::rooms::{
    framed_room_effect_id, AdjournRoomInput, AgendaAdvanceInput, BoardLane, CreateRoomInput,
    EnterRoomInput, GrantStageInput, InviteRoomInput, JoinPolicy, PollCloseInput, PollOpenInput,
    PollVoteInput, ReleaseStageInput, RoomEventRecord, RoomIdentity, RoomMemberRole, RoomPostInput,
    RoomRecord, RoomRsvp, RoomSignalInput, RoomState, RsvpRoomInput,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{OperatorRoomCaller, RoomMemberTarget};

pub use inbox::{HubIntake, HubQueuedDelivery, HubRoomDelivery, HubRoomOpen};
pub(crate) use link::RoomHubLink;
pub use link::ROOM_HUB_LINK_INPUT;
pub use numbering::{NumberDifference, SharedRoomNumbering, UnnumberedEvents};
pub use outbox::{HubOutboxEntry, HubPublishAdmission};
pub use pending::{
    AutoRsvpStep, HubWriteReply, HubWriteState, RoomPendingCreate, RoomPendingWrite,
    RoomPostAdmission,
};
pub use repair::{HubRepairDisposition, HubRepairError, HubRoomRepairJob, HubUnknownWrite};
pub(crate) use reseed::current_hub_id;
pub use reseed::publish::HubReseedProgress;
pub use wakes::{HubWakeMemberships, HubWakeResidence, HubWakeScan};

/// Change-feed input for edits to a room's hub mode or membership identity.
pub const WAKE_TENURE_INPUT: &str = "room_hub_tenure_input";

#[derive(Clone, Copy)]
pub enum RoomHubPass {
    Publisher,
    InboxRetry,
    Repair,
    WakeResolution,
    PushRecovery,
    BoardProposals,
    PostFanout,
}

impl RoomHubPass {
    pub(crate) const ALL: [Self; 7] = [
        Self::Publisher,
        Self::InboxRetry,
        Self::Repair,
        Self::WakeResolution,
        Self::PushRecovery,
        Self::BoardProposals,
        Self::PostFanout,
    ];

    pub fn input_tables(self) -> &'static [&'static str] {
        match self {
            // Hub outbox inserts share a transaction with a pending or reseed
            // progress row. Watching those avoids wakes for unrelated bus traffic.
            Self::Publisher => &[
                "room_hub_pending",
                "room_hub_switch",
                "room_hub_reseed",
                "room_hub_repair",
                "rooms",
                "room_members",
                "entorhinal_residence",
            ],
            Self::InboxRetry => &["room_hub_queue"],
            Self::Repair => &["room_hub_repair", "room_hub_queue"],
            Self::WakeResolution => &[
                "room_hub_recipient",
                WAKE_TENURE_INPUT,
                "entorhinal_residence",
            ],
            Self::PushRecovery => &["room_hub_push_intent"],
            Self::BoardProposals => &["room_board_post_pending"],
            Self::PostFanout => &["room_post_fanout"],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HubRoomClass {
    History,
    Post,
    State,
    Read,
}

/// Opening fails if any of these clear fields changed after sealing. The
/// publisher retries sealing if the returned epoch differs from the one it sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HubRoomClear {
    pub event_id: String,
    pub room_id: String,
    pub epoch: u32,
    pub class: HubRoomClass,
    pub prev: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub n: Option<i64>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HubRoomRecord {
    pub event_id: String,
    pub room_id: String,
    pub origin_box: String,
    pub created_at: i64,
    pub payload: HubRoomPayload,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reseed: Option<HubRoomReseed>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HubRoomReseed {
    Snapshot {
        hub_id: String,
        previous_hub_id: String,
        previous_through: u64,
    },
    History {
        ordinal: i64,
        event_id: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        inert: bool,
    },
    CarriedPost {
        previous_hub_id: String,
        event_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reply_event_id: Option<String>,
    },
    OmittedState {
        count: usize,
        differences: Vec<String>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HubRoomPayload {
    History {
        event: RoomEventRecord,
        author_agent_id: Option<String>,
    },
    Post {
        author: RoomIdentity,
        author_agent_id: Option<String>,
        input: RoomPostInput,
        operator: Option<OperatorRoomCaller>,
        urgent: bool,
        deliver: Option<String>,
        lane: Option<BoardLane>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        verified: Vec<prefrontal_core::attestation::VerifiedWords>,
        /// Set when an approved flow wrote the post as its agent. A build
        /// without this member reads the record as an ordinary post.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        via_flow: Option<HubFlowPost>,
        /// The event that `input.reply_to_seq` names on the author's computer.
        /// The number can belong to another event elsewhere.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reply_event_id: Option<String>,
        /// Whether the computer that wrote the post alerts the person's phones about
        /// it. Otherwise the computer that created the room does.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        writer_sends_alerts: bool,
    },
    State {
        command: Box<HubRoomCommand>,
    },
    Read {
        n: i64,
        /// The event that has the number `n` on the author's computer.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event_id: Option<String>,
    },
}

/// The flow behind a post, and the agents it was allowed to mention. The
/// mentions were checked when the post was admitted; the text adds none.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubFlowPost {
    pub flow_id: String,
    pub version: i64,
    pub mentions: Vec<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum HubRoomCommand {
    Create {
        chair: RoomIdentity,
        input: CreateRoomInput,
        operator: Option<OperatorRoomCaller>,
    },
    Adjourn {
        chair: RoomIdentity,
        input: AdjournRoomInput,
    },
    Remove {
        target: RoomMemberTarget,
        operator: OperatorRoomCaller,
    },
    Role {
        member: RoomIdentity,
        previous: RoomMemberRole,
        role: RoomMemberRole,
    },
    Policy {
        policy: JoinPolicy,
    },
    Leave {
        caller: RoomIdentity,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        operator: Option<OperatorRoomCaller>,
    },
    Invite {
        caller: RoomIdentity,
        input: InviteRoomInput,
        operator: Option<OperatorRoomCaller>,
    },
    Enter {
        caller: RoomIdentity,
        input: EnterRoomInput,
    },
    Join {
        caller: RoomIdentity,
        agent_id: Option<String>,
        input: EnterRoomInput,
        operator: Option<OperatorRoomCaller>,
    },
    Rsvp {
        caller: RoomIdentity,
        input: RsvpRoomInput,
    },
    Seat {
        from: RoomIdentity,
        to: RoomIdentity,
        agent_id: String,
        promote: bool,
    },
    Deadline {
        observed: HubDriverPrecondition,
    },
    OperatorAdjourn {
        input: AdjournRoomInput,
        operator: OperatorRoomCaller,
    },
    Signal {
        caller: RoomIdentity,
        input: RoomSignalInput,
        operator: Option<OperatorRoomCaller>,
        /// The event that `input.seq` names on the author's computer.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event_id: Option<String>,
    },
    PollOpen {
        caller: RoomIdentity,
        input: PollOpenInput,
    },
    PollVote {
        caller: RoomIdentity,
        input: PollVoteInput,
    },
    PollClose {
        caller: RoomIdentity,
        input: PollCloseInput,
    },
    GrantStage {
        caller: RoomIdentity,
        input: GrantStageInput,
    },
    ReleaseStage {
        caller: RoomIdentity,
        input: ReleaseStageInput,
    },
    AgendaAdvance {
        caller: RoomIdentity,
        input: AgendaAdvanceInput,
    },
    Seed {
        snapshot: Box<HubRoomSnapshot>,
    },
    Switched {
        snapshot: Box<HubRoomSnapshot>,
    },
}

impl HubRoomCommand {
    /// A signal as its writer asks for it. Admission adds the target's event id.
    pub fn signal(
        caller: &RoomIdentity,
        input: &RoomSignalInput,
        operator: Option<&OperatorRoomCaller>,
    ) -> Self {
        Self::Signal {
            caller: caller.clone(),
            input: input.clone(),
            operator: operator.cloned(),
            event_id: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubDriverPrecondition {
    pub state: RoomState,
    pub stage_holder: Option<RoomIdentity>,
    pub stage_grant: Option<i64>,
    pub agenda_position: i64,
    pub deadline: i64,
    pub transition: String,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct HubRoomSnapshot {
    pub room: RoomRecord,
    pub members: Vec<HubRoomMember>,
    pub head: i64,
    pub operator_read: i64,
}

/// Shared seat data only. Delivery cursors belong to the receiving store.
#[derive(Clone, Serialize, Deserialize)]
pub struct HubRoomMember {
    pub identity: RoomIdentity,
    pub agent_id: Option<String>,
    pub display_name: Option<String>,
    pub role: RoomMemberRole,
    pub rsvp: RoomRsvp,
    pub last_route: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

impl HubRoomRecord {
    pub(crate) fn history_ordinal(&self) -> Option<i64> {
        if let Some(HubRoomReseed::History { ordinal, .. }) = self.reseed {
            return Some(ordinal);
        }
        history_ordinal(&self.room_id, &self.origin_box, &self.event_id)
    }

    pub(crate) fn history_event_id(&self) -> &str {
        if let Some(HubRoomReseed::History { event_id, .. }) = &self.reseed {
            return event_id;
        }
        &self.event_id
    }

    pub fn clear(&self, epoch: u32, prev: u64) -> HubRoomClear {
        let (class, n) = match &self.payload {
            HubRoomPayload::History { event, .. } => (HubRoomClass::History, Some(event.seq)),
            HubRoomPayload::Post { .. } => (HubRoomClass::Post, None),
            HubRoomPayload::State { .. } => (HubRoomClass::State, None),
            HubRoomPayload::Read { .. } => (HubRoomClass::Read, None),
        };
        HubRoomClear {
            event_id: self.event_id.clone(),
            room_id: self.room_id.clone(),
            epoch,
            class,
            prev,
            n,
        }
    }

    pub fn matches_clear(&self, clear: &HubRoomClear) -> bool {
        clear.epoch != 0
            && !clear.event_id.is_empty()
            && !clear.room_id.is_empty()
            && !self.origin_box.is_empty()
            && self.clear(clear.epoch, clear.prev) == *clear
            && reseed::valid_metadata(self)
            && match &self.payload {
                HubRoomPayload::History { event, .. } => {
                    event.room_id == clear.room_id
                        && event.seq > 0
                        && event.created_at == self.created_at
                }
                HubRoomPayload::Read { n, .. } => *n >= 0,
                _ => true,
            }
    }

    pub fn claims_subject(&self) -> bool {
        matches!(
            &self.payload,
            HubRoomPayload::State { command }
                if matches!(command.as_ref(), HubRoomCommand::Create { .. } | HubRoomCommand::Seed { .. })
        )
    }
}

pub fn hub_room_subject(room_id: &str) -> rusqlite::Result<String> {
    let token = crate::bus_outbox::subject_token_value("room", room_id)?;
    Ok(format!("ck.fleet.room.{token}"))
}

pub fn hub_room_message_id(event_id: &str) -> String {
    format!("{:x}", Sha256::digest(event_id.as_bytes()))
}

pub fn hub_room_event_id(
    room_id: &str,
    origin_box: &str,
    namespace: &str,
    counter: &str,
) -> String {
    framed_room_effect_id("ev", &[room_id, origin_box, namespace, counter])
}

/// The computer that wrote the post with this stored event id.
///
/// The id is read because `room_events` has no column for the computer, and a
/// column filled from a record's `origin_box` would be wrong after a hub was
/// replaced: the computer that seeds the new hub sends everyone's posts again
/// under its own `origin_box`, while each post keeps its event id.
///
/// Only an id that is exactly what a live write mints names its writer, either
/// by itself or inside the id of a post that was carried over to a new hub. An
/// id of copied history (`h`) names the computer that did the copying.
pub(crate) fn event_writer_box<'a>(room_id: &str, event_id: &'a str) -> Option<&'a str> {
    let mut event_id = event_id;
    loop {
        match event_id_components(event_id)?[..] {
            [_, origin_box, "l", counter] => {
                let counted = counter
                    .parse::<i64>()
                    .is_ok_and(|n| n > 0 && n.to_string() == counter);
                let live = counted
                    && is_box_id(origin_box)
                    && event_id == hub_room_event_id(room_id, origin_box, "l", counter);
                return live.then_some(origin_box);
            }
            [_, hub_id, "carry", original]
                if reseed::valid_hub_id(hub_id)
                    && event_id == reseed::carried_id(room_id, hub_id, original) =>
            {
                event_id = original;
            }
            _ => return None,
        }
    }
}

/// The components `framed_room_effect_id` joined into an `ev` id.
fn event_id_components(event_id: &str) -> Option<Vec<&str>> {
    let mut rest = event_id.strip_prefix("ev")?;
    let mut components = Vec::new();
    while !rest.is_empty() {
        let (length, tail) = rest.strip_prefix(':')?.split_once(':')?;
        let (component, after) = tail.split_at_checked(length.parse().ok()?)?;
        components.push(component);
        rest = after;
    }
    Some(components)
}

/// The daemon's id of a computer: 32 lowercase hex digits.
pub(crate) fn is_box_id(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(crate) fn history_ordinal(room_id: &str, origin_box: &str, event_id: &str) -> Option<i64> {
    let (_, counter) = event_id.rsplit_once(':')?;
    let ordinal: i64 = counter.parse().ok()?;
    // Check the complete framed ID, not just the numeric suffix.
    (ordinal > 0 && event_id == hub_room_event_id(room_id, origin_box, "h", &ordinal.to_string()))
        .then_some(ordinal)
}

#[cfg(test)]
#[path = "room_hub/event_writer_tests.rs"]
mod event_writer_tests;

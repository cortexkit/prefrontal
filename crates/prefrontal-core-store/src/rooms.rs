//! The `rooms` domain's SQLite implementation over the shared `AlfonsoCoreStore`
//! handle. The deadline driver runs inside the same transaction as every mutating
//! room method so an expired deadline is applied before the caller's operation can
//! validate against stale state.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use icu_normalizer::ComposingNormalizer;
use prefrontal_core::ask::types::{AskRecipientKind, AskRequest, RecordAskInput};
use prefrontal_core::consult::types::ConsultPhase;
use prefrontal_core::rooms::folds::{
    fold_board, fold_lease_generation, fold_open_poll, fold_raise_queue, fold_stage_holder,
};
use prefrontal_core::rooms::store::{
    GrantStageOutcome, RoomMutationError, RoomMutationOutcome, RoomMutationResult, RoomStore,
    RoomStoreError, RoomStoreErrorCode,
};
use prefrontal_core::rooms::types::*;
use prefrontal_core::work_graph::types::{WorkItemRecord, WorkItemStatus};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::room_residence_identity::{address_key, seat_key, set_seat_agent};
use crate::slow_room_write::{self, step, Step};
#[cfg(any(test, feature = "test-support"))]
use crate::BoardLiveSetCleanupReport;
use crate::{mint_id, now_ms, AlfonsoCoreStore};

#[path = "rooms_flow_wait.rs"]
pub(crate) mod flow_wait;

#[path = "rooms_flow_post.rs"]
pub(crate) mod flow_post;

mod app_reads;
pub(crate) mod board_agent_read;
mod board_owner;
pub mod fleet_waits;
#[path = "rooms/leave_presence.rs"]
mod leave_presence;
#[path = "room_person_mentions.rs"]
mod person_mentions;
#[path = "room_post_fanout.rs"]
pub(crate) mod post_fanout;
pub use board_agent_read::{
    AgentBoardHealth, AgentBoardState, AgentBoardStateReply, BoardNoticeWaiters,
};
pub(crate) use leave_presence::departed_room_agents;
use leave_presence::{departed_agents, fold_latest_member_presence, require_leaving_member};
pub(crate) mod board_receipts;
mod flow_refusals;
mod lane_ref;
use board_receipts::stored_request_fingerprint;
mod board_update_input;
pub use board_update_input::check_board_update_counts;
use board_update_input::{
    decode_board_update_operation, strip_board_item_output_fields, validate_lane_input,
    LaneItemAddInput, LaneItemPatchInput, LaneReplaceInput,
};
mod checkpoint;
mod listing;
mod unread_posts;
use unread_posts::UnreadPosts;
pub(crate) mod on_user_waits;
pub(crate) mod presence_read;
use presence_read::load_presence_events;
pub(crate) mod wait_reads;
pub(crate) use app_reads::room_permissions_in;
#[cfg(any(test, feature = "test-support"))]
pub use app_reads::AppRoomPostsRead;
use app_reads::{decode_room_hub_fault, require_observer_room, ROOM_HUB_FAULT_SQL};
pub use app_reads::{
    room_list_rows_listed, AppRoomPost, AppRoomPostsSnapshot, AppRoomRead, RoomListWatchRow,
};
#[cfg(any(test, feature = "test-support"))]
pub(crate) use listing::list_rooms_for_user_sql;
#[cfg(test)]
pub(crate) use listing::room_list_counters;
pub(crate) use listing::{
    list_rooms_for_user_in, list_rooms_from_attribution_in, room_list_fingerprints_in,
    room_member_digests_in, ListedRoom, RoomListAttribution,
};

#[path = "rooms_board_eta.rs"]
mod board_eta;
#[cfg(test)]
use board_eta::board_eta_from_wait;
#[cfg(any(test, feature = "test-support"))]
use board_eta::board_item_eta;
use board_eta::{board_eta_cap_note, eta_from_wait, BoardEtaNotes};

#[cfg(test)]
#[path = "rooms_board_read_tests.rs"]
mod board_read_tests;

mod snapshot_assembly;
#[cfg(test)]
#[path = "rooms_snapshot_cache_tests.rs"]
mod snapshot_cache_tests;
mod snapshot_tail;

#[cfg(test)]
#[path = "rooms_read_window_tests.rs"]
mod read_window_tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FlowBoardRefusalDefinition {
    code: &'static str,
    message: &'static str,
    carries_detail: bool,
}

const FLOW_BOARD_REFUSAL_CODES: &[FlowBoardRefusalDefinition] = &[
    FlowBoardRefusalDefinition {
        code: "notice_requires_agent_flow",
        message: "Only a flow whose audience is an agent can send notices to the user.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "notice_grant_invalid",
        message: "This flow's notice sink is malformed, so it can't send notices. Reinstall the flow with one notice sink whose severity_max is info or attention.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "notice_urgent_refused",
        message: "Flows can't send urgent notices. Send it as attention, or have the agent decide whether to send it as urgent with notify.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "notice.not_found",
        message: "No notice from this flow has that key, or it has expired.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "notice.title_invalid",
        message: "title must be one line of 1 to 120 characters.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "notice.body_too_long",
        message: "body must be text of at most 2,000 characters.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "notice.severity_invalid",
        message: "severity must be info or attention.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "notice.key_invalid",
        message: "key must be 1 to 128 characters of letters, digits, '.', '_', ':' and '-'.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "notice.attachment_invalid",
        message: "Flow notices can't carry attachments.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "room_mention_not_granted",
        message: "The mention is not approved or is not a current room member.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "room_all_mention_refused",
        message: "Flow posts cannot mention all members.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "room_post_requires_agent_flow",
        message: "Room posts require a flow with one agent audience.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "room_author_not_member",
        message: "The flow's agent is not a current room member.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "room_not_found",
        message: "The room does not exist.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "room_closed",
        message: "The room is closed.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "text_invalid",
        message: "Text must be 1 to 2000 UTF-8 bytes without controls except newline.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "receipt_mismatch",
        message: "This receipt key was already used for a different request.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "room_post_rate_limited",
        message: "This flow's room posts are rate limited.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_wait_not_granted",
        message: "This flow has no approved wait sink or install owner.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_instance_expired",
        message: "This flow instance has expired.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "board_read_target_not_granted",
        message: "This flow has no grant to read that agent's board.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_board_target_not_granted",
        message: "This flow has no grant to change that agent's board.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_flow_not_installed",
        message: "This flow version is not installed or its approval was revoked.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_flow_hash_mismatch",
        message: "The requested code does not match the approved flow version.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_input_conflict",
        message: "This receipt key was already used for a different request.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_board_lane_cap",
        message: "The flow cannot create another board lane because the lane limit was reached.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_board_item_cap",
        message: "The flow cannot add another board item because the item limit was reached.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_board_text_cap",
        message: "The board text exceeds the allowed length.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_board_item_not_owned",
        message: "This flow can change only board items it created.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_board_lane_missing",
        message: "The flow's board lane does not exist.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_board_wait_invalid",
        message: "The board wait is invalid",
        carries_detail: true,
    },
    FlowBoardRefusalDefinition {
        code: "sink_item_invalid",
        message: "Board item text must not be empty or contain control characters.",
        carries_detail: false,
    },
    FlowBoardRefusalDefinition {
        code: "sink_audience_check_required",
        message: "A live audience check is required before reading boards.",
        carries_detail: false,
    },
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlowBoardStoreError {
    Refusal {
        code: &'static str,
        detail: Option<String>,
    },
    Storage(crate::CoreStoreError),
}

impl FlowBoardStoreError {
    pub fn refusal(code: &'static str) -> Self {
        Self::Refusal { code, detail: None }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::Refusal { code, .. } => code,
            Self::Storage(_) => "sink_store_failed",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::Refusal { code, detail } => flow_refusals::definitions()
                .find(|definition| definition.code == *code)
                .map(|definition| {
                    if definition.carries_detail {
                        flow_refusals::detail_message(definition.message, detail.as_deref())
                    } else {
                        definition.message.to_owned()
                    }
                })
                .unwrap_or_else(|| "The board operation was refused.".into()),
            Self::Storage(_) => {
                "The board operation could not be completed because of a storage error.".into()
            }
        }
    }
}

fn classify_flow_board_error(error: rusqlite::Error) -> FlowBoardStoreError {
    let rusqlite::Error::InvalidParameterName(payload) = error else {
        return FlowBoardStoreError::Storage(crate::CoreStoreError::new(error.to_string()));
    };
    let refusal = flow_refusals::definitions().find_map(|definition| {
        if payload == definition.code {
            Some((definition.code, None))
        } else {
            payload
                .strip_prefix(definition.code)
                .and_then(|suffix| suffix.strip_prefix(": "))
                .map(|detail| (definition.code, Some(detail.to_owned())))
        }
    });
    match refusal {
        Some((code, detail)) => FlowBoardStoreError::Refusal { code, detail },
        None => FlowBoardStoreError::Storage(crate::CoreStoreError::new(format!(
            "Invalid parameter name: {payload}"
        ))),
    }
}

mod invite_authorization;
use invite_authorization::{check_local_probe_room_membership, ensure_controller, insert_member};
pub(crate) mod errors;
pub(crate) mod hub_apply;
mod hub_driver;
pub(crate) mod hub_invites;
mod hub_push;
pub(crate) mod hub_writes;
mod lifecycle_wakes;
mod operator_calls;
mod post_mutation;
mod seat_lookup;
mod state_mutations;
use errors::*;
use lifecycle_wakes::{holds_room_chair, insert_lifecycle_wake_intents};
pub use operator_calls::OperatorRoomMutationAction;
use snapshot_assembly::{
    project_pending_seats, same_snapshot_identities, snapshot, snapshot_from_records,
    snapshot_from_records_with_presence, snapshot_with_stored_membership,
};

pub fn operator_identity() -> RoomIdentity {
    RoomIdentity::new("ck-operator", "operator")
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct OperatorRoomCaller {
    pub display_name: String,
    pub device: RoomIdentity,
}

pub struct RoomPermissions {
    pub can_post: bool,
    pub can_ack: bool,
}

/// The member an operator removal names: a registry agent by its stable id, or
/// a room identity. The identity form exists so a request naming the operator
/// itself gets its own refusal instead of a generic not-a-member reply.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RoomMemberTarget {
    AgentId(String),
    Identity(RoomIdentity),
}

impl RoomMemberTarget {
    fn fingerprint_value(&self) -> serde_json::Value {
        match self {
            Self::AgentId(agent_id) => json!({ "agentId": agent_id }),
            Self::Identity(identity) => json!({ "identity": target_json(identity) }),
        }
    }
}

pub struct RemoveRoomMemberInput {
    pub target: RoomMemberTarget,
    /// Client retry token: a repeat with the same token and target returns the
    /// room as it is, without a second removal event.
    pub send_id: Option<String>,
    pub now: Option<i64>,
}

/// The `reason` a removal's leave event carries, so readers can tell an
/// operator removal from a member leaving on its own.
pub const REMOVED_BY_OPERATOR_REASON: &str = "removed_by_operator";

#[derive(Clone, Copy)]
enum OperatorRoomAction {
    Post,
    Ack,
}

fn authorize_operator_participation(
    conn: &Connection,
    room: &RoomRecord,
    action: OperatorRoomAction,
) -> rusqlite::Result<()> {
    if room.mode == RoomKind::Board {
        return sql_bail(
            RoomStoreErrorCode::WrongKind,
            "board rooms accept mutations only through board operations",
        );
    }
    let caller = operator_identity();
    if room.mode != RoomKind::Channel {
        let member = require_member(conn, &room.room_id, &caller)?;
        if !member.role.can_post_without_stage() {
            let events = load_control_events(conn, &room.room_id)?;
            let stage = fold_stage_holder(&events);
            if !stage.as_ref().is_some_and(|stage| stage.holder == caller) {
                return sql_bail(
                    RoomStoreErrorCode::Forbidden,
                    "operator does not hold stage",
                );
            }
        }
    }
    // Adjourned or cancelled channels remain readable. Acknowledgement must
    // still clear their unread history; only posting and signalling require Active.
    if room.mode == RoomKind::Channel && matches!(action, OperatorRoomAction::Ack) {
        return Ok(());
    }
    ensure_room_active_for_post(room)
}

fn prepare_operator_member(
    conn: &Connection,
    room: &RoomRecord,
    operator: &OperatorRoomCaller,
    now: i64,
) -> rusqlite::Result<()> {
    let caller = operator_identity();
    if room.mode == RoomKind::Channel {
        if load_member(conn, &room.room_id, &caller)?.is_none() {
            insert_member(
                conn,
                &room.room_id,
                &RoomInviteeInput {
                    identity: caller.clone(),
                    agent_id: None,
                    display_name: Some(operator.display_name.clone()),
                    role: RoomMemberRole::Human,
                    last_route: None,
                },
                RoomRsvp::Accepted,
                now,
            )?;
            if room.state == RoomState::Active && !hub_apply::is_replaying() {
                append_event(
                    conn,
                    &room.room_id,
                    RoomEventKind::Joined,
                    RoomEventAuthor::member(&caller),
                    json!({"operatorDevice": operator.device}),
                    now,
                )?;
            }
        }
        if room.state == RoomState::Active
            && !hub_apply::is_replaying()
            && !identity_is_present(
                conn,
                &room.room_id,
                &load_presence_events(conn, &room.room_id)?,
                &caller,
            )?
        {
            append_event(
                conn,
                &room.room_id,
                RoomEventKind::Enter,
                RoomEventAuthor::member(&caller),
                json!({"operatorDevice": operator.device}),
                now,
            )?;
        }
    }
    // Other room kinds retain their membership, RSVP and stage rules.
    let member = require_member(conn, &room.room_id, &caller)?;
    conn.execute(
        "UPDATE room_members SET display_name = ?2, updated_at = ?3
          WHERE room_id = ?1 AND member_key = ?4",
        params![
            room.room_id,
            operator.display_name,
            now,
            stored_seat_key(conn, &member)?
        ],
    )?;
    Ok(())
}

fn audit_operator_call(
    conn: &Connection,
    room_id: &str,
    operation: &str,
    operator: &OperatorRoomCaller,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO room_operator_audit (room_id, operation, device_harness, device_session_id, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![room_id, operation, operator.device.harness, operator.device.session_id, now],
    )?;
    Ok(())
}
const DRIVER_TRANSITION_CAP: usize = 8;

// Refusals for an operator removal. Each is a `forbidden` room error; the text
// says which rule refused.
const REMOVE_CHAIR_REFUSAL: &str = "The chair can't be removed from the room.";
const REMOVE_SELF_REFUSAL: &str = "You can't remove yourself from a room from the app.";
pub const REMOVE_PERSON_REFUSAL: &str =
    "Only agents can be removed from a room from the app. Name the agent.";

const OPERATOR_ALREADY_INVITED: &str = "This agent is already a member of the room.";
const OPERATOR_ALREADY_LEFT: &str = "You have already left this room.";

/// Drop undelivered wakes and inbox items that would still notify a removed
/// agent about this room. Inbox items would otherwise stay pending: a claim refuses one whose member
/// is gone (the fold's currentness check), but a refused item is not a clean
/// removal, and the member may rejoin the room later.
fn drop_member_room_wakes(
    conn: &Connection,
    room_id: &str,
    agent_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM wake_fire WHERE agent_id = ?2 AND source_kind = 'room_post'
            AND source_key = ?1 AND delivered_at IS NULL",
        params![room_id, agent_id],
    )?;
    // Both room families record the room and recipient in their `room_fold`
    // source, so this finds the post folds and the lifecycle notices alike.
    // Retiring (rather than deleting) keeps the receipts and attempt members
    // that reference an item, as every other dropped notice does.
    conn.execute(
        "UPDATE inbox_item SET state = 'retired', retired_reason = 'obsolete', terminal_at_ms = ?3
         WHERE target_kind = 'head' AND target_id = ?2 AND state = 'pending'
            AND json_extract(source_json, '$.room_fold.room_id') = ?1
            AND json_extract(source_json, '$.room_fold.agent_id') = ?2",
        params![room_id, agent_id, now],
    )?;
    Ok(())
}
const SIGNAL_RATE_LIMIT_MS: i64 = 5_000;
const POLL_VOTE_RATE_LIMIT_MS: i64 = 5_000;
const CHANNEL_POST_RATE_LIMIT_MS: i64 = 2_000;

/// Returns how many milliseconds the caller must still wait before repeating a
/// rate-limited action last taken at `last_at`, or `None` when it may act now.
///
/// A wall clock that stepped backward makes `now` earlier than `last_at`. That
/// negative elapsed time is treated as zero, so the caller is still refused but
/// is never told to wait longer than `limit_ms`.
fn rate_limit_retry_after(limit_ms: i64, last_at: i64, now: i64) -> Option<i64> {
    let elapsed = now.saturating_sub(last_at).max(0);
    let retry_after = limit_ms - elapsed;
    (retry_after > 0).then_some(retry_after)
}
const DEFAULT_READ_LIMIT: i64 = 2_000;

const ROOM_SNAPSHOT_CACHE_CAPACITY: usize = 256;
const ROOM_ERR_PREFIX: &str = "__rooms_error__";
const MAX_DEADLINE_OVERRIDE_MS: i64 = 7 * 24 * 60 * 60_000;
use crate::work_graph::WORK_LANE_RECENCY_COUNT;
const ARTIFACT_LIVE_CAP: i64 = 10;
// Board text caps enforce about 40 percent above the lengths the prompt asks for
// (title 40 -> 56, lane/status post 100 -> 140, item 120 -> 160).
// A follow-up can be longer (300 -> 600) to keep the details of the next step together.
// The prompt figure is the target an agent
// writes toward; the enforced figure is the line that catches a pasted
// paragraph. A text that misses the prompt figure usually misses it by a few
// characters, and each refusal costs a blind retry of the whole batch. The
// gap is deliberate and stays out of the prompt: a stated 140 would be
// written toward and then overrun in turn.
const STATUS_TEXT_MAX_BYTES: usize = 420;
pub const BOARD_STATUS_TEXT_MAX_CHARS: usize = 140;
// Every open thread gets its own lane. With an 8-lane cap, agents moved
// threads into notes and lost track of them; 20 lanes leave room for all the
// open work of a busy agent.
pub const BOARD_LANE_CAP: usize = 20;
pub const BOARD_LANE_TITLE_CAP: usize = 56;
pub const BOARD_LANE_STATUS_CAP: usize = 140;
// A sliced plan must fit in one lane, including campaigns with more than ten slices.
pub const BOARD_LANE_ITEM_CAP: usize = 25;
pub const BOARD_LANE_ITEM_TEXT_CAP: usize = 160;
pub const BOARD_ITEM_FOLLOW_UP_CAP: usize = 600;
const BOARD_ITEM_ETA_MAX_AHEAD_MS: i64 = 6 * 60 * 60 * 1_000;
const BOARD_EXTERNAL_WAIT_ETA_REFUSAL: &str =
    "A wait on external:<text> needs an eta: nothing in the fleet ends that wait, so set when you will check it again.";
const STATUS_TRUNCATION_MARKER: &str = "…";
#[cfg(any(test, feature = "test-support"))]
const CLEANUP_ARTIFACT_AGE_MS: i64 = 14 * 24 * 60 * 60 * 1_000;

/// A wait a flow sets on one of its own board items. Like a wait set through
/// the board tool, it names only the ref; core derives who the wait is on from it.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct FlowBoardWait {
    pub r#ref: String,
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum FlowBoardOperation {
    Append {
        text: String,
    },
    SetState {
        item_id: String,
        state: BoardLaneItemState,
        #[serde(default)]
        wait: Option<FlowBoardWait>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        eta_ms: Option<i64>,
    },
    Retire {},
}

fn flow_board_refuse(code: &str) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(code.into())
}

fn flow_board_owner(conn: &Connection, agent: &str, read: bool) -> rusqlite::Result<RoomIdentity> {
    let refusal = if read {
        "board_read_target_not_granted"
    } else {
        "sink_board_target_not_granted"
    };
    let residence: Option<(String, String)> = conn.query_row(
        "SELECT residence_harness,residence_address_json FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL AND residence_harness IS NOT NULL AND residence_address_json IS NOT NULL",
        [agent], |r| Ok((r.get(0)?, r.get(1)?)),
    ).optional()?;
    let (harness, address) = residence.ok_or_else(|| flow_board_refuse(refusal))?;
    let session = crate::residence_session::address_session_text(&address)
        .ok_or_else(|| flow_board_refuse(refusal))?;
    // Flow grants name agents, but board rooms name sessions. A shared
    // session cannot establish which agent owns the room. Compare canonical
    // sessions for every live agent in the harness, not raw JSON strings.
    let mut stmt = conn.prepare_cached(
        "SELECT agent_id, residence_address_json FROM agent
         WHERE terminal_reason IS NULL AND residence_harness = ?1
           AND residence_address_json IS NOT NULL",
    )?;
    let mut rows = stmt.query([&harness])?;
    let mut found_owner = false;
    while let Some(row) = rows.next()? {
        let address: String = row.get(1)?;
        if crate::residence_session::address_session_text(&address).as_deref() == Some(&session) {
            if found_owner || row.get::<_, String>(0)? != agent {
                return Err(flow_board_refuse(refusal));
            }
            found_owner = true;
        }
    }
    if !found_owner {
        return Err(flow_board_refuse(refusal));
    }
    Ok(RoomIdentity::new(harness, session))
}

impl AlfonsoCoreStore {
    pub fn set_board_notice_settings_reader(&self, reader: Arc<dyn Fn() -> i64 + Send + Sync>) {
        *self.board_notice_settings.write().unwrap() = Some(reader);
    }

    fn board_decision_wait_delay_ms(&self) -> i64 {
        self.board_notice_settings
            .read()
            .unwrap()
            .as_ref()
            .map_or_else(
                || crate::user_notice::decision_wait_delay_ms(None),
                |reader| reader(),
            )
    }
    /// The person's room name follows the last good Entorhinal profile.
    pub fn room_person_display_name(&self) -> Result<String, crate::CoreStoreError> {
        self.with_read(room_person_display_name)
    }

    pub(crate) fn with_flow_board_conn<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, FlowBoardStoreError> {
        let result = self
            .with_conn(|conn| Ok::<_, rusqlite::Error>(f(conn)))
            .map_err(FlowBoardStoreError::Storage)?;
        result.map_err(classify_flow_board_error)
    }

    fn with_flow_board_read<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, FlowBoardStoreError> {
        let result = self
            .with_read(|conn| Ok::<_, rusqlite::Error>(f(conn)))
            .map_err(FlowBoardStoreError::Storage)?;
        result.map_err(classify_flow_board_error)
    }

    /// Enumerate initialized live boards; an agent without a board has no lanes to inspect.
    pub fn flow_board_agents(&self) -> Result<Vec<String>, crate::CoreStoreError> {
        self.with_read(board_agent_read::initialized_board_agents)
    }
}

pub(super) struct CachedRoomSnapshot {
    head_seq: i64,
    snapshot: RoomSnapshot,
    last_used: u64,
}

pub(crate) struct CachedBoardState {
    marker: String,
    version: String,
    reply: Box<[u8]>,
    bytes: usize,
    last_used: AtomicU64,
}

#[cfg(any(test, feature = "test-support"))]
fn cached_board_state_at(entry: &CachedBoardState, now: i64) -> rusqlite::Result<BoardState> {
    let (mut state, metadata): (BoardState, Vec<(i64, bool)>) =
        serde_json::from_slice(&entry.reply).map_err(json_err)?;
    for (block, (last_seq, retired)) in state.blocks.iter_mut().zip(metadata) {
        block.last_seq = last_seq;
        block.retired = retired;
    }
    age_board_state(&mut state, now);
    Ok(state)
}

const BOARD_CACHE_ENTRIES: usize = 128;
const BOARD_CACHE_BYTES: usize = 16 * 1024 * 1024;
static BOARD_CACHE_CLOCK: AtomicU64 = AtomicU64::new(0);

fn touch_board_state(entry: &CachedBoardState) {
    entry.last_used.store(
        BOARD_CACHE_CLOCK.fetch_add(1, Ordering::Relaxed),
        Ordering::Relaxed,
    );
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) type BoardCacheKey = (String, bool);

#[cfg(any(test, feature = "test-support"))]
fn board_cache_key(owner: &RoomIdentity, include_retired: bool) -> BoardCacheKey {
    (
        format!("{}:{}", owner.harness, board_room_id(owner)),
        include_retired,
    )
}

fn retain_board_state<K: Clone + Eq + std::hash::Hash>(
    cache: &mut HashMap<K, std::sync::Arc<CachedBoardState>>,
    key: K,
    entry: std::sync::Arc<CachedBoardState>,
) {
    if entry.bytes > BOARD_CACHE_BYTES {
        return;
    }
    cache.remove(&key);
    // Serialized replies bound retained payload rather than an estimate of a
    // typed JSON tree. Evict only as much cold data as the new reply needs.
    let mut bytes = cache.values().map(|entry| entry.bytes).sum::<usize>();
    while cache.len() >= BOARD_CACHE_ENTRIES || bytes + entry.bytes > BOARD_CACHE_BYTES {
        let oldest = cache
            .iter()
            .min_by_key(|(_, entry)| entry.last_used.load(Ordering::Relaxed))
            .map(|(key, _)| key.clone())
            .expect("a nonempty cache exceeds the budget");
        bytes -= cache.remove(&oldest).unwrap().bytes;
    }
    touch_board_state(&entry);
    cache.insert(key, entry);
}

#[cfg(test)]
mod board_cache_tests {
    use super::*;

    #[test]
    fn projection_cache_enforces_entry_and_payload_budgets() {
        let entry = |size| {
            std::sync::Arc::new(CachedBoardState {
                marker: String::new(),
                version: String::new(),
                reply: vec![0; size].into_boxed_slice(),
                bytes: size,
                last_used: AtomicU64::new(0),
            })
        };
        let mut cache = HashMap::new();
        for n in 0..128 {
            retain_board_state(&mut cache, (n.to_string(), false), entry(1));
        }
        touch_board_state(cache.get(&("0".into(), false)).unwrap());
        retain_board_state(&mut cache, ("128".into(), false), entry(1));
        assert_eq!(cache.len(), 128);
        assert!(cache.contains_key(&("0".into(), false)));
        assert!(!cache.contains_key(&("1".into(), false)));
        assert!(cache.contains_key(&("2".into(), false)));
        cache.clear();
        retain_board_state(&mut cache, ("cold".into(), false), entry(2));
        retain_board_state(&mut cache, ("warm".into(), false), entry(1));
        retain_board_state(
            &mut cache,
            ("large".into(), false),
            entry(BOARD_CACHE_BYTES - 1),
        );
        assert_eq!(cache.len(), 2);
        assert!(!cache.contains_key(&("cold".into(), false)));
        assert!(cache.contains_key(&("warm".into(), false)));
        assert_eq!(
            cache.values().map(|entry| entry.reply.len()).sum::<usize>(),
            BOARD_CACHE_BYTES
        );
        retain_board_state(&mut cache, ("overflow".into(), false), entry(2));
        assert_eq!(cache.len(), 1);
        assert!(cache.contains_key(&("overflow".into(), false)));
        retain_board_state(
            &mut cache,
            ("oversized".into(), false),
            entry(BOARD_CACHE_BYTES + 1),
        );
        assert_eq!(cache.len(), 1);
        assert!(!cache.contains_key(&("oversized".into(), false)));
    }
}

#[derive(Debug, Clone)]
struct BoardLiveSetCleanupState {
    #[cfg(any(test, feature = "test-support"))]
    completed: bool,
    refusal_count: i64,
    null_timestamp_skips: i64,
    last_chat_matched: i64,
    last_total_live_blocks: i64,
    last_boards_examined: i64,
    last_artifact_retired: i64,
    last_refusal: Option<String>,
}

/// Wake notices need current names, acknowledgement cursors and the room head,
/// not the historical projections carried by a full `RoomSnapshot`.
#[derive(Debug, Clone)]
pub struct RoomWakeContext {
    pub room: RoomRecord,
    pub members: Vec<RoomMemberRecord>,
    pub head_seq: i64,
}

impl From<RoomSnapshot> for RoomWakeContext {
    fn from(snapshot: RoomSnapshot) -> Self {
        Self {
            room: snapshot.room,
            members: snapshot.members,
            head_seq: snapshot.head_seq,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FleetBoardStatus {
    pub owner_harness: String,
    pub owner_session_id: String,
    pub status_text: Option<String>,
    pub status_state: Option<String>,
    pub updated_at_ms: i64,
}

fn parse_state(s: &str) -> rusqlite::Result<RoomState> {
    RoomState::parse(s).ok_or_else(|| json_err(format!("bad room state: {s}")))
}

fn parse_room_kind(s: &str) -> rusqlite::Result<RoomKind> {
    RoomKind::parse(s).ok_or_else(|| json_err(format!("bad room kind: {s}")))
}

fn parse_join_policy(s: Option<String>) -> rusqlite::Result<JoinPolicy> {
    let value = s.as_deref().unwrap_or("invite_only");
    JoinPolicy::parse(value).ok_or_else(|| json_err(format!("bad join policy: {value}")))
}

fn parse_role(s: &str) -> rusqlite::Result<RoomMemberRole> {
    RoomMemberRole::parse(s).ok_or_else(|| json_err(format!("bad room role: {s}")))
}

fn parse_rsvp(s: &str) -> rusqlite::Result<RoomRsvp> {
    RoomRsvp::parse(s).ok_or_else(|| json_err(format!("bad room rsvp: {s}")))
}

fn parse_start_policy(s: &str) -> rusqlite::Result<StartPolicy> {
    StartPolicy::parse(s).ok_or_else(|| json_err(format!("bad start policy: {s}")))
}

fn parse_event_kind(s: &str) -> rusqlite::Result<RoomEventKind> {
    RoomEventKind::parse(s).ok_or_else(|| json_err(format!("bad room event kind: {s}")))
}

fn row_to_room(row: &Row<'_>) -> rusqlite::Result<RoomRecord> {
    Ok(RoomRecord {
        room_id: row.get("room_id")?,
        mode: parse_room_kind(&row.get::<_, String>("mode")?)?,
        join_policy: parse_join_policy(row.get("join_policy")?)?,
        title: row.get("title")?,
        created_by: RoomIdentity::new(
            row.get::<_, String>("created_by_harness")?,
            row.get::<_, String>("created_by_session_id")?,
        ),
        state: parse_state(&row.get::<_, String>("state")?)?,
        is_primary: row.get::<_, i64>("is_primary")? != 0,
        agenda_json: row.get("agenda_json")?,
        min_quorum: row.get("min_quorum")?,
        start_deadline_at: row.get("start_deadline_at")?,
        entry_grace_ms: row.get("entry_grace_ms")?,
        stage_timeout_ms: row.get("stage_timeout_ms")?,
        adjourn_deadline_ms: row.get("adjourn_deadline_ms")?,
        max_meeting_lifetime_ms: row.get("max_meeting_lifetime_ms")?,
        start_policy: parse_start_policy(&row.get::<_, String>("start_policy")?)?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        state_changed_at: row.get("state_changed_at")?,
        starting_at: row.get("starting_at")?,
        meeting_started_at: row.get("meeting_started_at")?,
        adjourn_deadline_anchor_at: row.get("adjourn_deadline_anchor_at")?,
    })
}

// The installed room_members table still has an unused muted_until column.
// It can be omitted from the consolidated schema when migrations are squashed.
fn row_to_member(row: &Row<'_>) -> rusqlite::Result<RoomMemberRecord> {
    Ok(RoomMemberRecord {
        room_id: row.get("room_id")?,
        identity: RoomIdentity::new(
            row.get::<_, String>("harness")?,
            row.get::<_, String>("session_id")?,
        ),
        agent_id: row.get("agent_id")?,
        // The room event retains the residence that acted. Snapshot construction
        // joins the registry's current display name so it never invents identity
        // for NULL-agent_id members or exposes a stale caller-supplied label.
        display_name: row.get("registry_display_name")?,
        role: parse_role(&row.get::<_, String>("role")?)?,
        rsvp: parse_rsvp(&row.get::<_, String>("rsvp")?)?,
        ack_cursor: row.get("ack_cursor")?,
        signal_watermark: row.get("signal_watermark")?,
        served_seq: row.get("served_seq")?,
        last_route: row.get("last_route")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

const ROOM_MEMBER_SELECT: &str = "SELECT room_members.*, \
 CASE WHEN room_members.agent_id IS NULL THEN room_members.display_name ELSE agent.name END AS registry_display_name \
 FROM room_members LEFT JOIN agent \
 ON agent.agent_id = room_members.agent_id AND agent.terminal_reason IS NULL";

pub(crate) fn row_to_event(row: &Row<'_>) -> rusqlite::Result<RoomEventRecord> {
    let author_kind: String = row.get("author_kind")?;
    let author = match author_kind.as_str() {
        "system" => RoomEventAuthor::System,
        "member" => RoomEventAuthor::Member {
            harness: row.get::<_, String>("author_harness")?,
            session_id: row.get::<_, String>("author_session_id")?,
        },
        other => return Err(json_err(format!("bad author kind: {other}"))),
    };
    let body_json: String = row.get("body_json")?;
    let mut body: serde_json::Value = serde_json::from_str(&body_json).map_err(json_err)?;
    crate::wake_delivery::take_addressed_while_away(&mut body);
    Ok(RoomEventRecord {
        deliver: row.get("deliver").or_else(|error| match error {
            rusqlite::Error::InvalidColumnName(_) => Ok(None),
            other => Err(other),
        })?,
        room_id: row.get("room_id")?,
        seq: row.get("seq")?,
        kind: parse_event_kind(&row.get::<_, String>("kind")?)?,
        author,
        lane: row
            .get::<_, Option<String>>("lane")?
            .map(|lane| {
                BoardLane::parse(&lane).ok_or_else(|| json_err(format!("bad board lane: {lane}")))
            })
            .transpose()?,
        body,
        created_at: row.get("created_at")?,
    })
}

fn room_event_decoder(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<impl FnMut(&Row<'_>) -> rusqlite::Result<RoomEventRecord>> {
    app_reads::room_event_decoder_with(conn, room_id, true)
}

fn load_room(conn: &Connection, room_id: &str) -> rusqlite::Result<Option<RoomRecord>> {
    // Member reads, delivery, and mutations must not act on an incomplete
    // transcript. Only the user-scoped observer lookup admits gapped copies.
    conn.prepare_cached("SELECT * FROM rooms WHERE room_id = ?1 AND hub_mode <> 'gapped'")?
        .query_row(params![room_id], row_to_room)
        .optional()
}

fn require_room(conn: &Connection, room_id: &str) -> rusqlite::Result<RoomRecord> {
    load_room(conn, room_id)?.ok_or_else(|| missing_room(room_id))
}

fn room_not_found(room_id: &str) -> RoomStoreError {
    room_error(
        RoomStoreErrorCode::NotFound,
        format!("room {room_id} not found"),
    )
}

fn missing_room(room_id: &str) -> rusqlite::Error {
    sql_room_error(room_not_found(room_id))
}

pub(crate) fn load_members(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<Vec<RoomMemberRecord>> {
    if hub_apply::is_replaying() {
        // Replay derives shared event bodies from replicated seat names, not
        // registry replicas that may be at different revisions.
        return load_members_by_select(
            conn,
            room_id,
            "SELECT room_members.*, display_name AS registry_display_name FROM room_members",
        );
    }
    let mut members = load_registry_named_members(conn, room_id)?;
    resolve_room_person_name(conn, &mut members)?;
    Ok(members)
}

fn load_registry_named_members(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<Vec<RoomMemberRecord>> {
    load_members_by_select(conn, room_id, ROOM_MEMBER_SELECT)
}

fn load_members_by_select(
    conn: &Connection,
    room_id: &str,
    select: &str,
) -> rusqlite::Result<Vec<RoomMemberRecord>> {
    let sql = format!(
        "{select} WHERE room_members.room_id = ?1 \
         ORDER BY room_members.role = 'chair' DESC, room_members.created_at, \
                  room_members.harness, room_members.session_id"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params![room_id], row_to_member)?;
    rows.collect()
}

fn room_person_display_name(conn: &Connection) -> rusqlite::Result<String> {
    let user = crate::user_profile::global_user(conn)?;
    Ok(user["address_as"]
        .as_str()
        .or_else(|| user["name"].as_str())
        .unwrap_or("User")
        .to_owned())
}

/// Resolve the person's current profile name on reads, including old room rows.
/// A profile refresh must not leave different rooms showing different names.
fn resolve_room_person_name(
    conn: &Connection,
    members: &mut [RoomMemberRecord],
) -> rusqlite::Result<()> {
    let person = operator_identity();
    for member in members
        .iter_mut()
        .filter(|member| member.identity == person)
    {
        member.display_name = Some(room_person_display_name(conn)?);
    }
    Ok(())
}

fn load_member_by_residence(
    conn: &Connection,
    room_id: &str,
    identity: &RoomIdentity,
    null_identity_only: bool,
) -> rusqlite::Result<Option<RoomMemberRecord>> {
    let key = if null_identity_only {
        seat_key(None, identity)
    } else {
        let Some(key) = address_key(conn, room_id, identity)? else {
            return Ok(None);
        };
        key
    };
    let sql = format!(
        "{ROOM_MEMBER_SELECT} WHERE room_members.room_id = ?1 \
         AND room_members.member_key = ?2 AND (NOT ?3 OR room_members.agent_id IS NULL)"
    );
    let mut member = conn
        .query_row(
            &sql,
            params![room_id, key, null_identity_only],
            row_to_member,
        )
        .optional()?;
    if let Some(member) = &mut member {
        resolve_room_person_name(conn, std::slice::from_mut(member))?;
    }
    Ok(member)
}

fn live_agent_id_for_residence(
    conn: &Connection,
    identity: &RoomIdentity,
) -> rusqlite::Result<Option<String>> {
    let mut statement = conn.prepare(
        "SELECT agent_id FROM agent
         WHERE terminal_reason IS NULL
           AND residence_harness = ?1
           AND json_extract(residence_address_json, '$.session') = ?2
         ORDER BY agent_id LIMIT 2",
    )?;
    let rows = statement
        .query_map(params![identity.harness, identity.session_id], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((rows.len() == 1).then(|| rows[0].clone()))
}

fn load_member_by_agent_id(
    conn: &Connection,
    room_id: &str,
    agent_id: &str,
) -> rusqlite::Result<Option<RoomMemberRecord>> {
    let sql = format!(
        "{ROOM_MEMBER_SELECT} WHERE room_members.room_id = ?1 AND room_members.agent_id = ?2"
    );
    let mut member = conn
        .query_row(&sql, params![room_id, agent_id], row_to_member)
        .optional()?;
    if let Some(member) = &mut member {
        resolve_room_person_name(conn, std::slice::from_mut(member))?;
    }
    Ok(member)
}

/// Resolve a request against the durable membership key. A registered caller is
/// matched by the agent id at its current residence; anonymous and legacy rows
/// remain external and require the full stored residence pair.
fn load_member(
    conn: &Connection,
    room_id: &str,
    identity: &RoomIdentity,
) -> rusqlite::Result<Option<RoomMemberRecord>> {
    if hub_apply::is_replaying() {
        return load_member_by_residence(conn, room_id, identity, false);
    }
    if let Some(agent_id) = live_agent_id_for_residence(conn, identity)? {
        if let Some(member) = load_member_by_agent_id(conn, room_id, &agent_id)? {
            return Ok(Some(member));
        }
    }
    load_member_by_residence(conn, room_id, identity, true)
}

fn load_member_key_input(
    conn: &Connection,
    room_id: &str,
    identity: &RoomIdentity,
) -> rusqlite::Result<Option<RoomMemberRecord>> {
    if let Some(member) = load_member(conn, room_id, identity)? {
        return Ok(Some(member));
    }
    load_member_by_residence(conn, room_id, identity, false)
}

/// Registered members are keyed by agent id; only external members use residence identity.
fn same_member_key(left: &RoomMemberRecord, right: &RoomMemberRecord) -> bool {
    member_key(left) == member_key(right)
}

fn stored_seat_key(conn: &Connection, member: &RoomMemberRecord) -> rusqlite::Result<String> {
    // Use the selected row's stored primary key rather than deriving one from agent_id.
    address_key(conn, &member.room_id, &member.identity)?
        .ok_or(rusqlite::Error::QueryReturnedNoRows)
}

fn event_author_matches_member(
    conn: &Connection,
    room_id: &str,
    author: &RoomEventAuthor,
    member: &RoomMemberRecord,
) -> rusqlite::Result<bool> {
    let Some(identity) = author.as_member_key() else {
        return Ok(false);
    };
    if identity == member.identity {
        return Ok(true);
    }
    Ok(load_member(conn, room_id, &identity)?
        .as_ref()
        .is_some_and(|author_member| same_member_key(author_member, member)))
}

/// Refusal for an invited seat that its own computer hasn't added yet.
pub(crate) const PENDING_SEAT_MESSAGE: &str = "You're invited to this room, but your seat isn't ready yet: your own computer adds it when the invitation arrives there. Try again after the room wakes you.";

fn require_member(
    conn: &Connection,
    room_id: &str,
    identity: &RoomIdentity,
) -> rusqlite::Result<RoomMemberRecord> {
    let member = load_member(conn, room_id, identity)?;
    if member
        .as_ref()
        .is_some_and(|member| member.identity.is_pending_seat())
    {
        return sql_bail(RoomStoreErrorCode::UnknownMember, PENDING_SEAT_MESSAGE);
    }
    member.ok_or_else(|| {
        sql_room_error(room_error(
            RoomStoreErrorCode::UnknownMember,
            format!(
                "{}:{} is not a member of {room_id}",
                identity.harness, identity.session_id
            ),
        ))
    })
}

fn stage_holder_matches_member(
    conn: &Connection,
    room_id: &str,
    holder: &RoomIdentity,
    member: &RoomMemberRecord,
) -> rusqlite::Result<bool> {
    let Some(holder_member) = (match live_agent_id_for_residence(conn, holder)? {
        Some(agent_id) => load_member_by_agent_id(conn, room_id, &agent_id)?,
        None => load_member_by_residence(conn, room_id, holder, false)?,
    }) else {
        return Ok(false);
    };
    Ok(match (&holder_member.agent_id, &member.agent_id) {
        (Some(holder_agent_id), Some(member_agent_id)) => holder_agent_id == member_agent_id,
        (None, None) => holder_member.identity == member.identity,
        _ => false,
    })
}

fn member_key(member: &RoomMemberRecord) -> serde_json::Value {
    match &member.agent_id {
        Some(agent_id) => json!({ "agent_id": agent_id }),
        None => target_json(&member.identity),
    }
}

fn member_key_text(member: &RoomMemberRecord) -> String {
    member_key(member).to_string()
}

fn ensure_reachable_membership_after_member_removal(
    conn: &Connection,
    room: &RoomRecord,
    departing: &RoomMemberRecord,
) -> rusqlite::Result<()> {
    if room.mode != RoomKind::Meeting {
        return Ok(());
    }
    let departing_key = member_key_text(departing);
    // One presence fold serves every member: the removal check must not walk the
    // room history again for each member it counts.
    let history = fold_presence_history(
        conn,
        &room.room_id,
        &load_presence_events(conn, &room.room_id)?,
    )?;
    let mut maximum_reachable_members = 0;
    for member in load_members(conn, &room.room_id)? {
        if member_key_text(&member) == departing_key
            || member.rsvp == RoomRsvp::Declined
            || presence_state_from_history(&history, &member) == Some("departed")
        {
            continue;
        }
        maximum_reachable_members += 1;
    }
    if room.min_quorum > maximum_reachable_members {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            format!(
                "min_quorum {} exceeds maximum reachable membership {maximum_reachable_members} after membership removal",
                room.min_quorum
            ),
        );
    }
    Ok(())
}

/// Test-only counters that measure how much work a presence fold does: event
/// rows loaded from `room_events`, and member-row lookups made to key
/// presence events that carry no stored `memberKey`. They are per thread
/// because store calls run their SQL on the calling thread.
#[cfg(test)]
pub(crate) mod presence_fold_counters {
    use std::cell::Cell;

    thread_local! {
        static EVENT_ROWS_LOADED: Cell<usize> = const { Cell::new(0) };
        static KEY_LOOKUPS: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn reset() {
        EVENT_ROWS_LOADED.with(|count| count.set(0));
        KEY_LOOKUPS.with(|count| count.set(0));
    }

    pub(crate) fn event_rows_loaded() -> usize {
        EVENT_ROWS_LOADED.with(Cell::get)
    }

    pub(crate) fn key_lookups() -> usize {
        KEY_LOOKUPS.with(Cell::get)
    }

    pub(super) fn count_event_rows(rows: usize) {
        EVENT_ROWS_LOADED.with(|count| count.set(count.get() + rows));
    }

    pub(super) fn count_key_lookup() {
        KEY_LOOKUPS.with(|count| count.set(count.get() + 1));
    }
}

/// Resolves the durable member key of each presence event during one fold.
/// Events written for registry members store their key as `memberKey`.
/// Residence-only events store none, so their key comes from the author's
/// current member row. Every event by one author resolves to the same row,
/// so the row is read once per author instead of once per event: a
/// long-lived room holds many enter and leave events from the same few
/// members. Membership does not change while one fold runs, so the cached
/// key stays exact.
struct PresenceKeys<'a> {
    conn: &'a Connection,
    room_id: &'a str,
    unkeyed_authors: BTreeMap<RoomIdentity, String>,
}

impl<'a> PresenceKeys<'a> {
    fn new(conn: &'a Connection, room_id: &'a str) -> Self {
        Self {
            conn,
            room_id,
            unkeyed_authors: BTreeMap::new(),
        }
    }

    fn key(&mut self, event: &RoomEventRecord, author: &RoomIdentity) -> rusqlite::Result<String> {
        if let Some(key) = event.body.get("memberKey") {
            return Ok(key.to_string());
        }
        if let Some(key) = self.unkeyed_authors.get(author) {
            return Ok(key.clone());
        }
        #[cfg(test)]
        presence_fold_counters::count_key_lookup();
        let key = load_member_key_input(self.conn, self.room_id, author)?
            .as_ref()
            .map(member_key_text)
            .unwrap_or_else(|| target_json(author).to_string());
        self.unkeyed_authors.insert(author.clone(), key.clone());
        Ok(key)
    }
}

fn fold_member_presence(
    conn: &Connection,
    room_id: &str,
    events: &[RoomEventRecord],
) -> rusqlite::Result<BTreeMap<String, RoomIdentity>> {
    Ok(fold_latest_member_presence(conn, room_id, events)?
        .into_iter()
        .filter_map(|(key, author)| author.map(|author| (key, author)))
        .collect())
}

/// Each member key's latest presence event in `events`: `true` when it was an
/// enter, `false` when it was a leave. Keys with no presence event are absent.
fn fold_presence_history(
    conn: &Connection,
    room_id: &str,
    events: &[RoomEventRecord],
) -> rusqlite::Result<BTreeMap<String, bool>> {
    let mut presence_keys = PresenceKeys::new(conn, room_id);
    let mut history = BTreeMap::new();
    for event in events {
        if !matches!(event.kind, RoomEventKind::Enter | RoomEventKind::Leave) {
            continue;
        }
        let Some(identity) = event.author.as_member_key() else {
            continue;
        };
        history.insert(
            presence_keys.key(event, &identity)?,
            event.kind == RoomEventKind::Enter,
        );
    }
    Ok(history)
}

fn grant_fingerprint(member: &RoomMemberRecord) -> String {
    request_fingerprint(json!({ "target": member_key(member) }))
}

fn load_events(conn: &Connection, room_id: &str) -> rusqlite::Result<Vec<RoomEventRecord>> {
    let mut stmt = conn.prepare("SELECT * FROM room_events WHERE room_id = ?1 ORDER BY seq ASC")?;
    let rows = stmt
        .query_map(params![room_id], room_event_decoder(conn, room_id)?)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    #[cfg(test)]
    presence_fold_counters::count_event_rows(rows.len());
    Ok(rows)
}

// Snapshot folds consume control bodies, not transcript bodies. Retain the last
// post before each signal so reactions stay attached to the same preceding post
// or control event. Keep the final event to include an unrequested transcript tail
// in the snapshot head.
// CROSS JOIN keeps the sparse sequence set outermost: each event is a keyed
// lookup, rather than a scan of all room events looking for a matching sequence.
const READ_SNAPSHOT_EVENTS_SQL: &str = "WITH needed(seq) AS (
    SELECT seq FROM room_events WHERE room_id=?1 AND kind!='post'
    UNION
    SELECT (SELECT MAX(p.seq) FROM room_events p
            WHERE p.room_id=?1 AND p.kind='post' AND p.seq<s.seq)
    FROM room_events s WHERE s.room_id=?1 AND s.kind='signal'
    UNION
    SELECT MAX(seq) FROM room_events WHERE room_id=?1
)
SELECT e.room_id,e.seq,e.kind,e.author_kind,e.author_harness,e.author_session_id,
       CASE WHEN e.kind='post' THEN '{}' ELSE e.body_json END AS body_json,
       e.created_at,e.lane,e.deliver,e.author_agent_id
FROM needed n CROSS JOIN room_events e ON e.room_id=?1 AND e.seq=n.seq
ORDER BY e.seq";

fn load_read_snapshot_events(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<Vec<RoomEventRecord>> {
    let rows = conn
        .prepare_cached(READ_SNAPSHOT_EVENTS_SQL)?
        .query_map([room_id], room_event_decoder(conn, room_id)?)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    #[cfg(test)]
    presence_fold_counters::count_event_rows(rows.len());
    Ok(rows)
}

/// A channel root post needs only the last post per stored author for rate
/// limits. Older events can name a member's former harness; decoding maps that
/// identity to the current member. Keep each stored author separately so the
/// latest post still wins after that mapping. Root posts have no parent or
/// thread to notify. Retain all control events for the other folds.
#[cfg(test)]
fn load_channel_root_post_history(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<Vec<RoomEventRecord>> {
    let projection = crate::room_residence_identity::EventProjection::load(conn, room_id)?;
    Ok(load_channel_root_post_history_raw(conn, room_id)?
        .into_iter()
        .map(|event| projection.event(event))
        .collect())
}

fn load_channel_root_post_history_raw(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<Vec<RoomEventRecord>> {
    let mut stmt = conn.prepare(
        "SELECT room_id,seq,kind,author_kind,author_harness,author_session_id,
                CASE WHEN kind='post' THEN '{}' ELSE body_json END AS body_json,
                created_at,lane,deliver
         FROM room_events WHERE room_id=?1 AND kind!='post'
         UNION ALL
         SELECT room_id,seq,kind,author_kind,author_harness,author_session_id,
                '{}',created_at,lane,deliver
         FROM room_events WHERE room_id=?1 AND seq IN (
             SELECT MAX(seq) FROM room_events WHERE room_id=?1 AND kind='post'
             GROUP BY author_kind,author_harness,author_session_id)
         ORDER BY seq ASC",
    )?;
    let events = stmt.query_map(params![room_id], row_to_event)?.collect();
    events
}

struct PreparedPostHistory {
    head: i64,
    events: Vec<RoomEventRecord>,
}

#[cfg(test)]
pub(super) mod post_history_test_hook {
    use std::cell::RefCell;

    thread_local! {
        static AFTER_READ: RefCell<Option<Box<dyn FnOnce()>>> = RefCell::new(None);
    }

    pub(crate) fn after_read(f: impl FnOnce() + 'static) {
        AFTER_READ.with(|hook| *hook.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn run() {
        let hook = AFTER_READ.with(|hook| hook.borrow_mut().take());
        if let Some(hook) = hook {
            hook();
        }
    }
}

fn post_history_in_tx<'a>(
    conn: &Connection,
    room_id: &str,
    prepared: &'a mut PreparedPostHistory,
) -> rusqlite::Result<&'a [RoomEventRecord]> {
    let current_head = head_seq(conn, room_id)?;
    if current_head < prepared.head {
        // A refused operation can roll back member events already merged into
        // this history while retaining earlier lifecycle events for its reply.
        prepared.events.retain(|event| event.seq <= current_head);
        prepared.head = current_head;
    }
    // Events are append-only. Include concurrent posts and lifecycle/member
    // events appended since the reader loaded history, without rereading it.
    let mut stmt =
        conn.prepare("SELECT * FROM room_events WHERE room_id=?1 AND seq>?2 ORDER BY seq ASC")?;
    let tail = stmt
        .query_map(params![room_id, prepared.head], row_to_event)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if let Some(last) = tail.last() {
        prepared.head = last.seq;
    }
    prepared.events.extend(tail);
    // Membership and identity mappings can change without a room event. Resolve
    // historical identities against the transaction's current members.
    if !hub_apply::is_replaying() {
        let projection = crate::room_residence_identity::EventProjection::load(conn, room_id)?;
        prepared.events = std::mem::take(&mut prepared.events)
            .into_iter()
            .map(|event| projection.event(event))
            .collect();
    }
    Ok(&prepared.events)
}

fn snapshot_with_post_history(
    conn: &Connection,
    room_id: &str,
    history: &mut Option<PreparedPostHistory>,
) -> rusqlite::Result<RoomSnapshot> {
    match history {
        Some(history) => {
            let events = post_history_in_tx(conn, room_id, history)?;
            snapshot_from_records(
                conn,
                require_room(conn, room_id)?,
                load_members(conn, room_id)?,
                events,
            )
        }
        None => snapshot(conn, room_id),
    }
}

/// A room's events other than posts, in seq order. Stage, poll, presence,
/// lease and rate-limit folds read only these, so a write that
/// needs one of them does not read and decode every post of a long-lived room.
/// The partial index `room_events_control_idx` serves this.
fn load_control_events(conn: &Connection, room_id: &str) -> rusqlite::Result<Vec<RoomEventRecord>> {
    let rows = conn
        .prepare_cached(
            "SELECT * FROM room_events WHERE room_id = ?1 AND kind != 'post' AND hub_state IS NULL ORDER BY seq ASC",
        )?
        .query_map(params![room_id], room_event_decoder(conn, room_id)?)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    #[cfg(test)]
    presence_fold_counters::count_event_rows(rows.len());
    Ok(rows)
}

fn load_driver_events(conn: &Connection, room_id: &str) -> rusqlite::Result<Vec<RoomEventRecord>> {
    let rows = conn
        .prepare_cached(hub_apply::DRIVER_EVENTS_SQL)?
        .query_map([room_id], room_event_decoder(conn, room_id)?)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    #[cfg(test)]
    presence_fold_counters::count_event_rows(rows.len());
    Ok(rows)
}

/// The seq of the newest beat-anchor event: the beat a new signal reacts to.
/// Scans back from the head and stops at the first anchor instead of folding
/// the whole history.
fn latest_beat_anchor_seq(conn: &Connection, room_id: &str) -> rusqlite::Result<i64> {
    let mut stmt = conn
        .prepare_cached("SELECT seq, kind FROM room_events WHERE room_id = ?1 AND hub_state IS NULL ORDER BY seq DESC")?;
    let mut rows = stmt.query([room_id])?;
    while let Some(row) = rows.next()? {
        let kind: String = row.get(1)?;
        if RoomEventKind::parse(&kind).is_some_and(|kind| kind.is_beat_anchor()) {
            return row.get(0);
        }
    }
    Ok(0)
}

pub(crate) fn load_events_after_conn(
    conn: &Connection,
    room_id: &str,
    after_seq: i64,
) -> rusqlite::Result<Vec<RoomEventRecord>> {
    let mut stmt =
        conn.prepare("SELECT * FROM room_events WHERE room_id = ?1 AND seq > ?2 AND hub_state IS NULL ORDER BY seq ASC")?;
    let rows = stmt
        .query_map(
            params![room_id, after_seq],
            room_event_decoder(conn, room_id)?,
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn load_event_page(
    conn: &Connection,
    room_id: &str,
    after_seq: i64,
    limit: usize,
) -> rusqlite::Result<Vec<RoomEventRecord>> {
    app_reads::load_event_page_with(conn, room_id, after_seq, limit, true)
}

fn event_seq_exists(conn: &Connection, room_id: &str, seq: i64) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT 1 FROM room_events WHERE room_id = ?1 AND seq = ?2 AND (?3 OR hub_state IS NULL) LIMIT 1",
        params![room_id, seq, hub_apply::is_replaying()],
        |_| Ok(()),
    )
    .optional()
    .map(|v| v.is_some())
}

enum SendIdReplay {
    Absent,
    Match(RoomEventRecord),
}

fn request_fingerprint(value: serde_json::Value) -> String {
    serde_json::to_string(&value).expect("JSON values always serialize")
}

fn board_post_request_fingerprint(
    lane: BoardWriteLane,
    kind: &str,
    requested_rev: Option<i64>,
    props: &Value,
    block_id: Option<&str>,
) -> String {
    request_fingerprint(json!({
        "operation": "board.post",
        "lane": lane.as_str(),
        "kind": kind,
        "requestedRev": requested_rev,
        "props": props,
        "blockId": block_id,
    }))
}

fn board_update_item_fingerprint(raw: &Value) -> String {
    let mut request = raw.clone();
    if let Some(object) = request.as_object_mut() {
        object.remove("op");
        object.remove("sendId");
    }
    strip_board_item_output_fields(&mut request);
    request_fingerprint(json!({
        "operation": "board.update.item",
        "request": request,
    }))
}

fn request_fingerprints_match(stored: &str, incoming: &str) -> bool {
    if stored == incoming {
        return true;
    }
    let (Ok(stored), Ok(incoming)) = (
        serde_json::from_str::<Value>(stored),
        serde_json::from_str::<Value>(incoming),
    ) else {
        return false;
    };
    if stored.get("operation").and_then(Value::as_str) != Some("board.post")
        || incoming.get("operation").and_then(Value::as_str) != Some("board.post")
    {
        return false;
    }
    let same_request_body = ["lane", "kind", "props", "blockId"]
        .into_iter()
        .all(|field| stored.get(field) == incoming.get(field));
    if !same_request_body {
        return false;
    }
    match incoming.get("requestedRev") {
        Some(Value::Number(rev)) => {
            stored.get("requestedRev") == Some(&Value::Number(rev.clone()))
                || stored.get("rev") == Some(&Value::Number(rev.clone()))
        }
        // Before requestedRev was recorded, the store fingerprinted the computed
        // revision. An omitted revision is a request for the next revision, so a
        // retry must match the original payload even though the current revision
        // has advanced because that first attempt committed.
        Some(Value::Null) => match stored.get("requestedRev") {
            Some(Value::Null) | None => true,
            Some(_) => false,
        },
        _ => false,
    }
}

fn send_request_identity(
    kind: RoomEventKind,
    event: Option<&RoomEventRecord>,
    fingerprint: &str,
) -> String {
    let request = serde_json::from_str::<Value>(fingerprint).unwrap_or(Value::Null);
    let request_body = request.get("request").unwrap_or(&request);
    let operation = request
        .get("operation")
        .and_then(Value::as_str)
        .unwrap_or_else(|| kind.as_str());
    let lane = request_body
        .get("lane")
        .and_then(Value::as_str)
        .or_else(|| event.and_then(|event| event.lane.as_ref().map(|lane| lane.as_str())))
        .unwrap_or("unknown");
    let target = ["blockId", "item", "id", "title"]
        .into_iter()
        .find_map(|field| request_body.get(field).and_then(Value::as_str))
        .or_else(|| event.and_then(|event| event.body.get("blockId").and_then(Value::as_str)))
        .unwrap_or("unknown");
    let digest = Sha256::digest(fingerprint.as_bytes());
    let digest = digest[..6]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!("{operation} lane={lane} target={target} payload_sha256={digest}")
}

fn find_send_id_event(
    conn: &Connection,
    room_id: &str,
    caller: &RoomIdentity,
    send_id: &str,
) -> rusqlite::Result<Option<RoomEventRecord>> {
    if hub_apply::is_replaying() {
        return Ok(None);
    }
    let key = address_key(conn, room_id, caller)?;
    conn.query_row(
        "SELECT * FROM room_events
         WHERE room_id = ?1 AND seq IN (
            SELECT seq FROM room_events INDEXED BY room_events_send_id_idx
            WHERE room_id=?1 AND json_valid(body_json)
              AND json_extract(body_json,'$.sendId')=?4
            UNION
            SELECT seq FROM room_events INDEXED BY room_events_request_id_idx
            WHERE room_id=?1 AND json_valid(body_json)
              AND json_extract(body_json,'$.requestID')=?4)
          AND (author_harness,author_session_id) IN (
            SELECT ?2,?3 UNION SELECT a.harness,a.session_id
            FROM room_residence_alias a JOIN room_members m
               ON a.agent_id=m.agent_id
             WHERE m.room_id=?1 AND m.member_key=?5)
           ORDER BY seq ASC LIMIT 1",
        params![room_id, caller.harness, caller.session_id, send_id, key],
        room_event_decoder(conn, room_id)?,
    )
    .optional()
}

/// A send token identifies one exact mutation. Reusing it for another operation or
/// payload is rejected instead of turning a different request into a false success.
fn send_id_replay(
    conn: &Connection,
    room_id: &str,
    caller: &RoomIdentity,
    kind: RoomEventKind,
    send_id: &str,
    fingerprint: &str,
) -> rusqlite::Result<SendIdReplay> {
    let Some(event) = find_send_id_event(conn, room_id, caller, send_id)? else {
        return Ok(SendIdReplay::Absent);
    };
    let stored_fingerprint = stored_request_fingerprint(&event);
    if event.kind != kind
        || !stored_fingerprint
            .as_deref()
            .is_some_and(|stored| request_fingerprints_match(stored, fingerprint))
    {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            format!(
                "send_id {send_id} was already used for a different request; recorded request: {}; incoming request: {}",
                send_request_identity(event.kind, Some(&event), stored_fingerprint.as_deref().unwrap_or("")),
                send_request_identity(kind, None, fingerprint),
            ),
        );
    }
    Ok(SendIdReplay::Match(event))
}

fn live_board_block_from_projection(
    block_id: String,
    lane: String,
    body_json: String,
    last_seq: i64,
    updated_at_ms: i64,
    retired: i64,
) -> rusqlite::Result<LiveBoardBlock> {
    #[cfg(test)]
    board_read_tests::count_block_decode();
    let body: serde_json::Value = serde_json::from_str(&body_json).map_err(json_err)?;
    let lane = BoardLane::parse(&lane)
        .ok_or_else(|| json_err(format!("bad projected board lane: {lane}")))?;
    let kind = body
        .get("kind")
        .or_else(|| body.get("blockType"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| json_err("projected board block has no kind"))?
        .to_string();
    Ok(LiveBoardBlock {
        block_id,
        lane,
        kind,
        rev: body
            .get("rev")
            .and_then(serde_json::Value::as_i64)
            .filter(|rev| *rev > 0)
            .unwrap_or(1),
        props: body
            .get("props")
            .cloned()
            .unwrap_or(serde_json::Value::Null),
        digest: body
            .get("digest")
            .cloned()
            .and_then(|value| serde_json::from_value(value).ok()),
        updated_at_ms,
        last_seq,
        retired: retired != 0,
    })
}

/// Room projection rows; the receiving `BTreeMap` supplies block order without
/// asking SQLite to sort their full JSON bodies.
pub const BOARD_LIVE_BLOCKS_SQL: &str =
    "SELECT block_id, lane, body_json, last_event_seq, last_event_at_ms, retired
    FROM board_live_blocks
    WHERE room_id = ?1";

/// Default readers must not deserialize bodies that only belong to history.
#[cfg(any(test, feature = "test-support"))]
pub const BOARD_CURRENT_BLOCKS_SQL: &str =
    "SELECT block_id, lane, body_json, last_event_seq, last_event_at_ms, retired
    FROM board_live_blocks
    WHERE room_id = ?1 AND retired = 0";

/// Lane projection rows use the partial index before any JSON bodies are decoded.
pub const BOARD_LANE_LIVE_BLOCKS_SQL: &str =
    "SELECT block_id, lane, body_json, last_event_seq, last_event_at_ms, retired
    FROM board_live_blocks
    WHERE room_id = ?1 AND lane = 'lanes'";

const BOARD_CURRENT_LANE_BLOCKS_SQL: &str =
    "SELECT block_id, lane, body_json, last_event_seq, last_event_at_ms, retired
    FROM board_live_blocks INDEXED BY board_current_blocks_idx
    WHERE room_id = ?1 AND lane = 'lanes' AND retired = 0";

fn load_board_live_lane_blocks(
    conn: &Connection,
    room_id: &str,
    current_only: bool,
) -> rusqlite::Result<Vec<LiveBoardBlock>> {
    #[cfg(test)]
    board_read_tests::count_target_room_read();
    let mut stmt = conn.prepare_cached(if current_only {
        BOARD_CURRENT_LANE_BLOCKS_SQL
    } else {
        BOARD_LANE_LIVE_BLOCKS_SQL
    })?;
    let rows = stmt.query_map(params![room_id], |row| {
        live_board_block_from_projection(
            row.get(0)?,
            row.get(1)?,
            row.get(2)?,
            row.get(3)?,
            row.get(4)?,
            row.get(5)?,
        )
    })?;
    rows.collect()
}

#[cfg(any(test, feature = "test-support"))]
fn load_board_live_blocks(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<BTreeMap<String, LiveBoardBlock>> {
    load_board_blocks_sql(conn, room_id, BOARD_LIVE_BLOCKS_SQL)
}

#[cfg(any(test, feature = "test-support"))]
fn load_board_current_blocks(
    conn: &Connection,
    room_id: &str,
) -> rusqlite::Result<BTreeMap<String, LiveBoardBlock>> {
    load_board_blocks_sql(conn, room_id, BOARD_CURRENT_BLOCKS_SQL)
}

#[cfg(any(test, feature = "test-support"))]
fn load_board_blocks_sql(
    conn: &Connection,
    room_id: &str,
    sql: &str,
) -> rusqlite::Result<BTreeMap<String, LiveBoardBlock>> {
    let mut stmt = conn.prepare_cached(sql)?;
    let rows = stmt
        .query_map(params![room_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, i64>(5)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter()
        .map(
            |(block_id, lane, body_json, last_seq, updated_at_ms, retired)| {
                let block = live_board_block_from_projection(
                    block_id.clone(),
                    lane,
                    body_json,
                    last_seq,
                    updated_at_ms,
                    retired,
                )?;
                Ok((block_id, block))
            },
        )
        .collect()
}

#[cfg(test)]
mod idle_statement_cache_tests;

fn load_board_live_block(
    conn: &Connection,
    room_id: &str,
    block_id: &str,
) -> rusqlite::Result<Option<LiveBoardBlock>> {
    conn.query_row(
        "SELECT block_id, lane, body_json, last_event_seq, last_event_at_ms, retired
           FROM board_live_blocks
          WHERE room_id = ?1 AND block_id = ?2",
        params![room_id, block_id],
        |row| {
            live_board_block_from_projection(
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
            )
        },
    )
    .optional()
}

/// Board send ids are unique per board room, so the projection answers replay checks
/// with one indexed lookup instead of scanning every transcript body JSON value.
fn board_send_id_replay(
    conn: &Connection,
    room_id: &str,
    _caller: &RoomIdentity,
    kind: RoomEventKind,
    send_id: &str,
    fingerprint: &str,
) -> rusqlite::Result<SendIdReplay> {
    let event = conn
        .query_row(
            "SELECT e.*
               FROM board_send_ids AS ids
               JOIN room_events AS e ON e.room_id = ids.room_id AND e.seq = ids.seq
              WHERE ids.room_id = ?1 AND ids.send_id = ?2",
            params![room_id, send_id],
            row_to_event,
        )
        .optional()?;
    let Some(event) = event else {
        return Ok(SendIdReplay::Absent);
    };
    let stored_fingerprint = stored_request_fingerprint(&event);
    if event.kind != kind
        || !stored_fingerprint
            .as_deref()
            .is_some_and(|stored| request_fingerprints_match(stored, fingerprint))
    {
        return sql_bail(
                RoomStoreErrorCode::InvalidRequest,
                format!(
                    "send_id {send_id} was already used for a different request; recorded request: {}; incoming request: {}",
                    send_request_identity(event.kind, Some(&event), stored_fingerprint.as_deref().unwrap_or("")),
                    send_request_identity(kind, None, fingerprint),
                ),
            );
    }
    Ok(SendIdReplay::Match(event))
}

fn update_board_projections(
    conn: &Connection,
    event: &RoomEventRecord,
    body_json: &str,
) -> rusqlite::Result<()> {
    if let Some(send_id) = event
        .body
        .get("sendId")
        .or_else(|| event.body.get("requestID"))
        .and_then(serde_json::Value::as_str)
        .filter(|send_id| !send_id.is_empty())
    {
        conn.execute(
            "INSERT INTO board_send_ids(room_id, send_id, seq) VALUES (?1, ?2, ?3)",
            params![event.room_id, send_id, event.seq],
        )?;
    }
    let is_chat_retirement = event.lane == Some(BoardLane::Chat)
        && event
            .body
            .get("retired")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
    if event.kind == RoomEventKind::BlockPost
        && (event.lane != Some(BoardLane::Chat) || is_chat_retirement)
    {
        let block_id = event
            .body
            .get("blockId")
            .and_then(serde_json::Value::as_str)
            .filter(|block_id| !block_id.is_empty());
        let kind = event
            .body
            .get("kind")
            .or_else(|| event.body.get("blockType"))
            .and_then(serde_json::Value::as_str)
            .filter(|kind| !kind.is_empty());
        if let (Some(block_id), Some(_kind), Some(lane)) = (block_id, kind, event.lane) {
            let retired = i64::from(
                event
                    .body
                    .get("retired")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false),
            );
            let attachments_json = event
                .body
                .pointer("/props/attach")
                .filter(|value| value.is_array())
                .map(serde_json::to_string)
                .transpose()
                .map_err(json_err)?
                .unwrap_or_else(|| "[]".to_string());
            conn.execute(
                "INSERT INTO board_live_blocks (
                     room_id, block_id, lane, body_json, last_event_seq, last_event_at_ms, retired,
                     attachments_json
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(room_id, block_id) DO UPDATE SET
                     lane = excluded.lane,
                     body_json = excluded.body_json,
                     last_event_seq = excluded.last_event_seq,
                     last_event_at_ms = excluded.last_event_at_ms,
                     retired = excluded.retired,
                     attachments_json = excluded.attachments_json
                 WHERE excluded.last_event_seq > board_live_blocks.last_event_seq",
                params![
                    event.room_id,
                    block_id,
                    lane.as_str(),
                    body_json,
                    event.seq,
                    event.created_at,
                    retired,
                    attachments_json,
                ],
            )?;
        }
    }
    Ok(())
}

pub(crate) fn fleet_board_statuses_in_connection(
    conn: &Connection,
    owners: &[RoomIdentity],
) -> rusqlite::Result<Vec<FleetBoardStatus>> {
    let mut statuses = Vec::new();
    for owner in owners {
        let Some(agent) = crate::residence_session::primary_board_agent_at_conn(
            conn,
            &owner.harness,
            &owner.session_id,
        )?
        else {
            continue;
        };
        statuses.extend(fleet_board_status_for_agent(conn, &agent, owner)?);
    }
    Ok(statuses)
}

pub(crate) fn fleet_board_status_for_agent(
    conn: &Connection,
    agent: &str,
    owner: &RoomIdentity,
) -> rusqlite::Result<Option<FleetBoardStatus>> {
    let status = conn
        .prepare_cached(FLEET_BOARD_STATUSES_SQL)?
        .query_row([agent], |row| {
            let props: String = row.get(0)?;
            let props: Value = serde_json::from_str(&props).map_err(json_err)?;
            Ok(FleetBoardStatus {
                owner_harness: owner.harness.clone(),
                owner_session_id: owner.session_id.clone(),
                status_text: props
                    .get("text")
                    .or_else(|| props.get("title"))
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                status_state: props
                    .get("state")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                updated_at_ms: row.get(1)?,
            })
        })
        .optional()?;
    Ok(status)
}

pub const FLEET_BOARD_STATUSES_SQL: &str =
    "SELECT props, updated_at FROM board_block INDEXED BY board_one_live_status
     WHERE agent=?1 AND lane='status' AND kind='status' AND retired_at IS NULL";

/// The durable head of a channel or meeting is its newest event.
pub const ROOM_HEAD_SEQ_SQL: &str =
    "SELECT COALESCE((SELECT MAX(seq) FROM room_events WHERE room_id = ?1), 0)";

fn head_seq(conn: &Connection, room_id: &str) -> rusqlite::Result<i64> {
    conn.query_row(ROOM_HEAD_SEQ_SQL, params![room_id], |r| r.get(0))
}

#[cfg(any(test, feature = "test-support"))]
fn board_marker_conn(
    conn: &Connection,
    owner: &RoomIdentity,
    caller_is_primary: bool,
) -> rusqlite::Result<String> {
    let room_id = board_room_id(owner);
    if !(caller_is_primary && load_room(conn, &room_id)?.is_none()) {
        require_board_room(conn, owner)?;
    }
    let head = head_seq(conn, &room_id)?;
    crate::board_versions::marker(conn, owner, head)
}

fn next_seq(conn: &Connection, room_id: &str) -> rusqlite::Result<i64> {
    Ok(head_seq(conn, room_id)? + 1)
}

fn target_json(identity: &RoomIdentity) -> serde_json::Value {
    json!({"harness": identity.harness, "sessionId": identity.session_id})
}

fn poll_options_are_valid(options: &[String]) -> bool {
    if !(POLL_OPTION_MIN_COUNT..=POLL_OPTION_MAX_COUNT).contains(&options.len()) {
        return false;
    }
    let mut seen = BTreeSet::new();
    options
        .iter()
        .all(|option| !option.trim().is_empty() && seen.insert(option))
}

fn poll_tally(
    conn: &Connection,
    room_id: &str,
    open: &OpenPoll,
    members: &[RoomMemberRecord],
    events: &[RoomEventRecord],
) -> rusqlite::Result<PollTally> {
    let present = fold_member_presence(conn, room_id, events)?;
    let mut voters_by_option: BTreeMap<String, Vec<String>> = open
        .options
        .iter()
        .cloned()
        .map(|option| (option, Vec::new()))
        .collect();
    let mut non_voters = Vec::new();

    for member in members {
        // Voting already required presence when the vote event was appended. Preserve that durable
        // decision even if the voter leaves before close; close-time presence only determines who
        // is still eligible to appear as a non-voter.
        if let Some(option) = open.votes.get(&member.identity) {
            if let Some(voters) = voters_by_option.get_mut(option) {
                voters.push(member.identity.session_id.clone());
                continue;
            }
        }
        if present.contains_key(&member_key_text(member)) {
            non_voters.push(member.identity.session_id.clone());
        }
    }

    for voters in voters_by_option.values_mut() {
        voters.sort();
    }
    non_voters.sort();

    Ok(PollTally {
        options: open
            .options
            .iter()
            .map(|option| {
                let voters = voters_by_option.remove(option).unwrap_or_default();
                PollTallyOption {
                    option: option.clone(),
                    count: voters.len() as i64,
                    voters,
                }
            })
            .collect(),
        non_voters,
    })
}

fn poll_close_body(
    conn: &Connection,
    room_id: &str,
    open: &OpenPoll,
    members: &[RoomMemberRecord],
    events: &[RoomEventRecord],
    reason: &str,
) -> rusqlite::Result<serde_json::Value> {
    Ok(json!({
        "pollId": open.poll_id,
        "reason": reason,
        "tally": poll_tally(conn, room_id, open, members, events)?,
    }))
}

fn append_poll_close_if_open(
    conn: &Connection,
    room_id: &str,
    reason: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let events = load_control_events(conn, room_id)?;
    let Some(open) = fold_open_poll(&events) else {
        return Ok(());
    };
    let members = load_members(conn, room_id)?;
    append_event(
        conn,
        room_id,
        RoomEventKind::PollClose,
        RoomEventAuthor::system(),
        poll_close_body(conn, room_id, &open, &members, &events, reason)?,
        now,
    )?;
    Ok(())
}

fn body_to_text(body: &serde_json::Value) -> rusqlite::Result<String> {
    serde_json::to_string(body).map_err(json_err)
}

pub(crate) fn append_event(
    conn: &Connection,
    room_id: &str,
    kind: RoomEventKind,
    author: RoomEventAuthor,
    body: serde_json::Value,
    now: i64,
) -> rusqlite::Result<RoomEventRecord> {
    append_event_with_lane(conn, room_id, kind, author, None, body, now)
}

fn append_event_with_lane(
    conn: &Connection,
    room_id: &str,
    kind: RoomEventKind,
    author: RoomEventAuthor,
    lane: Option<BoardLane>,
    mut body: serde_json::Value,
    now: i64,
) -> rusqlite::Result<RoomEventRecord> {
    step(Step::EventPrep);
    hub_apply::refuse_local_append(conn, room_id, kind)?;
    if kind.is_terminal() {
        append_poll_close_if_open(conn, room_id, "terminal", now)?;
    }
    let seq = next_seq(conn, room_id)?;
    let (author_kind, author_harness, author_session_id) = match &author {
        RoomEventAuthor::System => ("system", None::<String>, None::<String>),
        RoomEventAuthor::Member {
            harness,
            session_id,
        } => ("member", Some(harness.clone()), Some(session_id.clone())),
    };
    if matches!(kind, RoomEventKind::Enter | RoomEventKind::Leave)
        && body.get("memberKey").is_none()
    {
        if let Some(identity) = author.as_member_key() {
            // Persist stable registry keys. Residence-only events remain unkeyed so binding that
            // member to the registry later also rekeys their earlier presence history.
            if let Some(member) = load_member_key_input(conn, room_id, &identity)?
                .filter(|member| member.agent_id.is_some())
            {
                body.as_object_mut()
                    .expect("room presence event bodies are objects")
                    .entry("memberKey")
                    .or_insert_with(|| member_key(&member));
            }
        }
    }
    let body_json = body_to_text(&body)?;
    step(Step::EventInsert);
    conn.execute(
        "INSERT INTO room_events (room_id, seq, kind, author_kind, author_harness, author_session_id, lane, body_json, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            room_id,
            seq,
            kind.as_str(),
            author_kind,
            author_harness,
            author_session_id,
            lane.map(BoardLane::as_str),
            body_json,
            now,
        ],
    )?;
    step(Step::PersonMention);
    if kind == RoomEventKind::Post && !hub_apply::is_replaying() {
        person_mentions::record(conn, room_id, seq, &author, &body)?;
    }
    let deliver = if !hub_apply::is_replaying()
        && hub_push::pushes_person(conn, room_id, seq, kind, &author, &body)?
    {
        let agent = author
            .as_member_key()
            .map(|identity| load_member_by_residence(conn, room_id, &identity, false))
            .transpose()?
            .flatten()
            .and_then(|member| member.agent_id);
        let deliver: String = conn.query_row(
            "SELECT ck_presence_delivery('mention',?1)",
            [agent],
            |row| row.get(0),
        )?;
        conn.execute(
            "UPDATE room_events SET deliver=?3 WHERE room_id=?1 AND seq=?2",
            params![room_id, seq, deliver],
        )?;
        hub_push::record_committed(conn, room_id, seq)?;
        Some(deliver)
    } else {
        None
    };
    // Every committed event is announced to core's room consumer, which runs
    // delivery for it; the announcement shares this event's transaction.
    step(Step::Announce);
    let context_json = crate::bus_outbox::announce_context_json(kind == RoomEventKind::Invite)
        .map_err(|message| sql_room_error(room_error(RoomStoreErrorCode::InvalidState, message)))?;
    crate::bus_outbox::announce_room_event(conn, room_id, seq, context_json, now)?;
    step(Step::EventState);
    // Record who chaired the meeting when the hand was raised. On the hub,
    // only the chair's holder creates the obligation.
    let raiser = if kind == RoomEventKind::Signal
        && body.get("kind").and_then(serde_json::Value::as_str)
            == Some(SignalKind::RequestStage.as_str())
    {
        author.as_member_key()
    } else if kind == RoomEventKind::Minutes
        && body.get("reason").and_then(serde_json::Value::as_str)
            == Some("adjourn_deadline_extension")
    {
        body.pointer("/queuedHands/0/raiser").and_then(|r| {
            Some(RoomIdentity::new(
                r.get("harness")?.as_str()?,
                r.get("sessionId")?.as_str()?,
            ))
        })
    } else {
        None
    };
    if let Some(raiser) = raiser {
        if !hub_apply::is_replaying() || holds_room_chair(conn, room_id)? {
            conn.execute(
            "INSERT INTO room_hand_obligation(room_id,seq,agent_id,harness,session_id,created_at)
            SELECT m.room_id,?2,m.agent_id,m.harness,m.session_id,?3 FROM room_members m
            JOIN agent a ON a.agent_id=m.agent_id JOIN rooms r ON r.room_id=m.room_id
            WHERE m.room_id=?1 AND m.role='chair' AND a.terminal_reason IS NULL
              AND m.member_key IS NOT ?4
              AND ?2 > coalesce(r.room_post_cutover_seq,0)",
            params![room_id, seq, now, address_key(conn, room_id, &raiser)?],
        )?;
        }
    }

    match kind {
        RoomEventKind::Starting => {
            conn.execute(
                "UPDATE rooms SET state = 'starting', starting_at = COALESCE(starting_at, ?2), state_changed_at = ?2, updated_at = ?2 WHERE room_id = ?1",
                params![room_id, now],
            )?;
        }
        RoomEventKind::MeetingStarted => {
            conn.execute(
                "UPDATE rooms SET state = 'active', meeting_started_at = COALESCE(meeting_started_at, ?2), adjourn_deadline_anchor_at = ?2, state_changed_at = ?2, updated_at = ?2 WHERE room_id = ?1",
                params![room_id, now],
            )?;
        }
        RoomEventKind::Adjourn => {
            conn.execute(
                "UPDATE rooms SET state = 'adjourned', state_changed_at = ?2, updated_at = ?2 WHERE room_id = ?1",
                params![room_id, now],
            )?;
        }
        RoomEventKind::Cancelled => {
            conn.execute(
                "UPDATE rooms SET state = 'cancelled', state_changed_at = ?2, updated_at = ?2 WHERE room_id = ?1",
                params![room_id, now],
            )?;
        }
        _ => {
            conn.execute(
                "UPDATE rooms SET updated_at = ?2 WHERE room_id = ?1",
                params![room_id, now],
            )?;
        }
    }

    let room = require_room(conn, room_id)?;
    let room_kind = room.mode;
    if room_kind == RoomKind::Board
        && kind == RoomEventKind::BlockPost
        && lane == Some(BoardLane::Status)
        && body.get("kind").and_then(Value::as_str) == Some("status")
    {
        if let Some(owner) = author.as_member_key() {
            if let Some(agent) = live_agent_id_for_residence(conn, &owner)? {
                crate::agent_details::record_legacy_status_in_tx(
                    conn,
                    &agent,
                    room_id,
                    body.pointer("/props/text")
                        .or_else(|| body.pointer("/props/title"))
                        .and_then(Value::as_str),
                    body.pointer("/props/state").and_then(Value::as_str),
                    now,
                )?;
            }
        }
    }
    if room_kind == RoomKind::Meeting && kind.resets_adjourn_deadline_when_chair_authored() {
        if let Some(chair) = load_member_by_residence(conn, room_id, &room.created_by, false)? {
            if event_author_matches_member(conn, room_id, &author, &chair)? {
                conn.execute(
                    "UPDATE rooms SET adjourn_deadline_anchor_at = ?2, updated_at = ?2 WHERE room_id = ?1 AND state = 'active'",
                    params![room_id, now],
                )?;
            }
        }
    }

    let event = RoomEventRecord {
        deliver,
        room_id: room_id.to_string(),
        seq,
        kind,
        author,
        lane,
        body,
        created_at: now,
    };
    if room_kind == RoomKind::Board {
        step(Step::BoardProject);
        update_board_projections(conn, &event, &body_json)?;
        // Text-only posts change the stored board transcript without writing a
        // live block. Queue them here rather than observing room bookkeeping.
        crate::change_seq::queue_board_room(conn, room_id)?;
    }
    if room_kind == RoomKind::Meeting {
        step(Step::LifecycleWake);
        insert_lifecycle_wake_intents(conn, room_id, &event, now)?;
    }
    if hub_apply::is_replaying() {
        let agent = match author_harness.zip(author_session_id) {
            Some((harness, session_id)) => conn.query_row(
                "SELECT agent_id FROM room_members WHERE room_id=?1 AND harness=?2 AND session_id=?3",
                params![room_id, harness, session_id], |row| row.get::<_, Option<String>>(0),
            ).optional()?.flatten(),
            None => None,
        };
        conn.execute(
            "UPDATE room_events SET author_agent_id=?3 WHERE room_id=?1 AND seq=?2",
            params![room_id, seq, agent.as_deref().unwrap_or("")],
        )?;
    }
    Ok(event)
}

fn adjourn_projection(events: &[RoomEventRecord]) -> (Option<RoomMinutes>, Vec<RaiseQueueEntry>) {
    let Some((adjourn_index, event)) = events
        .iter()
        .enumerate()
        .rev()
        .find(|(_, event)| event.kind == RoomEventKind::Adjourn)
    else {
        return (None, Vec::new());
    };
    let minutes = event
        .body
        .get("minutes")
        .filter(|value| !value.is_null())
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok());
    let unserved = fold_raise_queue(&events[..adjourn_index]);
    (minutes, unserved)
}

/// Authoritative room identity flags, independent of the event-derived snapshot.
pub struct RoomMetadata {
    pub mode: RoomKind,
    pub created_by_session_id: String,
    pub is_primary: bool,
}

impl AlfonsoCoreStore {
    /// Read identity flags without loading members or folding room history.
    pub fn room_metadata(&self, room_id: &str) -> Result<Option<RoomMetadata>, RoomStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT mode, created_by_session_id, is_primary FROM rooms WHERE room_id = ?1",
            )?
            .query_row(params![room_id], |row| {
                Ok(RoomMetadata {
                    mode: parse_room_kind(&row.get::<_, String>(0)?)?,
                    created_by_session_id: row.get(1)?,
                    is_primary: row.get(2)?,
                })
            })
            .optional()
        })
        .map_err(err)
    }

    /// The current room and members needed by wake rendering, without folding
    /// presence, polls, boards or stage state from the entire event history.
    pub fn room_wake_context(
        &self,
        room_id: &str,
    ) -> Result<Option<RoomWakeContext>, RoomStoreError> {
        self.with_read(|conn| {
            let Some(room) = load_room(conn, room_id)? else {
                return Ok(None);
            };
            let members = load_members(conn, room_id)?;
            Ok(Some(RoomWakeContext {
                room,
                members,
                head_seq: head_seq(conn, room_id)?,
            }))
        })
        .map_err(err)
    }

    fn cached_room_snapshot(&self, room_id: &str, head_seq: i64) -> Option<(i64, RoomSnapshot)> {
        let last_used = self
            .room_snapshot_cache_clock
            .fetch_add(1, Ordering::Relaxed);
        let mut cache = self
            .room_snapshot_cache
            .lock()
            .expect("room snapshot cache poisoned");
        if let Some(entry) = cache.get_mut(room_id) {
            if entry.head_seq <= head_seq {
                entry.last_used = last_used;
                return Some((entry.head_seq, entry.snapshot.clone()));
            }
        }
        cache.remove(room_id);
        None
    }

    fn cache_room_snapshot(&self, room_id: &str, head_seq: i64, snapshot: &RoomSnapshot) {
        let last_used = self
            .room_snapshot_cache_clock
            .fetch_add(1, Ordering::Relaxed);
        let mut cache = self
            .room_snapshot_cache
            .lock()
            .expect("room snapshot cache poisoned");
        if !cache.contains_key(room_id) && cache.len() >= ROOM_SNAPSHOT_CACHE_CAPACITY {
            if let Some(oldest) = cache
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(room_id, _)| room_id.clone())
            {
                cache.remove(&oldest);
            }
        }
        cache.insert(
            room_id.to_string(),
            CachedRoomSnapshot {
                head_seq,
                snapshot: snapshot.clone(),
                last_used,
            },
        );
    }

    pub(crate) fn evict_cached_room_snapshot(&self, room_id: &str) {
        self.room_snapshot_cache
            .lock()
            .expect("room snapshot cache poisoned")
            .remove(room_id);
    }

    /// Events of one room with `low_seq <= seq <= high_seq`, in seq order. A
    /// caller that needs a known span of a long room (a wake digest's folded
    /// posts) reads that span through the primary key instead of decoding the
    /// whole history.
    pub fn list_room_events_in_seq_range(
        &self,
        room_id: &str,
        low_seq: i64,
        high_seq: i64,
    ) -> Result<Vec<RoomEventRecord>, RoomStoreError> {
        let events = self
            .with_read(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT * FROM room_events
                     WHERE room_id = ?1 AND seq BETWEEN ?2 AND ?3
                     ORDER BY seq ASC",
                )?;
                let rows = stmt
                    .query_map(
                        params![room_id, low_seq, high_seq],
                        room_event_decoder(conn, room_id)?,
                    )?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .map_err(err)?;
        self.count_room_event_rows_read(events.len());
        Ok(events)
    }

    fn load_events_for_read_snapshot(
        &self,
        conn: &Connection,
        room_id: &str,
    ) -> rusqlite::Result<Vec<RoomEventRecord>> {
        self.room_read_full_event_loads
            .fetch_add(1, Ordering::Relaxed);
        load_read_snapshot_events(conn, room_id)
    }

    fn load_events_for_get_room(
        &self,
        conn: &Connection,
        room_id: &str,
        after_seq: Option<i64>,
    ) -> rusqlite::Result<Vec<RoomEventRecord>> {
        let events = match after_seq {
            Some(seq) => load_events_after_conn(conn, room_id, seq)?,
            None => load_events(conn, room_id)?,
        };
        self.count_room_event_rows_read(events.len());
        #[cfg(test)]
        self.room_get_room_body_json_parses
            .fetch_add(events.len(), Ordering::Relaxed);
        Ok(events)
    }
}

fn ensure_not_terminal(room: &RoomRecord) -> rusqlite::Result<()> {
    if room.state.is_terminal() {
        sql_bail(
            RoomStoreErrorCode::Terminal,
            "terminal rooms accept only read and ack",
        )
    } else {
        Ok(())
    }
}

/// Participation gate for signals and polls. The not-yet-active meeting case
/// explains how `room_wait` advances presence instead of exposing only the
/// internal lifecycle state.
fn ensure_room_active_for_participation(room: &RoomRecord) -> rusqlite::Result<()> {
    if room.state == RoomState::Active {
        return Ok(());
    }
    if room.mode == RoomKind::Meeting
        && matches!(room.state, RoomState::Convened | RoomState::Starting)
    {
        return sql_bail(
            RoomStoreErrorCode::InvalidState,
            format!(
                "meeting has not started (state {}): it activates when quorum enters. \
                 Park with room_wait(room_id=\"{}\") - it auto-enters you and returns \
                 when the room is active.",
                room.state.as_str(),
                room.room_id
            ),
        );
    }
    ensure_room_state(room, &[RoomState::Active])
}

fn ensure_room_active_for_post(room: &RoomRecord) -> rusqlite::Result<()> {
    match room.state {
        RoomState::Active => Ok(()),
        RoomState::Convened => sql_bail(
            RoomStoreErrorCode::InvalidState,
            format!(
                "meeting has not started (state convened); it starts when every invitee has \
                 answered and accepted members meet quorum, or at start deadline {}. Park with \
                 room_wait(room_id=\"{}\") until it becomes active, then post",
                room.start_deadline_at, room.room_id
            ),
        ),
        RoomState::Starting => sql_bail(
            RoomStoreErrorCode::InvalidState,
            format!(
                "meeting has not started (state starting); it is waiting for entry quorum until \
                 {}. Park with room_wait(room_id=\"{}\") until it becomes active, then post",
                room.starting_at
                    .unwrap_or(room.state_changed_at)
                    .saturating_add(room.entry_grace_ms),
                room.room_id
            ),
        ),
        RoomState::Adjourned => sql_bail(
            RoomStoreErrorCode::Terminal,
            format!(
                "{} is adjourned; create a new {} to continue posting",
                room.mode.as_str(),
                room.mode.as_str()
            ),
        ),
        RoomState::Cancelled => sql_bail(
            RoomStoreErrorCode::Terminal,
            format!(
                "{} is cancelled; create a new {} to continue posting",
                room.mode.as_str(),
                room.mode.as_str()
            ),
        ),
    }
}

fn ensure_room_state(room: &RoomRecord, allowed: &[RoomState]) -> rusqlite::Result<()> {
    if allowed.contains(&room.state) {
        Ok(())
    } else if room.state.is_terminal() {
        ensure_not_terminal(room)
    } else {
        sql_bail(
            RoomStoreErrorCode::InvalidState,
            format!(
                "room is {}, expected one of {:?}",
                room.state.as_str(),
                allowed
            ),
        )
    }
}

fn ensure_kind(room: &RoomRecord, expected: RoomKind, operation: &str) -> rusqlite::Result<()> {
    if room.mode == expected {
        Ok(())
    } else {
        sql_bail(
            RoomStoreErrorCode::WrongKind,
            format!(
                "{operation} is not available for {} rooms",
                room.mode.as_str()
            ),
        )
    }
}

fn member_map(members: &[RoomMemberRecord]) -> BTreeMap<RoomIdentity, RoomMemberRecord> {
    members
        .iter()
        .cloned()
        .map(|m| (m.identity.clone(), m))
        .collect()
}

fn has_leave_after_start(
    conn: &Connection,
    room_id: &str,
    events: &[RoomEventRecord],
    starting_at: Option<i64>,
) -> rusqlite::Result<BTreeSet<String>> {
    let Some(starting_at) = starting_at else {
        return Ok(BTreeSet::new());
    };
    let mut presence_keys = PresenceKeys::new(conn, room_id);
    events
        .iter()
        .filter(|event| event.kind == RoomEventKind::Leave && event.created_at >= starting_at)
        .filter_map(|event| {
            event
                .author
                .as_member_key()
                .map(|identity| presence_keys.key(event, &identity))
        })
        .collect()
}

fn member_presence_state(
    conn: &Connection,
    room_id: &str,
    events: &[RoomEventRecord],
    member: &RoomMemberRecord,
) -> rusqlite::Result<Option<&'static str>> {
    Ok(presence_state_from_history(
        &fold_presence_history(conn, room_id, events)?,
        member,
    ))
}

/// A member's presence state from a folded presence history: `None` while
/// present, `departed` after a leave, otherwise the state its RSVP implies.
fn presence_state_from_history(
    history: &BTreeMap<String, bool>,
    member: &RoomMemberRecord,
) -> Option<&'static str> {
    match history.get(&member_key_text(member)) {
        Some(true) => None,
        Some(false) => Some("departed"),
        None => Some(match member.rsvp {
            RoomRsvp::Invited => "invited",
            RoomRsvp::Accepted => "not_entered",
            RoomRsvp::Declined => "declined",
        }),
    }
}

fn latest_adjourn_anchor(
    conn: &Connection,
    room: &RoomRecord,
    events: &[RoomEventRecord],
) -> rusqlite::Result<Option<i64>> {
    let mut anchor = room.adjourn_deadline_anchor_at.or(room.meeting_started_at);
    let chair = load_member_by_residence(conn, &room.room_id, &room.created_by, false)?;
    for event in events {
        if event.kind.resets_adjourn_deadline_when_chair_authored() {
            if let Some(chair) = chair.as_ref() {
                if event_author_matches_member(conn, &room.room_id, &event.author, chair)? {
                    anchor = Some(anchor.unwrap_or(event.created_at).max(event.created_at));
                }
            }
        }
    }
    Ok(anchor)
}

fn adjourn_deadline_extension(events: &[RoomEventRecord]) -> Option<&RoomEventRecord> {
    events.iter().find(|event| {
        event.kind == RoomEventKind::Minutes
            && event.body.get("reason").and_then(Value::as_str)
                == Some("adjourn_deadline_extension")
    })
}

fn extended_adjourn_deadline(event: &RoomEventRecord, duration_ms: i64) -> i64 {
    event.body["extendedUntil"]
        .as_i64()
        .unwrap_or_else(|| event.created_at.saturating_add(duration_ms))
}

fn effective_adjourn_deadline(
    conn: &Connection,
    room: &RoomRecord,
    events: &[RoomEventRecord],
) -> rusqlite::Result<Option<i64>> {
    let ordinary = latest_adjourn_anchor(conn, room, events)?
        .map(|anchor| anchor.saturating_add(room.adjourn_deadline_ms));
    let extended = adjourn_deadline_extension(events)
        .map(|event| extended_adjourn_deadline(event, room.adjourn_deadline_ms));
    Ok(ordinary.max(extended))
}

fn chair_has_departed(
    conn: &Connection,
    room: &RoomRecord,
    events: &[RoomEventRecord],
) -> rusqlite::Result<bool> {
    let Some(chair) = load_member_by_residence(conn, &room.room_id, &room.created_by, false)?
    else {
        return Ok(false);
    };
    let mut last_presence_event = None;
    for event in events {
        if matches!(event.kind, RoomEventKind::Enter | RoomEventKind::Leave)
            && event_author_matches_member(conn, &room.room_id, &event.author, &chair)?
        {
            last_presence_event = Some(event.kind);
        }
    }
    Ok(last_presence_event == Some(RoomEventKind::Leave))
}

fn raised_hands_json(hands: &[RaiseQueueEntry]) -> Vec<Value> {
    hands
        .iter()
        .map(|hand| {
            json!({
                "raiser": target_json(&hand.member),
                "raisedSeq": hand.requested_seq,
            })
        })
        .collect()
}

/// `loaded` is the driver history the decide step just read in this
/// transaction, when it read one; it is reused instead of reading it again.
pub(crate) fn refresh_next_driver_at(
    conn: &Connection,
    room_id: &str,
    now: i64,
    loaded: Option<&[RoomEventRecord]>,
) -> rusqlite::Result<()> {
    refresh_next_driver_at_with(conn, room_id, now, |room| {
        let owned;
        let events = match loaded {
            Some(events) => events,
            None => {
                owned = load_driver_events(conn, room_id)?;
                &owned
            }
        };
        Ok((
            effective_adjourn_deadline(conn, room, events)?,
            fold_stage_holder(events).map(|holder| holder.granted_at),
        ))
    })
}

fn refresh_next_driver_at_with(
    conn: &Connection,
    room_id: &str,
    now: i64,
    active_deadlines: impl FnOnce(&RoomRecord) -> rusqlite::Result<(Option<i64>, Option<i64>)>,
) -> rusqlite::Result<()> {
    let room = require_room(conn, room_id)?;
    let next = if room.mode != RoomKind::Meeting || room.state.is_terminal() {
        None
    } else {
        match room.state {
            RoomState::Convened => Some(room.start_deadline_at),
            RoomState::Starting => room
                .starting_at
                .map(|at| at.saturating_add(room.entry_grace_ms)),
            RoomState::Active => {
                let (adjourn, stage_granted_at) = active_deadlines(&room)?;
                let mut deadlines = Vec::new();
                if let Some(started_at) = room.meeting_started_at {
                    deadlines.push(started_at.saturating_add(room.max_meeting_lifetime_ms));
                }
                if let Some(deadline) = adjourn {
                    deadlines.push(deadline);
                }
                if let Some(granted_at) = stage_granted_at {
                    deadlines.push(granted_at.saturating_add(room.stage_timeout_ms));
                }
                let extra_due: i64 = conn.query_row(
                    "SELECT test_extra_due_stage_releases FROM rooms WHERE room_id = ?1",
                    params![room_id],
                    |row| row.get(0),
                )?;
                if extra_due > 0 {
                    deadlines.push(now.saturating_sub(1));
                }
                deadlines.into_iter().min()
            }
            _ => None,
        }
    };
    conn.execute(
        "UPDATE rooms SET next_driver_at = ?2 WHERE room_id = ?1",
        params![room_id, next],
    )?;
    Ok(())
}

#[derive(Debug, Clone)]
enum DueTransition {
    Adjourn {
        reason: &'static str,
        unserved_hands: Vec<RaiseQueueEntry>,
        chair_departed: bool,
    },
    AdjournDeadlineExtension {
        queued_hands: Vec<RaiseQueueEntry>,
        extended_until: i64,
    },
    Cancel {
        reason: &'static str,
    },
    Starting {
        reason: &'static str,
    },
    MeetingStarted {
        reason: &'static str,
    },
    StageRelease {
        reason: &'static str,
        target: Option<RoomIdentity>,
    },
    DebugStageRelease,
}

fn validate_deadline_override(value: Option<i64>, field: &str) -> rusqlite::Result<()> {
    if value.is_some_and(|duration| !(1..=MAX_DEADLINE_OVERRIDE_MS).contains(&duration)) {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            format!("{field} must be between 1 and {MAX_DEADLINE_OVERRIDE_MS} milliseconds"),
        );
    }
    Ok(())
}

fn deadline_expired(deadline_at: i64, now: i64) -> bool {
    deadline_at < now
}

fn full_answer_quorum_met(room: &RoomRecord, members: &[RoomMemberRecord]) -> bool {
    let accepted = members
        .iter()
        .filter(|member| member.rsvp == RoomRsvp::Accepted)
        .count() as i64;
    members
        .iter()
        .all(|member| member.rsvp != RoomRsvp::Invited)
        && accepted >= room.min_quorum
        && members
            .iter()
            .any(|member| member.identity == room.created_by && member.rsvp == RoomRsvp::Accepted)
}

/// Stores the driver history it reads in `loaded`, so a caller that applies
/// no transition can refresh the next driver time from the same history.
fn decide_due_transition(
    conn: &Connection,
    room_id: &str,
    now: i64,
    loaded: &mut Option<Vec<RoomEventRecord>>,
) -> rusqlite::Result<Option<DueTransition>> {
    let Some(room) = load_room(conn, room_id)? else {
        return sql_bail(
            RoomStoreErrorCode::NotFound,
            format!("room {room_id} not found"),
        );
    };
    if room.state.is_terminal() || room.mode != RoomKind::Meeting {
        return Ok(None);
    }

    let members = load_members(conn, room_id)?;
    let events = &*loaded.insert(load_driver_events(conn, room_id)?);
    let present = fold_member_presence(conn, room_id, events)?;
    let member_by_id = member_map(&members);
    let chair = room.created_by.clone();

    // P1. Active lifetime/adjourn deadline. A terminal outcome short-circuits all later predicates.
    if room.state == RoomState::Active {
        if let Some(started_at) = room.meeting_started_at {
            if deadline_expired(started_at.saturating_add(room.max_meeting_lifetime_ms), now) {
                return Ok(Some(DueTransition::Adjourn {
                    reason: "max_meeting_lifetime",
                    unserved_hands: fold_raise_queue(&events),
                    chair_departed: chair_has_departed(conn, &room, &events)?,
                }));
            }
        }
        if let Some(deadline) = effective_adjourn_deadline(conn, &room, &events)? {
            if deadline_expired(deadline, now) {
                let queued_hands = fold_raise_queue(&events);
                if !queued_hands.is_empty() && adjourn_deadline_extension(&events).is_none() {
                    return Ok(Some(DueTransition::AdjournDeadlineExtension {
                        queued_hands,
                        extended_until: now.saturating_add(room.adjourn_deadline_ms),
                    }));
                }
                return Ok(Some(DueTransition::Adjourn {
                    reason: "adjourn_deadline",
                    unserved_hands: queued_hands,
                    chair_departed: chair_has_departed(conn, &room, &events)?,
                }));
            }
        }
    }

    // P2. Dead quorum while convened or starting. This sits above starting/entry so a same-instant
    // dead-quorum condition resolves to cancellation rather than a doomed start.
    if matches!(room.state, RoomState::Convened | RoomState::Starting) {
        let chair_declined = member_by_id
            .get(&chair)
            .is_some_and(|m| m.rsvp == RoomRsvp::Declined);
        let dead = if room.state == RoomState::Convened {
            let chair_left = match member_by_id.get(&chair) {
                Some(chair) => {
                    member_presence_state(conn, room_id, &events, chair)? == Some("departed")
                }
                None => false,
            };
            let reachable = members
                .iter()
                .filter(|m| m.rsvp != RoomRsvp::Declined)
                .count() as i64;
            reachable < room.min_quorum || chair_declined || chair_left
        } else {
            let left_after_start = has_leave_after_start(conn, room_id, &events, room.starting_at)?;
            let mut reachable = BTreeSet::new();
            for member in &members {
                if member.rsvp == RoomRsvp::Accepted {
                    let key = member_key_text(member);
                    if present.contains_key(&key) || !left_after_start.contains(&key) {
                        reachable.insert(key);
                    }
                }
            }
            reachable.extend(present.keys().cloned());
            let chair_key = member_by_id
                .get(&chair)
                .map(member_key_text)
                .unwrap_or_else(|| target_json(&chair).to_string());
            let chair_left =
                left_after_start.contains(&chair_key) && !present.contains_key(&chair_key);
            (reachable.len() as i64) < room.min_quorum || chair_declined || chair_left
        };
        if dead {
            return Ok(Some(DueTransition::Cancel {
                reason: "dead_quorum",
            }));
        }
    }

    // P3. Convened room becomes starting after resolved RSVPs or the start deadline policy.
    if room.state == RoomState::Convened {
        if full_answer_quorum_met(&room, &members) {
            return Ok(Some(DueTransition::Starting {
                reason: "rsvps_resolved",
            }));
        }
        if deadline_expired(room.start_deadline_at, now) {
            return Ok(Some(match room.start_policy {
                StartPolicy::StartWithout => DueTransition::Starting {
                    reason: "start_deadline",
                },
                StartPolicy::Cancel => DueTransition::Cancel {
                    reason: "start_deadline",
                },
            }));
        }
    }

    // When every member has answered, activate immediately. Deadline-started rooms keep the
    // presence and grace-period checks used when only some members answered.
    if room.state == RoomState::Starting {
        let accepted: Vec<_> = members
            .iter()
            .filter(|m| m.rsvp == RoomRsvp::Accepted)
            .map(member_key_text)
            .collect();
        let all_accepted_entered =
            !accepted.is_empty() && accepted.iter().all(|key| present.contains_key(key));
        let full_answer_quorum = full_answer_quorum_met(&room, &members);
        let grace_expired = room.starting_at.is_some_and(|starting_at| {
            deadline_expired(starting_at.saturating_add(room.entry_grace_ms), now)
        });
        if full_answer_quorum || all_accepted_entered || grace_expired {
            if full_answer_quorum
                || (present.len() as i64 >= room.min_quorum
                    && member_by_id
                        .get(&chair)
                        .is_some_and(|chair| present.contains_key(&member_key_text(chair))))
            {
                return Ok(Some(DueTransition::MeetingStarted {
                    reason: if full_answer_quorum {
                        "rsvps_resolved"
                    } else if all_accepted_entered {
                        "all_accepted_entered"
                    } else {
                        "entry_grace"
                    },
                }));
            }
            return Ok(Some(DueTransition::Cancel {
                reason: "entry_quorum",
            }));
        }
    }

    // Test-only hook that forces extra stage releases through the real driver. It stays after the
    // normal lifecycle deadlines so those deadlines keep their documented precedence.
    let extra_due: i64 = conn.query_row(
        "SELECT test_extra_due_stage_releases FROM rooms WHERE room_id = ?1",
        params![room_id],
        |r| r.get(0),
    )?;
    if room.state == RoomState::Active && extra_due > 0 {
        return Ok(Some(DueTransition::DebugStageRelease));
    }

    // P5. Stage timeout releases the current holder.
    if room.state == RoomState::Active {
        if let Some(holder) = fold_stage_holder(&events) {
            if deadline_expired(holder.granted_at.saturating_add(room.stage_timeout_ms), now) {
                return Ok(Some(DueTransition::StageRelease {
                    reason: "timeout",
                    target: Some(holder.holder),
                }));
            }
        }
    }

    Ok(None)
}

fn apply_transition(
    conn: &Connection,
    room_id: &str,
    transition: DueTransition,
    now: i64,
) -> rusqlite::Result<()> {
    match transition {
        DueTransition::Adjourn {
            reason,
            unserved_hands,
            chair_departed,
        } => {
            append_event(
                conn,
                room_id,
                RoomEventKind::Adjourn,
                RoomEventAuthor::system(),
                json!({"reason": reason, "minutes": {
                    "summary": format!("Auto-adjourned: {reason}"),
                    "decisions": [],
                    "actionItems": [],
                    "openQuestions": [],
                    "unservedHands": raised_hands_json(&unserved_hands),
                    "chairDeparted": chair_departed,
                }}),
                now,
            )?;
        }
        DueTransition::AdjournDeadlineExtension {
            queued_hands,
            extended_until,
        } => {
            append_event(
                conn,
                room_id,
                RoomEventKind::Minutes,
                RoomEventAuthor::system(),
                json!({
                    "reason": "adjourn_deadline_extension",
                    "summary": "Adjourn deadline extended once for queued hands",
                    "extendedUntil": extended_until,
                    "queuedHands": raised_hands_json(&queued_hands),
                }),
                now,
            )?;
        }
        DueTransition::Cancel { reason } => {
            append_event(
                conn,
                room_id,
                RoomEventKind::Cancelled,
                RoomEventAuthor::system(),
                json!({"reason": reason}),
                now,
            )?;
        }
        DueTransition::Starting { reason } => {
            append_event(
                conn,
                room_id,
                RoomEventKind::Starting,
                RoomEventAuthor::system(),
                json!({"reason": reason}),
                now,
            )?;
        }
        DueTransition::MeetingStarted { reason } => {
            append_event(
                conn,
                room_id,
                RoomEventKind::MeetingStarted,
                RoomEventAuthor::system(),
                json!({"reason": reason}),
                now,
            )?;
        }
        DueTransition::StageRelease { reason, target } => {
            let mut body = json!({"reason": reason});
            if let Some(target) = target {
                body["target"] = target_json(&target);
            }
            append_event(
                conn,
                room_id,
                RoomEventKind::StageRelease,
                RoomEventAuthor::system(),
                body,
                now,
            )?;
        }
        DueTransition::DebugStageRelease => {
            conn.execute(
                "UPDATE rooms SET test_extra_due_stage_releases = test_extra_due_stage_releases - 1 WHERE room_id = ?1 AND test_extra_due_stage_releases > 0",
                params![room_id],
            )?;
            append_event(
                conn,
                room_id,
                RoomEventKind::StageRelease,
                RoomEventAuthor::system(),
                json!({"reason":"debug_cap_fixture"}),
                now,
            )?;
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DriverRunOutcome {
    Clean,
    CapExceeded,
}

fn apply_driver_in_tx(
    conn: &Connection,
    room_id: &str,
    now: i64,
) -> rusqlite::Result<DriverRunOutcome> {
    for _ in 0..DRIVER_TRANSITION_CAP {
        let mut loaded = None;
        let Some(transition) = decide_due_transition(conn, room_id, now, &mut loaded)? else {
            conn.execute(
                "DELETE FROM room_quarantine_strikes WHERE room_id = ?1",
                params![room_id],
            )?;
            refresh_next_driver_at(conn, room_id, now, loaded.as_deref())?;
            return Ok(DriverRunOutcome::Clean);
        };
        apply_transition(conn, room_id, transition, now)?;
    }

    let mut loaded = None;
    if decide_due_transition(conn, room_id, now, &mut loaded)?.is_some() {
        Ok(DriverRunOutcome::CapExceeded)
    } else {
        conn.execute(
            "DELETE FROM room_quarantine_strikes WHERE room_id = ?1",
            params![room_id],
        )?;
        refresh_next_driver_at(conn, room_id, now, loaded.as_deref())?;
        Ok(DriverRunOutcome::Clean)
    }
}

enum TxRun<T> {
    Committed(T),
    DriverCapExceeded,
}

fn mutation_error(
    error: RoomStoreError,
    committed: Option<RoomMutationOutcome>,
) -> RoomMutationError {
    RoomMutationError { error, committed }
}

fn mark_post_not_recorded(mut error: RoomMutationError) -> RoomMutationError {
    if !error.error.message.ends_with("your post was NOT recorded") {
        error.error.message.push_str("; your post was NOT recorded");
    }
    error
}

impl AlfonsoCoreStore {
    /// Stamp a decoded stable identity, merging an existing seat for the same agent.
    pub fn set_room_member_agent_id(
        &self,
        room_id: &str,
        identity: &RoomIdentity,
        agent_id: Option<&str>,
    ) -> Result<bool, RoomStoreError> {
        if agent_id.is_some_and(str::is_empty) {
            return Err(room_error(
                RoomStoreErrorCode::Validation,
                "room-member-agent-id-empty",
            ));
        }
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if let Some(mode) = hub_writes::hub_write_mode(&tx, room_id)? {
                let result = if address_key(&tx, room_id, identity)?.as_deref()
                    == Some(&seat_key(None, identity))
                {
                    if let Some(agent_id) = agent_id {
                        self.reserve_hub_command(
                            &tx,
                            room_id,
                            &mode,
                            now_ms(),
                            crate::room_hub::HubRoomCommand::Seat {
                                from: identity.clone(),
                                to: identity.clone(),
                                agent_id: agent_id.into(),
                                promote: true,
                            },
                        )
                        .map(|_| true)
                    } else {
                        Ok(false)
                    }
                } else {
                    Ok(false)
                };
                if result
                    .as_ref()
                    .err()
                    .is_none_or(|e| sql_room_error_code(e).is_some())
                {
                    tx.commit()?;
                }
                return Ok(result);
            }
            let changed = set_seat_agent(&tx, room_id, identity, agent_id, None)?;
            tx.commit()?;
            Ok(Ok(changed))
        })
        .map_err(err)?
        .map_err(err)
    }

    /// Resolve a current request residence to its durable room-member row.
    pub fn resolve_room_member(
        &self,
        room_id: &str,
        identity: &RoomIdentity,
    ) -> Result<Option<RoomMemberRecord>, RoomStoreError> {
        self.with_read(|conn| load_member(conn, room_id, identity))
            .map_err(err)
    }

    /// Whether this member's latest enter-or-leave event in the room is a
    /// leave. A member who never entered has not left. `room_wait` asks this
    /// so that reading a room never re-enters a member who chose to leave it.
    pub fn room_member_has_left(
        &self,
        room_id: &str,
        member: &RoomMemberRecord,
    ) -> Result<bool, RoomStoreError> {
        self.with_read(|conn| presence_read::member_has_left(conn, room_id, member))
            .map_err(err)
    }

    /// Read only a room's mode, or `None` when the room does not exist. Wake
    /// delivery asks this for every held fold on every pass; `get_room` would
    /// decode the room's whole event history whenever a new post has moved the
    /// head past its cached snapshot.
    pub fn room_mode(&self, room_id: &str) -> Result<Option<RoomKind>, RoomStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT mode FROM rooms WHERE room_id = ?1",
                params![room_id],
                |row| parse_room_kind(&row.get::<_, String>(0)?),
            )
            .optional()
        })
        .map_err(err)
    }

    /// Archived board rooms are retained for migration, not for room operations.
    pub fn reject_archived_board_room(&self, room_id: &str) -> Result<(), RoomStoreError> {
        if self.room_mode(room_id)? == Some(RoomKind::Board) {
            return Err(room_not_found(room_id));
        }
        Ok(())
    }

    pub fn require_room_snapshot(&self, room_id: &str) -> Result<RoomSnapshot, RoomStoreError> {
        self.get_room(room_id)?
            .ok_or_else(|| room_not_found(room_id))
    }

    /// Read the migration watermark that separates historical events from new posts.
    pub fn room_post_cutover_seq(&self, room_id: &str) -> Result<Option<i64>, RoomStoreError> {
        self.with_conn(|conn| {
            let transaction = crate::board_generations::transaction(conn)?;
            let watermark = transaction
                .query_row(
                    "SELECT room_post_cutover_seq FROM rooms WHERE room_id = ?1",
                    params![room_id],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .optional()?
                .flatten();
            transaction.commit()?;
            Ok(watermark)
        })
        .map_err(err)
    }

    fn run_room_mutation_with_events(
        &self,
        room_id: &str,
        now: i64,
        allow_board: bool,
        f: impl FnOnce(&Connection) -> rusqlite::Result<()>,
    ) -> RoomMutationResult {
        self.run_room_mutation_with_events_and_snapshot(room_id, now, allow_board, |tx| {
            f(tx).map(|()| None)
        })
    }

    /// Lets a hot mutation reuse the one snapshot it already needed for validation
    /// instead of decoding the same history again to build its reply.
    fn run_room_mutation_with_events_and_snapshot(
        &self,
        room_id: &str,
        now: i64,
        allow_board: bool,
        f: impl FnOnce(&Connection) -> rusqlite::Result<Option<RoomSnapshot>>,
    ) -> RoomMutationResult {
        self.run_room_mutation_with_post_history(
            room_id,
            now,
            allow_board,
            None,
            |tx, _| f(tx),
            |_, _, _| Ok(None),
            |value| value,
        )
    }

    fn run_room_mutation_with_post_history<T>(
        &self,
        room_id: &str,
        now: i64,
        allow_board: bool,
        mut history: Option<PreparedPostHistory>,
        f: impl FnOnce(
            &Connection,
            &mut Option<PreparedPostHistory>,
        ) -> rusqlite::Result<Option<RoomSnapshot>>,
        on_hub: impl FnOnce(&Connection, &str, Option<&str>) -> rusqlite::Result<Option<T>>,
        wrap_local: impl FnOnce(RoomMutationOutcome) -> T,
    ) -> Result<T, RoomMutationError> {
        let run = self
            .with_conn(|c| {
                let tx = crate::board_generations::transaction(c)?;
                step(Step::RoomCheck);
                if let Some(mode) = hub_writes::hub_write_mode(&tx, room_id)? {
                    let origin =
                        crate::room_hub::outbox::box_id(&tx, self.local_machine_id_source(), now)?;
                    let admission = on_hub(&tx, &mode, origin.as_deref());
                    let reply = match admission {
                        Ok(Some(value)) => Ok(value),
                        Ok(None) => Err(mutation_error(
                            room_error(RoomStoreErrorCode::InvalidState, hub_apply::HUB_ONLY),
                            None,
                        )),
                        Err(error)
                            if sql_room_error_code(&error)
                                .is_some_and(|code| code != RoomStoreErrorCode::Storage) =>
                        {
                            Err(mutation_error(err(error), None))
                        }
                        Err(error) => return Err(error),
                    };
                    tx.commit()?;
                    return Ok(TxRun::Committed(reply));
                }
                if !allow_board && require_room(&tx, room_id)?.mode == RoomKind::Board {
                    return Ok(TxRun::Committed(Err(mutation_error(
                        room_error(
                            RoomStoreErrorCode::WrongKind,
                            "board rooms accept mutations only through board operations",
                        ),
                        None,
                    ))));
                }
                step(Step::DriverBefore);
                let head_before_driver = head_seq(&tx, room_id).unwrap_or(0);
                if apply_driver_in_tx(&tx, room_id, now)? == DriverRunOutcome::CapExceeded {
                    tx.rollback()?;
                    return Ok(TxRun::DriverCapExceeded);
                }
                let driver_appended_before_validation =
                    head_seq(&tx, room_id).unwrap_or(0) != head_before_driver;
                tx.execute_batch("SAVEPOINT room_operation")?;
                step(Step::Validate);
                let operation_snapshot = match f(&tx, &mut history) {
                    Ok(snapshot) => snapshot,
                    Err(e) => {
                        step(Step::Reply);
                        tx.execute_batch("ROLLBACK TO room_operation; RELEASE room_operation")?;
                        if driver_appended_before_validation {
                            let value = RoomMutationOutcome {
                                snapshot: snapshot_with_post_history(&tx, room_id, &mut history)?,
                                events: load_events_after_conn(&tx, room_id, head_before_driver)?,
                                grant: None,
                            };
                            tx.commit()?;
                            return Ok(TxRun::Committed(Err(mutation_error(err(e), Some(value)))));
                        }
                        return Ok(TxRun::Committed(Err(mutation_error(err(e), None))));
                    }
                };
                step(Step::DriverAfter);
                tx.execute_batch("RELEASE room_operation")?;
                if apply_driver_in_tx(&tx, room_id, now)? == DriverRunOutcome::CapExceeded {
                    tx.rollback()?;
                    return Ok(TxRun::DriverCapExceeded);
                }
                step(Step::Reply);
                let current_head = head_seq(&tx, room_id)?;
                let snapshot = match operation_snapshot {
                    Some(snapshot) if snapshot.head_seq == current_head => snapshot,
                    Some(_) | None => snapshot_with_post_history(&tx, room_id, &mut history)?,
                };
                let value = RoomMutationOutcome {
                    snapshot,
                    events: load_events_after_conn(&tx, room_id, head_before_driver)?,
                    grant: None,
                };
                slow_room_write::members(value.snapshot.members.len());
                tx.commit()?;
                Ok(TxRun::Committed(Ok(wrap_local(value))))
            })
            .map_err(|e| mutation_error(err(e), None))?;
        match run {
            TxRun::Committed(value) => value,
            TxRun::DriverCapExceeded => Err(self.record_driver_cap_rollback(room_id, now)),
        }
    }

    fn record_driver_cap_rollback(&self, room_id: &str, now: i64) -> RoomMutationError {
        let outcome = self
            .with_conn(|c| {
                let tx = crate::board_generations::transaction(c)?;
                let before_head = head_seq(&tx, room_id).unwrap_or(0);
                let current: i64 = tx
                    .query_row(
                        "SELECT strikes FROM room_quarantine_strikes WHERE room_id = ?1",
                        params![room_id],
                        |r| r.get(0),
                    )
                    .optional()?
                    .unwrap_or(0);
                let strikes = current + 1;
                tx.execute(
                    "INSERT INTO room_quarantine_strikes (room_id, strikes, updated_at)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT(room_id) DO UPDATE SET strikes = excluded.strikes, updated_at = excluded.updated_at",
                    params![room_id, strikes, now],
                )?;
                let mut quarantined = false;
                if strikes >= 3 {
                    let state: Option<String> = tx
                        .query_row("SELECT state FROM rooms WHERE room_id = ?1", params![room_id], |r| r.get(0))
                        .optional()?;
                    if state.as_deref().is_some_and(|s| !matches!(s, "adjourned" | "cancelled")) {
                        append_event(
                            &tx,
                            room_id,
                            RoomEventKind::Cancelled,
                            RoomEventAuthor::system(),
                            json!({"reason":"quarantined"}),
                            now,
                        )?;
                        quarantined = true;
                    }
                }
                let committed = if quarantined {
                    Some(RoomMutationOutcome {
                        snapshot: snapshot(&tx, room_id)?,
                        events: load_events_after_conn(&tx, room_id, before_head)?,
                        grant: None,
                    })
                } else {
                    None
                };
                tx.commit()?;
                Ok((quarantined, committed))
            })
            .map_err(err);

        let (quarantined, committed) = match outcome {
            Ok(value) => value,
            Err(error) => return mutation_error(error, None),
        };

        let error = if quarantined {
            room_error(
                RoomStoreErrorCode::Quarantined,
                "driver cap exhausted three times; room was quarantine-terminated",
            )
        } else {
            room_error(
                RoomStoreErrorCode::DriverCapExceeded,
                "deadline driver transition cap exhausted; transaction rolled back",
            )
        };
        mutation_error(error, committed)
    }

    pub fn rooms_debug_seed_extra_due_transitions(
        &self,
        room_id: &str,
        count: i64,
    ) -> Result<(), RoomStoreError> {
        self.with_conn(|c| {
            c.execute(
                "UPDATE rooms SET test_extra_due_stage_releases = ?2 WHERE room_id = ?1",
                params![room_id, count],
            )?;
            Ok(())
        })
        .map_err(err)
    }

    pub fn rooms_quarantine_strikes(&self, room_id: &str) -> Result<i64, RoomStoreError> {
        self.with_conn(|c| {
            c.query_row(
                "SELECT strikes FROM room_quarantine_strikes WHERE room_id = ?1",
                params![room_id],
                |r| r.get(0),
            )
            .optional()
            .map(|v| v.unwrap_or(0))
        })
        .map_err(err)
    }
}

pub(crate) const BOARD_HUMAN_HARNESS: &str = "ck-app";
const BOARD_VOCABULARY: &str = "board-wire-v1";
pub(crate) const BOARD_HEALTH_BLOCK_ID: &str = "health";
/// Canonical post-op shape, embedded in missing-field rejections. Callers meet this
/// schema through rejections (the tool-side schema is deliberately opaque), so the
/// rejection must teach the whole shape in one reply or each missing field costs the
/// caller another failed call. sendId is omitted: the plugin consumer auto-mints it.
const BOARD_POST_OP_EXAMPLE: &str = r#"{"op":"post","lane":"status","blockId":"status.main","kind":"status","props":{"text":"...","state":"working"}}"#;
const BOARD_LANE_OP_EXAMPLE: &str = r#"{"op":"lane","lane":{"title":"Open threads","status":"Working","items":[{"text":"Ship change","state":"active"}]}}"#;
const BOARD_RETIRE_LANE_OP_EXAMPLE: &str =
    r#"{"op":"retire_lane","id":"ln_0123abcd"} or {"op":"retire_lane","title":"Open threads"}"#;
/// One item changes state in place; the other items keep their text, state, and
/// wait ages. Item address is the module-minted id (from the text) or the exact
/// text. A whole-lane replace was the only edit before this, and agents answered
/// its cost by collapsing eight finished items into one line, losing the record.
const BOARD_ITEM_OP_EXAMPLE: &str = r#"{"op":"item","lane":"Open threads","item":"Ship change","state":"done"} or {"op":"item","lane":"ln_0123abcd","item":"0123abcd","state":"blocked","wait":{"ref":"ask:ask_0123abcd"}}"#;

fn board_human_identity(owner: &RoomIdentity) -> RoomIdentity {
    RoomIdentity::new(BOARD_HUMAN_HARNESS, owner.session_id.clone())
}

fn board_default_health_props() -> serde_json::Value {
    json!({
        "rung2Counters": { "turnFinalQuestionsWithoutAsk": 0 },
        "rung3Counters": { "nudges": 0, "staleChipShown": false },
        "statusTruncations": 0,
        "cleanup": {
            "refusals": 0,
            "nullTimestampSkips": 0,
            "lastChatMatched": 0,
            "lastTotalLiveBlocks": 0,
            "lastBoardsExamined": 0,
            "lastArtifactRetired": 0
        }
    })
}

fn normalized_board_health_props(props: Option<&serde_json::Value>) -> serde_json::Value {
    let mut normalized = board_default_health_props();
    let Some(props) = props else {
        return normalized;
    };
    for pointer in [
        "/rung2Counters/turnFinalQuestionsWithoutAsk",
        "/rung3Counters/nudges",
        "/rung3Counters/staleChipShown",
        "/statusTruncations",
    ] {
        if let Some(value) = props.pointer(pointer) {
            if let Some(slot) = normalized.pointer_mut(pointer) {
                *slot = value.clone();
            }
        }
    }
    normalized
}

fn load_board_live_set_cleanup_state(
    conn: &Connection,
) -> rusqlite::Result<BoardLiveSetCleanupState> {
    conn.query_row(
        "SELECT completed, refusal_count, null_timestamp_skips,
                last_chat_matched, last_total_live_blocks, last_boards_examined,
                last_artifact_retired, last_refusal
           FROM board_live_set_cleanup_state
          WHERE singleton = 1",
        [],
        |row| {
            Ok(BoardLiveSetCleanupState {
                #[cfg(any(test, feature = "test-support"))]
                completed: row.get::<_, i64>(0)? != 0,
                refusal_count: row.get(1)?,
                null_timestamp_skips: row.get(2)?,
                last_chat_matched: row.get(3)?,
                last_total_live_blocks: row.get(4)?,
                last_boards_examined: row.get(5)?,
                last_artifact_retired: row.get(6)?,
                last_refusal: row.get(7)?,
            })
        },
    )
}

fn add_cleanup_health_props(
    conn: &Connection,
    props: &mut serde_json::Value,
) -> rusqlite::Result<()> {
    let state = load_board_live_set_cleanup_state(conn)?;
    props["cleanup"] = json!({
        "refusals": state.refusal_count,
        "nullTimestampSkips": state.null_timestamp_skips,
        "lastChatMatched": state.last_chat_matched,
        "lastTotalLiveBlocks": state.last_total_live_blocks,
        "lastBoardsExamined": state.last_boards_examined,
        "lastArtifactRetired": state.last_artifact_retired,
        "lastRefusal": state.last_refusal,
    });
    Ok(())
}

fn is_lane_whitespace(character: char) -> bool {
    character.is_whitespace()
}

/// Normalize lane item identity without changing display text. Whitespace-only
/// reflow is stable, while case remains meaningful for identifiers and flags.
pub fn normalize_lane_item_text(raw: &str) -> String {
    let nfc = ComposingNormalizer::new_nfc().normalize(raw);
    nfc.split(is_lane_whitespace)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn lane_item_id(text: &str) -> String {
    blake3::hash(normalize_lane_item_text(text).as_bytes()).to_hex()[..8].to_string()
}

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LaneWaitInput {
    /// Who the wait is on, as readers show it. Core derives it from `ref`
    /// (`wait_label`) before validation, so the label and the thing that ends
    /// the wait cannot disagree; a caller's echoed value is discarded with the
    /// other core-authored fields.
    #[serde(skip)]
    on: String,
    #[serde(default)]
    r#ref: Option<String>,
}

const WAIT_REF_REQUIRED: &str = "a blocked item's wait needs wait.ref: ask:<id>, work:<id>, consult:<id>, artifact:<id>, peer:<agent>, item:<agent_id>/<item_id>, flow:<id>, or external:<text> with an eta";

/// The label readers show for who a wait is on (the phone's column, board
/// renders, the fleet summary), derived from the ref so it always names
/// whoever or whatever ends the wait.
fn wait_label(conn: &Connection, reference: &str) -> rusqlite::Result<String> {
    let (kind, id) = reference.split_once(':').unwrap_or((reference, ""));
    Ok(match kind {
        "ask" => "user".to_string(),
        "work" => "worker".to_string(),
        "consult" => "athena".to_string(),
        "artifact" => "artifact".to_string(),
        "external" => "external".to_string(),
        "flow" => flow_wait::label(conn, id)?,
        "peer" | "pm" => agent_label(conn, id)?,
        "item" => agent_label(conn, id.split_once('/').map_or(id, |(agent, _)| agent))?,
        other => other.to_string(),
    })
}

fn agent_label(conn: &Connection, agent: &str) -> rusqlite::Result<String> {
    Ok(conn
        .query_row(
            "SELECT name FROM agent WHERE agent_id = ?1",
            [agent],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .unwrap_or_else(|| agent.to_string()))
}

/// Board item `eta` and `follow_up` patches preserve omitted fields and clear explicit nulls.
#[derive(Debug, Clone, Default)]
struct ItemTextPatch(Option<Option<String>>);

impl<'de> serde::Deserialize<'de> for ItemTextPatch {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        <Option<String> as serde::Deserialize>::deserialize(deserializer)
            .map(|value| Self(Some(value)))
    }
}

impl ItemTextPatch {
    fn as_deref(&self) -> Option<&str> {
        self.0.as_ref().and_then(|value| value.as_deref())
    }

    fn is_clear(&self) -> bool {
        matches!(self.0, Some(None))
    }

    fn or_else(self, previous: impl FnOnce() -> Option<String>) -> Option<String> {
        self.0.unwrap_or_else(previous)
    }
}

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LaneItemInput {
    #[serde(skip)]
    echoed_id: Option<String>,
    #[serde(skip)]
    keep_eta: bool,
    text: String,
    state: BoardLaneItemState,
    #[serde(default)]
    reopen: bool,
    #[serde(default)]
    wait: Option<LaneWaitInput>,
    #[serde(default)]
    eta_ms: Option<i64>,
    #[serde(default)]
    eta: ItemTextPatch,
    #[serde(default)]
    follow_up: ItemTextPatch,
    #[serde(default)]
    note_ref: Option<String>,
}

#[derive(Debug, Clone)]
enum LaneSelector {
    Id(String),
    Title(String),
}

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PeerWaitDeclineInput {
    r#ref: String,
    reason: String,
}

#[derive(Debug, Clone)]
enum BoardUpdateOperation {
    Lane(LaneReplaceInput),
    AddItem(LaneItemAddInput),
    Item {
        patch: LaneItemPatchInput,
        send_id: Option<String>,
        fingerprint: String,
    },
    RetireLane(LaneSelector),
    Post(BoardPostInput),
    Retire(BoardRetireInput),
    Decline(PeerWaitDeclineInput),
}

fn cap_chars(value: &str, cap: usize, field: &str) -> rusqlite::Result<()> {
    let count = value.chars().count();
    if count > cap {
        // Name the measured length: a refusal that states only the cap sends
        // the agent into a blind trim-and-retry loop.
        return sql_bail(
            RoomStoreErrorCode::Validation,
            format!("{field} is {count} characters; the cap is {cap}"),
        );
    }
    Ok(())
}

fn validate_status_main_props(props: &serde_json::Value) -> rusqlite::Result<()> {
    if props.get("waits").is_some() {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            "status.main.waits is retired; use {\"op\":\"lane\",\"lane\":{\"title\":\"Open threads\",\"status\":\"Waiting\",\"items\":[{\"text\":\"...\",\"state\":\"blocked\",\"wait\":{\"ref\":\"ask:<id>\"}}]}}",
        );
    }
    if let Some(text) = props.get("text").and_then(Value::as_str) {
        cap_chars(text, BOARD_STATUS_TEXT_MAX_CHARS, "status.main.text")?;
    }
    Ok(())
}

/// Parse an item ETA as RFC 3339, also accepting the minute-precision form
/// (`2026-10-14T18:00Z`) that the board guidance shows heads, which strict RFC 3339
/// refuses for lacking seconds. A timezone is always required.
fn parse_item_eta(eta: &str) -> Option<i64> {
    if let Ok(parsed) = chrono::DateTime::parse_from_rfc3339(eta) {
        return Some(parsed.timestamp_millis());
    }
    // "YYYY-MM-DDTHH:MM" is 16 bytes; insert ":00" seconds before the zone.
    let (minutes, zone) = (eta.get(..16)?, eta.get(16..)?);
    if zone.is_empty() || !minutes.as_bytes().get(13).is_some_and(|b| *b == b':') {
        return None;
    }
    chrono::DateTime::parse_from_rfc3339(&format!("{minutes}:00{zone}"))
        .ok()
        .map(|parsed| parsed.timestamp_millis())
}

fn item_eta_input(eta_ms: Option<i64>, eta: Option<&str>) -> rusqlite::Result<Option<i64>> {
    if eta_ms.is_some() && eta.is_some() {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            "use exactly one of eta_ms or eta (ISO-8601 with timezone)",
        );
    }
    let value = match eta {
        Some(eta) => Some(parse_item_eta(eta)
            .ok_or_else(|| sql_room_error(room_error(RoomStoreErrorCode::Validation,
                format!("invalid eta {eta:?}; use an ISO-8601 timestamp with timezone, such as 2026-10-14T18:00Z, or absolute eta_ms"))))?),
        None => eta_ms,
    };
    if value.is_some_and(|value| value < 0) {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            "eta_ms must be nonnegative absolute milliseconds; use eta for an ISO-8601 timestamp",
        );
    }
    Ok(value)
}

fn cap_board_item_eta(eta: &mut Option<i64>, now: i64) -> Option<i64> {
    let max_eta = now.saturating_add(BOARD_ITEM_ETA_MAX_AHEAD_MS);
    if eta.is_some_and(|eta| eta > max_eta) {
        *eta = Some(max_eta);
        return Some(max_eta);
    }
    None
}

fn board_eta_note_input(eta_ms: Option<i64>, eta: &ItemTextPatch) -> Option<bool> {
    (eta_ms.is_some() || eta.0.is_some())
        .then(|| item_eta_input(eta_ms, eta.as_deref()).is_ok_and(|eta| eta.is_some()))
}

fn validate_item_metadata(
    eta_ms: Option<i64>,
    eta: Option<&str>,
    follow_up: Option<&str>,
    note_ref: Option<&str>,
) -> rusqlite::Result<()> {
    item_eta_input(eta_ms, eta)?;
    if let Some(text) = follow_up {
        cap_chars(text, BOARD_ITEM_FOLLOW_UP_CAP, "item.follow_up")?;
    }
    if let Some(note) = note_ref {
        cap_chars(note, 256, "item.note_ref")?;
    }
    Ok(())
}

fn validate_board_wait(
    conn: &Connection,
    owner: &RoomIdentity,
    state: BoardLaneItemState,
    wait: Option<&LaneWaitInput>,
    allow_unchanged_pm_wait: bool,
    has_eta: bool,
) -> rusqlite::Result<()> {
    fleet_waits::validate_board_wait_with_fleet(
        conn,
        owner,
        state,
        wait,
        allow_unchanged_pm_wait,
        has_eta,
        fleet_waits::WriteAdmission::default(),
    )
}

fn board_wait_target_exists(
    conn: &Connection,
    owner: &RoomIdentity,
    reference: &str,
) -> rusqlite::Result<bool> {
    if let Some(target) = reference.strip_prefix("item:") {
        return Ok(crate::board_records::resolve_item(conn, target)?.is_some());
    }
    if let Some(id) = reference.strip_prefix("ask:") {
        return Ok(crate::ask::get_ask_conn(conn, id)?.is_some());
    }
    Ok(resolve_lane_ref(conn, owner, Some(reference))?.state != BoardLaneRefState::Unknown)
}

fn valid_external_wait_ref(reference: &str) -> bool {
    let Some(text) = reference.strip_prefix("external:") else {
        return false;
    };
    let length = text.chars().count();
    (1..=120).contains(&length) && text.trim() == text && !text.chars().any(char::is_control)
}

fn is_well_formed_item_wait_ref(reference: &str) -> bool {
    let Some((kind, id)) = reference.split_once(':') else {
        return false;
    };
    kind == "item"
        && !reference.chars().any(char::is_control)
        && id.split_once('/').is_some_and(|(agent, item)| {
            !agent.is_empty() && !item.is_empty() && !item.contains('/')
        })
}

fn ambiguous_lane_title_error(title: &str, ids: &[String]) -> rusqlite::Error {
    sql_room_error(room_error(
        RoomStoreErrorCode::Validation,
        format!(
            "lane title {title:?} matches multiple live lanes: {}",
            ids.join(", ")
        ),
    ))
}

/// Prepares every wait the request supplies: the ref is required, a `peer:`
/// ref resolves to the peer's agent id, and the label is derived from the
/// ref. Waits already stored on other items of the lane are left as they are.
fn label_board_wait(conn: &Connection, wait: &mut LaneWaitInput) -> rusqlite::Result<()> {
    let Some(reference) = wait.r#ref.as_deref().filter(|r| !r.trim().is_empty()) else {
        return sql_bail(RoomStoreErrorCode::Validation, WAIT_REF_REQUIRED);
    };
    if let Some(peer) = reference.strip_prefix("peer:") {
        wait.r#ref = Some(format!("peer:{}", resolve_board_peer_id(conn, peer)?));
    }
    wait.on = wait_label(conn, wait.r#ref.as_deref().unwrap_or_default())?;
    Ok(())
}

fn resolve_board_peer_id(conn: &Connection, peer: &str) -> rusqlite::Result<String> {
    if conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id = ?1)",
        [peer],
        |row| row.get::<_, bool>(0),
    )? {
        return Ok(peer.to_string());
    }
    let suffix = peer.strip_prefix("agent_").filter(|name| !name.is_empty());
    if suffix.is_some_and(|name| name.bytes().all(|byte| byte.is_ascii_hexdigit())) {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            format!("unknown peer name {peer:?}; no registry candidates"),
        );
    }
    let normalized = [Some(peer), suffix].map(|name| {
        name.and_then(|name| crate::agent_registry::normalize_agent_name(name).ok())
            .map(|name| name.normalized_name)
    });
    if normalized.iter().all(Option::is_none) {
        return sql_bail(
            RoomStoreErrorCode::Validation,
            format!("unknown peer name {peer:?}; use a registry agent name or id"),
        );
    }
    // Only live agents answer to a name, as peer_send resolves it: a deleted or
    // merged registration with the same name must not make the name ambiguous.
    let mut statement = conn.prepare(
        "SELECT agent_id, name FROM agent WHERE terminal_reason IS NULL ORDER BY agent_id",
    )?;
    let rows = statement.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut matches = Vec::new();
    for row in rows {
        let (agent_id, name) = row?;
        if crate::agent_registry::normalize_agent_name(&name).is_ok_and(|candidate| {
            normalized
                .iter()
                .flatten()
                .any(|name| *name == candidate.normalized_name)
        }) {
            matches.push(agent_id);
        }
    }
    match matches.as_slice() {
        [agent_id] => Ok(agent_id.clone()),
        [] => sql_bail(
            RoomStoreErrorCode::Validation,
            format!("unknown peer name {peer:?}; no registry candidates"),
        ),
        candidates => sql_bail(
            RoomStoreErrorCode::Validation,
            format!(
                "ambiguous peer name {peer:?}; candidate ids: {}",
                candidates.join(", ")
            ),
        ),
    }
}

fn board_update_refusal(
    index: usize,
    operation: &str,
    code: RoomStoreErrorCode,
    message: String,
) -> Value {
    json!({
        "index": index,
        "op": operation,
        "refused": {
            "code": code.as_str(),
            "message": message,
        },
    })
}

fn attachment_exists(conn: &Connection, id: &str) -> rusqlite::Result<bool> {
    if id.starts_with("wi_") {
        return conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM work_items WHERE id = ?1)",
            params![id],
            |row| row.get::<_, i64>(0).map(|value| value != 0),
        );
    }
    if id.starts_with("ct_") {
        let consult = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM consult WHERE consult_id = ?1)",
            params![id],
            |row| row.get::<_, i64>(0),
        )? != 0;
        let campaign = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM campaign WHERE campaign_id = ?1)",
            params![id],
            |row| row.get::<_, i64>(0),
        )? != 0;
        return Ok(consult || campaign);
    }
    Ok(false)
}

/// The V1 write-lane list `board.state.lanes` has always served; consumers on
/// three surfaces type it as `[String]`.
#[cfg(any(test, feature = "test-support"))]
fn board_v1_lanes() -> Vec<BoardLane> {
    vec![
        BoardLane::Asks,
        BoardLane::Status,
        BoardLane::Artifacts,
        BoardLane::Work,
    ]
}

fn validate_lane_item_count(
    items: &Option<Vec<LaneItemInput>>,
    was_nonempty: bool,
) -> rusqlite::Result<()> {
    if items.as_ref().is_some_and(Vec::is_empty) && was_nonempty {
        return sql_bail(
            RoomStoreErrorCode::LaneEmptyingRefused,
            "lane_emptying_refused: items: [] would empty a non-empty lane; omit items to change only status or title, or use retire_lane to close the lane",
        );
    }
    Ok(())
}

fn validate_board_item_reopen(
    item_id: &str,
    was_done: bool,
    state: BoardLaneItemState,
    reopen: bool,
) -> rusqlite::Result<()> {
    if was_done && state != BoardLaneItemState::Done && !reopen {
        let state = serde_json::to_value(state).map_err(json_err)?;
        return sql_bail(
            RoomStoreErrorCode::Validation,
            format!(
                "item {item_id} is done; moving it to {} reopens it, so add reopen:true if that's intended",
                state.as_str().unwrap_or_default()
            ),
        );
    }
    Ok(())
}

#[derive(Debug)]
struct RefDecoration {
    state: BoardLaneRefState,
    end: Option<BoardLaneRefEnd>,
    target_item_state: Option<BoardLaneItemState>,
    terminal_at_ms: Option<i64>,
    agent_id: Option<String>,
    display_name: Option<String>,
    sender: Option<String>,
    excerpt: Option<String>,
}

impl RefDecoration {
    fn unknown() -> Self {
        Self {
            state: BoardLaneRefState::Unknown,
            end: None,
            target_item_state: None,
            terminal_at_ms: None,
            agent_id: None,
            display_name: None,
            sender: None,
            excerpt: None,
        }
    }
}

fn bounded_chars(value: &str, cap: usize) -> String {
    value.chars().take(cap).collect()
}

fn sidekick_request_id_from_work_ref(id: &str) -> Option<String> {
    fn is_request_id(value: &str) -> bool {
        value.len() == 32
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }

    // Sidekick requests are stored as `sk_…`, while work exposes them as
    // `wi_sk_…`; accept both exact forms recognized by the work tool.
    if let Some(value) = id.strip_prefix("wi_sk_") {
        is_request_id(value).then(|| format!("sk_{value}"))
    } else if id.strip_prefix("sk_").is_some_and(is_request_id) {
        Some(id.to_string())
    } else {
        None
    }
}

fn work_wait_item_id(conn: &Connection, id: &str) -> rusqlite::Result<Option<String>> {
    if id.starts_with("bg_") {
        crate::work_graph::work_item_for_execution_conn(conn, id)
    } else {
        Ok(Some(id.to_owned()))
    }
}

fn resolve_lane_ref(
    conn: &Connection,
    owner: &RoomIdentity,
    reference: Option<&str>,
) -> rusqlite::Result<RefDecoration> {
    resolve_lane_ref_cached(conn, owner, reference, &mut BoardItemResolver::default())
}

fn resolve_lane_ref_cached(
    conn: &Connection,
    owner: &RoomIdentity,
    reference: Option<&str>,
    resolver: &mut BoardItemResolver,
) -> rusqlite::Result<RefDecoration> {
    resolve_lane_ref_with(
        conn,
        Some(owner),
        reference,
        |id| {
            let Some(BoardItemTarget { block, item }) = resolver.target(conn, id)? else {
                return Ok(RefDecoration::unknown());
            };
            let Ok(state) = serde_json::from_value(item["state"].clone()) else {
                return Ok(RefDecoration::unknown());
            };
            Ok(board_agent_read::present_item_ref(
                id,
                state,
                item["changed_at_ms"]
                    .as_i64()
                    .unwrap_or(block.updated_at_ms),
                block.retired.then_some(block.updated_at_ms),
            ))
        },
        |id| flow_wait::validate_ref(conn, owner, id),
    )
}

fn item_ref_decoration(id: &str, terminal_at_ms: Option<i64>) -> RefDecoration {
    RefDecoration {
        state: if terminal_at_ms.is_some() {
            BoardLaneRefState::Terminal
        } else {
            BoardLaneRefState::Pending
        },
        terminal_at_ms,
        agent_id: id.split_once('/').map(|(agent, _)| agent.to_string()),
        ..RefDecoration::unknown()
    }
}

fn resolve_lane_ref_with(
    conn: &Connection,
    owner: Option<&RoomIdentity>,
    reference: Option<&str>,
    resolve_item: impl FnOnce(&str) -> rusqlite::Result<RefDecoration>,
    validate_flow: impl FnOnce(&str) -> rusqlite::Result<bool>,
) -> rusqlite::Result<RefDecoration> {
    let Some(reference) = reference else {
        return Ok(RefDecoration::unknown());
    };
    let Some((kind, id)) = reference.split_once(':') else {
        return Ok(RefDecoration::unknown());
    };
    match kind {
        "external" => Ok(if valid_external_wait_ref(reference) {
            RefDecoration {
                state: BoardLaneRefState::Pending,
                ..RefDecoration::unknown()
            }
        } else {
            RefDecoration::unknown()
        }),
        "flow" => {
            if !validate_flow(id)? {
                return Ok(RefDecoration::unknown());
            }
            let terminal_at_ms = conn
                .query_row(
                    "SELECT ended_at_ms FROM flow_wait_end WHERE flow_id=?1",
                    [id],
                    |r| r.get::<_, i64>(0),
                )
                .optional()?;
            Ok(RefDecoration {
                state: if terminal_at_ms.is_some() {
                    BoardLaneRefState::Terminal
                } else {
                    BoardLaneRefState::Pending
                },
                terminal_at_ms,
                ..RefDecoration::unknown()
            })
        }
        "item" => lane_ref::item(conn, reference, id, resolve_item(id)?),
        "ask" => lane_ref::ask(conn, id),
        "work" => {
            let work_item_id = work_wait_item_id(conn, id)?;
            let row = conn
                .query_row(
                    "SELECT status, completed_at, updated_at FROM work_items WHERE id = ?1",
                    params![work_item_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<i64>>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    },
                )
                .optional()?;
            if let Some((status, completed_at, updated_at)) = row {
                let (terminal_at_ms, end) =
                    if matches!(status.as_str(), "done" | "cancelled" | "settled") {
                        (
                            Some(completed_at.unwrap_or(updated_at)),
                            Some(if status == "cancelled" {
                                BoardLaneRefEnd::Cancelled
                            } else {
                                BoardLaneRefEnd::Settled
                            }),
                        )
                    } else {
                        let delivered_at =
                            crate::work_graph::work_item_delivery_wait_terminal_at_conn(
                                conn,
                                work_item_id.as_deref().unwrap(),
                            )?;
                        (
                            delivered_at,
                            delivered_at.map(|_| BoardLaneRefEnd::Delivered),
                        )
                    };
                return Ok(RefDecoration {
                    state: if terminal_at_ms.is_some() {
                        BoardLaneRefState::Terminal
                    } else {
                        BoardLaneRefState::Pending
                    },
                    terminal_at_ms,
                    end,
                    ..RefDecoration::unknown()
                });
            }

            let Some(request_id) = sidekick_request_id_from_work_ref(id) else {
                return Ok(RefDecoration::unknown());
            };
            let sidekick = conn
                .query_row(
                    "SELECT state, ended_at_ms, opened_at_ms
                     FROM awaited_work WHERE module_id='prefrontal' AND work_key = ?1",
                    params![request_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<i64>>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    },
                )
                .optional()?;
            let Some((state, finished_at_ms, detached_at_ms)) = sidekick else {
                return Ok(RefDecoration::unknown());
            };
            let terminal_at_ms = match state.as_str() {
                "open" => None,
                "done" | "failed" | "lost" | "session_ended" | "cancelled" => {
                    Some(finished_at_ms.unwrap_or(detached_at_ms))
                }
                _ => return Ok(RefDecoration::unknown()),
            };
            Ok(RefDecoration {
                state: if terminal_at_ms.is_some() {
                    BoardLaneRefState::Terminal
                } else {
                    BoardLaneRefState::Pending
                },
                terminal_at_ms,
                ..RefDecoration::unknown()
            })
        }
        "consult" => {
            let row = conn
                .query_row(
                    "SELECT phase, updated_at FROM consult WHERE consult_id = ?1",
                    params![id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
                .optional()?;
            let Some((phase, updated_at)) = row else {
                return Ok(RefDecoration::unknown());
            };
            let terminal = ConsultPhase::parse(&phase).is_some_and(ConsultPhase::is_terminal);
            Ok(RefDecoration {
                state: if terminal {
                    BoardLaneRefState::Terminal
                } else {
                    BoardLaneRefState::Pending
                },
                terminal_at_ms: terminal.then_some(updated_at),
                ..RefDecoration::unknown()
            })
        }
        "artifact" => {
            let Some(artifact) = crate::artifact::artifact_in_connection(conn, id)? else {
                return Ok(RefDecoration::unknown());
            };
            Ok(RefDecoration {
                state: if artifact.sealed {
                    BoardLaneRefState::Terminal
                } else {
                    BoardLaneRefState::Pending
                },
                terminal_at_ms: artifact.sealed_at,
                ..RefDecoration::unknown()
            })
        }
        "peer" => lane_ref::peer(conn, id),
        "pm" => {
            let harness = owner.map(|owner| owner.harness.as_str());
            let session = owner.map(|owner| owner.session_id.as_str());
            let row = conn
                .query_row(
                    "SELECT from_name, body, read_at,
                            (from_harness = ?2 AND from_session_id = ?3)
                            OR sender_agent_id IN (SELECT agent_id FROM agent
                                WHERE residence_harness = ?2
                                AND json_extract(residence_address_json, '$.session') = ?3)
                     FROM peer_messages WHERE id = ?1",
                    params![id, harness, session],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, Option<i64>>(2)?,
                            row.get::<_, Option<bool>>(3)?.unwrap_or(false),
                        ))
                    },
                )
                .optional()?;
            let Some((sender, body, read_at, outgoing)) = row else {
                return Ok(RefDecoration::unknown());
            };
            // Outgoing waits need a reply, not a read receipt. Replies sent before
            // reply links were persisted remain unlinked and cannot finish a wait.
            let terminal_at = if outgoing {
                conn.query_row(
                    "SELECT MIN(created_at) FROM peer_messages
                     WHERE reply_to_pmid = ?1
                       AND NOT (COALESCE(from_harness = ?2 AND from_session_id = ?3, 0)
                           OR COALESCE(sender_agent_id IN (SELECT agent_id FROM agent
                               WHERE residence_harness = ?2
                                AND json_extract(residence_address_json, '$.session') = ?3), 0))",
                    params![id, harness, session],
                    |row| row.get::<_, Option<i64>>(0),
                )?
            } else {
                read_at
            };
            Ok(RefDecoration {
                state: if terminal_at.is_some() {
                    BoardLaneRefState::Terminal
                } else {
                    BoardLaneRefState::Pending
                },
                terminal_at_ms: terminal_at,
                sender: Some(sender),
                excerpt: Some(bounded_chars(&body, 80)),
                ..RefDecoration::unknown()
            })
        }
        _ => Ok(RefDecoration::unknown()),
    }
}

#[derive(Clone)]
struct BoardItemTarget {
    block: Arc<LiveBoardBlock>,
    item: Value,
}

#[derive(Default)]
struct ItemCopies {
    live_count: usize,
    live: Option<BoardItemTarget>,
    retired: Option<BoardItemTarget>,
}

/// Lives only for one render on one connection snapshot. Cache raw targets, not
/// expected completion times: cycle and depth checks depend on the path used
/// to reach a target.
#[derive(Default)]
struct BoardItemResolver {
    residences: BTreeMap<String, Option<String>>,
    rooms: BTreeMap<String, BTreeMap<String, Option<BoardItemTarget>>>,
    #[cfg(any(test, feature = "test-support"))]
    owner_agents: BTreeMap<(String, String), Option<String>>,
    #[cfg(any(test, feature = "test-support"))]
    decision_wait_delay_ms: i64,
    current_only: bool,
}

#[cfg(any(test, feature = "test-support"))]
struct ResolvedBoardWait {
    item: Value,
    via: Option<BoardLaneWaitVia>,
    limited: bool,
}

/// Follow only blocked items belonging to this board's owner. A partial path
/// cannot identify a different blocker, so missing targets and bounded paths
/// retain the original wait rather than exposing an intermediate own item.
#[cfg(any(test, feature = "test-support"))]
fn resolve_board_wait(
    conn: &Connection,
    owner: &RoomIdentity,
    item: &Value,
    resolver: &mut BoardItemResolver,
) -> rusqlite::Result<ResolvedBoardWait> {
    let mut result = ResolvedBoardWait {
        item: item.clone(),
        via: None,
        limited: false,
    };
    if item["state"] != "blocked"
        || !item
            .pointer("/wait/ref")
            .and_then(Value::as_str)
            .is_some_and(|reference| reference.starts_with("item:"))
    {
        return Ok(result);
    }
    let key = (owner.harness.clone(), owner.session_id.clone());
    if !resolver.owner_agents.contains_key(&key) {
        resolver
            .owner_agents
            .insert(key.clone(), live_agent_id_for_residence(conn, owner)?);
    }
    let Some(agent) = resolver.owner_agents[&key].clone() else {
        return Ok(result);
    };
    let prefix = format!("item:{agent}/");
    let mut current = item.clone();
    let mut seen = Vec::new();
    let mut via = None;
    loop {
        let Some(reference) = current.pointer("/wait/ref").and_then(Value::as_str) else {
            return Ok(result);
        };
        let Some(id) = reference.strip_prefix(&prefix) else {
            result.item = current;
            result.via = via;
            return Ok(result);
        };
        if seen.len() >= 8 || seen.iter().any(|seen| seen == id) {
            result.limited = true;
            return Ok(result);
        }
        seen.push(id.to_owned());
        let Some(target) = resolver.target(conn, reference.strip_prefix("item:").unwrap())? else {
            return Ok(result);
        };
        if target.block.retired || target.item["state"] != "blocked" {
            return Ok(result);
        }
        via.get_or_insert_with(|| BoardLaneWaitVia {
            item_id: id.to_owned(),
            text: target.item["text"].as_str().unwrap_or_default().to_owned(),
        });
        current = target.item;
    }
}

impl BoardItemResolver {
    fn target(&mut self, conn: &Connection, id: &str) -> rusqlite::Result<Option<BoardItemTarget>> {
        let Some((agent, item_id)) = id
            .split_once('/')
            .filter(|(a, i)| !a.is_empty() && !i.is_empty() && !i.contains('/'))
        else {
            return Ok(None);
        };
        if !self.residences.contains_key(agent) {
            #[cfg(test)]
            board_read_tests::count_residence_read();
            let room = crate::residence_session::board_residence(conn, agent)?
                .map(|(harness, session)| board_room_id(&RoomIdentity::new(harness, session)));
            self.residences.insert(agent.to_string(), room);
        }
        let Some(room) = self.residences[agent].as_ref() else {
            return Ok(None);
        };
        if !self.rooms.contains_key(room) {
            let mut index: BTreeMap<String, ItemCopies> = BTreeMap::new();
            // Retired copies are needed when no live target remains. A unique
            // live copy wins; two live copies are ambiguous, even within a lane.
            for block in load_board_live_lane_blocks(conn, room, self.current_only)?
                .into_iter()
                .filter(|b| b.kind == "lane")
            {
                let block = Arc::new(block);
                for item in block.props["items"].as_array().into_iter().flatten() {
                    let Some(id) = item["id"].as_str() else {
                        continue;
                    };
                    let copies = index.entry(id.to_string()).or_default();
                    let target = BoardItemTarget {
                        block: Arc::clone(&block),
                        item: item.clone(),
                    };
                    if !block.retired {
                        copies.live_count += 1;
                        copies.live = Some(target);
                    } else if copies
                        .retired
                        .as_ref()
                        .is_none_or(|newest| block.updated_at_ms > newest.block.updated_at_ms)
                    {
                        copies.retired = Some(target);
                    }
                }
            }
            self.rooms.insert(
                room.clone(),
                index
                    .into_iter()
                    .map(|(id, copies)| {
                        let target = match copies.live_count {
                            0 => copies.retired,
                            1 => copies.live,
                            _ => None,
                        };
                        (id, target)
                    })
                    .collect(),
            );
        }
        Ok(self.rooms[room].get(item_id).cloned().flatten())
    }
}

#[cfg(test)]
fn board_item_target(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Option<(LiveBoardBlock, Value)>> {
    Ok(BoardItemResolver::default()
        .target(conn, id)?
        .map(|target| ((*target.block).clone(), target.item)))
}

fn board_last_idle_transition(
    conn: &Connection,
    session_id: &str,
) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT last_idle_transition_ms FROM board_enforcement_state WHERE session_id=?1",
        params![session_id],
        |row| row.get(0),
    )
    .optional()
    .map(Option::flatten)
}

fn resolve_lane_attachment(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Option<BoardLaneAttachment>> {
    if id.starts_with("wi_") {
        return conn
            .query_row(
                "SELECT status, updated_at, completed_at FROM work_items WHERE id = ?1",
                params![id],
                |row| {
                    let status: String = row.get(0)?;
                    let updated_at: i64 = row.get(1)?;
                    let completed_at: Option<i64> = row.get(2)?;
                    Ok(BoardLaneAttachment {
                        id: id.to_string(),
                        kind: "work".to_string(),
                        terminal: matches!(status.as_str(), "done" | "cancelled" | "settled"),
                        status,
                        updated_at_ms: completed_at.unwrap_or(updated_at),
                    })
                },
            )
            .optional();
    }
    if id.starts_with("ct_") {
        if let Some(attachment) = conn
            .query_row(
                "SELECT phase, updated_at FROM consult WHERE consult_id = ?1",
                params![id],
                |row| {
                    let status: String = row.get(0)?;
                    Ok(BoardLaneAttachment {
                        id: id.to_string(),
                        kind: "consult".to_string(),
                        terminal: ConsultPhase::parse(&status)
                            .is_some_and(ConsultPhase::is_terminal),
                        status,
                        updated_at_ms: row.get(1)?,
                    })
                },
            )
            .optional()?
        {
            return Ok(Some(attachment));
        }
        return conn
            .query_row(
                "SELECT phase, updated_at FROM campaign WHERE campaign_id = ?1",
                params![id],
                |row| {
                    let status: String = row.get(0)?;
                    Ok(BoardLaneAttachment {
                        id: id.to_string(),
                        kind: "campaign".to_string(),
                        terminal: matches!(status.as_str(), "done" | "failed" | "superseded"),
                        status,
                        updated_at_ms: row.get(1)?,
                    })
                },
            )
            .optional();
    }
    Ok(None)
}

#[cfg(any(test, feature = "test-support"))]
fn decode_lane_block(
    conn: &Connection,
    owner: &RoomIdentity,
    block: &LiveBoardBlock,
    now: i64,
    resolver: &mut BoardItemResolver,
) -> rusqlite::Result<BoardLaneElement> {
    let title = block.props.get("title").and_then(Value::as_str);
    let status = block.props.get("status").and_then(Value::as_str);
    let raw_items = block.props.get("items").and_then(Value::as_array);
    let (Some(title), Some(status), Some(raw_items)) = (title, status, raw_items) else {
        return Ok(BoardLaneElement::Opaque(json!({
            "id": block.block_id,
            "opaque": block.props,
        })));
    };
    let mut items = Vec::with_capacity(raw_items.len());
    for raw in raw_items {
        let Some(text) = raw.get("text").and_then(Value::as_str) else {
            return Ok(BoardLaneElement::Opaque(
                json!({ "id": block.block_id, "opaque": block.props }),
            ));
        };
        let Some(state) = raw
            .get("state")
            .cloned()
            .and_then(|value| serde_json::from_value::<BoardLaneItemState>(value).ok())
        else {
            return Ok(BoardLaneElement::Opaque(
                json!({ "id": block.block_id, "opaque": block.props }),
            ));
        };
        let resolved = resolve_board_wait(conn, owner, raw, resolver)?;
        let wait = if let Some(raw_wait) = resolved.item.get("wait") {
            let Some(on) = raw_wait.get("on").and_then(Value::as_str) else {
                return Ok(BoardLaneElement::Opaque(
                    json!({ "id": block.block_id, "opaque": block.props }),
                ));
            };
            let since_ms = raw_wait
                .get("since_ms")
                .and_then(Value::as_i64)
                .unwrap_or(block.updated_at_ms);
            let reference = raw_wait.get("ref").and_then(Value::as_str);
            let mut wait = board_agent_read::project_wait(
                crate::board_records::Wait {
                    reference: reference.map(str::to_owned),
                    on: on.into(),
                    since: since_ms,
                    declined_by: raw_wait["declined_by"].as_str().map(str::to_owned),
                    declined_at: raw_wait["declined_at_ms"].as_i64(),
                    declined_reason: raw_wait["declined_reason"].as_str().map(str::to_owned),
                    resolution: raw_wait["resolution"].as_str().map(str::to_owned),
                    resolution_note: raw_wait["resolution_note"].as_str().map(str::to_owned),
                    resolved_at: raw_wait["resolved_at_ms"].as_i64(),
                },
                resolved.via,
                resolve_lane_ref_cached(conn, owner, reference, resolver)?,
                board_last_idle_transition(conn, &owner.session_id)?,
                now,
            );
            if let Some(link) = reference.and_then(|r| r.strip_prefix("item:")) {
                if let Some(target) = resolver.target(conn, link)? {
                    if let Ok(state) = serde_json::from_value(target.item["state"].clone()) {
                        let eta = board_item_eta(conn, &target.item, resolved.limited, resolver)?;
                        wait.target_item = Some(prefrontal_core::rooms::BoardLaneWaitTarget {
                            state,
                            eta_ms: eta.map(|(ms, _)| ms),
                        });
                    }
                }
            }
            Some(wait)
        } else {
            None
        };
        let eta = board_item_eta(conn, raw, resolved.limited, resolver)?;
        items.push(BoardLaneItem {
            id: raw["id"]
                .as_str()
                .map_or_else(|| lane_item_id(text), str::to_owned),
            text: text.to_string(),
            state,
            wait,
            eta_ms: eta.map(|(ms, _)| ms),
            eta_source: eta.map(|(_, source)| source),
            changed_at_ms: Some(raw["changed_at_ms"].as_i64().unwrap_or(block.updated_at_ms)),
            content_changed_at_ms: None,
            eta_pushback_count: None,
            follow_up: raw["follow_up"].as_str().map(str::to_string),
            note_ref: raw["note_ref"].as_str().map(str::to_string),
        });
    }
    let mut attached = Vec::new();
    if let Some(ids) = block.props.get("attach").and_then(Value::as_array) {
        for id in ids.iter().filter_map(Value::as_str) {
            if let Some(attachment) = resolve_lane_attachment(conn, id)? {
                attached.push(attachment);
            }
        }
    }
    Ok(BoardLaneElement::Lane(BoardLaneBlock {
        id: block.block_id.clone(),
        title: title.to_string(),
        status: status.to_string(),
        updated_at_ms: block.updated_at_ms,
        items,
        attached,
    }))
}

#[cfg(any(test, feature = "test-support"))]
fn project_lane_blocks(
    conn: &Connection,
    owner: &RoomIdentity,
    blocks: &[LiveBoardBlock],
    now: i64,
    decision_wait_delay_ms: i64,
) -> rusqlite::Result<Vec<BoardLaneElement>> {
    let mut resolver = BoardItemResolver::default();
    resolver.decision_wait_delay_ms = decision_wait_delay_ms;
    let on_user = on_user_waits::OnUserWaits::load(conn)?;
    let mut lanes = blocks
        .iter()
        .filter(|block| block.lane == BoardLane::Lanes && block.kind == "lane" && !block.retired)
        .map(|block| decode_lane_block(conn, owner, block, now, &mut resolver))
        .collect::<rusqlite::Result<Vec<_>>>()?;
    lanes.sort_by(|left, right| {
        let key = |lane: &BoardLaneElement| match lane {
            BoardLaneElement::Lane(lane) => (
                lane.items.iter().any(|item| {
                    item.wait
                        .as_ref()
                        .is_some_and(|wait| on_user.includes(wait.r#ref.as_deref()))
                }),
                lane.updated_at_ms,
            ),
            BoardLaneElement::Opaque(_) => (false, i64::MIN),
        };
        key(right).cmp(&key(left))
    });
    Ok(lanes)
}

fn string_prop<'a>(props: &'a serde_json::Value, key: &str) -> Option<&'a str> {
    props
        .get(key)
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
}

fn board_work_props(
    item: &WorkItemRecord,
    ready: bool,
    blocked_by: Vec<String>,
) -> serde_json::Value {
    let mut props = json!({
        "title": item.title,
        "itemType": item.item_type.as_str(),
        "status": item.status.as_str(),
        "ready": ready,
        "blockedBy": blocked_by,
    });
    if let Some(acceptance_criteria) = item.acceptance_criteria.as_deref() {
        props["acceptanceCriteria"] = serde_json::Value::String(acceptance_criteria.to_string());
    }
    props
}

fn project_work_lane(
    store: &AlfonsoCoreStore,
    conn: &Connection,
    owner: &RoomIdentity,
    include_retired: bool,
) -> rusqlite::Result<Vec<LiveBoardBlock>> {
    let items = crate::work_graph::board_work_items_conn(conn, &owner.session_id, include_retired)?;
    store
        .board_work_scope_query_calls
        .fetch_add(1, Ordering::Relaxed);
    store
        .board_work_scope_rows_read
        .fetch_add(items.len(), Ordering::Relaxed);
    if items.is_empty() {
        return Ok(Vec::new());
    }

    let mut terminal = items
        .iter()
        .filter(|item| {
            matches!(
                item.status,
                WorkItemStatus::Done | WorkItemStatus::Cancelled
            )
        })
        .collect::<Vec<_>>();
    terminal.sort_by_key(|item| std::cmp::Reverse(item.completed_at.unwrap_or(item.updated_at)));
    let retained_terminal = terminal
        .iter()
        .take(WORK_LANE_RECENCY_COUNT)
        .map(|item| item.id.as_str())
        .collect::<BTreeSet<_>>();
    let mut ready = BTreeSet::new();
    for item in &items {
        if crate::work_graph::work_ready_conn(conn, &item.id)? {
            ready.insert(item.id.clone());
        }
    }

    let mut projected = Vec::new();
    for item in &items {
        let is_terminal = matches!(
            item.status,
            WorkItemStatus::Done | WorkItemStatus::Cancelled
        );
        let retired = is_terminal && !retained_terminal.contains(item.id.as_str());
        if retired && !include_retired {
            continue;
        }
        let blocked_by = conn
            .prepare("SELECT from_id FROM work_item_deps WHERE to_id=?1 AND type='blocks' ORDER BY created_at")?
            .query_map(params![item.id], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let props = board_work_props(item, ready.contains(&item.id), blocked_by);
        projected.push(LiveBoardBlock {
            block_id: item.id.clone(),
            lane: BoardLane::Work,
            kind: "work".to_string(),
            rev: item.updated_at.max(1),
            updated_at_ms: item.updated_at,
            digest: Some(board_digest("work", &props)),
            props,
            last_seq: item.updated_at,
            retired,
        });
    }
    projected.sort_by_key(|block| (block.last_seq, block.block_id.clone()));
    Ok(projected)
}

pub(crate) fn board_work_summary(
    conn: &Connection,
    owner: &RoomIdentity,
) -> rusqlite::Result<Option<BoardWorkSummary>> {
    // Work list scopes standalone leaves by execution directory and campaigns by consult.caller_directory.
    // Use the board session's directory so a campaign worker session does not change which project is counted.
    let directory = crate::peer_messages::directory_for_external_session(conn, &owner.session_id)?;
    let Some(directory) = directory.filter(|directory| !directory.trim().is_empty()) else {
        return Ok(None);
    };
    crate::work_graph::board_work_summary_conn(conn, &directory).map(Some)
}

#[cfg(any(test, feature = "test-support"))]
fn age_board_state(state: &mut BoardState, now: i64) {
    age_board_projection(&mut state.blocks, &mut state.lane_blocks, now);
}

fn age_board_projection(blocks: &mut [LiveBoardBlock], lanes: &mut [BoardLaneElement], now: i64) {
    for block in blocks {
        if block.kind == "ask" {
            if let Some(asked_at) = block.props["askedAt"].as_i64() {
                block.props["ageMs"] = json!(now.saturating_sub(asked_at).max(0));
            }
        }
    }
    for lane in lanes {
        let BoardLaneElement::Lane(lane) = lane else {
            continue;
        };
        for wait in lane.items.iter_mut().filter_map(|item| item.wait.as_mut()) {
            wait.rotten = wait.ref_state == BoardLaneRefState::Terminal
                && wait.ref_terminal_at_ms.is_some_and(|terminal| {
                    now.saturating_sub(terminal) > BOARD_WAIT_ROT_MS
                        && wait
                            .last_idle_transition_ms
                            .is_some_and(|idle| idle > terminal)
                });
        }
    }
}

fn board_digest(kind: &str, props: &serde_json::Value) -> BoardDigest {
    let title = string_prop(props, "title")
        .or_else(|| string_prop(props, "text"))
        .or_else(|| string_prop(props, "question"))
        .unwrap_or("Board update");
    let mut digest = BoardDigest {
        title: title.to_string(),
        line2: None,
        badge: None,
        urgency: None,
    };

    match kind {
        "status" => {
            if let Some((first, rest)) = title.split_once(';') {
                digest.title = first.trim().to_string();
                let rest = rest.trim();
                if !rest.is_empty() {
                    digest.line2 = Some(rest.to_string());
                }
            }
            digest.badge = string_prop(props, "state").map(str::to_string);
        }
        "ask" => {
            let status = string_prop(props, "status").unwrap_or("pending");
            if status == "answered" {
                digest.line2 =
                    string_prop(props, "answer").map(|answer| format!("answered: {answer}"));
                digest.badge = Some("answered".to_string());
            } else if status == "auto_proceeded" {
                digest.line2 = string_prop(props, "answer")
                    .map(|answer| format!("auto-proceeded: {answer}"))
                    .or_else(|| Some("auto-proceeded".to_string()));
                digest.badge = Some("auto_proceeded".to_string());
            } else {
                let option_count = props
                    .get("options")
                    .and_then(serde_json::Value::as_array)
                    .map_or(0, Vec::len);
                let recommended = props
                    .get("recommendedOptions")
                    .and_then(serde_json::Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(serde_json::Value::as_str)
                    .map(|label| format!("{label} (recommended)"))
                    .collect::<Vec<_>>();
                let default = props
                    .pointer("/silencePolicy/defaultDecision")
                    .and_then(serde_json::Value::as_str);
                let mut summary = Vec::new();
                if option_count > 0 {
                    summary.push(format!("{option_count} options"));
                }
                summary.extend(recommended);
                if let Some(default) = default {
                    summary.push(format!("default: {default}"));
                }
                digest.line2 = (!summary.is_empty()).then(|| summary.join(" · "));
                digest.badge = Some("ask".to_string());
                digest.urgency = Some(
                    string_prop(props, "urgency")
                        .unwrap_or("normal")
                        .to_string(),
                );
            }
        }
        "show" => {
            if let Some(language) = string_prop(props, "language") {
                let lines = string_prop(props, "body").map_or(0, |body| body.lines().count());
                digest.line2 = Some(format!("{language} · {lines} lines"));
            }
            digest.badge = Some("show".to_string());
        }
        "work" => {
            let status = string_prop(props, "status").unwrap_or("open");
            let blocker_count = props
                .get("blockedBy")
                .and_then(serde_json::Value::as_array)
                .map_or(0, Vec::len);
            digest.line2 = Some(format!(
                "{status} · {blocker_count} {}",
                if blocker_count == 1 {
                    "blocker"
                } else {
                    "blockers"
                }
            ));
            digest.badge = if props
                .get("ready")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false)
            {
                Some("READY".to_string())
            } else {
                Some(
                    match status {
                        "in_progress" => "in_progress",
                        "done" => "done",
                        _ => "blocked",
                    }
                    .to_string(),
                )
            };
        }
        "todos" => {
            let item_count = props
                .get("items")
                .and_then(serde_json::Value::as_array)
                .map_or(0, Vec::len);
            digest.title = string_prop(props, "title")
                .unwrap_or("Session todos")
                .to_string();
            digest.line2 = Some(format!(
                "{item_count} {}",
                if item_count == 1 { "item" } else { "items" }
            ));
            digest.badge = Some("todos".to_string());
        }
        _ => {}
    }

    digest
}

fn add_board_ask_answer_photos<'a>(
    conn: &Connection,
    blocks: impl IntoIterator<Item = &'a mut LiveBoardBlock>,
) -> rusqlite::Result<()> {
    let blocks = blocks
        .into_iter()
        .filter(|block| block.kind == "ask")
        .collect::<Vec<_>>();
    let request_id = |props: &serde_json::Value| {
        props
            .get("requestId")
            .or_else(|| props.get("requestID"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
    };
    let ids = blocks
        .iter()
        .filter_map(|block| request_id(&block.props))
        .collect::<Vec<_>>();
    let capabilities = crate::ask::response_photos::answer_photo_capabilities_in(conn, &ids)?;
    for block in blocks {
        let supported = request_id(&block.props)
            .and_then(|id| capabilities.get(&id).copied())
            .unwrap_or(false);
        block.props["answerPhotos"] = json!(supported);
        block.digest = Some(board_digest("ask", &block.props));
    }
    Ok(())
}

fn board_ask_props_with_projection(
    conn: &Connection,
    request: &AskRequest,
    projected: bool,
    now: i64,
) -> rusqlite::Result<serde_json::Value> {
    let state = board_ask_state(request);
    let status = match state.status {
        BoardAskStatus::Pending => "pending",
        BoardAskStatus::Answered => "answered",
        BoardAskStatus::Canceled => "canceled",
        BoardAskStatus::AutoProceeded => "auto_proceeded",
    };
    let options = request
        .options
        .as_ref()
        .map(|options| {
            options
                .iter()
                .map(|option| option.label.clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let recommended_options = request
        .options
        .as_ref()
        .map(|options| {
            options
                .iter()
                .filter(|option| option.recommended == Some(true))
                .map(|option| option.label.clone())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let mut props = json!({
        "requestId": request.request_id,
        "question": request.question,
        "options": options,
        "allowFreeText": matches!(request.answer_kind, prefrontal_core::ask::types::AskAnswerKind::FreeForm),
        "status": status,
    });
    if !recommended_options.is_empty() {
        props["recommendedOptions"] = json!(recommended_options);
    }
    if projected {
        props["askedAt"] = json!(request.asked_at);
        props["ageMs"] = json!(now.saturating_sub(request.asked_at).max(0));
        if let Some(answered_at) = request.answered_at {
            props["resolvedAt"] = json!(answered_at);
        } else if let Some(auto_proceeded_at) = request.auto_proceeded_at {
            props["resolvedAt"] = json!(auto_proceeded_at);
        }
    }
    if request.urgency.as_str() != "normal" {
        props["urgency"] = json!(request.urgency.as_str());
    }
    if let Some(answer) = state.answer {
        props["answer"] = json!(answer);
    }
    if (projected || state.status == BoardAskStatus::Pending)
        && (request.silence_policy.is_some() || request.default_decision.is_some())
    {
        let mut policy = serde_json::Map::new();
        if let Some(wait_until) = request.silence_policy.and_then(|policy| policy.wait_until) {
            policy.insert("waitUntil".to_string(), json!(wait_until));
        }
        if let Some(default) = request.default_decision.as_deref() {
            policy.insert("defaultDecision".to_string(), json!(default));
        }
        props["silencePolicy"] = serde_json::Value::Object(policy);
    }
    crate::ask::add_ask_extras_to_projection(conn, request, &mut props)?;
    Ok(props)
}

fn clamp_status_text(lane: BoardWriteLane, text: &str) -> (String, bool) {
    if lane != BoardWriteLane::Status || text.len() <= STATUS_TEXT_MAX_BYTES {
        return (text.to_string(), false);
    }
    let marker_bytes = STATUS_TRUNCATION_MARKER.len();
    let mut end = STATUS_TEXT_MAX_BYTES
        .saturating_sub(marker_bytes)
        .min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    (
        format!("{}{}", &text[..end], STATUS_TRUNCATION_MARKER),
        true,
    )
}

fn append_board_retirement_in_tx(
    conn: &Connection,
    room_id: &str,
    owner: &RoomIdentity,
    block: &LiveBoardBlock,
    now: i64,
    send_id: &str,
    fingerprint: &str,
) -> rusqlite::Result<RoomEventRecord> {
    append_event_with_lane(
        conn,
        room_id,
        RoomEventKind::BlockPost,
        RoomEventAuthor::member(owner),
        Some(block.lane),
        board_block_body(
            Some(&block.block_id),
            &block.kind,
            block.rev.saturating_add(1),
            block.props.clone(),
            Some(block.last_seq),
            true,
            send_id,
            fingerprint,
        ),
        now,
    )
}

fn retire_artifacts_to_make_room(
    conn: &Connection,
    room_id: &str,
    owner: &RoomIdentity,
    new_block_id: &str,
    current: Option<&LiveBoardBlock>,
    now: i64,
) -> rusqlite::Result<()> {
    let live_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM board_live_blocks
          WHERE room_id = ?1 AND lane = 'artifacts' AND retired = 0",
        params![room_id],
        |row| row.get(0),
    )?;
    let current_is_live_artifact = current.is_some_and(|block| {
        block.lane == BoardLane::Artifacts && !block.retired && block.block_id == new_block_id
    });
    let retire_count =
        (live_count + i64::from(!current_is_live_artifact) - ARTIFACT_LIVE_CAP).max(0);
    if retire_count == 0 {
        return Ok(());
    }

    let mut stmt = conn.prepare(
        "SELECT block_id, lane, body_json, last_event_seq, last_event_at_ms, retired
           FROM board_live_blocks
           WHERE room_id = ?1 AND lane = 'artifacts' AND retired = 0
             AND (?2 = 0 OR block_id != ?3)",
    )?;
    let mut candidates = stmt
        .query_map(
            params![room_id, i64::from(current_is_live_artifact), new_block_id],
            |row| {
                live_board_block_from_projection(
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                )
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // Keep the oldest-first retirement order in Rust so SQLite does not sort JSON bodies.
    candidates.sort_by_key(|block| (block.updated_at_ms, block.last_seq, block.block_id.clone()));
    for block in candidates.into_iter().take(retire_count as usize) {
        let send_id = format!(
            "board-artifact-cap:{}:{}:{}",
            room_id, block.block_id, block.last_seq
        );
        let fingerprint = request_fingerprint(json!({
            "operation": "board.retire",
            "blockId": block.block_id,
            "reason": "artifact_cap",
        }));
        append_board_retirement_in_tx(conn, room_id, owner, &block, now, &send_id, &fingerprint)?;
    }
    Ok(())
}

fn increment_status_truncations_in_tx(
    conn: &Connection,
    room_id: &str,
    now: i64,
    source_seq: i64,
) -> rusqlite::Result<()> {
    let current = load_board_live_block(conn, room_id, BOARD_HEALTH_BLOCK_ID)?;
    let mut props = normalized_board_health_props(
        current
            .as_ref()
            .filter(|block| !block.retired)
            .map(|block| &block.props),
    );
    let count = props
        .get("statusTruncations")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0)
        .saturating_add(1);
    props["statusTruncations"] = json!(count);
    add_cleanup_health_props(conn, &mut props)?;
    let send_id = format!("board-status-truncation-{source_seq}");
    let fingerprint = request_fingerprint(json!({
        "operation": "board.status_truncation",
        "sourceSeq": source_seq,
    }));
    let projection_seq = source_seq.saturating_add(1);
    let body = board_block_body(
        Some(BOARD_HEALTH_BLOCK_ID),
        "health",
        current
            .as_ref()
            .map_or(1, |block| block.rev.saturating_add(1)),
        props,
        current.as_ref().map(|block| block.last_seq),
        false,
        &send_id,
        &fingerprint,
    );
    let body_json = body_to_text(&body)?;

    // The truncation count describes projection health, not conversation history. Keep
    // its former logical sequence so board reads and later event sequence numbers stay
    // unchanged, but persist the health revision without a companion transcript row.
    // The caller's status send id remains the idempotency authority: a replay returns
    // before reaching this update, and both writes commit or roll back together.
    conn.execute(
        "INSERT INTO board_live_blocks (
             room_id, block_id, lane, body_json, last_event_seq, last_event_at_ms, retired
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0)
         ON CONFLICT(room_id, block_id) DO UPDATE SET
             lane = excluded.lane,
             body_json = excluded.body_json,
             last_event_seq = excluded.last_event_seq,
             last_event_at_ms = excluded.last_event_at_ms,
             retired = excluded.retired
         WHERE excluded.last_event_seq > board_live_blocks.last_event_seq",
        params![
            room_id,
            BOARD_HEALTH_BLOCK_ID,
            BoardLane::Status.as_str(),
            body_json,
            projection_seq,
            now,
        ],
    )?;
    Ok(())
}

fn board_block_body(
    block_id: Option<&str>,
    kind: &str,
    rev: i64,
    props: serde_json::Value,
    supersedes: Option<i64>,
    retired: bool,
    send_id: &str,
    fingerprint: &str,
) -> serde_json::Value {
    let digest = board_digest(kind, &props);
    let mut body = serde_json::Map::new();
    if let Some(block_id) = block_id {
        body.insert("blockId".to_string(), json!(block_id));
    }
    if let Some(supersedes) = supersedes {
        body.insert("supersedes".to_string(), json!(supersedes));
    }
    body.insert("kind".to_string(), json!(kind));
    body.insert("blockType".to_string(), json!(kind));
    body.insert("rev".to_string(), json!(rev));
    body.insert("props".to_string(), props);
    body.insert("digest".to_string(), json!(digest));
    body.insert("retired".to_string(), json!(retired));
    body.insert("sendId".to_string(), json!(send_id));
    body.insert("requestFingerprint".to_string(), json!(fingerprint));
    serde_json::Value::Object(body)
}

#[cfg(any(test, feature = "test-support"))]
fn ensure_board_room(
    conn: &Connection,
    owner: &RoomIdentity,
    now: i64,
    caller_is_primary: bool,
) -> rusqlite::Result<String> {
    if owner.harness == BOARD_HUMAN_HARNESS {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            "the ck-app identity is reserved for the board human seat",
        );
    }
    let room_id = board_room_id(owner);
    if let Some(room) = load_room(conn, &room_id)? {
        if room.mode != RoomKind::Board || room.created_by != *owner {
            return sql_bail(
                RoomStoreErrorCode::AlreadyExists,
                format!("room {room_id} is not the requested session board"),
            );
        }
        let members = load_members(conn, &room_id)?;
        let human = board_human_identity(owner);
        if members.len() != 2
            || !members.iter().any(|member| member.identity == *owner)
            || !members.iter().any(|member| member.identity == human)
        {
            return sql_bail(
                RoomStoreErrorCode::Storage,
                format!("board room {room_id} does not have its fixed two-seat membership"),
            );
        }
        if caller_is_primary {
            conn.execute(
                "UPDATE rooms SET is_primary = 1 WHERE room_id = ?1",
                params![room_id],
            )?;
        }
        return Ok(room_id);
    }

    if !caller_is_primary {
        return sql_bail(
            RoomStoreErrorCode::NotFound,
            "board room is unavailable until a primary Fonso session registers it",
        );
    }

    conn.execute(
        "INSERT INTO rooms (
           room_id, mode, join_policy, title, created_by_harness, created_by_session_id, state,
           is_primary, agenda_json, min_quorum, start_deadline_at, entry_grace_ms, stage_timeout_ms,
           adjourn_deadline_ms, max_meeting_lifetime_ms, start_policy, created_at,
           updated_at, state_changed_at, next_driver_at
         ) VALUES (?1, 'board', 'invite_only', ?2, ?3, ?4, 'active', 1, NULL, 1, 0, 0, 0, 0, 0,
                   'start_without', ?5, ?5, ?5, NULL)",
        params![
            room_id,
            format!("Board for {}", owner.session_id),
            owner.harness,
            owner.session_id,
            now,
        ],
    )?;
    insert_member(
        conn,
        &room_id,
        &RoomInviteeInput {
            identity: owner.clone(),
            agent_id: None,
            display_name: None,
            role: RoomMemberRole::Chair,
            last_route: None,
        },
        RoomRsvp::Accepted,
        now,
    )?;
    let human = board_human_identity(owner);
    insert_member(
        conn,
        &room_id,
        &RoomInviteeInput {
            identity: human.clone(),
            agent_id: None,
            display_name: Some("User".to_string()),
            role: RoomMemberRole::Human,
            last_route: None,
        },
        RoomRsvp::Accepted,
        now,
    )?;
    append_event(
        conn,
        &room_id,
        RoomEventKind::Enter,
        RoomEventAuthor::member(owner),
        json!({"implicitBoardSeat": true}),
        now,
    )?;
    append_event(
        conn,
        &room_id,
        RoomEventKind::Enter,
        RoomEventAuthor::member(&human),
        json!({"implicitBoardSeat": true}),
        now,
    )?;
    Ok(room_id)
}

/// Read-only board access must not create the board room or change a session's
/// primary marker. Board creation and primary marking belong to mutating paths.
fn require_board_room(conn: &Connection, owner: &RoomIdentity) -> rusqlite::Result<String> {
    if owner.harness == BOARD_HUMAN_HARNESS {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            "the ck-app identity is reserved for the board human seat",
        );
    }
    let room_id = board_room_id(owner);
    let room = load_room(conn, &room_id)?.ok_or_else(|| {
        sql_room_error(room_error(
            RoomStoreErrorCode::NotFound,
            "board room is unavailable until a primary Fonso session registers it",
        ))
    })?;
    if room.mode != RoomKind::Board || room.created_by != *owner {
        return sql_bail(
            RoomStoreErrorCode::AlreadyExists,
            format!("room {room_id} is not the requested session board"),
        );
    }
    // Authorization needs only the two seats' identities. `load_members` also
    // joins each seat's registry display name through the `agent` view, which
    // costs far more, and every board read runs this check once per board.
    let seats = conn
        .prepare_cached("SELECT harness, session_id FROM room_members WHERE room_id = ?1")?
        .query_map(params![room_id], |row| {
            Ok(RoomIdentity::new(
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let human = board_human_identity(owner);
    if seats.len() != 2 || !seats.contains(owner) || !seats.contains(&human) {
        return sql_bail(
            RoomStoreErrorCode::Storage,
            format!("board room {room_id} does not have its fixed two-seat membership"),
        );
    }
    Ok(room_id)
}

fn validate_board_send_id(send_id: &str) -> rusqlite::Result<()> {
    if send_id.trim().is_empty() {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            "send_id must be non-empty",
        );
    }
    ensure_payload_bytes(send_id, 512, "send_id")
}

fn board_ask_state(request: &prefrontal_core::ask::types::AskRequest) -> BoardAskState {
    if request.answered_at.is_some() {
        BoardAskState {
            status: BoardAskStatus::Answered,
            answer: request.answer.clone(),
        }
    } else if request.canceled_at.is_some() {
        BoardAskState {
            status: BoardAskStatus::Canceled,
            answer: None,
        }
    } else if request.auto_proceeded_at.is_some() {
        BoardAskState {
            status: BoardAskStatus::AutoProceeded,
            answer: request.answer.clone(),
        }
    } else {
        BoardAskState {
            status: BoardAskStatus::Pending,
            answer: None,
        }
    }
}

fn board_block_post_in_tx(
    conn: &Connection,
    room_id: &str,
    owner: &RoomIdentity,
    input: &BoardPostInput,
    now: i64,
) -> rusqlite::Result<BoardPostOutcome> {
    board_block_post_in_tx_with_fingerprint(conn, room_id, owner, input, now, None)
}

fn board_block_post_in_tx_with_fingerprint(
    conn: &Connection,
    room_id: &str,
    owner: &RoomIdentity,
    input: &BoardPostInput,
    now: i64,
    fingerprint_override: Option<&str>,
) -> rusqlite::Result<BoardPostOutcome> {
    step(Step::BoardValidate);
    validate_board_send_id(&input.send_id)?;
    if input.text.is_some() {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            "board.update post accepts a block payload, not text",
        );
    }
    if input.lane == BoardWriteLane::Asks || input.lane == BoardWriteLane::Work {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            "projection-owned board lanes cannot be posted",
        );
    }
    let kind = input
        .block_type
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            sql_room_error(room_error(
                RoomStoreErrorCode::InvalidRequest,
                "kind is required for a board post",
            ))
        })?;
    if kind == "work" || kind == "ask" || kind == "todos" {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            format!("board kind {kind} is projection-owned and cannot be posted"),
        );
    }
    ensure_payload_bytes(kind, 256, "board kind")?;
    let block_id = input
        .block_id
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            sql_room_error(room_error(
                RoomStoreErrorCode::InvalidRequest,
                "blockId is required for a board post",
            ))
        })?;
    ensure_payload_bytes(block_id, 512, "block_id")?;
    let props = input.props.clone().unwrap_or_else(|| json!({}));
    if input.lane == BoardWriteLane::Status {
        validate_status_main_props(&props)?;
    }
    let status_truncated = false;
    ensure_payload_bytes(
        &serde_json::to_string(&props).map_err(json_err)?,
        MINUTES_MAX_BYTES,
        "board props",
    )?;
    step(Step::BoardLoad);
    let current = load_board_live_block(conn, room_id, block_id)?;
    step(Step::BoardValidate);
    let rev = input.rev.unwrap_or_else(|| {
        current
            .as_ref()
            .map_or(1, |block| block.rev.saturating_add(1))
    });
    if rev <= 0 {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            "board rev must be positive",
        );
    }
    let fingerprint = fingerprint_override.map(str::to_string).unwrap_or_else(|| {
        board_post_request_fingerprint(input.lane, kind, input.rev, &props, Some(block_id))
    });
    if let SendIdReplay::Match(event) = board_send_id_replay(
        conn,
        room_id,
        owner,
        RoomEventKind::BlockPost,
        &input.send_id,
        &fingerprint,
    )? {
        return Ok(BoardPostOutcome {
            seq: event.seq,
            block_id: event
                .body
                .get("blockId")
                .and_then(|value| value.as_str())
                .map(str::to_string),
            rev: event.body.get("rev").and_then(|value| value.as_i64()),
            superseded: event.body.get("supersedes").is_some(),
        });
    }
    if current.as_ref().is_some_and(|block| rev <= block.rev) {
        return sql_bail(
            RoomStoreErrorCode::InvalidRequest,
            format!("board rev {rev} must exceed the current revision"),
        );
    }
    step(Step::BoardBuild);
    if input.lane == BoardWriteLane::Artifacts {
        retire_artifacts_to_make_room(conn, room_id, owner, block_id, current.as_ref(), now)?;
    }
    let event = append_event_with_lane(
        conn,
        room_id,
        RoomEventKind::BlockPost,
        RoomEventAuthor::member(owner),
        Some(input.lane.board_lane()),
        board_block_body(
            Some(block_id),
            kind,
            rev,
            props,
            current.as_ref().map(|block| block.last_seq),
            false,
            &input.send_id,
            &fingerprint,
        ),
        now,
    )?;
    if status_truncated {
        increment_status_truncations_in_tx(conn, room_id, now, event.seq)?;
    }
    Ok(BoardPostOutcome {
        seq: event.seq,
        block_id: Some(block_id.to_string()),
        rev: Some(rev),
        superseded: current.is_some(),
    })
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn mark_board_session_primary_conn(
    conn: &Connection,
    owner: &RoomIdentity,
    display_name: Option<&str>,
    now: i64,
) -> rusqlite::Result<()> {
    let _announce = crate::bus_outbox::RoomAnnounceScope::system("board");
    let room_id = ensure_board_room(conn, owner, now, true)?;
    // The fixed owner seat has no invitation to supply its name. Registration
    // takes the name from the registry so observers can label the head.
    if let Some(name) = display_name.map(str::trim).filter(|name| !name.is_empty()) {
        let key = address_key(conn, &room_id, owner)?;
        conn.execute(
            "UPDATE room_members SET display_name = ?1, updated_at = ?2
              WHERE room_id = ?3 AND member_key = ?4
                AND (display_name IS NULL OR display_name != ?1)",
            params![name, now, room_id, key],
        )?;
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// Mark a session board as primary before any enforcement candidate can be registered.
    #[cfg(any(test, feature = "test-support"))]
    pub fn mark_board_session_primary(
        &self,
        owner: &RoomIdentity,
        display_name: Option<&str>,
        now: i64,
    ) -> Result<(), RoomStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            mark_board_session_primary_conn(&tx, owner, display_name, now)?;
            tx.commit()?;
            Ok(())
        })
        .map_err(err)
    }

    pub fn invite_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &InviteRoomInput,
    ) -> RoomMutationResult {
        self.invite_with_operator(room_id, caller, input, None)
    }

    /// `operator` is set only for a call from the operator's own device route.
    /// That caller is refused in an adjourned or cancelled room, is seated in a
    /// channel the same way its first post seats it, and may then invite into
    /// any active channel. In a meeting it must already be a member, with the
    /// same chair-or-human rule every caller has.
    pub fn invite_with_operator(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &InviteRoomInput,
        operator: Option<&OperatorRoomCaller>,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        let fingerprint = request_fingerprint(json!({
            "invitee": target_json(&input.invitee.identity),
            "displayName": input.invitee.display_name,
            "role": input.invitee.role.as_str(),
        }));
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::invite_in_tx(tx, room_id, caller, input, operator, now, &fingerprint)
        })
    }

    fn invite_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &InviteRoomInput,
        operator: Option<&OperatorRoomCaller>,
        now: i64,
        fingerprint: &str,
    ) -> rusqlite::Result<()> {
        let room = require_room(tx, room_id)?;
        if let Some(operator) = operator {
            ensure_not_terminal(&room)?;
            operator_calls::MemberWrite::Invite.prepare_caller(tx, &room, operator, now)?;
        }
        let caller_member = require_member(tx, room_id, caller)?;
        invite_authorization::ensure_invite_controller(
            tx,
            &room,
            &caller_member,
            operator.is_some(),
        )?;
        if let Some(request_id) = input
            .request_id
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            if matches!(
                send_id_replay(
                    tx,
                    room_id,
                    caller,
                    RoomEventKind::Invite,
                    request_id,
                    &fingerprint,
                )?,
                SendIdReplay::Match(_)
            ) {
                return Ok(());
            }
        }
        let existing = match input.invitee.agent_id.as_deref() {
            Some(agent) if input.invitee.identity.is_pending_seat() => {
                load_member_by_agent_id(tx, room_id, agent)?
            }
            _ => load_member(tx, room_id, &input.invitee.identity)?,
        };
        if let Some(existing) = existing {
            if existing.role == input.invitee.role
                && existing.display_name == input.invitee.display_name
            {
                if operator.is_some() {
                    return sql_bail(RoomStoreErrorCode::AlreadyExists, OPERATOR_ALREADY_INVITED);
                }
                return Ok(());
            }
            return sql_bail(
                RoomStoreErrorCode::AlreadyExists,
                "member already exists with different invite parameters",
            );
        }
        match room.mode {
            RoomKind::Meeting => ensure_room_state(&room, &[RoomState::Convened])?,
            RoomKind::Channel => ensure_room_state(&room, &[RoomState::Active])?,
            RoomKind::Board => unreachable!("board mutations are rejected before dispatch"),
        }
        let invitee_rsvp = if room.mode == RoomKind::Channel {
            RoomRsvp::Accepted
        } else {
            RoomRsvp::Invited
        };
        insert_member(tx, room_id, &input.invitee, invitee_rsvp, now)?;
        check_local_probe_room_membership(tx, room_id)?;
        let mut invite_body = json!({
            "target": target_json(&input.invitee.identity),
            "role": input.invitee.role.as_str(),
        });
        if input.request_id.is_some() {
            let body = invite_body
                .as_object_mut()
                .expect("invite body is an object");
            body.insert(
                "displayName".to_string(),
                serde_json::to_value(&input.invitee.display_name)
                    .expect("invite display name serializes"),
            );
            body.insert(
                "requestID".to_string(),
                serde_json::to_value(&input.request_id).expect("invite request id serializes"),
            );
            body.insert(
                "requestFingerprint".to_string(),
                serde_json::Value::String(fingerprint.to_string()),
            );
        }
        append_event(
            tx,
            room_id,
            RoomEventKind::Invite,
            RoomEventAuthor::member(caller),
            invite_body,
            now,
        )?;
        if room.mode == RoomKind::Channel {
            append_event(
                tx,
                room_id,
                RoomEventKind::Enter,
                RoomEventAuthor::member(&input.invitee.identity),
                json!({"implicitInviteAccept": true}),
                now,
            )?;
        }
        if let Some(operator) = operator {
            audit_operator_call(tx, room_id, "invite", operator, now)?;
        }
        Ok(())
    }

    pub fn rsvp_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RsvpRoomInput,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::rsvp_in_tx(tx, room_id, caller, input, now)
        })
    }

    pub fn enter_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &EnterRoomInput,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::enter_in_tx(tx, room_id, caller, input, now)
        })
    }

    pub fn join_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        caller_agent_id: Option<&str>,
        input: &EnterRoomInput,
    ) -> RoomMutationResult {
        self.join_with_operator(room_id, caller, caller_agent_id, input, None)
    }

    pub fn join_with_operator(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        caller_agent_id: Option<&str>,
        input: &EnterRoomInput,
        operator: Option<&OperatorRoomCaller>,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        let fingerprint = request_fingerprint(json!({}));
        let mut outcome = self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::join_in_tx(tx, room_id, caller, input, now, caller_agent_id, operator)
        })?;

        if outcome
            .events
            .iter()
            .any(|event| event.kind == RoomEventKind::Joined)
        {
            return Ok(outcome);
        }
        if let Some(send_id) = input.send_id.as_deref().filter(|value| !value.is_empty()) {
            let replay_events = self
                .with_conn(|conn| {
                    let Some(event) = find_send_id_event(conn, room_id, caller, send_id)? else {
                        return Ok(None);
                    };
                    if event.kind == RoomEventKind::Enter {
                        return Ok(None);
                    }
                    let joined = match send_id_replay(
                        conn,
                        room_id,
                        caller,
                        RoomEventKind::Joined,
                        send_id,
                        &fingerprint,
                    )? {
                        SendIdReplay::Match(event) => event,
                        SendIdReplay::Absent => return Ok(None),
                    };
                    let enter = conn.query_row(
                        "SELECT * FROM room_events WHERE room_id = ?1 AND seq = ?2",
                        params![room_id, joined.seq + 1],
                        room_event_decoder(conn, room_id)?,
                    )?;
                    Ok(Some(vec![joined, enter]))
                })
                .map_err(|error| mutation_error(err(error), None))?;
            if let Some(events) = replay_events {
                outcome.events = events;
            }
        }
        Ok(outcome)
    }

    pub fn leave_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &LeaveRoomInput,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::leave_in_tx(tx, room_id, caller, None, now, false)
        })
    }

    fn leave_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        agent_id: Option<&str>,
        now: i64,
        operator: bool,
    ) -> rusqlite::Result<()> {
        let room = require_room(tx, room_id)?;
        let member = require_leaving_member(tx, room_id, caller, agent_id, operator)?;
        let events = load_control_events(tx, room_id)?;
        if identity_has_already_left(tx, room_id, &events, &member)? {
            if operator {
                return sql_bail(RoomStoreErrorCode::UnknownMember, OPERATOR_ALREADY_LEFT);
            }
            return Ok(());
        }
        ensure_not_terminal(&room)?;
        ensure_reachable_membership_after_member_removal(tx, &room, &member)?;
        let body = if member.agent_id.is_some() {
            json!({"memberKey": member_key(&member)})
        } else {
            json!({})
        };
        let author = RoomEventAuthor::member(&member.identity);
        append_event(tx, room_id, RoomEventKind::Leave, author.clone(), body, now)?;
        // Chair succession is intentionally not automatic. If an active meeting's chair
        // departs, the existing adjourn deadline remains its bounded path to terminal state.
        // Auto-adjourn minutes preserve that departure so the headless interval is auditable.
        if let Some(holder) = fold_stage_holder(&events) {
            if holder.holder == member.identity || holder.holder == *caller {
                append_event(
                    tx,
                    room_id,
                    RoomEventKind::StageRelease,
                    author,
                    body_target_holder(&holder),
                    now,
                )?;
            }
        }
        Ok(())
    }

    /// Take an agent out of a room on the operator's behalf. Reach matches the
    /// operator's invite: any open channel, or a meeting the operator already
    /// belongs to. The member row is deleted, so the agent stops being a member
    /// and later posts record no obligations for it; its pending room-post
    /// obligations, undelivered room wakes and posts grouped for a pending wake go with
    /// it. The transcript gets the leave event a voluntary leave writes, marked
    /// with `REMOVED_BY_OPERATOR_REASON`, and a stage the member holds is
    /// released the way leave releases it.
    pub fn remove_member_with_operator(
        &self,
        room_id: &str,
        input: &RemoveRoomMemberInput,
        operator: &OperatorRoomCaller,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::remove_member_in_tx(tx, room_id, input, operator, now)
        })
    }

    fn remove_member_in_tx(
        tx: &Connection,
        room_id: &str,
        input: &RemoveRoomMemberInput,
        operator: &OperatorRoomCaller,
        now: i64,
    ) -> rusqlite::Result<()> {
        let caller = operator_identity();
        let fingerprint = request_fingerprint(json!({
            "operation": "rooms.remove",
            "target": input.target.fingerprint_value(),
        }));
        let send_id = input.send_id.as_deref().filter(|value| !value.is_empty());
        let room = require_room(tx, room_id)?;
        // A retry is answered before any rule runs: the member is already
        // gone, so the checks below would refuse what has succeeded.
        if let Some(send_id) = send_id {
            if operator_calls::operator_removal_replayed(
                tx,
                room_id,
                &caller,
                send_id,
                &fingerprint,
            )? {
                return Ok(());
            }
        }
        ensure_not_terminal(&room)?;
        operator_calls::MemberWrite::Remove.prepare_caller(tx, &room, operator, now)?;
        let operator_member = require_member(tx, room_id, &caller)?;
        ensure_controller(&room, &operator_member, true)?;
        let member = match &input.target {
            RoomMemberTarget::Identity(identity) if *identity == caller => {
                return sql_bail(RoomStoreErrorCode::Forbidden, REMOVE_SELF_REFUSAL);
            }
            RoomMemberTarget::Identity(identity) => require_member(tx, room_id, identity)?,
            RoomMemberTarget::AgentId(agent_id) => load_member_by_agent_id(tx, room_id, agent_id)?
                .ok_or_else(|| {
                    sql_room_error(room_error(
                        RoomStoreErrorCode::UnknownMember,
                        format!("{agent_id} is not a member of {room_id}"),
                    ))
                })?,
        };
        if member.identity == caller {
            return sql_bail(RoomStoreErrorCode::Forbidden, REMOVE_SELF_REFUSAL);
        }
        if member.role == RoomMemberRole::Chair || member.identity == room.created_by {
            return sql_bail(RoomStoreErrorCode::Forbidden, REMOVE_CHAIR_REFUSAL);
        }
        let Some(agent_id) = member
            .agent_id
            .clone()
            .filter(|_| member.role != RoomMemberRole::Human)
        else {
            return sql_bail(RoomStoreErrorCode::Forbidden, REMOVE_PERSON_REFUSAL);
        };
        ensure_reachable_membership_after_member_removal(tx, &room, &member)?;
        let events = load_control_events(tx, room_id)?;
        // Read the stage before the member row goes: matching a holder to a
        // member resolves through that row.
        let held_stage = match fold_stage_holder(&events) {
            Some(holder) if stage_holder_matches_member(tx, room_id, &holder.holder, &member)? => {
                Some(holder)
            }
            _ => None,
        };
        // The leave is appended while the row still exists, so the event
        // records the member's stable key for later presence reads.
        append_event(
            tx,
            room_id,
            RoomEventKind::Leave,
            RoomEventAuthor::member(&member.identity),
            json!({
                "reason": REMOVED_BY_OPERATOR_REASON,
                "removedBy": target_json(&caller),
                "operatorDevice": operator.device,
                "operatorSendId": send_id,
                "requestFingerprint": fingerprint,
            }),
            now,
        )?;
        if let Some(holder) = held_stage {
            append_event(
                tx,
                room_id,
                RoomEventKind::StageRelease,
                RoomEventAuthor::member(&member.identity),
                body_target_holder(&holder),
                now,
            )?;
        }
        drop_member_room_wakes(tx, room_id, &agent_id, now)?;
        tx.execute(
            "DELETE FROM room_members WHERE room_id = ?1 AND member_key = ?2",
            params![room_id, stored_seat_key(tx, &member)?],
        )?;
        audit_operator_call(tx, room_id, "remove", operator, now)?;
        Ok(())
    }

    fn prepare_post_history(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomPostInput,
    ) -> Result<PreparedPostHistory, crate::CoreStoreError> {
        self.with_read(|read| {
            let head = head_seq(read, room_id)?;
            let Some(room) = load_room(read, room_id)?.filter(|room| room.mode != RoomKind::Board)
            else {
                return Ok(PreparedPostHistory {
                    head,
                    events: Vec::new(),
                });
            };
            let replay = match input.send_id.as_deref().filter(|id| !id.is_empty()) {
                Some(id) => find_send_id_event(read, room_id, caller, id)?.is_some(),
                None => false,
            };
            let events =
                if room.mode == RoomKind::Channel && (input.reply_to_seq.is_none() || replay) {
                    load_channel_root_post_history_raw(read, room_id)?
                } else {
                    // Replies need parent chains and meeting thread participants.
                    // Decode their full history on a reader, never on the writer.
                    read.prepare("SELECT * FROM room_events WHERE room_id=?1 ORDER BY seq ASC")?
                        .query_map([room_id], row_to_event)?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                };
            Ok(PreparedPostHistory { head, events })
        })
    }

    pub fn post_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomPostInput,
    ) -> RoomMutationResult {
        self.post_with_events_with_urgent(room_id, caller, input, false)
    }

    /// Persist the module-owned urgent bit in the event body consumed by the
    /// room-post cadence producer. Channel urgency reaches addressed members;
    /// only the chair's policy-enabled break-through bypasses mute.
    pub fn post_with_events_with_urgent(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomPostInput,
        urgent: bool,
    ) -> RoomMutationResult {
        self.post_with_operator(room_id, caller, input, urgent, None)
    }

    pub fn post_with_operator(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomPostInput,
        urgent: bool,
        operator: Option<&OperatorRoomCaller>,
    ) -> RoomMutationResult {
        self.post_with_operator_and_attestation(room_id, caller, input, urgent, operator, &[])
    }

    pub fn room_post_seq_for_send(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        send_id: &str,
    ) -> Result<Option<i64>, RoomStoreError> {
        self.with_read(|conn| {
            Ok(find_send_id_event(conn, room_id, caller, send_id)?
                .filter(|event| event.kind == RoomEventKind::Post)
                .map(|event| event.seq))
        })
        .map_err(err)
    }

    pub fn signal_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomSignalInput,
    ) -> RoomMutationResult {
        self.signal_with_operator(room_id, caller, input, None)
    }

    pub fn signal_with_operator(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomSignalInput,
        operator: Option<&OperatorRoomCaller>,
    ) -> RoomMutationResult {
        if let Some(note) = &input.note {
            ensure_payload_bytes(note, SIGNAL_NOTE_MAX_BYTES, "note")
                .map_err(|e| mutation_error(err(e), None))?;
        }
        if input.seq.is_some() {
            // Refuse an invalid target before applying any due room transitions.
            self.with_read(|conn| {
                Self::validate_local_signal_target(conn, room_id, caller, input, operator.is_some())
            })
            .map_err(|e| mutation_error(err(e), None))?;
        }
        let now = input.now.unwrap_or_else(now_ms);
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::signal_in_tx(tx, room_id, caller, input, now, operator)
        })
    }

    pub fn poll_open_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollOpenInput,
    ) -> RoomMutationResult {
        if input.question.trim().is_empty() {
            return Err(mutation_error(
                room_error(RoomStoreErrorCode::Validation, "poll question is required"),
                None,
            ));
        }
        if !poll_options_are_valid(&input.options) {
            return Err(mutation_error(
                room_error(
                    RoomStoreErrorCode::Validation,
                    format!(
                        "poll options must contain {POLL_OPTION_MIN_COUNT}..={POLL_OPTION_MAX_COUNT} unique non-empty values"
                    ),
                ),
                None,
            ));
        }
        let now = input.now.unwrap_or_else(now_ms);
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::poll_open_in_tx(tx, room_id, caller, input, now)
        })
    }

    pub fn poll_vote_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollVoteInput,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::poll_vote_in_tx(tx, room_id, caller, input, now)
        })
    }

    pub fn poll_close_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollCloseInput,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::poll_close_in_tx(tx, room_id, caller, input, now)
        })
    }

    pub fn grant_stage_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &GrantStageInput,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        let mut outcome = self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::grant_stage_in_tx(tx, room_id, caller, input, now)
        })?;

        let appended_grant = outcome
            .events
            .iter()
            .find(|event| event.kind == RoomEventKind::StageGrant);
        let grant_event = if let Some(event) = appended_grant {
            event.clone()
        } else if let Some(send_id) = input.send_id.as_deref().filter(|s| !s.is_empty()) {
            self.with_conn(|conn| {
                let target_member = require_member(conn, room_id, &input.target)?;
                let fingerprint = grant_fingerprint(&target_member);
                match send_id_replay(
                    conn,
                    room_id,
                    caller,
                    RoomEventKind::StageGrant,
                    send_id,
                    &fingerprint,
                )? {
                    SendIdReplay::Match(event) => Ok(event),
                    SendIdReplay::Absent => sql_bail(
                        RoomStoreErrorCode::InvalidRequest,
                        "grant replay receipt is missing",
                    ),
                }
            })
            .map_err(|error| mutation_error(err(error), None))?
        } else {
            return Ok(outcome);
        };
        let generation = grant_event
            .body
            .get("generation")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| {
                mutation_error(
                    room_error(
                        RoomStoreErrorCode::Validation,
                        "grant event has no generation",
                    ),
                    None,
                )
            })?;
        outcome.grant = Some(GrantStageOutcome {
            target: input.target.clone(),
            generation,
            grant_seq: grant_event.seq,
            deduped: appended_grant.is_none(),
        });
        Ok(outcome)
    }

    pub fn release_stage_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &ReleaseStageInput,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::release_stage_in_tx(tx, room_id, caller, input, now)
        })
    }

    pub fn agenda_advance_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AgendaAdvanceInput,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::agenda_advance_in_tx(tx, room_id, caller, input, now)
        })
    }

    pub fn adjourn_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AdjournRoomInput,
    ) -> RoomMutationResult {
        if let Some(minutes) = &input.minutes {
            let text = serde_json::to_string(minutes).map_err(|e| {
                mutation_error(
                    room_error(RoomStoreErrorCode::Validation, e.to_string()),
                    None,
                )
            })?;
            if text.len() > MINUTES_MAX_BYTES {
                return Err(mutation_error(
                    room_error(
                        RoomStoreErrorCode::PayloadTooLarge,
                        format!(
                            "minutes exceeds {MINUTES_MAX_BYTES} bytes (submitted {})",
                            text.len()
                        ),
                    ),
                    None,
                ));
            }
        }
        let now = input.now.unwrap_or_else(now_ms);
        self.run_room_mutation_with_events(room_id, now, false, |tx| {
            Self::adjourn_in_tx(tx, room_id, caller, input, now, false)
        })
    }

    fn adjourn_in_tx(
        tx: &Connection,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AdjournRoomInput,
        now: i64,
        operator: bool,
    ) -> rusqlite::Result<()> {
        let room = require_room(tx, room_id)?;
        if operator && room.mode == RoomKind::Channel {
            ensure_not_terminal(&room)?;
        } else {
            let member = require_member(tx, room_id, caller)?;
            ensure_controller(&room, &member, operator)?;
        }
        if room.state == RoomState::Adjourned {
            return Ok(());
        }
        ensure_room_state(&room, &[RoomState::Active])?;
        append_event(
            tx,
            room_id,
            RoomEventKind::Adjourn,
            RoomEventAuthor::member(caller),
            json!({"reason":"manual", "minutes": input.minutes.clone()}),
            now,
        )?;
        Ok(())
    }

    pub fn ack_with_events(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AckRoomInput,
    ) -> RoomMutationResult {
        self.ack_with_operator(room_id, caller, input, None)
    }

    pub fn ack_with_operator(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AckRoomInput,
        operator: Option<&OperatorRoomCaller>,
    ) -> RoomMutationResult {
        let now = input.now.unwrap_or_else(now_ms);
        let ack = |tx: &Connection, shared: bool| {
            let room = require_room(tx, room_id)?;
            if let Some(operator) = operator {
                authorize_operator_participation(tx, &room, OperatorRoomAction::Ack)?;
                if !shared {
                    prepare_operator_member(tx, &room, operator, now)?;
                }
                // Observer reads do not write served_seq. Only the attested
                // operator can acknowledge directly, bounded by committed history.
                tx.execute(
                    "UPDATE room_members SET served_seq = MAX(served_seq, ?2)
                      WHERE room_id = ?1 AND member_key = ?3",
                    params![
                        room_id,
                        input.ack_seq.min(head_seq(tx, room_id)?),
                        address_key(tx, room_id, &operator_identity())?
                    ],
                )?;
                audit_operator_call(tx, room_id, "ack", operator, now)?;
            }
            apply_ack_in_tx(tx, room_id, caller, input.ack_seq, input.watermark_seq, now)
        };
        self.run_room_mutation_with_post_history(
            room_id,
            now,
            true,
            None,
            |tx, _| ack(tx, false).map(|()| None),
            |tx, mode, _| {
                if mode != "hub" {
                    return Ok(None);
                }
                // Ack is a delivery cursor, not a shared transcript mutation.
                tx.execute_batch("SAVEPOINT hub_room_ack")?;
                if let Err(error) = ack(tx, true) {
                    tx.execute_batch("ROLLBACK TO hub_room_ack; RELEASE hub_room_ack")?;
                    return Err(error);
                }
                tx.execute_batch("RELEASE hub_room_ack")?;
                Ok(Some(RoomMutationOutcome {
                    snapshot: snapshot(tx, room_id)?,
                    events: vec![],
                    grant: None,
                }))
            },
            |value| value,
        )
    }

    pub fn room_permissions(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        operator: bool,
    ) -> Result<RoomPermissions, RoomStoreError> {
        self.with_read(|conn| room_permissions_in(conn, room_id, caller, operator))
            .map_err(err)
    }

    pub fn apply_due_room_transitions_with_events(
        &self,
        room_id: &str,
        now: i64,
    ) -> RoomMutationResult {
        let _announce = crate::bus_outbox::RoomAnnounceScope::system("deadline_sweep");
        self.run_room_mutation_with_events(room_id, now, true, |_tx| Ok(()))
    }

    pub fn attach_board_lane(
        &self,
        owner: &RoomIdentity,
        lane_id: &str,
        target_id: &str,
        now: i64,
    ) -> Result<BoardPostOutcome, RoomStoreError> {
        let _announce = crate::bus_outbox::RoomAnnounceScope::system("board");
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let room_id = require_board_room(&tx, owner)?;
            let current = load_board_live_block(&tx, &room_id, lane_id)?
                .filter(|block| !block.retired && block.kind == "lane")
                .ok_or_else(|| {
                    sql_room_error(room_error(
                        RoomStoreErrorCode::UnknownBlock,
                        format!("unknown live lane {lane_id}"),
                    ))
                })?;
            if !attachment_exists(&tx, target_id)? {
                return sql_bail(
                    RoomStoreErrorCode::Validation,
                    format!("lane.attach references unknown target {target_id:?}"),
                );
            }
            let mut props = current.props.clone();
            let attach = props
                .as_object_mut()
                .ok_or_else(|| {
                    sql_room_error(room_error(
                        RoomStoreErrorCode::Validation,
                        "lane props are not an object",
                    ))
                })?
                .entry("attach")
                .or_insert_with(|| json!([]));
            let attach = attach.as_array_mut().ok_or_else(|| {
                sql_room_error(room_error(
                    RoomStoreErrorCode::Validation,
                    "lane.attach is not an array",
                ))
            })?;
            if !attach.iter().any(|value| value.as_str() == Some(target_id)) {
                attach.push(json!(target_id));
            }
            let post = BoardPostInput {
                lane: BoardWriteLane::Lanes,
                block_type: Some("lane".to_string()),
                rev: Some(current.rev.saturating_add(1)),
                props: Some(props),
                text: None,
                block_id: Some(lane_id.to_string()),
                send_id: mint_id(&tx, "laneop")?,
                now: Some(now),
            };
            let outcome = board_block_post_in_tx(&tx, &room_id, owner, &post, now)?;
            tx.commit()?;
            Ok(outcome)
        })
        .map_err(err)
    }

    /// Read only the newest status block for each supplied board owner. Normal
    /// reads use the materialized projection; a board missing its migration marker
    /// falls back to the event fold used by `board_state`.
    pub fn fleet_board_statuses(
        &self,
        owners: &[RoomIdentity],
    ) -> Result<Vec<FleetBoardStatus>, RoomStoreError> {
        self.fleet_board_status_read_calls
            .fetch_add(1, Ordering::Relaxed);
        self.with_read(|conn| fleet_board_statuses_in_connection(conn, owners))
            .map_err(err)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn board_state(
        &self,
        owner: &RoomIdentity,
        input: &BoardStateInput,
        caller_is_primary: bool,
    ) -> Result<BoardState, RoomStoreError> {
        let mut input = input.clone();
        input.if_version = None;
        match self.board_state_if_changed(owner, &input, caller_is_primary)? {
            BoardStateReply::State(state) => Ok(state),
            BoardStateReply::Unchanged { .. } => unreachable!("unconditional board read"),
        }
    }

    /// Whether `owner` is a primary board session, read from committed rows
    /// without taking the writer lock. See `board_caller_is_primary_conn`.
    pub fn board_caller_is_primary(&self, owner: &RoomIdentity) -> Result<bool, RoomStoreError> {
        self.with_read(|conn| {
            crate::agent_registry::board_caller_is_primary_conn(
                conn,
                &owner.harness,
                &owner.session_id,
            )
        })
        .map_err(err)
    }

    /// The current version of each board, in order, for a `board.versions`
    /// batch. One pooled read snapshot serves authorization, change-counter
    /// checks and cache hits without waiting for the writer. Cache misses are
    /// rebuilt outside the batch snapshot under each board's single-flight gate.
    /// A refusal for one board does not fail the others.
    #[cfg(any(test, feature = "test-support"))]
    pub fn board_versions(
        &self,
        owners: &[RoomIdentity],
    ) -> Result<Vec<Result<String, RoomStoreError>>, RoomStoreError> {
        let version =
            |entry: &CachedBoardState| -> rusqlite::Result<String> { Ok(entry.version.clone()) };
        let mut versions = self
            .with_read(|conn| {
                Ok(owners
                    .iter()
                    .map(|owner| {
                        self.with_cached_board_state(conn, owner, false, None, true, false, version)
                            .map_err(err)
                    })
                    .collect::<Vec<_>>())
            })
            .map_err(err)?;
        // Boards whose cached version is stale are rebuilt one at a time
        // outside the batch snapshot, each under its own single-flight gate,
        // so pollers asking for the same board share one rebuild.
        Ok(versions
            .drain(..)
            .zip(owners)
            .map(|(cached, owner)| match cached {
                Ok(Some(version)) => Ok(version),
                Ok(None) => self
                    .cached_board_read(owner, false, None, version)
                    .map_err(err),
                Err(error) => Err(error),
            })
            .collect())
    }

    /// Serve one board from the cache, rebuilding it when its owner counter has
    /// moved. The first attempt only looks up the cache in a fresh read
    /// snapshot. On a miss the caller takes the board's build gate, so
    /// concurrent readers of the same board wait for one rebuild rather than
    /// each rendering it; after the gate it looks again in a new snapshot and
    /// renders only if no other reader already published an entry for that
    /// snapshot's counter. Nothing here holds a pooled reader while waiting
    /// for the gate. The gate blocks its thread, so async callers must run
    /// this off their runtime's worker threads.
    #[cfg(any(test, feature = "test-support"))]
    fn cached_board_read<T>(
        &self,
        owner: &RoomIdentity,
        include_retired: bool,
        caller_is_primary: Option<bool>,
        read: impl Fn(&CachedBoardState) -> rusqlite::Result<T>,
    ) -> Result<T, crate::CoreStoreError> {
        let lookup = |build| {
            self.with_read(|conn| {
                self.with_cached_board_state(
                    conn,
                    owner,
                    include_retired,
                    caller_is_primary,
                    true,
                    build,
                    &read,
                )
            })
        };
        if let Some(value) = lookup(false)? {
            return Ok(value);
        }
        let key = board_cache_key(owner, include_retired);
        let gate = Arc::clone(
            self.board_build_gates
                .lock()
                .unwrap()
                .entry(key.clone())
                .or_default(),
        );
        let result = {
            let _gate = gate.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            lookup(true).map(|value| value.expect("a building lookup always answers"))
        };
        // Forget the gate once no other reader holds it, so the map stays as
        // small as the set of boards being rebuilt right now.
        let mut gates = self.board_build_gates.lock().unwrap();
        if Arc::strong_count(&gate) == 2 {
            gates.remove(&key);
        }
        result
    }

    /// Render without using the cache, record physical SQLite input tables, and
    /// check that each registered input has insert/update/delete triggers.
    #[cfg(feature = "test-support")]
    pub fn board_state_uncached_for_test(
        &self,
        owner: &RoomIdentity,
        input: &BoardStateInput,
    ) -> Result<BoardState, RoomStoreError> {
        self.with_read(|conn| {
            crate::board_generations::inventory(conn, || {
                if load_room(conn, &board_room_id(owner))?.is_some() {
                    require_board_room(conn, owner)?;
                }
                let mut state = self.build_board_state_conn(conn, owner, input, true)?;
                state.version = crate::board_versions::version(&state)?;
                age_board_state(&mut state, input.now.unwrap_or(0));
                Ok(state)
            })
        })
        .map_err(err)
    }

    /// Render `owner`'s board without the cache, as a primary, and return the
    /// columns of `table` the render reads.
    #[cfg(feature = "test-support")]
    pub fn board_render_columns_read_for_test(
        &self,
        owner: &RoomIdentity,
        table: &str,
    ) -> Result<std::collections::BTreeSet<String>, RoomStoreError> {
        self.with_read(|conn| {
            crate::board_generations::column_reads(conn, table, || {
                self.build_board_state_conn(conn, owner, &BoardStateInput::default(), true)
            })
            .map(|(_, columns)| columns)
        })
        .map_err(err)
    }

    /// Measure the same cache using source-row hashing instead of generations.
    #[cfg(feature = "test-support")]
    pub fn board_marker_baseline_for_test(
        &self,
        owner: &RoomIdentity,
    ) -> Result<String, RoomStoreError> {
        self.with_read(|conn| {
            self.with_cached_board_state(conn, owner, false, Some(true), false, true, |entry| {
                Ok(entry.version.clone())
            })
            .map(|version| version.expect("a building lookup always answers"))
        })
        .map_err(err)
    }

    /// Compare the cached serialized board with a fresh render in the same read
    /// transaction, so a concurrent commit cannot make the comparison race.
    #[cfg(feature = "test-support")]
    pub fn board_cache_snapshot_for_test(
        &self,
        owner: &RoomIdentity,
        include_retired: bool,
    ) -> Result<String, RoomStoreError> {
        self.with_read(|conn| {
            self.with_cached_board_state(
                conn,
                owner,
                include_retired,
                Some(true),
                true,
                true,
                |entry| {
                    let input = BoardStateInput {
                        include_retired,
                        ..Default::default()
                    };
                    let mut fresh = self.build_board_state_conn(conn, owner, &input, true)?;
                    fresh.version = crate::board_versions::version(&fresh)?;
                    let metadata = fresh
                        .blocks
                        .iter()
                        .map(|b| (b.last_seq, b.retired))
                        .collect::<Vec<_>>();
                    let bytes = serde_json::to_vec(&(&fresh, metadata)).map_err(json_err)?;
                    assert!(
                        entry.reply.as_ref() == bytes.as_slice(),
                        "cached board bytes differ from the same-snapshot production render: {}",
                        owner.session_id
                    );
                    Ok(fresh.version)
                },
            )
            .map(|version| version.expect("a building lookup always answers"))
        })
        .map_err(err)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn board_state_if_changed(
        &self,
        owner: &RoomIdentity,
        input: &BoardStateInput,
        caller_is_primary: bool,
    ) -> Result<BoardStateReply, RoomStoreError> {
        self.board_state_reply(owner, input, Some(caller_is_primary))
    }

    #[cfg(any(test, feature = "test-support"))]
    fn board_state_reply(
        &self,
        owner: &RoomIdentity,
        input: &BoardStateInput,
        caller_is_primary: Option<bool>,
    ) -> Result<BoardStateReply, RoomStoreError> {
        let now = input.now.unwrap_or_else(now_ms);
        self.cached_board_read(owner, input.include_retired, caller_is_primary, |entry| {
            if input.if_version.as_deref() == Some(entry.version.as_str()) {
                Ok(BoardStateReply::Unchanged {
                    unchanged: true,
                    version: entry.version.clone(),
                })
            } else {
                Ok(BoardStateReply::State(cached_board_state_at(entry, now)?))
            }
        })
        .map_err(err)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn with_cached_board_state<T>(
        &self,
        conn: &Connection,
        owner: &RoomIdentity,
        include_retired: bool,
        caller_is_primary: Option<bool>,
        use_generation: bool,
        build: bool,
        read: impl FnOnce(&CachedBoardState) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<Option<T>> {
        // `None` means the caller left the primary decision to this snapshot.
        // A cache hit on a registered board never consults it (the cache key
        // does not include it), so it is read only when a step below needs it
        // and at most once.
        let mut decided = caller_is_primary;
        let mut caller_is_primary = || -> rusqlite::Result<bool> {
            if let Some(primary) = decided {
                return Ok(primary);
            }
            let primary = crate::agent_registry::board_caller_is_primary_conn(
                conn,
                &owner.harness,
                &owner.session_id,
            )?;
            decided = Some(primary);
            Ok(primary)
        };
        // Authorization is never cached. Read the owner's generation and render
        // any cache miss in the same transaction, so bytes cannot be paired with
        // a generation from a different committed snapshot. Only a primary may
        // read a board that has no room yet; it reads an empty board.
        let room_id = board_room_id(owner);
        if load_room(conn, &room_id)?.is_some() || !caller_is_primary()? {
            require_board_room(conn, owner)?;
        }
        let generation = if use_generation && !include_retired {
            crate::board_generations::validator(conn, owner)?
        } else {
            None
        };

        // Retired blocks have no subscriptions. Always rebuild the uncommon
        // history view, including conditional reads, rather than cache stale history.
        let mut marker = match generation {
            _ if include_retired => String::new(),
            Some(generation) => generation,
            // An unregistered primary has no durable owner row yet. Its empty
            // board must still track projected work until the first board write.
            None => board_marker_conn(conn, owner, caller_is_primary()?)?,
        };
        let decision_wait_delay_ms = self.board_decision_wait_delay_ms();
        marker.push_str(&format!("/decision-wait:{decision_wait_delay_ms}"));
        let key = board_cache_key(owner, include_retired);
        let cached = self
            .board_state_cache
            .lock()
            .unwrap()
            .get(&key)
            .filter(|entry| !include_retired && entry.marker == marker)
            .inspect(|entry| touch_board_state(entry))
            .cloned();
        // Read the entry outside the cache lock: a full reply deserializes it.
        if let Some(entry) = cached {
            return read(&entry).map(Some);
        }
        if !build {
            return Ok(None);
        }
        #[cfg(feature = "test-support")]
        {
            let delay = self.board_build_delay_ms.load(Ordering::Relaxed);
            if delay > 0 {
                std::thread::sleep(std::time::Duration::from_millis(delay));
            }
        }
        let input = BoardStateInput {
            include_retired,
            ..Default::default()
        };
        let mut state = self.build_board_state_with_delay_conn(
            conn,
            owner,
            &input,
            caller_is_primary()?,
            decision_wait_delay_ms,
        )?;
        state.version = crate::board_versions::version(&state)?;
        // The wire omits fold cursors and retirement flags. Preserve them beside
        // the wire state because Rust callers also consume the typed projection.
        let metadata = state
            .blocks
            .iter()
            .map(|block| (block.last_seq, block.retired))
            .collect::<Vec<_>>();
        let reply = serde_json::to_vec(&(&state, metadata))
            .map_err(json_err)?
            .into_boxed_slice();
        let bytes = reply.len() + marker.len() + state.version.len() + key.0.len();
        let entry = Arc::new(CachedBoardState {
            marker,
            version: state.version,
            reply,
            bytes,
            last_used: AtomicU64::new(0),
        });
        let result = read(&entry)?;
        let mut cache = self.board_state_cache.lock().unwrap();
        if !include_retired {
            retain_board_state(&mut cache, key, entry);
        }
        Ok(Some(result))
    }

    #[cfg(any(test, feature = "test-support"))]
    fn build_board_state_conn(
        &self,
        conn: &Connection,
        owner: &RoomIdentity,
        input: &BoardStateInput,
        caller_is_primary: bool,
    ) -> rusqlite::Result<BoardState> {
        self.build_board_state_with_delay_conn(
            conn,
            owner,
            input,
            caller_is_primary,
            self.board_decision_wait_delay_ms(),
        )
    }

    #[cfg(any(test, feature = "test-support"))]
    fn build_board_state_with_delay_conn(
        &self,
        conn: &Connection,
        owner: &RoomIdentity,
        input: &BoardStateInput,
        caller_is_primary: bool,
        decision_wait_delay_ms: i64,
    ) -> rusqlite::Result<BoardState> {
        let now = 0;
        let version = String::new();
        self.board_state_read_calls.fetch_add(1, Ordering::Relaxed);
        // Version and projections share a committed snapshot, so a racing write
        // cannot label stale board contents with a newer version.
        let work_blocks = project_work_lane(self, conn, owner, input.include_retired)?;
        let room_id = board_room_id(owner);
        // A primary's first read still has the normal empty-board wire shape, but
        // persistence starts only when a mutating board operation registers the room.
        if load_room(conn, &room_id)?.is_none() && caller_is_primary {
            let mut blocks = work_blocks;
            blocks.sort_by_key(|block| block.last_seq);
            let served_blocks = blocks.len() as i64;
            let mut health_props = normalized_board_health_props(None);
            add_cleanup_health_props(conn, &mut health_props)?;
            return Ok(BoardState {
                room_id,
                session_id: owner.session_id.clone(),
                vocabulary: BOARD_VOCABULARY.to_string(),
                served_seq: 0,
                version,
                lanes: board_v1_lanes(),
                lane_blocks: Vec::new(),
                blocks,
                served_blocks,
                total_blocks: served_blocks,
                health: BoardHealthBlock {
                    kind: "health".to_string(),
                    props: health_props,
                },
                work_summary: board_work_summary(conn, owner)?,
            });
        }
        let room_id = require_board_room(conn, owner)?;
        let served_seq = head_seq(conn, &room_id)?;
        let projected_asks = crate::ask::list_board_asks_conn(conn, &owner.session_id)?;
        let mut folded = if input.include_retired {
            load_board_live_blocks(conn, &room_id)?
        } else {
            load_board_current_blocks(conn, &room_id)?
        };
        for request in &projected_asks {
            let block_id = format!("ask-{}", request.request_id);
            let is_live_event_block = folded.get(&block_id).is_some_and(|block| !block.retired);
            if !is_live_event_block {
                let props = board_ask_props_with_projection(conn, request, true, now)?;
                folded.insert(
                    block_id.clone(),
                    LiveBoardBlock {
                        block_id,
                        lane: BoardLane::Asks,
                        kind: "ask".to_string(),
                        rev: 1,
                        updated_at_ms: request.asked_at,
                        digest: Some(board_digest("ask", &props)),
                        props,
                        last_seq: request.asked_at,
                        retired: false,
                    },
                );
            }
        }
        let health_block = folded
            .remove(BOARD_HEALTH_BLOCK_ID)
            .filter(|block| !block.retired);
        let mut health_props =
            normalized_board_health_props(health_block.as_ref().map(|block| &block.props));
        add_cleanup_health_props(conn, &mut health_props)?;
        let mut blocks = folded
            .into_values()
            .filter(|block| input.include_retired || !block.retired)
            .collect::<Vec<_>>();
        for block in &mut blocks {
            if block.kind == "ask" {
                let request_id = block
                    .props
                    .get("requestId")
                    .or_else(|| block.props.get("requestID"))
                    .and_then(serde_json::Value::as_str);
                if let Some(request_id) = request_id {
                    if let Some(request) = crate::ask::get_ask_conn(conn, request_id)? {
                        let ask_state = board_ask_state(&request);
                        if ask_state.status != BoardAskStatus::Pending {
                            block.rev = block.rev.saturating_add(1);
                        }
                        let projected = block.props.get("askedAt").is_some();
                        block.props =
                            board_ask_props_with_projection(conn, &request, projected, now)?;
                    }
                }
            }
            if block.digest.is_none()
                || matches!(
                    block.kind.as_str(),
                    "text" | "status" | "ask" | "show" | "todos"
                )
            {
                block.digest = Some(board_digest(&block.kind, &block.props));
            }
        }
        add_board_ask_answer_photos(conn, blocks.iter_mut())?;
        let lane_blocks = project_lane_blocks(conn, owner, &blocks, now, decision_wait_delay_ms)?;
        blocks.retain(|block| block.lane != BoardLane::Lanes);
        blocks.extend(work_blocks);
        blocks.sort_by_key(|block| block.last_seq);
        let served_blocks = blocks.len() as i64;
        Ok(BoardState {
            room_id,
            session_id: owner.session_id.clone(),
            vocabulary: BOARD_VOCABULARY.to_string(),
            served_seq,
            version,
            lanes: board_v1_lanes(),
            lane_blocks,
            blocks,
            served_blocks,
            total_blocks: served_blocks,
            health: BoardHealthBlock {
                kind: "health".to_string(),
                props: health_props,
            },
            work_summary: board_work_summary(conn, owner)?,
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
fn load_fleet_live_blocks_by_lane(
    conn: &Connection,
    lane: BoardLane,
) -> rusqlite::Result<Vec<(String, RoomIdentity, LiveBoardBlock, Option<i64>)>> {
    let lane = lane.as_str();
    let mut stmt = conn.prepare(&format!(
        "SELECT b.room_id, b.block_id, b.lane, b.body_json, b.last_event_seq, b.last_event_at_ms, b.retired,
                r.created_by_harness, r.created_by_session_id
           FROM board_live_blocks AS b
           JOIN rooms AS r ON r.room_id = b.room_id
           WHERE r.mode = 'board' AND b.lane = '{lane}' AND b.retired = 0"
    ))?;
    let rows = stmt.query_map([], |row| {
        let timestamp = row.get::<_, Option<i64>>(5)?;
        let room_id = row.get::<_, String>(0)?;
        let owner = RoomIdentity::new(row.get::<_, String>(7)?, row.get::<_, String>(8)?);
        let block = live_board_block_from_projection(
            row.get(1)?,
            row.get(2)?,
            row.get(3)?,
            row.get(4)?,
            timestamp.unwrap_or(0),
            row.get(6)?,
        )?;
        Ok((room_id, owner, block, timestamp))
    })?;
    let mut rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
    // Retain the fleet-wide cleanup order after decoding payloads, not inside SQLite.
    rows.sort_by(|left, right| {
        left.3
            .cmp(&right.3)
            .then_with(|| left.2.last_seq.cmp(&right.2.last_seq))
            .then_with(|| left.2.block_id.cmp(&right.2.block_id))
    });
    Ok(rows)
}

#[cfg(any(test, feature = "test-support"))]
fn cleanup_block_fingerprint(block: &LiveBoardBlock, reason: &str) -> String {
    request_fingerprint(json!({
        "operation": "board.retire",
        "blockId": block.block_id,
        "reason": reason,
    }))
}

#[cfg(any(test, feature = "test-support"))]
fn cleanup_block_send_id(block: &LiveBoardBlock, reason: &str) -> String {
    format!(
        "board-cleanup-{reason}:{}:{}:{}",
        block.lane.as_str(),
        block.block_id,
        block.last_seq
    )
}

#[cfg(any(test, feature = "test-support"))]
fn update_cleanup_state_after_run(
    conn: &Connection,
    completed: bool,
    refusal: Option<&str>,
    chat_matched: i64,
    total_live_blocks: i64,
    boards_examined: i64,
    null_timestamp_skips: i64,
    artifact_retired: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE board_live_set_cleanup_state
            SET completed = CASE WHEN ?1 = 1 THEN 1 ELSE completed END,
                refusal_count = refusal_count + CASE WHEN ?2 IS NULL THEN 0 ELSE 1 END,
                null_timestamp_skips = null_timestamp_skips + ?3,
                last_chat_matched = ?4,
                last_total_live_blocks = ?5,
                last_boards_examined = ?6,
                last_artifact_retired = ?7,
                last_refusal = ?2
          WHERE singleton = 1",
        params![
            i64::from(completed),
            refusal,
            null_timestamp_skips,
            chat_matched,
            total_live_blocks,
            boards_examined,
            artifact_retired,
        ],
    )?;
    Ok(())
}

/// Retire stale board material once the rooms migration has installed the
/// projection and its cleanup marker. All guard reads happen before any
/// retirement event is appended, so a bad filter fails closed.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn run_board_live_set_cleanup(
    conn: &Connection,
) -> rusqlite::Result<BoardLiveSetCleanupReport> {
    let _announce = crate::bus_outbox::RoomAnnounceScope::system("boot_cleanup");
    let tx = crate::board_generations::transaction(conn)?;
    let state = load_board_live_set_cleanup_state(&tx)?;
    let boards_examined: i64 = tx.query_row(
        "SELECT COUNT(*) FROM rooms WHERE mode = 'board'",
        [],
        |row| row.get(0),
    )?;
    let chat_matched: i64 = tx.query_row(
        "SELECT COUNT(*)
           FROM board_live_blocks AS b
           JOIN rooms AS r ON r.room_id = b.room_id
          WHERE r.mode = 'board' AND b.lane = 'chat' AND b.retired = 0",
        [],
        |row| row.get(0),
    )?;
    let total_live_blocks: i64 = tx.query_row(
        "SELECT COUNT(*)
           FROM board_live_blocks AS b
           JOIN rooms AS r ON r.room_id = b.room_id
          WHERE r.mode = 'board' AND b.retired = 0",
        [],
        |row| row.get(0),
    )?;
    // This deliberately does not share the retirement query's room join or
    // predicate. On a first run, seeing rows here while the matched query sees
    // none proves that the filter is broken before it can mutate anything.
    let independent_chat_rows: i64 = tx.query_row(
        "SELECT COUNT(*) FROM board_live_blocks
          WHERE lane = 'chat' AND retired = 0",
        [],
        |row| row.get(0),
    )?;
    eprintln!(
        "[board cleanup] chat matched={chat_matched} total_live_blocks={total_live_blocks} boards_examined={boards_examined}"
    );

    let chat_blocks = load_fleet_live_blocks_by_lane(&tx, BoardLane::Chat)?;
    let artifact_blocks = load_fleet_live_blocks_by_lane(&tx, BoardLane::Artifacts)?;
    let artifact_timestamp_skips = artifact_blocks
        .iter()
        .filter(|(_, _, _, timestamp)| timestamp.is_none_or(|value| value <= 0))
        .count() as i64;
    let cutoff = now_ms().saturating_sub(CLEANUP_ARTIFACT_AGE_MS);
    let refusal = if boards_examined == 0 {
        Some("zero boards examined")
    } else if total_live_blocks > 0 && chat_matched == total_live_blocks {
        Some("select-everything guard")
    } else if !state.completed && chat_matched == 0 && independent_chat_rows > 0 {
        Some("first-run zero-match guard")
    } else {
        None
    };
    if let Some(reason) = refusal {
        eprintln!(
            "[board cleanup] refusing cleanup: {reason}; chat matched={chat_matched} total_live_blocks={total_live_blocks} boards_examined={boards_examined} independent_chat_rows={independent_chat_rows}"
        );
        update_cleanup_state_after_run(
            &tx,
            false,
            Some(reason),
            chat_matched,
            total_live_blocks,
            boards_examined,
            artifact_timestamp_skips,
            0,
        )?;
        tx.commit()?;
        return Ok(BoardLiveSetCleanupReport {
            boards_examined,
            chat_matched,
            total_live_blocks,
            independent_chat_rows,
            artifact_timestamp_skips,
            artifact_retired: 0,
            applied: false,
            refusal: Some(reason.to_string()),
        });
    }

    for (room_id, owner, block, _) in chat_blocks {
        let reason = "chat";
        let send_id = cleanup_block_send_id(&block, reason);
        let fingerprint = cleanup_block_fingerprint(&block, reason);
        append_board_retirement_in_tx(
            &tx,
            &room_id,
            &owner,
            &block,
            now_ms(),
            &send_id,
            &fingerprint,
        )?;
    }

    // The query carries each row's board owner so every cleanup tombstone is
    // authored by the seat that created that board.
    let mut artifact_retired = 0_i64;
    for (room_id, owner, block, timestamp) in artifact_blocks {
        if !timestamp.is_some_and(|value| value > 0 && value < cutoff) {
            continue;
        }
        let reason = "artifact-age";
        let send_id = cleanup_block_send_id(&block, reason);
        let fingerprint = cleanup_block_fingerprint(&block, reason);
        append_board_retirement_in_tx(
            &tx,
            &room_id,
            &owner,
            &block,
            now_ms(),
            &send_id,
            &fingerprint,
        )?;
        artifact_retired += 1;
    }
    update_cleanup_state_after_run(
        &tx,
        true,
        None,
        chat_matched,
        total_live_blocks,
        boards_examined,
        artifact_timestamp_skips,
        artifact_retired,
    )?;
    tx.commit()?;
    Ok(BoardLiveSetCleanupReport {
        boards_examined,
        chat_matched,
        total_live_blocks,
        independent_chat_rows,
        artifact_timestamp_skips,
        artifact_retired,
        applied: true,
        refusal: None,
    })
}

/// Board rooms whose owning session no longer exists, oldest first. A board is
/// a candidate only when every one of these holds:
/// - it still has a live block (an already retired board is not work);
/// - no agent row, terminal or not and under any harness, holds a `live`
///   residence at the board's session (the session is not running);
/// - no registered (non-terminal) head or workspace-head agent resides at that
///   session in any residence state, so a head mid-migration keeps its primary
///   board (this mirrors how the board tool decides a caller is primary);
/// - its newest write is known and older than the idle cutoff. The newest
///   write is the later of the last room event and the newest live-block
///   projection timestamp, because the health block can advance without an
///   event. A room whose writes carry no timestamp is skipped: its age is
///   unknown, so it fails closed.
/// Session ids match on `$.session` (opencode, pi) and `$.lineage` (broca).
#[cfg(any(test, feature = "test-support"))]
const DEAD_SESSION_BOARD_CANDIDATES_SQL: &str = "
    SELECT room_id, created_by_harness, created_by_session_id, newest_at
      FROM (
        SELECT r.room_id, r.created_by_harness, r.created_by_session_id,
               MAX(
                 COALESCE((SELECT e.created_at FROM room_events AS e
                            WHERE e.room_id = r.room_id
                            ORDER BY e.seq DESC LIMIT 1), 0),
                 COALESCE((SELECT MAX(b.last_event_at_ms) FROM board_live_blocks AS b
                            WHERE b.room_id = r.room_id), 0)
               ) AS newest_at
          FROM rooms AS r
         WHERE r.mode = 'board'
           AND EXISTS (SELECT 1 FROM board_live_blocks AS live
                        WHERE live.room_id = r.room_id AND live.retired = 0)
           AND NOT EXISTS (
                 SELECT 1 FROM agent AS a
                  WHERE a.residence_state = 'live'
                    AND (json_extract(a.residence_address_json, '$.session') = r.created_by_session_id
                         OR json_extract(a.residence_address_json, '$.lineage') = r.created_by_session_id))
           AND NOT EXISTS (
                 SELECT 1 FROM agent AS h
                  WHERE h.terminal_reason IS NULL
                     AND h.role IN ('head', 'workspace_head', 'hiree')
                    AND h.residence_harness = r.created_by_harness
                    AND (json_extract(h.residence_address_json, '$.session') = r.created_by_session_id
                         OR json_extract(h.residence_address_json, '$.lineage') = r.created_by_session_id))
      )
     WHERE newest_at > 0 AND newest_at < ?1
     ORDER BY newest_at ASC, room_id ASC";

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn has_dead_session_board_candidates(
    conn: &Connection,
    idle_cutoff_ms: i64,
) -> rusqlite::Result<bool> {
    let mut stmt = conn.prepare(DEAD_SESSION_BOARD_CANDIDATES_SQL)?;
    let mut rows = stmt.query(params![idle_cutoff_ms])?;
    Ok(rows.next()?.is_some())
}

/// Retire every live block on up to `limit` boards left behind by sessions
/// that no longer exist (see `DEAD_SESSION_BOARD_CANDIDATES_SQL`). Each block
/// gets a retirement event authored by the board's owner seat, the same path
/// the board tool and the boot cleanup use, so the transcript keeps the full
/// history and nothing is deleted. The room itself stays open: closing it
/// would make its events eligible for terminal-room event pruning, and board
/// history must be kept.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn retire_dead_session_boards(
    conn: &Connection,
    now: i64,
    idle_cutoff_ms: i64,
    limit: usize,
) -> rusqlite::Result<Vec<crate::DeadSessionBoardRetirement>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let _announce = crate::bus_outbox::RoomAnnounceScope::system("board_dead_session_cleanup");
    let tx = crate::board_generations::transaction(conn)?;
    let candidates = {
        let mut stmt = tx.prepare(DEAD_SESSION_BOARD_CANDIDATES_SQL)?;
        // `limit` is enforced by taking only the first rows of the oldest-first
        // result rather than with a bound `LIMIT ?` parameter. The store's
        // legacy agent-reader check executes every static agent query with all
        // parameters set to NULL, and SQLite rejects `LIMIT NULL`. Rows are
        // produced lazily, so the query still stops after `limit` rooms.
        let rows = stmt.query_map(params![idle_cutoff_ms], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })?;
        rows.take(limit).collect::<rusqlite::Result<Vec<_>>>()?
    };
    let mut retired = Vec::with_capacity(candidates.len());
    for (room_id, harness, session_id, newest_at) in candidates {
        let owner = RoomIdentity::new(harness, session_id);
        let mut blocks_retired = 0_usize;
        for block in load_board_live_blocks(&tx, &room_id)?
            .into_values()
            .filter(|block| !block.retired)
        {
            let reason = "dead-session";
            let send_id = cleanup_block_send_id(&block, reason);
            let fingerprint = cleanup_block_fingerprint(&block, reason);
            append_board_retirement_in_tx(
                &tx,
                &room_id,
                &owner,
                &block,
                now,
                &send_id,
                &fingerprint,
            )?;
            blocks_retired += 1;
        }
        retired.push(crate::DeadSessionBoardRetirement {
            room_id,
            owner_harness: owner.harness,
            owner_session_id: owner.session_id,
            newest_activity_at_ms: newest_at,
            blocks_retired,
        });
    }
    tx.commit()?;
    Ok(retired)
}

fn ensure_payload_bytes(value: &str, cap: usize, label: &str) -> rusqlite::Result<()> {
    let submitted = value.len();
    if submitted > cap {
        sql_bail(
            RoomStoreErrorCode::PayloadTooLarge,
            format!("{label} exceeds {cap} bytes (submitted {submitted})"),
        )
    } else {
        Ok(())
    }
}

fn identity_is_present(
    conn: &Connection,
    room_id: &str,
    events: &[RoomEventRecord],
    identity: &RoomIdentity,
) -> rusqlite::Result<bool> {
    let present = fold_member_presence(conn, room_id, events)?;
    identity_is_present_in(conn, room_id, &present, identity)
}

fn identity_is_present_in(
    conn: &Connection,
    room_id: &str,
    present: &BTreeMap<String, RoomIdentity>,
    identity: &RoomIdentity,
) -> rusqlite::Result<bool> {
    if hub_apply::is_replaying() {
        return Ok(load_member(conn, room_id, identity)?
            .is_some_and(|member| present.contains_key(&member_key_text(&member))));
    }
    Ok(present.values().any(|present| present == identity))
}

fn identity_has_already_left(
    conn: &Connection,
    room_id: &str,
    events: &[RoomEventRecord],
    member: &RoomMemberRecord,
) -> rusqlite::Result<bool> {
    let member_key = member_key_text(member);
    let mut presence_keys = PresenceKeys::new(conn, room_id);
    for event in events.iter().rev() {
        if !matches!(event.kind, RoomEventKind::Enter | RoomEventKind::Leave) {
            continue;
        }
        let Some(identity) = event.author.as_member_key() else {
            continue;
        };
        if presence_keys.key(event, &identity)? != member_key {
            continue;
        }
        return Ok(event.kind == RoomEventKind::Leave);
    }
    Ok(false)
}

fn last_signal_at(
    conn: &Connection,
    room_id: &str,
    caller: &RoomIdentity,
    reaction_cell: bool,
) -> rusqlite::Result<Option<i64>> {
    let events = load_control_events(conn, room_id)?;
    Ok(events
        .iter()
        .rev()
        .filter(|event| event.kind == RoomEventKind::Signal)
        .filter(|event| event.author.as_member_key().as_ref() == Some(caller))
        .filter_map(|event| {
            event
                .body
                .get("kind")
                .and_then(|v| v.as_str())
                .and_then(SignalKind::parse)
                .map(|kind| (event.created_at, kind))
        })
        .find(|(_, kind)| {
            if reaction_cell {
                kind.is_reaction()
            } else {
                kind.is_floor_cell()
            }
        })
        .map(|(at, _)| at))
}

fn last_channel_post_at(events: &[RoomEventRecord], caller: &RoomIdentity) -> Option<i64> {
    events
        .iter()
        .rev()
        .find(|event| {
            event.kind == RoomEventKind::Post
                && event.author.as_member_key().as_ref() == Some(caller)
        })
        .map(|event| event.created_at)
}

fn resolve_mentions(
    text: &str,
    members: &[RoomMemberRecord],
    present: &BTreeMap<String, RoomIdentity>,
    person_names: &[String],
) -> Vec<RoomIdentity> {
    let mut eligible = members
        .iter()
        .filter(|member| present.contains_key(&member_key_text(member)))
        .collect::<Vec<_>>();
    // Historical person aliases resolve through the same spans and ambiguity
    // rules as display names; repeating the person's name still counts once.
    let person_aliases = eligible
        .iter()
        .find(|member| member.identity == operator_identity())
        .into_iter()
        .flat_map(|person| {
            person_names.iter().map(move |name| {
                let mut alias = (**person).clone();
                alias.display_name = Some(name.clone());
                alias
            })
        })
        .collect::<Vec<_>>();
    eligible.extend(person_aliases.iter());
    let author = RoomIdentity::new("", "");
    let post = prefrontal_core::rooms::cadence::CadencePost {
        seq: 0,
        author: &author,
        author_is_chair: false,
        room_mode: RoomKind::Channel,
        reply_to_author: None,
        text,
        thread_root: None,
        urgent: false,
    };
    let (mut mentions, _) = post.canonical_mentions_with(&eligible, canonical_room_mention_name);
    mentions.sort();
    mentions
}

/// Keep token offsets in the post rather than absorbing whitespace trimmed by
/// registry registration. Case folding and NFC otherwise use the registry rule.
pub fn canonical_room_mention_name(name: &str) -> Option<String> {
    if name.trim() != name {
        return None;
    }
    crate::agent_registry::normalize_agent_name(name)
        .ok()
        .map(|name| name.normalized_name)
}

/// The current profile name addresses the person. Historical posts also used
/// `@User` and `@operator`; those aliases remain readable, but are not advertised.
pub(crate) fn room_person_mention_names(
    conn: &Connection,
    _room_id: &str,
) -> rusqlite::Result<Vec<String>> {
    let mut names = vec![operator_identity().session_id, "User".into()];
    let user = crate::user_profile::global_user(conn)?;
    names.extend(
        ["address_as", "name"]
            .into_iter()
            .filter_map(|field| user[field].as_str().map(str::to_owned)),
    );
    Ok(names)
}

/// Whether `text` writes exactly this `@`-name with the room post's own token
/// boundaries. `@all` is a broadcast, so it never counts.
fn names_person_by_name(text: &str, name: &str) -> bool {
    if name.is_empty() {
        return false;
    }
    let author = RoomIdentity::new("", "");
    let post = prefrontal_core::rooms::cadence::CadencePost {
        seq: 0,
        author: &author,
        author_is_chair: false,
        room_mode: RoomKind::Channel,
        reply_to_author: None,
        text,
        thread_root: None,
        urgent: false,
    };
    let identity = RoomIdentity::new("mention-name", name);
    let record = RoomMemberRecord {
        room_id: String::new(),
        identity: identity.clone(),
        agent_id: None,
        display_name: Some(name.to_owned()),
        role: RoomMemberRole::Member,
        rsvp: RoomRsvp::Accepted,
        ack_cursor: 0,
        signal_watermark: 0,
        served_seq: 0,
        last_route: None,
        created_at: 0,
        updated_at: 0,
    };
    post.canonical_mentions(&[&record]).0.contains(&identity)
}

/// Posts after `after_seq` that name the person by an `@`-name, which is what a
/// mention count means. An `@all` broadcast is not a mention, so a post that
/// only says `@all` counts toward unread but never here. Posts the person wrote
/// never count: their own words are not something to wake them for.
pub(crate) fn mention_posts_after(
    conn: &Connection,
    room_id: &str,
    after_seq: i64,
    names: &[String],
) -> i64 {
    #[cfg(feature = "test-support")]
    if person_mentions::legacy_probe() {
        return room_person_posts_after(conn, room_id, after_seq, names, true);
    }
    person_mentions::count(conn, room_id, after_seq, names)
        .unwrap_or_else(|| room_person_posts_after(conn, room_id, after_seq, names, true))
}

/// Count posts after a read position: all of them, or only those naming the
/// person. A post the person wrote never counts either way.
fn count_person_posts_after(
    conn: &Connection,
    room_id: &str,
    after_seq: i64,
    names: &[String],
    mentions_only: bool,
) -> rusqlite::Result<i64> {
    let mut statement = conn.prepare_cached(
        "SELECT body_json
           FROM room_events
           WHERE room_id = ?1 AND kind = 'post' AND seq > ?2 AND hub_state IS NULL
             AND NOT (author_harness IS ?3 AND author_session_id IS ?4)
           ORDER BY seq",
    )?;
    let mut count = 0;
    let person = operator_identity();
    let rows = statement.query_map(
        params![room_id, after_seq, person.harness, person.session_id],
        |row| row.get::<_, String>(0),
    )?;
    for row in rows {
        let body_json = row?;
        if mentions_only {
            let Some(text) = serde_json::from_str::<Value>(&body_json)
                .ok()
                .and_then(|body| body.get("text").and_then(Value::as_str).map(str::to_owned))
            else {
                continue;
            };
            if !names.iter().any(|name| names_person_by_name(&text, name)) {
                continue;
            }
        }
        count += 1;
    }
    Ok(count)
}

fn room_person_posts_after(
    conn: &Connection,
    room_id: &str,
    after_seq: i64,
    names: &[String],
    mentions_only: bool,
) -> i64 {
    count_person_posts_after(conn, room_id, after_seq, names, mentions_only).unwrap_or(0)
}

fn last_poll_vote_at(
    conn: &Connection,
    room_id: &str,
    caller: &RoomIdentity,
) -> rusqlite::Result<Option<i64>> {
    let events = load_control_events(conn, room_id)?;
    Ok(events
        .iter()
        .rev()
        .find(|event| {
            event.kind == RoomEventKind::PollVote
                && event.author.as_member_key().as_ref() == Some(caller)
        })
        .map(|event| event.created_at))
}

fn body_target_holder(holder: &StageLease) -> serde_json::Value {
    json!({"reason":"leave", "target": target_json(&holder.holder), "generation": holder.generation})
}

fn apply_ack_in_tx(
    conn: &Connection,
    room_id: &str,
    caller: &RoomIdentity,
    ack_seq: i64,
    watermark_seq: Option<i64>,
    now: i64,
) -> rusqlite::Result<()> {
    let room = require_room(conn, room_id)?;
    let member = require_member(conn, room_id, caller)?;
    // board.state is deliberately read-only. The board's acknowledgement already
    // writes, so it records the delivered cursor here after constraining it to the
    // append-only board head instead of making every state read mutate membership.
    let served_seq = if room.mode == RoomKind::Board {
        member.served_seq.max(ack_seq.min(head_seq(conn, room_id)?))
    } else {
        member.served_seq
    };
    let ack_cursor = member.ack_cursor.max(ack_seq.min(served_seq));
    let signal_watermark = watermark_seq
        .map(|watermark| member.signal_watermark.max(watermark.min(served_seq)))
        .unwrap_or(member.signal_watermark);
    conn.execute(
        "UPDATE room_members
            SET served_seq = MAX(served_seq, ?3), ack_cursor = ?4,
                signal_watermark = ?5, updated_at = ?6
          WHERE room_id = ?1 AND member_key = ?2",
        params![
            room_id,
            stored_seat_key(conn, &member)?,
            served_seq,
            ack_cursor,
            signal_watermark,
            now
        ],
    )?;
    if let Some(agent_id) = member.agent_id.as_deref() {
        crate::inbox::adopt_d::clear_read_urgent_user_mentions_conn(
            conn, room_id, agent_id, ack_cursor,
        )?;
    }
    Ok(())
}

impl RoomStore for AlfonsoCoreStore {
    fn create_room(
        &self,
        chair: &RoomIdentity,
        input: &CreateRoomInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.create_room_with_events(chair, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn invite(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &InviteRoomInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.invite_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn rsvp(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RsvpRoomInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.rsvp_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn enter(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &EnterRoomInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.enter_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn leave(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &LeaveRoomInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.leave_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn post(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomPostInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.post_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn signal(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &RoomSignalInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.signal_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn poll_open(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollOpenInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.poll_open_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn poll_vote(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollVoteInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.poll_vote_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn poll_close(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &PollCloseInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.poll_close_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn grant_stage(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &GrantStageInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.grant_stage_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn release_stage(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &ReleaseStageInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.release_stage_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn agenda_advance(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AgendaAdvanceInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.agenda_advance_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn adjourn(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AdjournRoomInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.adjourn_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn ack(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &AckRoomInput,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.ack_with_events(room_id, caller, input)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }

    fn read(
        &self,
        room_id: &str,
        caller: &RoomIdentity,
        input: &ReadRoomInput,
    ) -> Result<RoomRead, RoomStoreError> {
        let limit = input
            .limit
            .unwrap_or(DEFAULT_READ_LIMIT)
            .clamp(1, DEFAULT_READ_LIMIT) as usize;
        self.read_room_page(room_id, caller, |conn| {
            load_event_page(conn, room_id, input.since_seq, limit)
        })
    }

    fn read_for_user(
        &self,
        room_id: &str,
        _caller: &RoomIdentity,
        input: &ReadRoomInput,
    ) -> Result<RoomRead, RoomStoreError> {
        self.with_read(|conn| self.read_observer_room(conn, room_id, input))
            .map_err(err)
    }

    fn mark_room_read(
        &self,
        room_id: &str,
        through_seq: i64,
    ) -> Result<MarkRoomReadOutcome, RoomStoreError> {
        AlfonsoCoreStore::mark_room_read(self, room_id, through_seq)
    }

    fn get_room(&self, room_id: &str) -> Result<Option<RoomSnapshot>, RoomStoreError> {
        let (mut snapshot, checkpoint) = self
            .with_read(|conn| {
                let Some(room) = load_room(conn, room_id)? else {
                    return Ok((None, None));
                };
                let head_seq = head_seq(conn, room_id)?;
                let members = load_members(conn, room_id)?;
                let cached = self.cached_room_snapshot(room_id, head_seq);
                let was_warm = cached.is_some();
                if let Some((cached_head, mut snapshot)) = cached.filter(|(_, snapshot)| {
                    same_snapshot_identities(snapshot, &members)
                        && snapshot.room.mode == room.mode
                        && snapshot.room.state == room.state
                }) {
                    let (can_advance, last_visible_seq) = if cached_head == head_seq {
                        (true, None)
                    } else {
                        self.check_snapshot_tail(conn, room_id, cached_head)?
                    };
                    if can_advance {
                        // Ack and route columns can change without an event. Refresh them
                        // while preserving the event-derived snapshot.
                        let advanced = cached_head != head_seq;
                        snapshot.room = room;
                        snapshot.members = members;
                        // Retained board projections can have a newer durable head than
                        // the event table. Match the full fold's last-event head instead
                        // of substituting that projection marker into the snapshot.
                        if let Some(seq) = last_visible_seq {
                            snapshot.head_seq = seq;
                        }
                        if advanced {
                            self.cache_room_snapshot(room_id, head_seq, &snapshot);
                        }
                        return Ok((Some(snapshot), None));
                    }
                }
                if was_warm {
                    // A warm snapshot lacks the hidden fold accumulator. Keep its
                    // existing control-event rebuild path free of checkpoint writes.
                    let events = self.load_events_for_get_room(conn, room_id, None)?;
                    let snapshot = snapshot_from_records(conn, room, members, &events)?;
                    self.cache_room_snapshot(room_id, head_seq, &snapshot);
                    return Ok((Some(snapshot), None));
                }
                let (snapshot, checkpoint) =
                    self.get_room_checkpoint(conn, room, members, head_seq)?;
                self.cache_room_snapshot(room_id, head_seq, &snapshot);
                Ok((Some(snapshot), checkpoint))
            })
            .map_err(err)?;
        if let Some(checkpoint) = checkpoint {
            self.save_room_checkpoint(checkpoint);
        }
        if let Some(snapshot) = &mut snapshot {
            project_pending_seats(&mut snapshot.members, &mut snapshot.entered_members);
        }
        Ok(snapshot)
    }

    fn list_rooms_for_member_kind(
        &self,
        caller: &RoomIdentity,
        kind: Option<RoomKind>,
    ) -> Result<Vec<RoomListRow>, RoomStoreError> {
        // The person's rows carry mention counts the phone and desktop app show
        // beside unread; the names counted are the ones the operator member is
        // addressed by in that room, so each row resolves its own room's seat.
        let person = caller == &operator_identity();
        if person {
            self.warm_room_person_mentions(kind).map_err(err)?;
        }
        self.with_read(|c| {
            let own = crate::room_residence_identity::authored_by_member_sql("e", "m");
            let mut stmt = c.prepare(
                &format!("SELECT r.*,
                         m.display_name AS member_display_name,
                         m.agent_id AS member_agent_id,
                         m.role AS member_role,
                        m.rsvp AS member_rsvp,
                        m.ack_cursor AS member_ack_cursor,
                        m.signal_watermark AS member_signal_watermark,
                         m.served_seq AS member_served_seq,
                         m.last_route AS member_last_route,
                        m.created_at AS member_created_at,
                        m.updated_at AS member_updated_at,
                        COALESCE((SELECT MAX(seq) FROM room_events e WHERE e.room_id = r.room_id), 0) AS head_seq,
                        -- The person's read position is a row of its own, not the
                        -- member delivery cursor: rooms.mark_read moves only this one.
                        COALESCE((SELECT p.read_seq FROM room_operator_read_position p WHERE p.room_id = r.room_id), 0) AS operator_read_seq,
                           (SELECT COUNT(*) FROM room_events e WHERE e.room_id = r.room_id AND e.seq > m.ack_cursor
                               AND e.kind='post' AND e.hub_state IS NULL AND NOT ({own})) AS unread_count,
                        CASE WHEN r.mode = 'board' THEN (
                            SELECT board_member.display_name
                              FROM room_members board_member
                             WHERE board_member.room_id = r.room_id
                               AND board_member.harness = r.created_by_harness
                               AND board_member.session_id = r.created_by_session_id
                             LIMIT 1
                        ) END AS display_name
                   FROM rooms r
                   JOIN room_members m ON m.room_id = r.room_id
                   WHERE (
                         (m.agent_id IS NOT NULL AND m.agent_id = (
                            SELECT agent.agent_id FROM agent
                             WHERE agent.terminal_reason IS NULL
                               AND agent.residence_harness = ?1
                               AND json_extract(agent.residence_address_json, '$.session') = ?2
                             ORDER BY agent.agent_id LIMIT 1
                         ))
                          OR (m.harness = ?1 AND m.session_id = ?2 AND m.member_key = ?4)
                   )
                      AND r.hub_mode <> 'gapped' AND r.mode != 'board' AND (?3 IS NULL OR r.mode = ?3)
                    ORDER BY r.updated_at DESC, r.room_id ASC"),
            )?;
            let unread = UnreadPosts::on(c)?;
            let rows = stmt
                .query_map(
                    params![caller.harness, caller.session_id, kind.map(RoomKind::as_str), seat_key(None, caller)],
                    |row| {
                        let room = row_to_room(row)?;
                        let member = RoomMemberRecord {
                            room_id: room.room_id.clone(),
                            identity: caller.clone(),
                            agent_id: row.get("member_agent_id")?,
                            display_name: row.get("member_display_name")?,
                            role: parse_role(&row.get::<_, String>("member_role")?)?,
                            rsvp: parse_rsvp(&row.get::<_, String>("member_rsvp")?)?,
                            ack_cursor: row.get("member_ack_cursor")?,
                            signal_watermark: row.get("member_signal_watermark")?,
                            served_seq: row.get("member_served_seq")?,
                            last_route: row.get("member_last_route")?,
                            created_at: row.get("member_created_at")?,
                            updated_at: row.get("member_updated_at")?,
                        };
                        let head_seq: i64 = row.get("head_seq")?;
                        let unread_count: i64 = if person {
                            unread.count(c, &room.room_id, row.get("operator_read_seq")?)?
                        } else {
                            row.get("unread_count")?
                        };
                        // A row other than the person's own member has no person read
                        // position it could have read from, so its mention count is 0.
                        let mention_count = if person {
                            let read_seq: i64 = row.get("operator_read_seq")?;
                            mention_posts_after(
                                c,
                                &room.room_id,
                                read_seq,
                                &room_person_mention_names(c, &room.room_id)?,
                            )
                        } else {
                            0
                        };
                        let display_name: Option<String> = row
                            .get::<_, Option<String>>("display_name")?
                            .filter(|name| !name.trim().is_empty());
                        Ok(RoomListRow {
                            pending_invite: member.rsvp == RoomRsvp::Invited,
                            room,
                            member,
                            head_seq,
                            unread_count,
                            mention_count,
                            display_name,
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn list_rooms_for_user(
        &self,
        kind: Option<RoomKind>,
    ) -> Result<Vec<UserRoomListRow>, RoomStoreError> {
        self.with_snapshot(|snapshot| snapshot.rooms_for_user(kind))
            .map_err(err)?
    }

    fn list_room_events(&self, room_id: &str) -> Result<Vec<RoomEventRecord>, RoomStoreError> {
        let events = self.with_read(|c| load_events(c, room_id)).map_err(err)?;
        self.count_room_event_rows_read(events.len());
        Ok(events)
    }

    fn room_event(
        &self,
        room_id: &str,
        seq: i64,
    ) -> Result<Option<RoomEventRecord>, RoomStoreError> {
        let event = self
            .with_read(|c| {
                c.query_row(
                    "SELECT * FROM room_events WHERE room_id = ?1 AND seq = ?2",
                    params![room_id, seq],
                    room_event_decoder(c, room_id)?,
                )
                .optional()
            })
            .map_err(err)?;
        self.count_room_event_rows_read(usize::from(event.is_some()));
        Ok(event)
    }

    fn latest_room_post_before(
        &self,
        room_id: &str,
        through: i64,
    ) -> Result<Option<RoomEventRecord>, RoomStoreError> {
        self.with_conn(|c| {
            c.query_row(
                "SELECT * FROM room_events
                 WHERE room_id = ?1 AND kind = 'post' AND seq <= ?2
                 ORDER BY seq DESC LIMIT 1",
                params![room_id, through],
                room_event_decoder(c, room_id)?,
            )
            .optional()
        })
        .map_err(err)
    }

    fn refresh_room_member_route(
        &self,
        caller: &RoomIdentity,
        room_id: Option<&str>,
        last_route: &str,
        now: i64,
    ) -> Result<usize, RoomStoreError> {
        self.with_conn(|conn| {
            if let Some(room_id) = room_id {
                let Some(member) = load_member(conn, room_id, caller)? else {
                    return Ok(0);
                };
                conn.execute(
                    "UPDATE room_members SET last_route = ?3, updated_at = ?4 WHERE room_id = ?1 AND member_key = ?2
                      AND room_id IN (SELECT room_id FROM rooms WHERE hub_mode='local')",
                    params![room_id, stored_seat_key(conn, &member)?, last_route, now],
                )
            } else if let Some(agent_id) = live_agent_id_for_residence(conn, caller)? {
                conn.execute(
                    "UPDATE room_members SET last_route = ?2, updated_at = ?3 WHERE agent_id = ?1
                      AND room_id IN (SELECT room_id FROM rooms WHERE hub_mode='local')",
                    params![agent_id, last_route, now],
                )
            } else {
                conn.execute(
                    "UPDATE room_members SET last_route = ?4, updated_at = ?5
                      WHERE harness = ?1 AND session_id = ?2 AND member_key = ?3
                      AND room_id IN (SELECT room_id FROM rooms WHERE hub_mode='local')",
                    params![caller.harness, caller.session_id, seat_key(None, caller), last_route, now],
                )
            }
        })
        .map_err(err)
    }

    fn rooms_with_due_deadlines(&self, now: i64) -> Result<Vec<String>, RoomStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare(
                "SELECT room_id FROM rooms
                  WHERE mode = 'meeting' AND hub_mode = 'local'
                    AND next_driver_at IS NOT NULL AND next_driver_at < ?1
                  ORDER BY next_driver_at ASC, room_id ASC",
            )?;
            let rows = stmt
                .query_map(params![now], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    fn room_health_counts(&self, now: i64) -> Result<RoomHealthCounts, RoomStoreError> {
        self.with_read(|c| {
            let active_rooms = c.query_row(
                "SELECT COUNT(*) FROM rooms WHERE state IN ('convened', 'starting', 'active')",
                [],
                |row| row.get::<_, i64>(0),
            )?;
            let cutoff = now.saturating_sub(24 * 60 * 60_000);
            let quarantined_rooms_24h = c.query_row(
                "SELECT COUNT(DISTINCT r.room_id)
                   FROM rooms r
                   JOIN room_events e ON e.room_id = r.room_id
                  WHERE r.state = 'cancelled'
                    AND e.kind = 'cancelled'
                    AND e.created_at >= ?1
                    AND json_extract(e.body_json, '$.reason') = 'quarantined'",
                params![cutoff],
                |row| row.get::<_, i64>(0),
            )?;
            Ok(RoomHealthCounts {
                active_rooms,
                quarantined_rooms_24h,
            })
        })
        .map_err(err)
    }

    fn apply_due_room_transitions(
        &self,
        room_id: &str,
        now: i64,
    ) -> Result<RoomSnapshot, RoomStoreError> {
        self.apply_due_room_transitions_with_events(room_id, now)
            .map(|outcome| outcome.snapshot)
            .map_err(|error| error.error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mention_member(name: &str) -> RoomMemberRecord {
        RoomMemberRecord {
            room_id: "mentions".into(),
            identity: RoomIdentity::new("opencode", name),
            agent_id: Some(format!("agent-{name}")),
            display_name: Some(name.into()),
            role: RoomMemberRole::Member,
            rsvp: RoomRsvp::Accepted,
            ack_cursor: 0,
            signal_watermark: 0,
            served_seq: 0,
            last_route: None,
            created_at: 0,
            updated_at: 0,
        }
    }

    #[test]
    fn occipital_v2_mention_vectors_pin_room_wake_sets() {
        use prefrontal_core::rooms::cadence::{CadenceMember, CadencePost};

        let vectors: Vec<Value> = serde_json::from_str(include_str!(
            "../../../test-vectors/text-references-v2/cases.json"
        ))
        .unwrap();
        let names = [
            "DESK",
            "PHONE",
            "TRIALPROBE-B",
            "ALF",
            "SUBC",
            "MC",
            "AFT",
            "ENTO",
            "CEREB",
            "ALF-style",
            "ALF_2",
            "ALF-",
            "example",
            "B",
            "ESCAPED",
            "ÇAĞRI",
        ];
        let members = names.map(mention_member);
        let candidates = members.iter().collect::<Vec<_>>();
        let author = RoomIdentity::new("opencode", "author");
        let cases: [(usize, &[&str]); 7] = [
            (22, &["DESK", "PHONE", "TRIALPROBE-B"]),
            (23, &["ALF", "SUBC", "MC", "AFT", "ENTO", "CEREB"]),
            (24, &names),
            (25, &["ALF-style", "ALF_2", "ALF-"]),
            (26, &["ÇAĞRI"]),
            (27, &["AFT"]),
            (28, &["DESK", "PHONE", "ALF", "ENTO"]),
        ];
        for (number, expected) in cases {
            let vector = vectors
                .iter()
                .find(|case| {
                    case["name"]
                        .as_str()
                        .unwrap()
                        .starts_with(&format!("{number}-"))
                })
                .unwrap();
            let post = CadencePost {
                seq: 1,
                author: &author,
                author_is_chair: false,
                room_mode: RoomKind::Channel,
                reply_to_author: None,
                text: vector["text"].as_str().unwrap(),
                thread_root: None,
                urgent: true,
            };
            let (mentions, broadcast) =
                post.canonical_mentions_with(&candidates, canonical_room_mention_name);
            assert_eq!(broadcast, number == 24, "{}", vector["name"]);
            let wakes = members
                .iter()
                .filter(|member| {
                    post.addressing_with_mention(
                        &CadenceMember {
                            record: member,
                            resolves_to_live_agent: true,
                        },
                        &[],
                        RoomKind::Channel,
                        mentions.contains(&member.identity),
                        broadcast,
                    )
                    .wakes(post.urgent)
                })
                .map(|member| member.identity.session_id.as_str())
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(
                wakes,
                expected.iter().copied().collect(),
                "{}",
                vector["name"]
            );
        }
    }

    #[test]
    fn room_mentions_resolve_person_display_name_and_aliases_without_ambiguity_bypass() {
        let mut person = mention_member("Robin");
        person.identity = operator_identity();
        person.agent_id = None;
        let mut duplicate = mention_member("ROBIN");
        let aliases = ["User", "operator", "Robin", "ROBIN"].map(str::to_owned);
        let present = [&person, &duplicate]
            .into_iter()
            .map(|member| (member_key_text(member), member.identity.clone()))
            .collect();
        assert_eq!(
            resolve_mentions("@robin @ROBIN", &[person.clone()], &present, &aliases),
            vec![person.identity.clone()]
        );
        assert_eq!(
            resolve_mentions("@User @operator", &[person.clone()], &present, &aliases),
            vec![person.identity.clone()]
        );
        assert!(resolve_mentions(
            "`@User @operator @Robin`",
            &[person.clone()],
            &present,
            &aliases
        )
        .is_empty());
        assert!(resolve_mentions(
            "@Robin",
            &[person.clone(), duplicate.clone()],
            &present,
            &aliases
        )
        .is_empty());
        duplicate.display_name = Some("Two Words".into());
        assert!(resolve_mentions("@Two Words", &[duplicate], &present, &aliases).is_empty());
        assert!(resolve_mentions("@Robin @User", &[person], &BTreeMap::new(), &aliases).is_empty());
    }

    #[test]
    fn person_mention_names_match_at_start_with_canonical_synthetic_members() {
        for name in ["Robin", "User", "operator"] {
            assert!(names_person_by_name(
                &format!("@{name} Please confirm"),
                name
            ));
            assert!(names_person_by_name(
                &format!("@{} Please confirm", name.to_uppercase()),
                name
            ));
            assert!(!names_person_by_name(
                &format!("@{name}_else Please confirm"),
                name
            ));
            assert!(!names_person_by_name(&format!("mail@{name}"), name));
            assert!(!names_person_by_name("@all Please confirm", name));
        }
        assert!(names_person_by_name("@operator Hi.", "operator"));
    }

    #[test]
    fn room_invite_operator_channel_exception_needs_the_attested_operator_route() {
        let path = crate::scratch_root().join(format!(
            "rooms-operator-invite-{}.sqlite",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let descriptor =
            crate::dev_descriptor("rooms-operator-invite", path.to_string_lossy().to_string());
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let owner = RoomIdentity::new("opencode", "ses_owner");
        let room_id = "rm_operator_invite_store";
        let mut input = CreateRoomInput::meeting("Operator invites", vec![]);
        input.mode = RoomKind::Channel;
        input.room_id = Some(room_id.into());
        input.now = Some(1_000);
        store.create_room_with_events(&owner, &input).unwrap();
        let operator = operator_identity();
        let device = OperatorRoomCaller {
            display_name: "User".into(),
            device: RoomIdentity::new("ck-app", "ckios-phone"),
        };
        let invite = |session: &str| InviteRoomInput {
            invitee: RoomInviteeInput::member("opencode", session),
            request_id: None,
            now: Some(2_000),
        };
        // The attested operator is seated by its invite and may invite into a
        // channel it did not create. An appended invite must name its inviter.
        let context = crate::bus_outbox::RoomAnnounceContext {
            caller: operator.clone(),
            caller_directory: "/operator".into(),
        };
        crate::bus_outbox::with_room_announce_context(&context, || {
            store.invite_with_operator(room_id, &operator, &invite("ses_a"), Some(&device))
        })
        .unwrap();
        let seated = store.get_room(room_id).unwrap().unwrap();
        let human = seated
            .members
            .iter()
            .find(|member| member.identity == operator)
            .unwrap();
        assert_eq!(human.role, RoomMemberRole::Human);
        assert!(seated
            .members
            .iter()
            .any(|member| member.identity.session_id == "ses_a"));
        // The operator's identity alone, without the attested route, is still
        // held to the creator-only rule, as is a seated agent.
        for caller in [operator.clone(), RoomIdentity::new("opencode", "ses_a")] {
            let refused = store
                .invite_with_events(room_id, &caller, &invite("ses_b"))
                .unwrap_err();
            assert_eq!(refused.error.code.as_str(), "forbidden", "{caller:?}");
        }
    }

    mod board_item_tests;

    #[test]
    fn board_ask_digest_marks_the_recommended_option() {
        let digest = board_digest(
            "ask",
            &serde_json::json!({
                "question": "Deploy?",
                "status": "pending",
                "options": ["Deploy", "Hold"],
                "recommendedOptions": ["Deploy"],
                "silencePolicy": {"defaultDecision": "Hold"},
            }),
        );
        assert_eq!(
            digest.line2.as_deref(),
            Some("2 options · Deploy (recommended) · default: Hold")
        );
    }

    #[test]
    fn room_post_history_preparation_does_not_wait_for_writer() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let dir = crate::ScratchDir::new("post-history-held-writer");
        let store = Arc::new(
            crate::open_migrated_for_tests(&crate::dev_descriptor(
                "post-history-held-writer",
                dir.join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        let owner = RoomIdentity::new("opencode", "author");
        crate::bus_outbox::set_test_thread_room_caller(&owner);
        let room_id = "rm_post_history_reader";
        let mut create = CreateRoomInput::meeting("History reader", Vec::new());
        create.room_id = Some(room_id.into());
        create.mode = RoomKind::Channel;
        create.now = Some(1_000);
        store.create_room(&owner, &create).unwrap();
        let mut input = RoomPostInput {
            text: "root body".into(),
            reply_to_seq: None,
            lease_generation: None,
            send_id: Some("root".into()),
            now: Some(4_000),
        };
        let root = store
            .post_with_events(room_id, &owner, &input)
            .unwrap()
            .events
            .pop()
            .unwrap();
        input.reply_to_seq = Some(root.seq);
        input.send_id = Some("reply".into());
        input.now = Some(7_000);
        let held = store.hold_writer_for_test("room-post-history-reader");
        std::thread::scope(|scope| {
            let (send, receive) = mpsc::channel();
            let store = &store;
            scope.spawn(move || {
                send.send(store.prepare_post_history(room_id, &owner, &input))
                    .unwrap();
            });
            let result = receive.recv_timeout(Duration::from_secs(5));
            drop(held);
            let history = result
                .expect("post history waited for the held writer")
                .unwrap();
            assert!(
                history.events.iter().any(|event| event == &root),
                "reply preparation must load historical bodies before taking the writer"
            );
        });
    }

    #[test]
    fn channel_root_post_history_preserves_control_folds_without_old_post_bodies() {
        let dir = crate::ScratchDir::new("channel-post-history");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "channel-post-history",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let owner = RoomIdentity::new("opencode", "channel-author");
        crate::bus_outbox::set_test_thread_room_caller(&owner);
        let mut create = CreateRoomInput::meeting("Channel", Vec::new());
        create.room_id = Some("rm_channel_history".into());
        create.mode = RoomKind::Channel;
        create.now = Some(1_000);
        store.create_room(&owner, &create).unwrap();
        store
            .post(
                "rm_channel_history",
                &owner,
                &RoomPostInput {
                    text: "historical text ".repeat(500),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some("historical-post".into()),
                    now: Some(4_000),
                },
            )
            .unwrap();
        store
            .with_read(|conn| {
                let full = load_events(conn, "rm_channel_history")?;
                let lean = load_channel_root_post_history(conn, "rm_channel_history")?;
                assert_eq!(lean.len(), full.len());
                for (full, lean) in full.iter().zip(&lean) {
                    if full.kind == RoomEventKind::Post {
                        assert_eq!(lean.body, serde_json::json!({}));
                        let mut expected = full.clone();
                        expected.body = serde_json::json!({});
                        assert_eq!(&expected, lean);
                    } else {
                        assert_eq!(full, lean);
                    }
                }
                let room = require_room(conn, "rm_channel_history")?;
                let members = load_members(conn, "rm_channel_history")?;
                assert_eq!(
                    snapshot_from_records(conn, room.clone(), members.clone(), &full)?,
                    snapshot_from_records(conn, room, members, &lean)?
                );
                assert_eq!(
                    last_channel_post_at(&full, &owner),
                    last_channel_post_at(&lean, &owner)
                );
                assert_eq!(
                    identity_is_present(conn, "rm_channel_history", &full, &owner)?,
                    identity_is_present(conn, "rm_channel_history", &lean, &owner)?
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn channel_root_post_history_is_bounded_by_authors_not_posts() {
        let dir = crate::ScratchDir::new("channel-post-author-history");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "channel-post-author-history",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let owner = RoomIdentity::new("opencode", "channel-author");
        crate::bus_outbox::set_test_thread_room_caller(&owner);
        let room_id = "rm_channel_author_history";
        let mut create = CreateRoomInput::meeting("Channel", Vec::new());
        create.room_id = Some(room_id.into());
        create.mode = RoomKind::Channel;
        create.now = Some(1_000);
        store.create_room(&owner, &create).unwrap();
        for n in 1..=8 {
            store
                .post(
                    room_id,
                    &owner,
                    &RoomPostInput {
                        text: format!("post {n}"),
                        reply_to_seq: None,
                        lease_generation: None,
                        send_id: Some(format!("send-{n}")),
                        now: Some(1_000 + n * 3_000),
                    },
                )
                .unwrap();
        }
        store
            .with_read(|conn| {
                let full = load_events(conn, room_id)?;
                let lean = load_channel_root_post_history(conn, room_id)?;
                assert_eq!(
                    lean.iter()
                        .filter(|e| e.kind == RoomEventKind::Post)
                        .count(),
                    1
                );
                assert_eq!(
                    last_channel_post_at(&full, &owner),
                    last_channel_post_at(&lean, &owner)
                );
                let room = require_room(conn, room_id)?;
                let members = load_members(conn, room_id)?;
                assert_eq!(
                    snapshot_from_records(conn, room.clone(), members.clone(), &full)?,
                    snapshot_from_records(conn, room, members, &lean)?
                );
                Ok(())
            })
            .unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE room_events SET body_json='invalid old post body'
                WHERE room_id=?1 AND kind='post' AND json_extract(body_json,'$.sendId')='send-2'",
                    [room_id],
                )?;
                Ok(())
            })
            .unwrap();
        let replay = store
            .post_with_events(
                room_id,
                &owner,
                &RoomPostInput {
                    text: "post 1".into(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some("send-1".into()),
                    now: Some(30_000),
                },
            )
            .unwrap();
        assert!(
            replay.events.is_empty(),
            "retry must not append an event or notices"
        );
        let reused = store.post(
            room_id,
            &owner,
            &RoomPostInput {
                text: "changed".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some("send-1".into()),
                now: Some(30_000),
            },
        );
        assert!(reused.is_err(), "a token still binds its original payload");
    }

    #[test]
    fn repeated_reads_fold_once_and_rebuild_once_after_append() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "prefrontal-core-room-read-cache-{}-{nonce}.sqlite",
            std::process::id()
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "room-read-cache-test",
            path.to_string_lossy().to_string(),
        ))
        .unwrap();
        let room_id = "rm_read_cache";
        let creator = RoomIdentity::new("opencode", "ses_creator");
        let mut create = CreateRoomInput::meeting("cached room", Vec::new());
        create.room_id = Some(room_id.to_string());
        create.mode = RoomKind::Channel;
        create.now = Some(1_000);
        store.create_room(&creator, &create).unwrap();

        let initial_head = store.with_conn(|conn| head_seq(conn, room_id)).unwrap();
        let at_initial_head = ReadRoomInput {
            since_seq: initial_head,
            limit: Some(1),
        };
        let cold = store.read(room_id, &creator, &at_initial_head).unwrap();
        assert_eq!(store.room_read_full_event_loads.load(Ordering::Relaxed), 1);
        let cached = store.read(room_id, &creator, &at_initial_head).unwrap();
        assert_eq!(cached, cold, "cache hits preserve the complete read reply");
        assert_eq!(
            store.room_read_full_event_loads.load(Ordering::Relaxed),
            1,
            "an unchanged head must not reload or refold the event history"
        );

        store
            .post(
                room_id,
                &creator,
                &RoomPostInput {
                    text: "one new event".to_string(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some("read-cache-post".to_string()),
                    now: Some(4_000),
                },
            )
            .unwrap();
        let appended_head = store.with_conn(|conn| head_seq(conn, room_id)).unwrap();
        assert!(appended_head > initial_head);
        let at_appended_head = ReadRoomInput {
            since_seq: appended_head,
            limit: Some(1),
        };
        let rebuilt = store.read(room_id, &creator, &at_appended_head).unwrap();
        assert_eq!(
            store.room_read_full_event_loads.load(Ordering::Relaxed),
            2,
            "an advanced head triggers exactly one history rebuild"
        );
        let recached = store.read(room_id, &creator, &at_appended_head).unwrap();
        assert_eq!(recached, rebuilt, "the rebuilt snapshot is cache-stable");
        assert_eq!(store.room_read_full_event_loads.load(Ordering::Relaxed), 2);

        let page = store
            .read(
                room_id,
                &creator,
                &ReadRoomInput {
                    since_seq: initial_head,
                    limit: Some(1),
                },
            )
            .unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].seq, appended_head);
        assert_eq!(page.events[0].kind, RoomEventKind::Post);
        assert_eq!(
            store.room_read_full_event_loads.load(Ordering::Relaxed),
            2,
            "event paging at the cached head must stay SQL-bounded"
        );

        drop(store);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn observer_read_returns_transcript_without_advancing_member_cursor() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "alfonso-core-room-observer-read-{}-{nonce}.sqlite",
            std::process::id()
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "room-observer-read-test",
            path.to_string_lossy().to_string(),
        ))
        .unwrap();
        let owner = RoomIdentity::new("opencode", "ses_observer_owner");
        let outsider = RoomIdentity::new("opencode", "ses_observer_outsider");
        let mut create = CreateRoomInput::meeting("observer room", Vec::new());
        create.room_id = Some("rm_observer_read".to_string());
        create.mode = RoomKind::Channel;
        create.now = Some(1_000);
        store.create_room(&owner, &create).unwrap();
        store
            .post(
                "rm_observer_read",
                &owner,
                &RoomPostInput {
                    text: "observer transcript".to_string(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some("observer-post".to_string()),
                    now: Some(2_000),
                },
            )
            .unwrap();

        let member_read = store
            .read(
                "rm_observer_read",
                &owner,
                &ReadRoomInput {
                    since_seq: 0,
                    limit: Some(100),
                },
            )
            .unwrap();
        assert!(member_read.served_seq > 0);
        let before = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT served_seq, updated_at FROM room_members
                       WHERE room_id = ?1 AND harness = ?2 AND session_id = ?3",
                    params!["rm_observer_read", owner.harness, owner.session_id],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                )
            })
            .unwrap();

        // Remove the owner's member projection to prove ownership authorizes an
        // observer read independently of room membership.
        store
            .with_conn(|conn| {
                conn.execute(
                    "DELETE FROM room_members WHERE room_id = ?1 AND harness = ?2 AND session_id = ?3",
                    params!["rm_observer_read", owner.harness, owner.session_id],
                )
            })
            .unwrap();
        let observer_read = store
            .read_for_user(
                "rm_observer_read",
                &owner,
                &ReadRoomInput {
                    since_seq: 0,
                    limit: Some(100),
                },
            )
            .unwrap();
        assert!(observer_read
            .events
            .iter()
            .any(|event| event.body.get("text") == Some(&json!("observer transcript"))));
        assert_eq!(observer_read.served_seq, member_read.served_seq);
        let after = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM room_members
                       WHERE room_id = ?1 AND harness = ?2 AND session_id = ?3",
                    params!["rm_observer_read", owner.harness, owner.session_id],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap();
        assert_eq!(after, 0, "observer reads must not recreate member state");
        assert_eq!(before.0, member_read.served_seq);

        // Observer reads deliberately carry NO local room-level gate (the
        // federation expose layer is the access boundary, matching
        // list_for_user): a caller that is neither creator nor member still
        // reads the transcript. Device installs mint per-install session ids,
        // so any owned-or-targeted gate here would refuse every phone read -
        // the list/detail split this verb exists to fix.
        let mut other_create = CreateRoomInput::meeting("private room", Vec::new());
        other_create.room_id = Some("rm_observer_unscoped".to_string());
        other_create.mode = RoomKind::Channel;
        other_create.now = Some(3_000);
        store.create_room(&outsider, &other_create).unwrap();
        let foreign = store
            .read_for_user(
                "rm_observer_unscoped",
                &owner,
                &ReadRoomInput {
                    since_seq: 0,
                    limit: Some(100),
                },
            )
            .expect("observer read of a foreign room succeeds: no local gate");
        assert!(
            foreign.snapshot.head_seq >= 1,
            "foreign observer read returns the real transcript head"
        );
        // A room that does not exist still errors: the only local check left.
        let missing = store.read_for_user(
            "rm_observer_missing",
            &owner,
            &ReadRoomInput {
                since_seq: 0,
                limit: Some(100),
            },
        );
        assert!(missing.is_err(), "missing room is the one refused case");

        drop(store);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn room_metadata_reads_current_flags_without_decoding_events() {
        let path = crate::scratch_root().join(format!(
            "room-metadata-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "room-metadata",
            path.to_string_lossy().to_string(),
        ))
        .unwrap();
        let creator = RoomIdentity::new("opencode", "ses_room_metadata");
        let room_id = "rm_metadata_channel".to_owned();
        let mut channel = CreateRoomInput::meeting("Metadata channel", Vec::new());
        channel.room_id = Some(room_id.clone());
        channel.mode = RoomKind::Channel;
        channel.now = Some(1_000);
        store.create_room(&creator, &channel).unwrap();
        assert!(!store.list_room_events(&room_id).unwrap().is_empty());
        store
            .room_get_room_body_json_parses
            .store(0, Ordering::Relaxed);
        let metadata = store.room_metadata(&room_id).unwrap().unwrap();
        assert_eq!(metadata.mode, RoomKind::Channel);
        assert_eq!(metadata.created_by_session_id, creator.session_id);
        assert!(!metadata.is_primary);
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE rooms SET is_primary = 1 WHERE room_id = ?1",
                    params![room_id],
                )
            })
            .unwrap();
        assert!(store.room_metadata(&room_id).unwrap().unwrap().is_primary);
        assert!(store.room_metadata("rm_missing").unwrap().is_none());
        assert_eq!(
            store.room_get_room_body_json_parses.load(Ordering::Relaxed),
            0
        );
        drop(store);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn room_mode_reads_the_mode_without_decoding_events() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "prefrontal-core-room-mode-{}-{nonce}.sqlite",
            std::process::id()
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "room-mode-test",
            path.to_string_lossy().to_string(),
        ))
        .unwrap();
        let creator = RoomIdentity::new("opencode", "ses_room_mode");
        let mut channel = CreateRoomInput::meeting("mode channel", Vec::new());
        channel.room_id = Some("rm_mode_channel".to_string());
        channel.mode = RoomKind::Channel;
        channel.now = Some(1_000);
        store.create_room(&creator, &channel).unwrap();
        let mut meeting = CreateRoomInput::meeting("mode meeting", Vec::new());
        meeting.room_id = Some("rm_mode_meeting".to_string());
        meeting.min_quorum = Some(1);
        meeting.now = Some(1_000);
        store.create_room(&creator, &meeting).unwrap();
        assert!(!store
            .list_room_events("rm_mode_channel")
            .unwrap()
            .is_empty());
        store
            .room_get_room_body_json_parses
            .store(0, Ordering::Relaxed);

        assert_eq!(
            store.room_mode("rm_mode_channel").unwrap(),
            Some(RoomKind::Channel)
        );
        assert_eq!(
            store.room_mode("rm_mode_meeting").unwrap(),
            Some(RoomKind::Meeting)
        );
        assert_eq!(store.room_mode("rm_missing").unwrap(), None);
        assert_eq!(
            store.room_get_room_body_json_parses.load(Ordering::Relaxed),
            0,
            "reading a room's mode must not decode its events"
        );

        drop(store);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn repeated_get_room_calls_share_one_event_decode_at_a_stable_head() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "prefrontal-core-room-get-cache-{}-{nonce}.sqlite",
            std::process::id()
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "room-get-cache-test",
            path.to_string_lossy().to_string(),
        ))
        .unwrap();
        let room_id = "rm_get_cache";
        let creator = RoomIdentity::new("opencode", "ses_get_cache");
        let mut create = CreateRoomInput::meeting("cached channel", Vec::new());
        create.room_id = Some(room_id.to_string());
        create.mode = RoomKind::Channel;
        create.now = Some(1_000);
        store.create_room(&creator, &create).unwrap();
        let event_count = store.list_room_events(room_id).unwrap().len();
        store
            .room_get_room_body_json_parses
            .store(0, Ordering::Relaxed);

        let first = store.get_room(room_id).unwrap().unwrap();
        let second = store.get_room(room_id).unwrap().unwrap();
        let third = store.get_room(room_id).unwrap().unwrap();
        assert_eq!(first, second);
        assert_eq!(second, third);
        assert_eq!(
            store.room_get_room_body_json_parses.load(Ordering::Relaxed),
            event_count,
            "three recipient-style reads at one head must decode each event body once"
        );

        drop(store);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn board_state_serializes_last_operation_timestamp_for_each_revision() {
        let dir = crate::ScratchDir::new("board-timestamp");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "board-timestamp",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let owner = RoomIdentity::new("opencode", "ses_board_timestamp");
        let agent = "ag_board_timestamp";
        store
            .seed_board_agent_for_tests(agent, &owner, crate::agent_registry::AgentRole::Head)
            .unwrap();
        for (rev, at) in [(1, 12_345), (2, 23_456)] {
            let input = serde_json::from_value(json!({"lane":"status","blockId":"status.main",
                "kind":"status", "props":{"text":format!("revision {rev}")},"rev":rev,"sendId":format!("status-{rev}"),"now":at})).unwrap();
            store.board_owner_post(&owner, &input).unwrap();
            let (_, state) = store.board_agent_state_with_change_seq(agent, at).unwrap();
            let wire = serde_json::to_value(state).unwrap();
            let block = &wire["blocks"][0];
            assert_eq!(block["blockId"], "status.main");
            assert_eq!(block["updatedAtMs"], at);
            assert_eq!(block["rev"], rev);
            assert!(block.get("lastSeq").is_none());
        }
        let timestamps = store
            .with_read(|c| {
                let mut stmt = c.prepare(
                    "SELECT occurred_at FROM board_change_log WHERE agent=?1 ORDER BY seq",
                )?;
                let rows = stmt.query_map([agent], |r| r.get::<_, i64>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert_eq!(timestamps, [12_345, 23_456]);
    }
    #[test]
    fn rooms_primary_enforcement_migration_adds_marker_column() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "prefrontal-core-rooms-primary-marker-{}-{nonce}.sqlite",
            std::process::id()
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "rooms-primary-marker-test",
            path.to_string_lossy().to_string(),
        ))
        .unwrap();
        store
            .with_conn(|conn| {
                let marker_columns: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM pragma_table_info('rooms') WHERE name = 'is_primary'",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(marker_columns, 1);
                Ok(())
            })
            .unwrap();
        drop(store);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn rooms_board_migration_adds_lane_column_and_index() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "prefrontal-core-rooms-board-migration-{}-{nonce}.sqlite",
            std::process::id()
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "rooms-board-migration-test",
            path.to_string_lossy().to_string(),
        ))
        .unwrap();
        store
            .with_conn(|conn| {
                let lane_columns: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM pragma_table_info('room_events') WHERE name = 'lane'",
                    [],
                    |row| row.get(0),
                )?;
                let lane_indexes: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'room_events_board_lane_idx'",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(lane_columns, 1);
                assert_eq!(lane_indexes, 1);
                Ok(())
            })
            .unwrap();
        drop(store);
        let _ = std::fs::remove_file(path);
    }

    pub(super) fn presence_test_store(label: &str) -> (AlfonsoCoreStore, std::path::PathBuf) {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "prefrontal-core-{label}-{}-{nonce}.sqlite",
            std::process::id()
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            label,
            path.to_string_lossy().to_string(),
        ))
        .unwrap();
        (store, path)
    }

    /// Appends `rounds` leave-then-enter pairs per author, none carrying a
    /// stored `memberKey`, interleaved with `posts` system posts, so the
    /// history is long, mostly posts, and ends with every author present.
    fn seed_unkeyed_presence_history(
        store: &AlfonsoCoreStore,
        room_id: &str,
        authors: &[RoomIdentity],
        rounds: usize,
        posts: usize,
    ) {
        store
            .with_conn(|conn| {
                let mut seq: i64 = conn.query_row(
                    "SELECT COALESCE(MAX(seq), 0) FROM room_events WHERE room_id = ?1",
                    params![room_id],
                    |row| row.get(0),
                )?;
                let mut insert = |kind: &str, author: Option<&RoomIdentity>, body: &str| {
                    seq += 1;
                    conn.execute(
                        "INSERT INTO room_events
                             (room_id, seq, kind, author_kind, author_harness, author_session_id, body_json, created_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                        params![
                            room_id,
                            seq,
                            kind,
                            if author.is_some() { "member" } else { "system" },
                            author.map(|author| author.harness.clone()),
                            author.map(|author| author.session_id.clone()),
                            body,
                            10_000 + seq
                        ],
                    )
                };
                for round in 0..rounds {
                    for author in authors {
                        insert("leave", Some(author), "{}")?;
                        insert("enter", Some(author), "{}")?;
                    }
                    for _ in 0..posts / rounds.max(1) {
                        insert("post", None, &format!("{{\"text\":\"history {round}\"}}"))?;
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    fn presence_event_count(store: &AlfonsoCoreStore, room_id: &str) -> usize {
        store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM room_events WHERE room_id = ?1 AND kind IN ('enter', 'leave') AND hub_state IS NULL",
                    params![room_id],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap() as usize
    }

    fn unkeyed_meeting(
        store: &AlfonsoCoreStore,
        room_id: &str,
        invitees: usize,
    ) -> Vec<RoomIdentity> {
        let chair = RoomIdentity::new("opencode", format!("ses_{room_id}_chair"));
        let invitees = (0..invitees)
            .map(|index| RoomInviteeInput::member("opencode", format!("ses_{room_id}_{index}")))
            .collect::<Vec<_>>();
        let mut create = CreateRoomInput::meeting("presence fold", invitees.clone());
        create.room_id = Some(room_id.to_string());
        create.min_quorum = Some(1);
        create.now = Some(1_000);
        crate::bus_outbox::set_test_thread_room_caller(&chair);
        store.create_room(&chair, &create).unwrap();
        std::iter::once(chair)
            .chain(invitees.into_iter().map(|invitee| invitee.identity))
            .collect()
    }

    #[test]
    fn member_removal_check_folds_presence_once_from_presence_events_only() {
        let (store, path) = presence_test_store("presence-removal");
        let room_id = "rm_presence_removal";
        let authors = unkeyed_meeting(&store, room_id, 6);
        seed_unkeyed_presence_history(&store, room_id, &authors, 10, 300);
        let presence_events = presence_event_count(&store, room_id);

        presence_fold_counters::reset();
        store
            .with_conn(|conn| {
                let room = require_room(conn, room_id)?;
                let departing = require_member(conn, room_id, &authors[1])?;
                ensure_reachable_membership_after_member_removal(conn, &room, &departing)
            })
            .unwrap();
        assert_eq!(
            presence_fold_counters::event_rows_loaded(),
            presence_events,
            "the removal check reads only enter and leave events, not the posts"
        );
        assert_eq!(
            presence_fold_counters::key_lookups(),
            authors.len(),
            "each unkeyed author's member row is read once for all members and events"
        );

        // The single fold still tells present members from departed ones: with
        // one more member gone, five of the six remaining members are reachable.
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO room_events (room_id, seq, kind, author_kind, author_harness, author_session_id, body_json, created_at)
                     SELECT ?1, MAX(seq) + 1, 'leave', 'member', ?2, ?3, '{}', 1 FROM room_events WHERE room_id = ?1",
                    params![room_id, authors[2].harness, authors[2].session_id],
                )?;
                conn.execute(
                    "UPDATE rooms SET min_quorum = 6 WHERE room_id = ?1",
                    params![room_id],
                )
            })
            .unwrap();
        let refused = store
            .with_conn(|conn| {
                let room = require_room(conn, room_id)?;
                let departing = require_member(conn, room_id, &authors[1])?;
                ensure_reachable_membership_after_member_removal(conn, &room, &departing)
            })
            .unwrap_err();
        assert!(
            refused
                .to_string()
                .contains("maximum reachable membership 5"),
            "{refused}"
        );

        drop(store);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn channel_post_permission_reads_presence_events_only() {
        let (store, path) = presence_test_store("presence-permission");
        let room_id = "rm_presence_permission";
        let creator = RoomIdentity::new("opencode", "ses_presence_permission");
        let mut create = CreateRoomInput::meeting("presence channel", Vec::new());
        create.room_id = Some(room_id.to_string());
        create.mode = RoomKind::Channel;
        create.now = Some(1_000);
        store.create_room(&creator, &create).unwrap();
        seed_unkeyed_presence_history(&store, room_id, &[creator.clone()], 10, 300);
        let presence_events = presence_event_count(&store, room_id);

        presence_fold_counters::reset();
        let permissions = store
            .with_conn(|conn| room_permissions_in(conn, room_id, &creator, false))
            .unwrap();
        assert!(
            permissions.can_post,
            "the creator is present after the seeded history"
        );
        assert_eq!(
            presence_fold_counters::event_rows_loaded(),
            presence_events,
            "a channel's post permission depends on presence alone, not its posts"
        );
        assert_eq!(presence_fold_counters::key_lookups(), 1);

        drop(store);
        let _ = std::fs::remove_file(path);
    }
}
impl AlfonsoCoreStore {
    /// Board watches need owner identities, not unread counts, member records,
    /// room snapshots or the person's mention index. Project the listing's SQL
    /// so its attribution and ordering stay identical without decoding those
    /// unrelated fields or populating the room_person_mention index each frame.
    #[cfg(any(test, feature = "test-support"))]
    pub fn board_watch_owners(&self) -> Result<Vec<(String, RoomIdentity)>, crate::CoreStoreError> {
        let revision = self.with_read(crate::read_input_revisions::read)?;
        if let Some((known, owners)) = &*self
            .board_watch_owners_cache
            .lock()
            .expect("board watch owners poisoned")
        {
            if known.same(&revision, crate::read_input_revisions::BOARD_OWNERS) {
                return Ok(owners.clone());
            }
        }
        let _timer = crate::inbox::read_metrics::ReadTimer::new(
            &crate::inbox::InboxTarget::Head(String::new()),
            "board_watch_owners",
        );
        let owners = self.with_read(|c| {
            let mut statement = c.prepare(&format!(
                "SELECT agent_id,created_by_harness,created_by_session_id,is_current_residence_board FROM ({})",
                list_rooms_for_user_sql()
            ))?;
            let mut owners = BTreeMap::<String, (RoomIdentity, bool)>::new();
            let mut rows = statement.query([RoomKind::Board.as_str()])?;
            while let Some(row) = rows.next()? {
                let Some(agent) = row.get::<_, Option<String>>(0)?.filter(|id| !id.trim().is_empty()) else { continue; };
                let owner = RoomIdentity::new(row.get::<_, String>(1)?, row.get::<_, String>(2)?);
                let current = row.get::<_, i64>(3)? != 0;
                match owners.get_mut(&agent) {
                    Some((chosen, chosen_current)) if current && !*chosen_current => {
                        *chosen = owner;
                        *chosen_current = current;
                    }
                    Some(_) => {}
                    None => { owners.insert(agent, (owner, current)); }
                }
            }
            Ok(owners.into_iter().map(|(agent, (owner, _))| (agent, owner)).collect::<Vec<_>>())
        })?;
        // Label with the revision from BEFORE the read. A concurrent commit
        // must force the very next frame to re-read, not validate older owners.
        *self
            .board_watch_owners_cache
            .lock()
            .expect("board watch owners poisoned") = Some((revision, owners.clone()));
        Ok(owners)
    }
}

/// `room_permissions` read on `conn`.
/// The events `rooms.read_for_user` pages: those after `since_seq`, oldest
/// first, at most `limit`. A missing room is the read's not-found error.
pub(crate) fn room_events_after_in(
    conn: &Connection,
    room_id: &str,
    since_seq: i64,
    limit: usize,
) -> rusqlite::Result<Vec<RoomEventRecord>> {
    require_observer_room(conn, room_id)?;
    load_event_page(conn, room_id, since_seq, limit)
}

/// Map a reader's SQLite error to the room store's error codes.
pub(crate) fn room_store_error(error: rusqlite::Error) -> RoomStoreError {
    err(error)
}

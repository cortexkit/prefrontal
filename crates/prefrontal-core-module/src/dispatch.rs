//! What the store's operations do, one submodule per domain: decoding the params, the
//! store call and the shape of the result. The operation table in `operations.rs` says which
//! operations exist, and `management_request/store/handlers.rs` matches each one to its
//! function here.
//!
//! A function returns the JSON `result` or an [`OpError`] (code and message), which
//! `main.rs` turns into an error frame.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

use base64::Engine;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use prefrontal_core::agent_addressing::{
    decode_external_target, DeliveryOutcome, GrantStageAddressOutcome, InviteNoticeOutcome,
    InviteeOutcome, RefusalCode, SeatingOutcome,
};
use prefrontal_core::ask::types::{
    AskAnswerKind, AskOption, AskPurpose, AskRecipientKind, AskRequest, PersistAnswerResult,
    RecordAskInput, ResolveUserAskResult,
};
use prefrontal_core::ask::{
    compute_silence_policy, AskSilencePolicy, AutonomyConfig, SilenceConstants, SilenceMode,
    SilencePolicyInput, SilencePolicyMode, DEFAULT_SILENCE_CONSTANTS,
};
use prefrontal_core::ask::{store::AskStore, NO_AUTONOMY};
use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::peer_messages::store::PeerMessageStore;
use prefrontal_core::peer_messages::types::{
    EnqueueMessageInput, ListInboxInput, PeerMessageRecord,
};
use prefrontal_core::rooms::store::{
    GrantStageOutcome, RoomStore, RoomStoreError, RoomStoreErrorCode,
};
use prefrontal_core::rooms::types::{
    AckRoomInput, AdjournRoomInput, AgendaAdvanceInput, BoardDetailInput, BoardPostInput,
    BoardRetireInput, BoardStateInput, BoardUpdateInput, CreateRoomInput, EnterRoomInput,
    GrantStageInput, InviteRoomInput, LeaveRoomInput, MarkRoomReadInput, PollCloseInput,
    PollOpenInput, PollVoteInput, ReadRoomInput, ReleaseStageInput, RoomEventRecord, RoomIdentity,
    RoomKind, RoomMemberRecord, RoomMemberRole, RoomPostInput, RoomRead, RoomSignalInput,
    RoomSnapshot, RsvpRoomInput,
};
use prefrontal_core::work_graph::store::{WorkGraphStore, WorkGraphStoreError};
use prefrontal_core::work_graph::types::{
    CreateWorkItemInput, RearmSliceInput, WorkItemStatus, WorkItemType,
};
use prefrontal_core_module::manager_runtime::room_event_is_actionable_in_mode;

#[cfg(test)]
use prefrontal_core_module::peer_render;
use prefrontal_core_module::{ask_render, board_render, rooms_render, work_output_render};
pub(crate) mod agent_hire;
pub(crate) mod agent_purpose;
pub(crate) mod agent_supervisor;
mod codemode;
pub(crate) mod persona_authoring;
pub(crate) use codemode::{core_op, core_op_with_observed_ask};
#[path = "artifact_range.rs"]
pub(crate) mod artifact_range;
#[path = "ask_evidence.rs"]
mod ask_evidence;
#[path = "campaign_recovery_answer.rs"]
mod campaign_recovery_answer;
mod route_binding;
pub use crate::op_error::OpError;
pub(crate) use ask_evidence::ask_route_project_id;
pub(crate) use campaign_recovery_answer::unseen_refusal as campaign_ask_unseen_refusal;
pub(crate) use rooms::{canonical_room_id, read_wire, room_ids};
pub(crate) use route_binding::{
    encode_room_last_route, RoomDispatchResult, RoomHintRetire, RouteBindingSnapshot,
};

use crate::SharedStore;
#[cfg(test)]
use prefrontal_core_store::ProjectIdentitySnapshot;
use prefrontal_core_store::{
    policy_domain::PolicyParkAnswerResult, AskAnswerAuthority, AskAttachment, PeerInboxRecipient,
    UpdateUserAskInput, UpdateUserAskResult, WorkGraphRefusal,
};

fn require_resolved_attestation(
    value: Option<&Value>,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<(), OpError> {
    let refs = prefrontal_core_module::attestation::references(value).map_err(|_| OpError { detail: None, code: "attest_invalid_reference",
    message: "Each `attest` entry must be {\"ask\": \"<ask id>\"}, optionally with \"entries\": [N, …], or {\"user_message\": {\"tag\": <tag number>}}, with nothing else in it. Nothing was posted.".into(),
    retry_after_ms: None, })?;
    // The outer room tool dispatch checks its references before forwarding the
    // verified words, without the original references, to its nested post.
    if refs.is_empty() {
        return Ok(());
    }
    prefrontal_core_module::attestation::check_resolved_words(&refs, verified).map_err(|error| {
        OpError { detail: None, code: "attest_unresolved",
        message: format!("Nothing was posted: {error}. Each `attest` entry must name an ask you filed that the person answered or clarified, or a message the person sent you, each listed once."),
        retry_after_ms: None, }
    })
}

pub(crate) fn dispatch_room(
    op: crate::operations::Op,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    last_route: Option<String>,
) -> Result<RoomDispatchResult, OpError> {
    dispatch_room_with_attestation(op, params, store, route_project_root, last_route, &[])
}

pub(crate) fn dispatch_room_with_attestation(
    op: crate::operations::Op,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    last_route: Option<String>,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<RoomDispatchResult, OpError> {
    use crate::management_request::store::{call, StoreContext};
    let mut retire_hint = None;
    let value = call(
        op,
        params,
        store,
        StoreContext {
            route_project_root,
            room_last_route: last_route.as_deref(),
            room_retire_hint: Some(&mut retire_hint),
            verified,
            ..StoreContext::default()
        },
    )?;
    Ok(RoomDispatchResult { value, retire_hint })
}

#[cfg(test)]
mod room_mention_pushes_for_test;
#[cfg(test)]
pub(crate) use room_mention_pushes_for_test::room_mention_pushes;

mod errors;
pub(crate) use errors::store_err;
use errors::{invalid, now_ms};

mod addressed_target;
use addressed_target::decode_registry_address;

#[derive(Debug, Clone)]
enum AddressedTarget {
    Agent(crate::agent_registry_ops::AddressedAgent),
    DormantAgent { agent_id: String, name: String },
    External(RoomIdentity),
}

impl AddressedTarget {
    /// The session the target lives in. A dormant registry agent has none, so
    /// each caller decides what an absent session means for its operation.
    fn identity(&self) -> Option<RoomIdentity> {
        match self {
            Self::Agent(agent) => Some(agent.identity.clone()),
            Self::DormantAgent { .. } => None,
            Self::External(identity) => Some(identity.clone()),
        }
    }

    /// Why `identity` returned nothing, naming the agent the caller addressed.
    fn no_session_message(&self) -> String {
        format!(
            "registry agent {:?} (agent_id={:?}) has no live session",
            self.name().unwrap_or_default(),
            self.agent_id().unwrap_or_default()
        )
    }

    fn agent_id(&self) -> Option<String> {
        match self {
            Self::Agent(agent) => Some(agent.agent_id.clone()),
            Self::DormantAgent { agent_id, .. } => Some(agent_id.clone()),
            Self::External(_) => None,
        }
    }

    fn name(&self) -> Option<String> {
        match self {
            Self::Agent(agent) => Some(agent.name.clone()),
            Self::DormantAgent { name, .. } => Some(name.clone()),
            Self::External(_) => None,
        }
    }
}

fn registry_refusal(error: crate::agent_registry_ops::RegistryOpError) -> RefusalCode {
    match error.code {
        "name_ambiguous" => RefusalCode::NameAmbiguous {
            message: Some(error.message),
            candidates: error.candidates,
        },
        "name_unknown" => RefusalCode::NameUnknown {
            message: Some(error.message),
        },
        "unknown_agent" | "gone" => RefusalCode::AgentUnknown,
        "unknown_recipient" => RefusalCode::UnknownRecipient { message: None },
        other => RefusalCode::DeliveryError {
            delivery_code: other.to_string(),
        },
    }
}

/// Decode the common agent-first identity forms. Individual operations decide
/// whether their legacy session arm is allowed; this helper never promotes a
/// session string into a stable identity.
fn decode_addressed_target(
    store: &SharedStore,
    params: &Value,
    agent_key: &str,
    agent_id_key: &str,
    external_key: Option<&str>,
) -> Result<AddressedTarget, RefusalCode> {
    decode_addressed_target_with(
        store,
        params,
        (agent_key, agent_id_key, external_key),
        |name, workspace| {
            crate::agent_registry_ops::resolve_addressed_name(store, name, workspace)
                .map_err(registry_refusal)
        },
        |id| {
            crate::agent_registry_ops::resolve_addressed_agent_id(store, id)
                .map_err(registry_refusal)
        },
    )
}

fn decode_addressed_target_with(
    store: &SharedStore,
    params: &Value,
    (agent_key, agent_id_key, external_key): (&str, &str, Option<&str>),
    resolve_name: impl Fn(
        String,
        Option<String>,
    ) -> Result<crate::agent_registry_ops::AddressedAgent, RefusalCode>,
    resolve_id: impl Fn(&str) -> Result<crate::agent_registry_ops::AddressedAgent, RefusalCode>,
) -> Result<AddressedTarget, RefusalCode> {
    // Session-id targets (`session_id`, `target_session_id`) are refused by
    // the callers before they get here. `params` can also carry the caller's
    // own `sessionId`, which is not a target and is not read here.
    let agent = params.get(agent_key);
    let agent_id = params.get(agent_id_key);
    let external = external_key.and_then(|key| params.get(key));
    if external.is_some() && (agent.is_some() || agent_id.is_some()) {
        return Err(RefusalCode::IdentityConflict { message: None });
    }
    if let Some(external) = external {
        let external = decode_external_target(external)?;
        // A session that is a registered agent's live residence is that agent,
        // however the caller spelled it: resolving it here gives the peer row
        // the agent's name and stable id instead of the raw session id, and
        // keeps it addressable after the agent moves to a new session. Only a
        // session no live agent resides in stays external.
        let resident = store
            .find_live_agent_id_by_residence_session(&external.harness, &external.session_id)
            .map_err(|error| RefusalCode::DeliveryError {
                delivery_code: error.to_string(),
            })?;
        if let Some(agent_id) = resident {
            return resolve_id(&agent_id).map(AddressedTarget::Agent);
        }
        return Ok(AddressedTarget::External(RoomIdentity::new(
            external.harness,
            external.session_id,
        )));
    }

    decode_registry_address(params, agent, agent_id, resolve_name, resolve_id, |agent| {
        &agent.agent_id
    })
    .map(AddressedTarget::Agent)
}

/// Route a data-plane request with a caller-workspace roster resolved by the
/// async serving layer. Keeping the roster fetch outside this synchronous
/// dispatcher lets peer-list report a failed registry join without blocking or
/// silently converting it into an empty roster.
pub(crate) use ask::record_core_framed as record_review_request_ask;

#[cfg(test)]
mod test_entry;
#[cfg(test)]
pub use test_entry::dispatch;

pub(crate) fn dispatch_slice_rearm(
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    manager: &crate::ManagerRuntime,
) -> Result<Value, OpError> {
    work_graph::rearm::rearm_slice(
        params,
        store,
        route_project_root,
        manager.campaign_ports().checkout_slots(),
    )
}

pub use ask::list_head_asks;

// ── shared param helpers ────────────────────────────────────────────────────

fn string_param(params: &Value, key: &str) -> Result<String, OpError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| invalid(format!("missing string param '{key}'")))
}

fn opt_string_param(params: &Value, key: &str) -> Option<String> {
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// An optional epoch-ms param; without it the time is now.
fn timestamp_param(params: &Value, key: &str) -> i64 {
    params
        .get(key)
        .and_then(Value::as_i64)
        .unwrap_or_else(now_ms)
}

fn decode<T: serde::de::DeserializeOwned>(params: Value, what: &str) -> Result<T, OpError> {
    serde_json::from_value(params).map_err(|e| invalid(format!("{what} params: {e}")))
}

fn to_value<T: serde::Serialize>(v: T) -> Result<Value, OpError> {
    serde_json::to_value(v).map_err(|e| store_err(e.to_string()))
}

mod route_checkout;
pub(crate) use route_checkout::resolve_caller_directory;

mod autonomy_source;
#[cfg(test)]
use autonomy_source::{resolve_autonomy_source, resolve_autonomy_source_from_paths};

// ── rooms domain ───────────────────────────────────────────────────────────

pub(crate) mod rooms;

pub(super) mod board;

// ── work-graph domain ───────────────────────────────────────────────────────

pub(crate) mod work_graph;

// ── peer-messages domain ────────────────────────────────────────────────────

mod workspace_peer;
pub(crate) use workspace_peer::dispatch_workspace_peer;

pub(crate) mod peer_messages;

// ── ask domain ──────────────────────────────────────────────────────────────

pub(crate) fn authorized_review_attachment(
    store: &SharedStore,
    request_id: &str,
    artifact_id: &str,
    principal: Option<&str>,
    project_id: Option<&str>,
    operator: bool,
) -> Result<prefrontal_core_store::ArtifactRecord, OpError> {
    let route = ask::ArtifactRoute {
        source_path: None,
        principal,
        project_id,
    };
    ask::authorized_attachment_artifact(request_id, artifact_id, operator, Some(&route), store)
        .map(|(record, _)| record)
}

// The ask ToolProvider tool in main.rs reads attachments with the same parser
// as the `ask.*` management operations.
pub(crate) use ask::{
    parse_ask_artifact_ids, parse_ask_attachments, AskAttachmentError, AskAttachmentRules,
    StagedAskAttachment,
};

pub(crate) mod ask;

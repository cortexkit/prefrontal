use std::collections::BTreeSet;
use std::fmt;

use icu_casemap::CaseMapper;
use icu_normalizer::ComposingNormalizer;
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::agent_identity_replica;
use crate::residence_session::residence_session_for_display;
use crate::{mint_id, AlfonsoCoreStore};

mod read;
mod received_bounce;
pub use read::AgentRegistryRead;
#[cfg(test)]
pub(crate) use read::LOAD_BOARD_AGENT_SQL;
pub(crate) use read::{load_board_agent, prepare_identity_cover};
#[cfg(test)]
#[path = "agent_registry/point_read_tests.rs"]
mod point_read_tests;
pub(crate) use received_bounce::bounce_retired_received_item;

const NAME_NORMALIZATION_VERSION: i64 = 1;
pub const PEER_DELIVERY_TTL_MS: i64 = crate::bus_peer::RETENTION_MS;
/// Bound explicit registry delivery failures; cursor redelivery is not a host
/// attempt and does not spend this budget.
pub const DELIVERY_FAILURE_CAP: i64 = 5;

const MAX_NAME_SCALARS: usize = 24;
const MAX_TAG_BYTES: usize = 256;
const MAX_AGENT_LABELS: usize = 16;
const MAX_AGENT_LABEL_SCALARS: usize = 32;
const MAX_SCOPE_BYTES: usize = 512;
const MAX_PERSONA_REF_BYTES: usize = 4096;
const MAX_ADDRESS_IDENTIFIER_BYTES: usize = 4096;
const MAX_ADDRESS_JSON_BYTES: usize = 16_384;
/// Live agent by residence session under one harness. The `agent` view joins
/// residences by agent id; the plan seeks `agent_residence_session` and sorts
/// its few matches. The nodark pass runs it per primary session every 30
/// seconds and the dispatch paths run it per call.
pub const FIND_LIVE_AGENT_BY_RESIDENCE_SESSION_SQL: &str = "SELECT agent_id FROM agent
                     WHERE terminal_reason IS NULL
                       AND residence_harness = ?1
                       AND json_extract(residence_address_json, '$.session') = ?2
                     ORDER BY agent_id
                     LIMIT 2";

/// Live agent by residence session across harnesses.
pub const RESOLVE_LIVE_AGENT_BY_SESSION_SQL: &str = "SELECT agent_id FROM agent
                     WHERE terminal_reason IS NULL
                       AND json_extract(residence_address_json, '$.session') = ?1
                     ORDER BY agent_id
                     LIMIT 2";

#[doc(hidden)]
pub fn resolve_live_agent_by_session_sql(identity_cut: bool) -> &'static str {
    if !identity_cut {
        return RESOLVE_LIVE_AGENT_BY_SESSION_SQL;
    }
    // The compatibility view starts at all replicated identities and joins
    // their residences by agent id. Start at the session's local residences
    // instead. Enumerating harnesses lets the existing index seek both keys.
    static SQL: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    SQL.get_or_init(|| {
        let harnesses = ResidenceHarness::ALL
            .map(|harness| format!("'{}'", harness.as_str()))
            .join(",");
        format!(
            "SELECT d.agent_id FROM agent_residence d INDEXED BY agent_residence_session
             CROSS JOIN agent_identity_replica_agent a ON a.agent_id=d.agent_id
             WHERE d.residence_harness IN ({harnesses})
                 AND json_extract(d.residence_address_json,'$.session')=?1
                 AND a.terminal_reason IS NULL
             LIMIT 2"
        )
    })
}

fn resolve_live_agent_by_session_conn(
    connection: &Connection,
    session_id: &str,
    sql: &str,
) -> rusqlite::Result<ResolveSessionAgent> {
    if session_id.is_empty() {
        return Ok(ResolveSessionAgent::NotFound);
    }
    let mut statement = connection.prepare_cached(sql)?;
    let agent_ids = statement
        .query_map([session_id], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(match agent_ids.as_slice() {
        [] => ResolveSessionAgent::NotFound,
        [agent_id] => ResolveSessionAgent::Live(agent_id.clone()),
        _ => ResolveSessionAgent::Ambiguous,
    })
}

// Recovery lists candidates without their bodies: most candidates in a pass are
// skipped behind a blocked recipient, and copying every queued body first made
// each 30-second pass carry the whole backlog's bytes for nothing.
// The body is loaded by load_queued_agent_delivery_body right before injection.
const LIST_RECOVERABLE_AGENT_DELIVERIES_SQL: &str = concat!(
    "SELECT agent_id,delivery_id,urgency
   FROM agent_delivery
  WHERE state IN ('prepared','accepted_queued')
    AND bounced_at_ms IS NULL
    AND attempts < ?1 AND NOT ",
    crate::peer_messages::ended_by_restore!("agent_delivery", receipt),
    "
  ORDER BY agent_id,COALESCE(committed_order,9223372036854775807),delivery_id"
);

/// Records the recipient session on a queued delivery's peer announcement.
/// Peer announcements always carry object_kind 'agent_delivery'; naming it
/// lets the update seek all three columns of bus_outbox_object(family,
/// object_kind, object_key).
pub(crate) const SET_PEER_OUTBOX_CONTEXT_SQL: &str = "UPDATE bus_outbox SET context_json=?3
  WHERE family='peer' AND object_kind='agent_delivery' AND object_key=?1 AND object_key2=?2";

// Registry version 23 replaces writable agent rows with the Entorhinal identity
// replica, so peer indexes must not consume that migration stamp.
// Apply the index after the registry chain has finished rebuilding peer_messages.
/// The SQL list of agent roles that are heads, for `role IN` filters. A hired
/// Alfonso is a full head: it has its own inbox, board and runner plan, though
/// no operator authority (those checks live elsewhere). Queries that
/// select heads use this one list so a role can't be left out of some of them.
/// It is a macro, not a `const`, so `concat!` can build SQL constants from it.
macro_rules! head_roles_sql {
    () => {
        "('assistant','workspace_head','head','hiree')"
    };
}
pub(crate) use head_roles_sql;

/// The roles [`AgentRole::is_fonso`] accepts, for `role IN` filters.
macro_rules! fonso_roles_sql {
    () => {
        "('head','hiree','workspace_head')"
    };
}
pub(crate) use fonso_roles_sql;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentRole {
    Assistant,
    WorkspaceHead,
    Head,
    Hiree,
}

impl AgentRole {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Assistant => "assistant",
            Self::WorkspaceHead => "workspace_head",
            Self::Head => "head",
            Self::Hiree => "hiree",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "assistant" => Some(Self::Assistant),
            "workspace_head" => Some(Self::WorkspaceHead),
            "head" => Some(Self::Head),
            "hiree" => Some(Self::Hiree),
            _ => None,
        }
    }

    /// Whether an agent of this role is a Fonso with a chat of its own on a
    /// runner. This one rule decides who can start on a runner, switch its
    /// harness, move to another computer and have its history imported. A new
    /// role has to be sorted here before any of that is open to it. Workers
    /// aren't agents, so they have no role and never pass.
    pub fn is_fonso(self) -> bool {
        match self {
            Self::Head | Self::Hiree | Self::WorkspaceHead => true,
            Self::Assistant => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResidenceHarness {
    OpenCode,
    OpenCode2,
    ClaudeCode,
    Antigravity,
    Broca,
    Pi,
}

/// Harnesses whose head sessions are hosted by the Thalamus llm-runner.
pub const THALAMUS_RUNNER_HEAD_HARNESSES: [&str; 3] = ["opencode2", "claude-code", "antigravity"];

pub fn is_thalamus_runner_head_harness(harness: &str) -> bool {
    THALAMUS_RUNNER_HEAD_HARNESSES.contains(&harness)
}

impl ResidenceHarness {
    pub const ALL: [Self; 6] = [
        Self::OpenCode,
        Self::OpenCode2,
        Self::ClaudeCode,
        Self::Antigravity,
        Self::Pi,
        Self::Broca,
    ];

    /// The harness name as room identities and residence digests spell it.
    /// Public so the module crate names the same harness the store resolved
    /// from a residence row instead of hard-coding one.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenCode => "opencode",
            Self::OpenCode2 => "opencode2",
            Self::ClaudeCode => "claude-code",
            Self::Antigravity => "antigravity",
            Self::Broca => "broca",
            Self::Pi => "pi",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "opencode" => Some(Self::OpenCode),
            "opencode2" => Some(Self::OpenCode2),
            "claude-code" => Some(Self::ClaudeCode),
            "antigravity" => Some(Self::Antigravity),
            "broca" => Some(Self::Broca),
            "pi" => Some(Self::Pi),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResidenceState {
    Live,
    Migrating,
    ForcedFlipPending,
}

impl ResidenceState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Migrating => "migrating",
            Self::ForcedFlipPending => "forced_flip_pending",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "live" => Some(Self::Live),
            "migrating" => Some(Self::Migrating),
            "forced_flip_pending" => Some(Self::ForcedFlipPending),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentResidence {
    pub machine_id: String,
    pub harness: ResidenceHarness,
    pub address_json: String,
    pub epoch: i64,
    pub state: ResidenceState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentTerminal {
    Deleted { at: i64 },
    Merged { at: i64, into_agent_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GithubIdentity {
    App {
        app_id: i64,
        app_slug: String,
        /// A sentinel that is a valid instance of its own type is an always-false
        /// precondition wearing a value: `Some(0)` passes presence checks and sends a
        /// misleading request to `/app/installations/0/access_tokens`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        installation_id: Option<i64>,
        /// The App's client id, GitHub's preferred JWT issuer; bindings from before 15 Aug 2026 lack it and use `app_id`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client_id: Option<String>,
        credential_ref: String,
        coauthor_line: String,
    },
    UserToken {
        login: String,
        credential_ref: String,
        coauthor_line: Option<String>,
    },
}
prefrontal_core::held_bytes!(serialized: GithubIdentity);
prefrontal_core::held_bytes!(AgentResidence {
    machine_id,
    address_json
});

impl prefrontal_core::held_memory::HeldBytes for AgentTerminal {
    fn held_bytes(&self, meter: &mut prefrontal_core::held_memory::Meter) -> usize {
        match self {
            Self::Deleted { .. } => 0,
            Self::Merged {
                into_agent_id: agent,
                ..
            } => agent.held_bytes(meter),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentAvatar {
    pub genome: String,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub avatar_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetAgentAvatarResult {
    pub avatar: AgentAvatar,
    pub applied: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentRow {
    pub agent_id: String,
    pub name: String,
    pub name_normalization_version: i64,
    pub tag: String,
    pub labels: Vec<String>,
    pub role: AgentRole,
    pub project_id: Option<String>,
    pub workspace_id: Option<String>,
    pub persona_ref: Option<String>,
    pub name_version: i64,
    pub github_identity: Option<GithubIdentity>,
    pub residence: Option<AgentResidence>,
    pub generation: i64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub terminal: Option<AgentTerminal>,
}
prefrontal_core::held_bytes!(AgentRow {
    agent_id,
    name,
    tag,
    labels,
    project_id,
    workspace_id,
    persona_ref,
    github_identity,
    residence,
    terminal
});

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateAgentRow {
    pub name: String,
    pub tag: String,
    pub role: AgentRole,
    pub project_id: Option<String>,
    pub workspace_id: Option<String>,
    pub persona_ref: Option<String>,
    pub residence: AgentResidence,
    pub created_at_ms: i64,
}

#[derive(Debug, Clone)]
#[cfg(any(test, feature = "fault-seams"))]
pub(crate) struct PreparedAgentCreate {
    pub(crate) name: NormalizedAgentName,
    pub(crate) tag: String,
    pub(crate) role: AgentRole,
    pub(crate) project_id: Option<String>,
    pub(crate) workspace_id: Option<String>,
    pub(crate) persona_ref: Option<String>,
    pub(crate) residence: AgentResidence,
    pub(crate) created_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedAgentName {
    pub stored_name: String,
    pub normalized_name: String,
    pub normalization_version: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentNameNamespaceKind {
    Assistant,
    Workspace,
}

impl AgentNameNamespaceKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Assistant => "assistant",
            Self::Workspace => "workspace",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentNameNamespace {
    pub kind: AgentNameNamespaceKind,
    pub key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidNameReason {
    InvalidUtf8,
    Empty,
    TooLong,
    DisallowedCharacter { codepoint: u32 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidResidenceReason {
    Partial,
    MissingForLiveAgent,
    InvalidAddressJson,
    NonCanonicalAddressJson,
    InvalidAddressIdentifier,
    AddressTooLong,
    NegativeEpoch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidAgentShapeReason {
    InvalidRoleScope,
    InvalidStoredName,
    InvalidTag,
    InvalidLabels,
    InvalidProjectId,
    InvalidWorkspaceId,
    InvalidPersonaRef,
    InvalidGithubIdentity,
    InvalidNormalizationVersion,
    InvalidVersion,
    InvalidTimestamp,
    InvalidTerminal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvalidAgentLabelReason {
    TooMany,
    Empty,
    TooLong,
    Duplicate,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentRegistryError {
    InvalidName {
        reason: InvalidNameReason,
    },
    NameConflict {
        namespace: AgentNameNamespace,
        name: String,
    },
    ProjectTaken {
        project_id: String,
        agent_id: String,
        name: String,
    },
    InvalidTag,
    InvalidLabels {
        reason: InvalidAgentLabelReason,
    },
    InvalidProjectId,
    InvalidWorkspaceId,
    InvalidPersonaRef,
    InvalidGithubIdentity {
        field: &'static str,
    },
    InvalidResidence {
        reason: InvalidResidenceReason,
    },
    InvalidAgentShape {
        reason: InvalidAgentShapeReason,
    },
    UnknownAgent {
        agent_id: String,
    },
    Gone {
        reason: GoneReason,
    },
    MergeTargetNotLive {
        agent_id: String,
    },
    IdempotencyConflict,
    ResidenceBusy,
    /// Only a Fonso has a residence on a runner that can change.
    RoleCannotMove {
        role: AgentRole,
    },
    /// The change needs the inbox held for a move, and no such hold is active.
    MoveHoldMissing,
    ResidenceChanged,
    ResidenceMismatch,
    RegistryDeliveryRefusal {
        code: String,
    },
    /// The store has no local machine row and the daemon did not name this
    /// machine, so there is no id to create one with.
    LocalMachineIdUnavailable,
    /// The daemon's machine id is not 32 lowercase hex characters, or is
    /// already held by a remote machine row.
    InvalidLocalMachineId {
        reason: &'static str,
    },
    Storage(String),
}

impl AgentRegistryError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidName { .. } => "invalid_name",
            Self::NameConflict { .. } => "name_conflict",
            Self::ProjectTaken { .. } => "agent_project_taken",
            Self::InvalidTag => "invalid_tag",
            Self::InvalidLabels { .. } => "invalid_labels",
            Self::InvalidProjectId => "invalid_project_id",
            Self::InvalidWorkspaceId => "invalid_workspace_id",
            Self::InvalidPersonaRef => "invalid_persona_ref",
            Self::InvalidGithubIdentity { .. } => "invalid_github_identity",
            Self::InvalidResidence { .. } => "invalid_residence",
            Self::InvalidAgentShape { .. } => "invalid_agent_shape",
            Self::UnknownAgent { .. } => "unknown_agent",
            Self::Gone { .. } => "gone",
            Self::MergeTargetNotLive { .. } => "merge_target_not_live",
            Self::IdempotencyConflict => "idempotency_conflict",
            Self::ResidenceBusy => "residence_busy",
            Self::RoleCannotMove { .. } => "role_cannot_move",
            Self::MoveHoldMissing => "move_hold_missing",
            Self::ResidenceChanged => "residence_changed",
            Self::ResidenceMismatch => "residence_mismatch",
            Self::RegistryDeliveryRefusal { .. } => "peer_delivery_refused",
            Self::LocalMachineIdUnavailable => "local_machine_id_unavailable",
            Self::InvalidLocalMachineId { .. } => "invalid_local_machine_id",
            Self::Storage(_) => "transient_storage_failure",
        }
    }
}

impl fmt::Display for AgentRegistryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName {
                reason: InvalidNameReason::DisallowedCharacter { codepoint },
            } => write!(
                formatter,
                "invalid agent name: disallowed character U+{codepoint:04X}"
            ),
            Self::InvalidName { reason } => write!(formatter, "invalid agent name: {reason:?}"),
            Self::NameConflict { namespace, name } => write!(
                formatter,
                "agent name {name:?} is already claimed in {}/{}",
                namespace.kind.as_str(),
                namespace.key
            ),
            Self::ProjectTaken {
                project_id,
                agent_id,
                name,
            } => write!(
                formatter,
                "project {project_id} already has head agent {agent_id} ({name})"
            ),
            Self::InvalidTag => write!(formatter, "invalid agent tag"),
            Self::InvalidLabels { reason } => write!(formatter, "invalid agent labels: {reason:?}"),
            Self::InvalidProjectId => write!(formatter, "invalid project id"),
            Self::InvalidWorkspaceId => write!(formatter, "invalid workspace id"),
            Self::InvalidPersonaRef => write!(formatter, "invalid persona ref"),
            Self::InvalidGithubIdentity { field } => {
                write!(formatter, "invalid GitHub identity field: {field}")
            }
            Self::InvalidResidence { reason } => {
                write!(formatter, "invalid agent residence: {reason:?}")
            }
            Self::InvalidAgentShape { reason } => {
                write!(formatter, "invalid agent row shape: {reason:?}")
            }
            Self::UnknownAgent { agent_id } => write!(formatter, "unknown agent: {agent_id}"),
            Self::Gone { reason } => write!(formatter, "agent is gone: {reason:?}"),
            Self::MergeTargetNotLive { agent_id } => {
                write!(
                    formatter,
                    "merge target is not distinct and live: {agent_id}"
                )
            }
            Self::IdempotencyConflict => {
                write!(formatter, "idempotency key was reused with different input")
            }
            Self::ResidenceBusy => write!(formatter, "agent has a nonterminal residence flip"),
            Self::RoleCannotMove { role } => write!(
                formatter,
                "an agent with the role {} isn't a Fonso with its own chat, so it can't switch or move",
                role.as_str()
            ),
            Self::MoveHoldMissing => {
                write!(formatter, "agent's inbox isn't held for a move, or the hold ran out")
            }
            Self::ResidenceChanged => {
                write!(formatter, "agent residence no longer matches the request")
            }
            Self::ResidenceMismatch => {
                write!(formatter, "agent residence home does not match the request")
            }
            Self::RegistryDeliveryRefusal { code } => {
                write!(formatter, "registry peer delivery refused: {code}")
            }
            Self::LocalMachineIdUnavailable => write!(
                formatter,
                "no local machine binding exists and the daemon did not report a machine id \
                 (it predates the machine id); refusing to invent one"
            ),
            Self::InvalidLocalMachineId { reason } => {
                write!(formatter, "invalid daemon machine id: {reason}")
            }
            Self::Storage(message) => {
                write!(formatter, "agent registry storage failure: {message}")
            }
        }
    }
}

impl std::error::Error for AgentRegistryError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GoneReason {
    Deleted,
    Merged { into_agent_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoneTerminal {
    pub reason: GoneReason,
    pub at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolveAgent {
    Live(AgentRow),
    Gone(GoneTerminal),
    NotFound,
}

/// A session-only lookup remains closed when more than one live agent shares
/// that session spelling across harnesses. Consumers may resolve topology but
/// must never choose an authority subject arbitrarily.
/// What claiming a project's head residence for an interactive Pi session did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PiHeadClaim {
    /// The project's live registry head now resides at this Pi registration;
    /// `name` is that head's registry name.
    Attached { name: String },
    /// The project has no live registry head. Nothing was attached or created:
    /// the registry is the only source of a head's name, so the session stays
    /// unnamed until a head row exists for the project.
    NoRegistryHead,
    /// Another live residence holds the head; `incumbent` names its session.
    Conflict { incumbent: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolveSessionAgent {
    Live(String),
    Ambiguous,
    NotFound,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentListFilter {
    pub role: Option<AgentRole>,
    pub project_id: Option<String>,
    pub workspace_id: Option<String>,
    pub include_gone: bool,
    pub after_agent_id: Option<String>,
    pub limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentListPage {
    pub rows: Vec<AgentRow>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MachineBindingRow {
    pub machine_id: String,
    pub binding_kind: String,
    pub pairing_state: String,
    pub callo_peer_id: Option<String>,
    pub binding_version: Option<i64>,
    pub transport_binding_digest: Option<String>,
    pub source_locator: Option<String>,
    pub observed_at_ms: Option<i64>,
    pub rebind_generation: i64,
}

/// A queued delivery as the recovery pass sees it: identity and urgency, no body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentDeliveryCandidate {
    pub agent_id: String,
    pub delivery_id: String,
    pub urgency: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentDeliveryRow {
    pub agent_id: String,
    pub delivery_id: String,
    pub canonical_request_hash: String,
    pub canonical_body_bytes: Vec<u8>,
    pub urgency: String,
    pub expected_residence_epoch: Option<i64>,
    pub state: String,
    pub accepted_disposition: Option<String>,
    pub committed_order: Option<i64>,
    pub sender_agent_id: Option<String>,
    pub queued_at_ms: Option<i64>,
    pub expires_at_ms: Option<i64>,
    pub attempts: i64,
    pub bounced_at_ms: Option<i64>,
    pub failure_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentDeliveryReplay {
    pub canonical_request_hash: String,
    pub accepted_disposition: Option<String>,
    pub committed_order: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisposeAgentResult {
    pub agent: AgentRow,
    pub bounced_deliveries: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeginDelivery {
    Prepared {
        agent: AgentRow,
        delivery: AgentDeliveryRow,
    },
    Queued {
        committed_order: i64,
    },
    Recorded {
        disposition: String,
        committed_order: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewResidenceFlip {
    pub agent_id: String,
    pub flip_id: String,
    pub canonical_input_hash: String,
    pub expected_residence_epoch: i64,
    pub expected_machine_id: Option<String>,
    pub expected_harness: Option<ResidenceHarness>,
    pub destination: AgentResidence,
    pub mode: String,
    pub started_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResidenceFlipRow {
    pub agent_id: String,
    pub flip_id: String,
    pub canonical_input_hash: String,
    pub starting_epoch: i64,
    pub source_machine_id: Option<String>,
    pub source_harness: Option<ResidenceHarness>,
    pub source_address_json: Option<String>,
    pub destination_machine_id: String,
    pub destination_harness: ResidenceHarness,
    pub destination_address_json: String,
    pub mode: String,
    pub phase: String,
    pub quarantine_locator: Option<String>,
    pub quarantine_digest: Option<String>,
    pub terminal_status: Option<String>,
    pub terminal_payload_json: Option<String>,
    pub completed_agent_digest_json: Option<String>,
    pub last_refusal_code: Option<String>,
    pub last_refusal_payload_json: Option<String>,
    pub started_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OpenCodeAddress {
    version: i64,
    server: String,
    session: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct BrocaAddress {
    version: i64,
    lineage: String,
}

pub(crate) fn storage_error(error: impl fmt::Display) -> AgentRegistryError {
    AgentRegistryError::Storage(error.to_string())
}

fn invalid_shape(reason: InvalidAgentShapeReason) -> AgentRegistryError {
    AgentRegistryError::InvalidAgentShape { reason }
}

fn is_unicode_15_1_whitespace(character: char) -> bool {
    matches!(
        character,
        '\u{0009}'..='\u{000D}'
            | '\u{0020}'
            | '\u{0085}'
            | '\u{00A0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200A}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202F}'
            | '\u{205F}'
            | '\u{3000}'
    )
}

fn trim_unicode_15_1(value: &str) -> &str {
    value.trim_matches(is_unicode_15_1_whitespace)
}

fn is_disallowed_name_character(character: char) -> bool {
    matches!(
        character,
        '\u{00AD}'
            | '\u{0600}'..='\u{0605}'
            | '\u{061C}'
            | '\u{06DD}'
            | '\u{070F}'
            | '\u{0890}'..='\u{0891}'
            | '\u{08E2}'
            | '\u{180E}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{2064}'
            | '\u{2066}'..='\u{206F}'
            | '\u{FEFF}'
            | '\u{FFF9}'..='\u{FFFB}'
            | '\u{110BD}'
            | '\u{110CD}'
            | '\u{13430}'..='\u{1343F}'
            | '\u{1BCA0}'..='\u{1BCA3}'
            | '\u{1D173}'..='\u{1D17A}'
            | '\u{E0001}'
            | '\u{E0020}'..='\u{E007F}'
    )
}

/// Normalize a registry name without losing the user's case and spelling in the
/// display form. ICU4X 1.5 compiled data is sourced from ICU 75, whose Unicode
/// data is 15.1.0; `fold_string` is the full, non-Turkic C/F mapping.
pub fn normalize_agent_name(raw: &str) -> Result<NormalizedAgentName, AgentRegistryError> {
    if let Some(character) = raw
        .chars()
        .find(|character| is_disallowed_name_character(*character))
    {
        return Err(AgentRegistryError::InvalidName {
            reason: InvalidNameReason::DisallowedCharacter {
                codepoint: character as u32,
            },
        });
    }
    let display_nfc = ComposingNormalizer::new_nfc().normalize(raw);
    let stored_name = trim_unicode_15_1(&display_nfc).to_owned();
    let folded = CaseMapper::new().fold_string(&display_nfc);
    let normalized_name = trim_unicode_15_1(&folded).to_owned();

    let stored_length = stored_name.chars().count();
    let normalized_length = normalized_name.chars().count();
    if stored_length == 0 || normalized_length == 0 {
        return Err(AgentRegistryError::InvalidName {
            reason: InvalidNameReason::Empty,
        });
    }
    if stored_length > MAX_NAME_SCALARS || normalized_length > MAX_NAME_SCALARS {
        return Err(AgentRegistryError::InvalidName {
            reason: InvalidNameReason::TooLong,
        });
    }

    Ok(NormalizedAgentName {
        stored_name,
        normalized_name,
        normalization_version: NAME_NORMALIZATION_VERSION,
    })
}

pub fn validate_agent_tag(raw: &str) -> Result<String, AgentRegistryError> {
    let tag = trim_unicode_15_1(raw);
    if tag.is_empty() || tag.len() > MAX_TAG_BYTES {
        return Err(AgentRegistryError::InvalidTag);
    }
    Ok(tag.to_owned())
}

pub fn validate_agent_labels(raw: &[String]) -> Result<Vec<String>, AgentRegistryError> {
    if raw.len() > MAX_AGENT_LABELS {
        return Err(AgentRegistryError::InvalidLabels {
            reason: InvalidAgentLabelReason::TooMany,
        });
    }

    let mut normalized = BTreeSet::new();
    raw.iter()
        .map(|label| {
            let label = trim_unicode_15_1(label);
            if label.is_empty() {
                return Err(AgentRegistryError::InvalidLabels {
                    reason: InvalidAgentLabelReason::Empty,
                });
            }
            if label.chars().count() > MAX_AGENT_LABEL_SCALARS {
                return Err(AgentRegistryError::InvalidLabels {
                    reason: InvalidAgentLabelReason::TooLong,
                });
            }
            if !normalized.insert(CaseMapper::new().fold_string(label)) {
                return Err(AgentRegistryError::InvalidLabels {
                    reason: InvalidAgentLabelReason::Duplicate,
                });
            }
            Ok(label.to_owned())
        })
        .collect()
}

fn validate_optional_scalar(
    raw: Option<&str>,
    maximum_bytes: usize,
    error: AgentRegistryError,
) -> Result<Option<String>, AgentRegistryError> {
    raw.map(|value| {
        let value = trim_unicode_15_1(value);
        if value.is_empty() || value.len() > maximum_bytes {
            Err(error.clone())
        } else {
            Ok(value.to_owned())
        }
    })
    .transpose()
}

pub fn validate_project_id(raw: &str) -> Result<String, AgentRegistryError> {
    validate_optional_scalar(
        Some(raw),
        MAX_SCOPE_BYTES,
        AgentRegistryError::InvalidProjectId,
    )?
    .ok_or(AgentRegistryError::InvalidProjectId)
}

pub fn validate_workspace_id(raw: &str) -> Result<String, AgentRegistryError> {
    validate_optional_scalar(
        Some(raw),
        MAX_SCOPE_BYTES,
        AgentRegistryError::InvalidWorkspaceId,
    )?
    .ok_or(AgentRegistryError::InvalidWorkspaceId)
}

fn validate_address_identifier(value: &str) -> Result<(), AgentRegistryError> {
    if value.is_empty()
        || value.len() > MAX_ADDRESS_IDENTIFIER_BYTES
        || trim_unicode_15_1(value) != value
    {
        return Err(AgentRegistryError::InvalidResidence {
            reason: InvalidResidenceReason::InvalidAddressIdentifier,
        });
    }
    Ok(())
}

/// A Pi head served by core's Pi extension, which renews a plugin registration.
pub const PI_PLUGIN_ROUTE: &str = "pi_plugin";
/// A Pi head hosted by a runner module, which attached the session itself
/// (`runner_head.attach`). Its `registration_id` names the runner and session
/// as `runner:<module>:<session>`. The extension's registration sweep never
/// releases it:
/// there is no plugin registration to renew.
pub const PI_RUNNER_ROUTE: &str = "runner";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PiRunnerAddress {
    pub v: u8,
    pub route: String,
    pub session: String,
    pub registration_id: String,
    pub project_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    pub connection_epoch: u64,
    pub generation: u64,
}

pub fn validate_residence_address(
    harness: ResidenceHarness,
    address_json: &str,
) -> Result<(), AgentRegistryError> {
    if address_json.len() > MAX_ADDRESS_JSON_BYTES {
        return Err(AgentRegistryError::InvalidResidence {
            reason: InvalidResidenceReason::AddressTooLong,
        });
    }
    let value: serde_json::Value =
        serde_json::from_str(address_json).map_err(|_| AgentRegistryError::InvalidResidence {
            reason: InvalidResidenceReason::InvalidAddressJson,
        })?;

    let root_only = matches!(
        harness,
        ResidenceHarness::OpenCode2
            | ResidenceHarness::ClaudeCode
            | ResidenceHarness::Antigravity
            | ResidenceHarness::Broca
            | ResidenceHarness::Pi
    ) && value
        .as_object()
        .is_some_and(|fields| fields.len() == 1 && fields.contains_key("project_root"));
    match harness {
        _ if root_only => {
            // A hire or import has a local folder before its runner binds a session.
            let root = value["project_root"]
                .as_str()
                .filter(|root| std::path::Path::new(root).is_absolute())
                .ok_or(AgentRegistryError::InvalidResidence {
                    reason: InvalidResidenceReason::InvalidAddressIdentifier,
                })?;
            validate_address_identifier(root)?;
        }
        ResidenceHarness::OpenCode => {
            let address: OpenCodeAddress = serde_json::from_value(value.clone()).map_err(|_| {
                AgentRegistryError::InvalidResidence {
                    reason: InvalidResidenceReason::InvalidAddressJson,
                }
            })?;
            if address.version != 1 {
                return Err(AgentRegistryError::InvalidResidence {
                    reason: InvalidResidenceReason::InvalidAddressJson,
                });
            }
            validate_address_identifier(&address.server)?;
            validate_address_identifier(&address.session)?;
        }
        ResidenceHarness::OpenCode2
        | ResidenceHarness::ClaudeCode
        | ResidenceHarness::Antigravity => {
            #[derive(serde::Deserialize)]
            #[serde(deny_unknown_fields)]
            struct RunnerAddress {
                session: String,
                project_root: Option<String>,
            }
            let address: RunnerAddress = serde_json::from_value(value.clone()).map_err(|_| {
                AgentRegistryError::InvalidResidence {
                    reason: InvalidResidenceReason::InvalidAddressJson,
                }
            })?;
            validate_address_identifier(&address.session)?;
            if !crate::runner_head::runner_session_name_ok(harness, &address.session) {
                return Err(AgentRegistryError::InvalidResidence {
                    reason: InvalidResidenceReason::InvalidAddressIdentifier,
                });
            }
            if let Some(root) = address.project_root.as_deref() {
                validate_address_identifier(root)?;
            }
        }
        ResidenceHarness::Pi => {
            let address: PiRunnerAddress = serde_json::from_value(value.clone()).map_err(|_| {
                AgentRegistryError::InvalidResidence {
                    reason: InvalidResidenceReason::InvalidAddressJson,
                }
            })?;
            if address.v != 1
                || !matches!(address.route.as_str(), PI_PLUGIN_ROUTE | PI_RUNNER_ROUTE)
            {
                return Err(AgentRegistryError::InvalidResidence {
                    reason: InvalidResidenceReason::InvalidAddressJson,
                });
            }
            validate_address_identifier(&address.session)?;
            validate_address_identifier(&address.registration_id)?;
            validate_address_identifier(&address.project_root)?;
            if let Some(project_id) = address.project_id.as_deref() {
                validate_address_identifier(project_id)?;
            }
        }
        ResidenceHarness::Broca => {
            if value.get("session").is_some() {
                #[derive(serde::Deserialize)]
                #[serde(deny_unknown_fields)]
                struct RunnerAddress {
                    session: String,
                    project_root: Option<String>,
                }
                let address: RunnerAddress = serde_json::from_value(value).map_err(|_| {
                    AgentRegistryError::InvalidResidence {
                        reason: InvalidResidenceReason::InvalidAddressJson,
                    }
                })?;
                validate_address_identifier(&address.session)?;
                if let Some(root) = address.project_root.as_deref() {
                    validate_address_identifier(root)?;
                }
                return Ok(());
            }
            let address: BrocaAddress = serde_json::from_value(value.clone()).map_err(|_| {
                AgentRegistryError::InvalidResidence {
                    reason: InvalidResidenceReason::InvalidAddressJson,
                }
            })?;
            if address.version != 1 {
                return Err(AgentRegistryError::InvalidResidence {
                    reason: InvalidResidenceReason::InvalidAddressJson,
                });
            }
            validate_address_identifier(&address.lineage)?;
        }
    }

    let canonical = prefrontal_core::rfc8785::canonical_json(&value).map_err(|_| {
        AgentRegistryError::InvalidResidence {
            reason: InvalidResidenceReason::InvalidAddressJson,
        }
    })?;
    if canonical != address_json {
        return Err(AgentRegistryError::InvalidResidence {
            reason: InvalidResidenceReason::NonCanonicalAddressJson,
        });
    }
    Ok(())
}

pub(crate) fn validate_residence(residence: &AgentResidence) -> Result<(), AgentRegistryError> {
    if residence.epoch < 0 {
        return Err(AgentRegistryError::InvalidResidence {
            reason: InvalidResidenceReason::NegativeEpoch,
        });
    }
    validate_residence_address(residence.harness, &residence.address_json)
}

pub fn validate_github_identity(identity: &GithubIdentity) -> Result<(), AgentRegistryError> {
    let required_string = |value: &str, field| {
        (!value.is_empty())
            .then_some(())
            .ok_or(AgentRegistryError::InvalidGithubIdentity { field })
    };
    match identity {
        GithubIdentity::App {
            app_id,
            app_slug,
            installation_id,
            client_id,
            credential_ref,
            coauthor_line,
        } => {
            if *app_id <= 0 {
                return Err(AgentRegistryError::InvalidGithubIdentity { field: "app_id" });
            }
            required_string(app_slug, "app_slug")?;
            if installation_id.is_some_and(|installation_id| installation_id <= 0) {
                return Err(AgentRegistryError::InvalidGithubIdentity {
                    field: "installation_id",
                });
            }
            // Present-but-empty is a defect; absent is a pre-correction row.
            if let Some(client_id) = client_id {
                required_string(client_id, "client_id")?;
            }
            required_string(credential_ref, "credential_ref")?;
            required_string(coauthor_line, "coauthor_line")
        }
        GithubIdentity::UserToken {
            login,
            credential_ref,
            coauthor_line,
        } => {
            required_string(login, "login")?;
            required_string(credential_ref, "credential_ref")?;
            if let Some(coauthor_line) = coauthor_line {
                required_string(coauthor_line, "coauthor_line")?;
            }
            Ok(())
        }
    }
}

fn validate_role_shape(
    role: AgentRole,
    project_id: &Option<String>,
    workspace_id: &Option<String>,
) -> Result<(), AgentRegistryError> {
    let valid = match role {
        AgentRole::Assistant => project_id.is_none() && workspace_id.is_none(),
        AgentRole::WorkspaceHead => project_id.is_none() && workspace_id.is_some(),
        // Project-bound agents may carry the workspace placement resolved at creation.
        // Historical rows remain valid with NULL when no durable placement was derivable.
        AgentRole::Head | AgentRole::Hiree => project_id.is_some(),
    };
    if valid {
        Ok(())
    } else {
        Err(invalid_shape(InvalidAgentShapeReason::InvalidRoleScope))
    }
}

pub(crate) fn validate_agent_row(row: &AgentRow) -> Result<(), AgentRegistryError> {
    let normalized = normalize_agent_name(&row.name)
        .map_err(|_| invalid_shape(InvalidAgentShapeReason::InvalidStoredName))?;
    if normalized.stored_name != row.name {
        return Err(invalid_shape(InvalidAgentShapeReason::InvalidStoredName));
    }
    if validate_agent_tag(&row.tag).ok().as_deref() != Some(row.tag.as_str()) {
        return Err(invalid_shape(InvalidAgentShapeReason::InvalidTag));
    }
    if validate_agent_labels(&row.labels).ok().as_deref() != Some(row.labels.as_slice()) {
        return Err(invalid_shape(InvalidAgentShapeReason::InvalidLabels));
    }
    if row.name_normalization_version != NAME_NORMALIZATION_VERSION {
        return Err(invalid_shape(
            InvalidAgentShapeReason::InvalidNormalizationVersion,
        ));
    }
    if row.name_version <= 0 || row.generation <= 0 {
        return Err(invalid_shape(InvalidAgentShapeReason::InvalidVersion));
    }
    if row.created_at_ms < 0 || row.updated_at_ms < 0 {
        return Err(invalid_shape(InvalidAgentShapeReason::InvalidTimestamp));
    }
    validate_role_shape(row.role, &row.project_id, &row.workspace_id)?;
    if let Some(github_identity) = &row.github_identity {
        validate_github_identity(github_identity)?;
    }
    if let Some(project_id) = &row.project_id {
        if validate_optional_scalar(
            Some(project_id),
            MAX_SCOPE_BYTES,
            AgentRegistryError::InvalidProjectId,
        )?
        .as_deref()
            != Some(project_id)
        {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidProjectId));
        }
    }
    if let Some(workspace_id) = &row.workspace_id {
        if validate_optional_scalar(
            Some(workspace_id),
            MAX_SCOPE_BYTES,
            AgentRegistryError::InvalidWorkspaceId,
        )?
        .as_deref()
            != Some(workspace_id)
        {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidWorkspaceId));
        }
    }
    if let Some(persona_ref) = &row.persona_ref {
        if validate_optional_scalar(
            Some(persona_ref),
            MAX_PERSONA_REF_BYTES,
            AgentRegistryError::InvalidPersonaRef,
        )?
        .as_deref()
            != Some(persona_ref)
        {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidPersonaRef));
        }
    }

    match (&row.terminal, &row.residence) {
        // A live agent without residence is DORMANT, not invalid: the schema's
        // residence CHECK allows the all-NULL group, reachability is a separate
        // axis from identity, and recovery can retain an identity whose project
        // has no live provider (residence arrives later via materialization or
        // rebind). Refusing here made every read projection (agent.list,
        // peer_roster) fail on the first dormant row it decoded.
        (None, None) | (Some(_), None) => {}
        (None, Some(residence)) | (Some(_), Some(residence)) => validate_residence(residence)?,
    }
    if let Some(AgentTerminal::Merged { into_agent_id, .. }) = &row.terminal {
        if into_agent_id == &row.agent_id {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidTerminal));
        }
    }
    Ok(())
}

fn invalid_column(column: usize, value: String) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        column,
        rusqlite::types::Type::Text,
        Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid registry scalar: {value}"),
        )),
    )
}

pub(crate) fn row_to_agent(row: &Row<'_>) -> rusqlite::Result<AgentRow> {
    let role_text: String = row.get("role")?;
    let role = AgentRole::parse(&role_text).ok_or_else(|| invalid_column(4, role_text))?;

    let machine_id: Option<String> = row.get("residence_machine_id")?;
    let harness_text: Option<String> = row.get("residence_harness")?;
    let address_json: Option<String> = row.get("residence_address_json")?;
    let epoch: Option<i64> = row.get("residence_epoch")?;
    let state_text: Option<String> = row.get("residence_state")?;
    let residence = match (machine_id, harness_text, address_json, epoch, state_text) {
        (None, None, None, None, None) => None,
        (
            Some(machine_id),
            Some(harness_text),
            Some(address_json),
            Some(epoch),
            Some(state_text),
        ) => {
            let harness = ResidenceHarness::parse(&harness_text)
                .ok_or_else(|| invalid_column(12, harness_text))?;
            let state =
                ResidenceState::parse(&state_text).ok_or_else(|| invalid_column(15, state_text))?;
            Some(AgentResidence {
                machine_id,
                harness,
                address_json,
                epoch,
                state,
            })
        }
        _ => return Err(invalid_column(11, "partial residence".to_owned())),
    };

    let github_identity = row
        .get::<_, Option<String>>("github_identity_json")?
        .map(|raw| serde_json::from_str(&raw).map_err(|_| invalid_column(22, raw)))
        .transpose()?;
    let raw_labels: String = row.get("labels_json")?;
    let labels = serde_json::from_str(&raw_labels).map_err(|_| invalid_column(23, raw_labels))?;

    let terminal_reason: Option<String> = row.get("terminal_reason")?;
    let terminal_at: Option<i64> = row.get("terminal_at_ms")?;
    let merged_into: Option<String> = row.get("merged_into_agent_id")?;
    let terminal = match (terminal_reason, terminal_at, merged_into) {
        (None, None, None) => None,
        (Some(reason), Some(at), None) if reason == "deleted" => {
            Some(AgentTerminal::Deleted { at })
        }
        (Some(reason), Some(at), Some(into_agent_id)) if reason == "merged" => {
            Some(AgentTerminal::Merged { at, into_agent_id })
        }
        _ => return Err(invalid_column(21, "invalid terminal".to_owned())),
    };

    Ok(AgentRow {
        agent_id: row.get("agent_id")?,
        name: row.get("name")?,
        name_normalization_version: row.get("name_normalization_version")?,
        tag: row.get("tag")?,
        labels,
        role,
        project_id: row.get("project_id")?,
        workspace_id: row.get("workspace_id")?,
        persona_ref: row.get("persona_ref")?,
        name_version: row.get("name_version")?,
        github_identity,
        residence,
        generation: row.get("generation")?,
        created_at_ms: row.get("created_at_ms")?,
        updated_at_ms: row.get("updated_at_ms")?,
        terminal,
    })
}

pub(crate) const SELECT_AGENT: &str = "SELECT agent_id,name,name_normalization_version,tag,role,project_id,workspace_id,persona_ref,name_version,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms,terminal_reason,terminal_at_ms,merged_into_agent_id,github_identity_json,generation,labels_json FROM agent";

#[cfg(any(test, feature = "fault-seams"))]
pub(crate) fn prepare_agent_create(
    input: &CreateAgentRow,
) -> Result<PreparedAgentCreate, AgentRegistryError> {
    let name = normalize_agent_name(&input.name)?;
    let tag = validate_agent_tag(&input.tag)?;
    let project_id = input
        .project_id
        .as_deref()
        .map(validate_project_id)
        .transpose()?;
    let workspace_id = input
        .workspace_id
        .as_deref()
        .map(validate_workspace_id)
        .transpose()?;
    let persona_ref = validate_optional_scalar(
        input.persona_ref.as_deref(),
        MAX_PERSONA_REF_BYTES,
        AgentRegistryError::InvalidPersonaRef,
    )?;
    validate_role_shape(input.role, &project_id, &workspace_id)?;
    validate_residence(&input.residence)?;
    if input.created_at_ms < 0 {
        return Err(invalid_shape(InvalidAgentShapeReason::InvalidTimestamp));
    }

    Ok(PreparedAgentCreate {
        name,
        tag,
        role: input.role,
        project_id,
        workspace_id,
        persona_ref,
        residence: input.residence.clone(),
        created_at_ms: input.created_at_ms,
    })
}

#[cfg(any(test, feature = "fault-seams"))]
pub(crate) fn agent_project_conflict(
    connection: &Connection,
    prepared: &PreparedAgentCreate,
) -> rusqlite::Result<Option<AgentRegistryError>> {
    if prepared.role != AgentRole::Head {
        return Ok(None);
    }
    connection.query_row(
        "SELECT agent_id, name FROM agent WHERE project_id=?1 AND role='head' AND terminal_reason IS NULL",
        params![prepared.project_id],
        |row| Ok(AgentRegistryError::ProjectTaken {
            project_id: prepared.project_id.clone().unwrap(),
            agent_id: row.get(0)?,
            name: row.get(1)?,
        }),
    ).optional()
}

#[cfg(any(test, feature = "fault-seams"))]
pub(crate) fn insert_prepared_agent(
    connection: &Connection,
    prepared: &PreparedAgentCreate,
) -> rusqlite::Result<AgentRow> {
    let agent_id = mint_id(connection, "agent")?;
    connection.execute(
        "INSERT INTO agent (
            agent_id,name,name_normalization_version,tag,role,project_id,workspace_id,
             persona_ref,residence_machine_id,residence_harness,
            residence_address_json,residence_epoch,residence_state,created_at_ms,
            updated_at_ms
          ) VALUES (?1,?2,1,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?13)",
        params![
            agent_id,
            prepared.name.stored_name,
            prepared.tag,
            prepared.role.as_str(),
            prepared.project_id,
            prepared.workspace_id,
            prepared.persona_ref,
            prepared.residence.machine_id,
            prepared.residence.harness.as_str(),
            prepared.residence.address_json,
            prepared.residence.epoch,
            prepared.residence.state.as_str(),
            prepared.created_at_ms,
        ],
    )?;
    connection.query_row(
        &format!("{} WHERE agent_id=?1", SELECT_AGENT),
        params![agent_id],
        row_to_agent,
    )
}

pub(crate) fn load_agent(
    connection: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<AgentRow>> {
    connection
        .prepare_cached(&format!("{} WHERE agent_id=?1", SELECT_AGENT))?
        .query_row(params![agent_id], row_to_agent)
        .optional()
}

/// Whether the session at `harness`/`session_id` owns a primary board: exactly
/// one live registry agent resides there, that agent is a head or workspace
/// head, and no manager task runs in the session. A primary board is an output
/// of this decision, never its evidence; otherwise posting once could
/// manufacture operator authority.
///
/// Reads only the caller's snapshot, so a board read can decide this inside
/// its own read transaction instead of taking the writer lock.
pub(crate) fn board_caller_is_primary_conn(
    connection: &Connection,
    harness: &str,
    session_id: &str,
) -> rusqlite::Result<bool> {
    Ok(
        crate::residence_session::primary_board_agent_at_conn(connection, harness, session_id)?
            .is_some(),
    )
}

fn row_to_machine_binding(row: &Row<'_>) -> rusqlite::Result<MachineBindingRow> {
    Ok(MachineBindingRow {
        machine_id: row.get(0)?,
        binding_kind: row.get(1)?,
        pairing_state: row.get(2)?,
        callo_peer_id: row.get(3)?,
        binding_version: row.get(4)?,
        transport_binding_digest: row.get(5)?,
        source_locator: row.get(6)?,
        observed_at_ms: row.get(7)?,
        rebind_generation: row.get(8)?,
    })
}

/// What the daemon told this module about the machine's id at registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalMachineIdSource {
    /// No daemon registration has been recorded: a store opened by a unit test
    /// or an offline tool. Creating the local row mints a store-local id, the
    /// behavior from before the daemon owned the machine id.
    Unregistered,
    /// The daemon registered the module without a machine id (it predates the
    /// id, or sent one that did not parse). An existing local row keeps its id
    /// and a missing one is refused, never invented.
    DaemonPredatesMachineId,
    /// The daemon's machine id, already adopted as the local row's id.
    Daemon(String),
}

/// What [`AlfonsoCoreStore::adopt_daemon_machine_id`] did to the local row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalMachineAdoption {
    /// The store had no local row; one was created under the daemon's id.
    Created,
    /// The local row already carried the daemon's id.
    Unchanged,
    /// The local row and every stored reference moved from `from` to the daemon's id.
    Rekeyed {
        from: String,
        agents: usize,
        residence_flips: usize,
        harness_instances: usize,
    },
}

/// The daemon's machine id shape: exactly 32 lowercase hex characters, the
/// shape subc-protocol's `MachineId::parse` enforces.
fn is_daemon_machine_id(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn adopt_daemon_machine_id_in(
    connection: &Connection,
    daemon_machine_id: &str,
    now_ms: i64,
    identity_cut: bool,
) -> rusqlite::Result<Result<LocalMachineAdoption, AgentRegistryError>> {
    let tx = crate::board_generations::transaction(connection)?;
    // Renaming the parent row and its children is a multi-statement move; the
    // checks run once, at commit, when every reference points at the new id.
    tx.execute_batch("PRAGMA defer_foreign_keys = ON")?;
    let local: Option<String> = tx
        .query_row(
            "SELECT machine_id FROM machine_binding WHERE binding_kind='local'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    let held_elsewhere: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM machine_binding WHERE machine_id=?1 AND binding_kind<>'local')",
        params![daemon_machine_id],
        |row| row.get(0),
    )?;
    if held_elsewhere {
        return Ok(Err(AgentRegistryError::InvalidLocalMachineId {
            reason: "already held by a remote machine binding",
        }));
    }
    let adoption = match local {
        None => {
            tx.execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES (?1,'local','local')",
                params![daemon_machine_id],
            )?;
            LocalMachineAdoption::Created
        }
        Some(current) if current == daemon_machine_id => {
            // The identity and conflict checks passed without changing keys or
            // references, so this adoption cannot introduce a foreign key violation.
            // A store-wide scan for pre-existing violations is unnecessary here.
            tx.commit()?;
            return Ok(Ok(LocalMachineAdoption::Unchanged));
        }
        Some(current) => {
            tx.execute(
                "UPDATE machine_binding SET machine_id=?2 WHERE machine_id=?1 AND binding_kind='local'",
                params![current, daemon_machine_id],
            )?;
            // The residence-update trigger removes fences that no longer agree
            // with their residence. Move the fence first so it survives the rekey.
            tx.execute(
                "UPDATE agent_move_incoming_fence SET machine_id=?2 WHERE machine_id=?1",
                params![current, daemon_machine_id],
            )?;
            let agents = if identity_cut {
                agent_identity_replica::rekey_residence_machine(&tx, &current, daemon_machine_id)?
            } else {
                return Err(rusqlite::Error::InvalidQuery);
            };
            let sources = tx.execute(
                "UPDATE residence_flip SET source_machine_id=?2 WHERE source_machine_id=?1",
                params![current, daemon_machine_id],
            )?;
            let destinations = tx.execute(
                "UPDATE residence_flip SET destination_machine_id=?2 WHERE destination_machine_id=?1",
                params![current, daemon_machine_id],
            )?;
            // `harness_instance` belongs to another migration chain; a store
            // opened without it simply has nothing to move there.
            let harness_instances = if table_exists(&tx, "harness_instance")? {
                tx.execute(
                    "UPDATE harness_instance SET machine_id=?2 WHERE machine_id=?1",
                    params![current, daemon_machine_id],
                )?
            } else {
                0
            };
            // Coming back to an id this store once retired makes it live again.
            tx.execute(
                "DELETE FROM local_machine_id_history WHERE retired_machine_id=?1",
                params![daemon_machine_id],
            )?;
            tx.execute(
                "INSERT OR REPLACE INTO local_machine_id_history(retired_machine_id,adopted_machine_id,adopted_at_ms) VALUES (?1,?2,?3)",
                params![current, daemon_machine_id, now_ms],
            )?;
            LocalMachineAdoption::Rekeyed {
                from: current,
                agents,
                residence_flips: sources + destinations,
                harness_instances,
            }
        }
    };
    let violations: i64 =
        tx.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |row| {
            row.get(0)
        })?;
    if violations != 0 {
        // Dropping the transaction rolls every rename back.
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "adopting the daemon machine id would leave {violations} foreign key violation(s)"
        )));
    }
    tx.commit_at(now_ms)?;
    Ok(Ok(adoption))
}

fn table_exists(connection: &Connection, table: &str) -> rusqlite::Result<bool> {
    connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        params![table],
        |row| row.get(0),
    )
}

fn row_to_delivery(row: &Row<'_>) -> rusqlite::Result<AgentDeliveryRow> {
    Ok(AgentDeliveryRow {
        agent_id: row.get(0)?,
        delivery_id: row.get(1)?,
        canonical_request_hash: row.get(2)?,
        canonical_body_bytes: row.get(3)?,
        urgency: row.get(4)?,
        expected_residence_epoch: row.get(5)?,
        state: row.get(6)?,
        accepted_disposition: row.get(7)?,
        committed_order: row.get(8)?,
        sender_agent_id: row.get(9)?,
        queued_at_ms: row.get(10)?,
        expires_at_ms: row.get(11)?,
        attempts: row.get(12)?,
        bounced_at_ms: row.get(13)?,
        failure_reason: row.get(14)?,
    })
}

fn row_to_flip(row: &Row<'_>) -> rusqlite::Result<ResidenceFlipRow> {
    let source_harness_text: Option<String> = row.get(5)?;
    let destination_harness_text: String = row.get(8)?;
    let source_harness = source_harness_text
        .map(|text| ResidenceHarness::parse(&text).ok_or_else(|| invalid_column(5, text)))
        .transpose()?;
    let destination_harness = ResidenceHarness::parse(&destination_harness_text)
        .ok_or_else(|| invalid_column(8, destination_harness_text))?;
    Ok(ResidenceFlipRow {
        agent_id: row.get(0)?,
        flip_id: row.get(1)?,
        canonical_input_hash: row.get(2)?,
        starting_epoch: row.get(3)?,
        source_machine_id: row.get(4)?,
        source_harness,
        source_address_json: row.get(6)?,
        destination_machine_id: row.get(7)?,
        destination_harness,
        destination_address_json: row.get(9)?,
        mode: row.get(10)?,
        phase: row.get(11)?,
        quarantine_locator: row.get(12)?,
        quarantine_digest: row.get(13)?,
        terminal_status: row.get(14)?,
        terminal_payload_json: row.get(15)?,
        completed_agent_digest_json: row.get(16)?,
        last_refusal_code: row.get(17)?,
        last_refusal_payload_json: row.get(18)?,
        started_at_ms: row.get(19)?,
        updated_at_ms: row.get(20)?,
    })
}

impl ResidenceFlipRow {
    pub fn has_session(&self, harness: &str, session: &str) -> bool {
        [
            (self.source_harness, self.source_address_json.as_deref()),
            (
                Some(self.destination_harness),
                Some(self.destination_address_json.as_str()),
            ),
        ]
        .into_iter()
        .any(|(known_harness, address)| {
            known_harness.is_some_and(|known| known.as_str() == harness)
                && address
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                    .is_some_and(|address| address["session"].as_str() == Some(session))
        })
    }
}

pub(crate) fn list_nonterminal_flips(
    connection: &Connection,
) -> rusqlite::Result<Vec<ResidenceFlipRow>> {
    let mut statement = connection.prepare_cached(
        "SELECT agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,quarantine_locator,quarantine_digest,terminal_status,terminal_payload_json,completed_agent_digest_json,last_refusal_code,last_refusal_payload_json,started_at_ms,updated_at_ms FROM residence_flip WHERE phase NOT IN ('completed','quarantined','failed') ORDER BY started_at_ms,agent_id,flip_id",
    )?;
    let rows = statement.query_map([], row_to_flip)?.collect();
    rows
}

/// The next delivery ordinal for a recipient, read inside the delivery
/// transaction on every new envelope, dormant queue, first acceptance and
/// bounce. The unique order index is partial on `committed_order IS NOT NULL`;
/// SQLite does not infer that predicate from MAX ignoring NULLs, so without it
/// spelled out the read walked the recipient's whole primary-key range, every
/// settled delivery included, on every send (1,217 rows for the busiest live
/// recipient). With it the read is one covering-index seek.
pub const NEXT_DELIVERY_ORDER_SQL: &str = "SELECT COALESCE(MAX(committed_order),-1)+1 FROM agent_delivery WHERE agent_id=?1 AND committed_order IS NOT NULL";

fn next_delivery_order(connection: &Connection, agent_id: &str) -> rusqlite::Result<i64> {
    connection.query_row(NEXT_DELIVERY_ORDER_SQL, params![agent_id], |row| row.get(0))
}

#[derive(Debug, Deserialize)]
struct RegistryPeerEnvelope {
    #[serde(default, alias = "oneWay")]
    one_way: bool,
    reply_to_pmid: Option<String>,
    kind: Option<String>,
    from_agent: Option<String>,
    from_session_id: Option<String>,
    from_harness: Option<String>,
    content: Option<String>,
}

#[derive(Debug)]
struct RegistryPeerInboxStamp {
    one_way: bool,
    reply_to_pmid: Option<String>,
    from_name: String,
    from_session_id: String,
    from_harness: String,
    body: String,
    sender_agent_id: Option<String>,
    recipient: AgentRow,
}

fn registry_peer_envelope(
    canonical_body_bytes: &[u8],
) -> Result<Option<RegistryPeerEnvelope>, AgentRegistryError> {
    let envelope: RegistryPeerEnvelope =
        serde_json::from_slice(canonical_body_bytes).map_err(|_| {
            AgentRegistryError::RegistryDeliveryRefusal {
                code: "invalid-agent-delivery-envelope".to_string(),
            }
        })?;
    if envelope.kind.as_deref() != Some("peer_message") {
        return Ok(None);
    }
    if envelope
        .from_agent
        .as_deref()
        .is_none_or(|value| value.is_empty())
    {
        return Err(AgentRegistryError::RegistryDeliveryRefusal {
            code: "peer-message-sender-unstamped".to_string(),
        });
    }
    if envelope.content.is_none() {
        return Err(AgentRegistryError::RegistryDeliveryRefusal {
            code: "peer-message-body-missing".to_string(),
        });
    }
    Ok(Some(envelope))
}

// The stamped session for a peer-inbox sender or recipient, read for
// display: the send is accepted while either side is mid-move and delivery
// resolves the current residence at claim time, where the Live requirement
// lives. A side with no residence session names no reply route, so it still
// reads as absent here.
fn residence_session(agent: &AgentRow) -> Option<String> {
    residence_session_for_display(agent.residence.as_ref()?)
}

fn registry_peer_inbox_stamp(
    store: &AlfonsoCoreStore,
    recipient_agent_id: &str,
    canonical_body_bytes: &[u8],
    sender_agent_id: Option<&str>,
) -> Result<Option<RegistryPeerInboxStamp>, AgentRegistryError> {
    let Some(envelope) = registry_peer_envelope(canonical_body_bytes)? else {
        return Ok(None);
    };
    let recipient = match store.resolve_agent(recipient_agent_id)? {
        ResolveAgent::Live(recipient) => recipient,
        ResolveAgent::Gone(_) | ResolveAgent::NotFound => {
            return Err(AgentRegistryError::RegistryDeliveryRefusal {
                code: "peer-message-recipient-unstamped".to_string(),
            });
        }
    };
    let from_name = envelope.from_agent.expect("peer envelope sender validated");
    let body = envelope.content.expect("peer envelope body validated");
    let (from_session_id, from_harness, sender_agent_id) = match sender_agent_id {
        Some(sender_agent_id) => {
            let sender = match store.resolve_agent(sender_agent_id)? {
                ResolveAgent::Live(sender) => sender,
                ResolveAgent::Gone(_) | ResolveAgent::NotFound => {
                    return Err(AgentRegistryError::RegistryDeliveryRefusal {
                        code: "peer-message-sender-unstamped".to_string(),
                    });
                }
            };
            let from_session_id = residence_session(&sender).ok_or_else(|| {
                AgentRegistryError::RegistryDeliveryRefusal {
                    code: "peer-message-sender-unstamped".to_string(),
                }
            })?;
            let from_harness = sender
                .residence
                .as_ref()
                .map(|residence| residence.harness.as_str().to_owned())
                .ok_or_else(|| AgentRegistryError::RegistryDeliveryRefusal {
                    code: "peer-message-sender-unstamped".to_string(),
                })?;
            (from_session_id, from_harness, Some(sender.agent_id))
        }
        None => {
            let from_session_id = envelope
                .from_session_id
                .filter(|value| !value.is_empty())
                .ok_or_else(|| AgentRegistryError::RegistryDeliveryRefusal {
                    code: "peer-message-sender-unstamped".to_string(),
                })?;
            let from_harness = envelope
                .from_harness
                .filter(|value| !value.is_empty())
                .ok_or_else(|| AgentRegistryError::RegistryDeliveryRefusal {
                    code: "peer-message-sender-unstamped".to_string(),
                })?;
            (from_session_id, from_harness, None)
        }
    };
    Ok(Some(RegistryPeerInboxStamp {
        reply_to_pmid: envelope.reply_to_pmid,
        one_way: envelope.one_way,
        from_name,
        from_session_id,
        from_harness,
        body,
        sender_agent_id,
        recipient,
    }))
}

/// The folder a registered project head works in when it has left no session
/// evidence yet: its runner binding's project root, else the folder its
/// residence names. Only an agent registered to a project has one here.
pub(crate) fn registered_head_folder(
    transaction: &Transaction<'_>,
    recipient: &AgentRow,
) -> rusqlite::Result<Option<String>> {
    if recipient.project_id.is_none() {
        return Ok(None);
    }
    let bound = transaction
        .query_row(
            "SELECT project_root FROM runner_head_binding WHERE agent_id=?1",
            params![recipient.agent_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    let folder = bound.or_else(|| {
        recipient
            .residence
            .as_ref()
            .and_then(|residence| {
                serde_json::from_str::<serde_json::Value>(&residence.address_json).ok()
            })
            .and_then(|address| address["project_root"].as_str().map(str::to_owned))
    });
    Ok(folder
        .filter(|folder| std::path::Path::new(folder).is_absolute())
        .map(|folder| prefrontal_core::directory_key(&folder)))
}

fn insert_registry_peer_inbox(
    transaction: &Transaction<'_>,
    delivery_id: &str,
    peer_send_id: Option<&str>,
    stamp: Option<&RegistryPeerInboxStamp>,
    urgency: &str,
    created_at_ms: i64,
) -> rusqlite::Result<()> {
    let Some(stamp) = stamp else {
        return Ok(());
    };
    let recipient = &stamp.recipient;
    let to_session_id = residence_session(recipient);
    let to_harness = recipient
        .residence
        .as_ref()
        .map(|residence| residence.harness.as_str().to_owned());
    let residence = match to_session_id.as_deref() {
        Some(session_id) => transaction
            .query_row(
                REGISTRY_PEER_INBOX_RESIDENCE_SQL,
                params![session_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                    ))
                },
            )
            .optional()?,
        None => None,
    };
    let (to_directory, cached_recipient_identity) = match residence {
        Some((
            directory,
            Some(origin_dir),
            Some(project_id),
            Some(provisional),
            provisional_since,
        )) => {
            let identity = crate::ProjectIdentitySnapshot::new(
                origin_dir,
                project_id,
                provisional != 0,
                provisional_since,
            )
            .ok();
            (Some(directory), identity)
        }
        Some((directory, _, _, _, _)) => (Some(directory), None),
        None => {
            let directory = to_session_id
                .as_deref()
                .map(|session| {
                    crate::peer_messages::directory_for_external_session(transaction, session)
                })
                .transpose()?
                .flatten();
            // A head with no session evidence yet, such as a freshly adopted runner
            // head, still works in a known folder: the one its runner binding or
            // residence names. Without it, the recipient's own registered project
            // below would go unused and the message would be filed with no project.
            let directory = match directory {
                Some(directory) => Some(directory),
                None => registered_head_folder(transaction, recipient)?,
            };
            let identity = match (to_session_id.as_deref(), directory.as_deref()) {
                (Some(session), Some(directory)) => {
                    Some(crate::peer_messages::identity_for_resolved_directory(
                        transaction,
                        session,
                        directory,
                    )?)
                }
                _ => None,
            };
            (directory, identity)
        }
    };
    // Prefer the project ID on the resolved agent. The primary_session_evidence row only
    // caches session identity and may retain the provisional ID from first boot.
    // An agent row carries no provisional flag, so an implicit id derived from its
    // own directory is recognised by construction: stamping that as resolved would
    // put the row past every promotion, since promotion only visits provisional rows.
    let recipient_identity = match (recipient.project_id.as_deref(), to_directory.as_deref()) {
        (Some(project_id), Some(directory)) => {
            let origin_dir = cached_recipient_identity
                .as_ref()
                .map(|identity| identity.origin_dir.clone())
                .unwrap_or_else(|| directory.to_owned());
            if crate::peer_messages::is_provisional_project_id(project_id, &origin_dir) {
                cached_recipient_identity
            } else {
                crate::ProjectIdentitySnapshot::new(origin_dir, project_id.to_owned(), false, None)
                    .ok()
                    .or(cached_recipient_identity)
            }
        }
        _ => cached_recipient_identity,
    };
    let urgency = match urgency {
        "high" => "high",
        "low" => "low",
        _ => "medium",
    };
    transaction.execute(
        "INSERT OR IGNORE INTO peer_messages(
            id,send_id,from_name,from_session_id,from_harness,to_name,to_session_id,to_harness,
            to_directory,body,urgency,created_at,attempts,recipient_origin_dir,
            recipient_project_id,recipient_project_id_provisional,
            recipient_project_id_provisional_since,sender_agent_id,recipient_agent_id,reply_to_pmid,one_way
         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,0,?13,?14,?15,?16,?17,?18,?19,?20)",
        params![
            delivery_id,
            peer_send_id,
            stamp.from_name,
            stamp.from_session_id,
            stamp.from_harness,
            recipient.name,
            to_session_id,
            to_harness,
            to_directory,
            stamp.body,
            urgency,
            created_at_ms,
            recipient_identity
                .as_ref()
                .map(|identity| identity.origin_dir.as_str()),
            recipient_identity
                .as_ref()
                .map(|identity| identity.project_id.as_str()),
            recipient_identity
                .as_ref()
                .map(|identity| i64::from(identity.provisional)),
            recipient_identity
                .as_ref()
                .and_then(|identity| identity.provisional_since),
            stamp.sender_agent_id,
            recipient.agent_id,
            stamp.reply_to_pmid,
            stamp.one_way,
        ],
    )?;
    let same_envelope: bool = transaction.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM peer_messages
             WHERE id=?1 AND from_name=?2 AND from_session_id IS ?3 AND from_harness IS ?4
               AND to_name=?5 AND to_session_id IS ?6 AND to_harness IS ?7
               AND to_directory IS ?8 AND body=?9 AND urgency=?10
               AND sender_agent_id IS ?11 AND recipient_agent_id=?12 AND reply_to_pmid IS ?13 AND one_way=?14
         )",
        params![
            delivery_id,
            stamp.from_name,
            stamp.from_session_id,
            stamp.from_harness,
            recipient.name,
            to_session_id,
            to_harness,
            to_directory,
            stamp.body,
            urgency,
            stamp.sender_agent_id,
            recipient.agent_id,
            stamp.reply_to_pmid,
            stamp.one_way,
        ],
        |row| row.get(0),
    )?;
    if !same_envelope {
        return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
            AgentRegistryError::IdempotencyConflict,
        )));
    }
    Ok(())
}

fn mark_registry_peer_inbox_delivered(
    transaction: &Transaction<'_>,
    recipient_agent_id: &str,
    delivery_id: &str,
    delivered_at_ms: i64,
) -> rusqlite::Result<()> {
    transaction.execute(
        "UPDATE peer_messages SET delivered_at=COALESCE(delivered_at,?3)
          WHERE id=?1 AND recipient_agent_id=?2",
        params![delivery_id, recipient_agent_id, delivered_at_ms],
    )?;
    Ok(())
}

fn delivery_bounce_id(scope: &str, delivery_id: &str) -> String {
    let digest = Sha256::digest(format!("{scope}\0{delivery_id}").as_bytes());
    format!("pf_{digest:x}")[..35].to_owned()
}

fn delivery_message_preview(body: &str) -> String {
    let mut chars = body.chars();
    let preview: String = chars.by_ref().take(160).collect();
    if chars.next().is_some() {
        format!("{preview}…")
    } else {
        preview
    }
}

fn delivery_failure_body(target: &str, cause: &str, preview: &str) -> String {
    let reason = bounce_wire_reason(cause);
    if cause == "handoff_expired" {
        return format!(
            "Delivery failure: queued peer message to {target} was handed to the computer it now runs on, but that computer didn't accept it within 7 days (reason: {reason}). Queued message preview: {preview}"
        );
    }
    let explanation = match cause {
        // The delivery stayed queued, never taken, for its whole 48-hour time
        // to live; time the recipient couldn't take it doesn't count.
        // Expiry never reads the recipient's residence, so the text doesn't
        // say whether the recipient is live.
        "delivery_ttl_expired" => "expired: the recipient didn't take it within 48 hours, not counting time in which the computer was off or asleep, or the recipient was held or waited for its account",
        "delivery_attempts_exhausted" => "failed after five delivery attempts",
        // The recipient's inbox tried to deliver it and gave up for good: a
        // host or runner refused it, it couldn't be rendered, or its send was
        // never confirmed, so the recipient may still have seen it.
        INBOX_UNDELIVERABLE => "could not be delivered: the recipient's inbox gave up on it and won't try again (if its last send was never confirmed, the recipient may still have seen it)",
        "agent_disposed" => "could not be delivered because the agent was disposed",
        _ => "could not be delivered",
    };
    format!(
        "Delivery failure: queued peer message to {target} {explanation} (reason: {reason}). Queued message preview: {preview}"
    )
}

/// The bounce cause for a delivery whose inbox item the recipient's inbox
/// retired as `undeliverable`. It is not a wire code: the sender reads
/// `delivery_attempts_exhausted`, the code that already means no further
/// delivery attempt will be made, and the bounce text says what happened.
/// The stored `failure_reason` is limited to the wire codes by a CHECK.
const INBOX_UNDELIVERABLE: &str = "inbox_undeliverable";

/// The code a bounce for `cause` carries in `delivery_failure.reason` and in
/// the original delivery's `failure_reason`.
fn bounce_wire_reason(cause: &str) -> &str {
    if cause == INBOX_UNDELIVERABLE {
        "delivery_attempts_exhausted"
    } else {
        cause
    }
}

fn internal_bounce_envelope(
    delivery: &AgentDeliveryRow,
    sender_agent_id: &str,
    target_name: &str,
    reason: &str,
) -> rusqlite::Result<(String, Vec<u8>, String)> {
    let bounce_id = delivery_bounce_id(&delivery.agent_id, &delivery.delivery_id);
    let body_text = String::from_utf8_lossy(&delivery.canonical_body_bytes);
    let preview = delivery_message_preview(&body_text);
    let content = delivery_failure_body(target_name, reason, &preview);
    let body = serde_json::json!({
        "kind": "peer_message",
        "from_agent": "Peer delivery failure",
        "content": content,
        "delivery_failure": {
            "delivery_id": delivery.delivery_id,
            "reason": bounce_wire_reason(reason),
            "target_agent_id": delivery.agent_id,
        },
    });
    let canonical_body = prefrontal_core::rfc8785::canonical_json(&body)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?
        .into_bytes();
    let hash_input = serde_json::json!({
        "agent_id": sender_agent_id,
        "delivery_id": bounce_id,
        "body": body,
        "urgency": "high",
    });
    let canonical_request = prefrontal_core::rfc8785::canonical_json(&hash_input)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let canonical_request_hash = format!("{:x}", Sha256::digest(canonical_request.as_bytes()));
    Ok((bounce_id, canonical_body, canonical_request_hash))
}

fn stored_delivery_sender_agent_id(
    transaction: &Connection,
    delivery: &AgentDeliveryRow,
) -> rusqlite::Result<Option<String>> {
    resolve_delivery_sender_agent_id(
        transaction,
        delivery,
        delivery_sender_name(delivery).as_ref(),
    )
}

fn delivery_sender_name(delivery: &AgentDeliveryRow) -> Option<NormalizedAgentName> {
    if delivery.sender_agent_id.is_some() {
        return None;
    }
    let body = serde_json::from_slice::<serde_json::Value>(&delivery.canonical_body_bytes).ok()?;
    normalize_agent_name(body.get("from_agent")?.as_str()?).ok()
}

fn resolve_delivery_sender_agent_id(
    transaction: &Connection,
    delivery: &AgentDeliveryRow,
    sender_name: Option<&NormalizedAgentName>,
) -> rusqlite::Result<Option<String>> {
    if let Some(sender_agent_id) = &delivery.sender_agent_id {
        return Ok(Some(sender_agent_id.clone()));
    }
    let Some(normalized) = sender_name else {
        return Ok(None);
    };
    let mut statement = transaction.prepare(
        "SELECT claim.agent_id
           FROM agent_name_claim AS claim
           JOIN agent ON agent.agent_id=claim.agent_id
          WHERE claim.released_at_ms IS NULL
            AND claim.name_normalization_version=?1
            AND claim.normalized_name=?2
            AND claim.namespace_kind=(
                SELECT target_claim.namespace_kind
                  FROM agent_name_claim AS target_claim
                 WHERE target_claim.agent_id=?3
                 ORDER BY target_claim.claim_id DESC LIMIT 1
            )
            AND claim.namespace_key=(
                SELECT target_claim.namespace_key
                  FROM agent_name_claim AS target_claim
                 WHERE target_claim.agent_id=?3
                 ORDER BY target_claim.claim_id DESC LIMIT 1
            )
            AND agent.terminal_reason IS NULL
          ORDER BY claim.agent_id
          LIMIT 2",
    )?;
    let candidates = statement
        .query_map(
            params![
                normalized.normalization_version,
                normalized.normalized_name,
                delivery.agent_id,
            ],
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((candidates.len() == 1).then(|| candidates[0].clone()))
}

fn bounce_agent_delivery(
    transaction: &Connection,
    delivery: &AgentDeliveryRow,
    target_name: &str,
    reason: &str,
    now_ms: i64,
) -> rusqlite::Result<Option<String>> {
    let sender = stored_delivery_sender_agent_id(transaction, delivery)?;
    let bounce = prepare_delivery_bounce(delivery, target_name, reason, sender)?;
    write_delivery_bounce(transaction, delivery, bounce.as_ref(), reason, now_ms)
}

struct PreparedDeliveryBounce {
    sender_agent_id: String,
    bounce_id: String,
    canonical_body: Vec<u8>,
    canonical_request_hash: String,
}

fn prepare_delivery_bounce(
    delivery: &AgentDeliveryRow,
    target_name: &str,
    reason: &str,
    sender: Option<String>,
) -> rusqlite::Result<Option<PreparedDeliveryBounce>> {
    sender
        .map(|sender_agent_id| {
            let (bounce_id, canonical_body, canonical_request_hash) =
                internal_bounce_envelope(delivery, &sender_agent_id, target_name, reason)?;
            Ok(PreparedDeliveryBounce {
                sender_agent_id,
                bounce_id,
                canonical_body,
                canonical_request_hash,
            })
        })
        .transpose()
}

fn write_delivery_bounce(
    transaction: &Connection,
    delivery: &AgentDeliveryRow,
    bounce: Option<&PreparedDeliveryBounce>,
    reason: &str,
    now_ms: i64,
) -> rusqlite::Result<Option<String>> {
    let restored: bool = transaction.query_row(
        concat!("SELECT EXISTS(SELECT 1 FROM peer_messages p WHERE p.id=?2 AND p.recipient_agent_id=?1 AND ",
                crate::peer_messages::ended_by_restore!("p"), ")"),
        params![delivery.agent_id, delivery.delivery_id], |row| row.get(0),
    )?;
    if restored {
        return Ok(None);
    }
    let mut inserted_bounce = None;
    if let Some(bounce) = bounce {
        let sender_is_live: bool = transaction.query_row(
            "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
            params![bounce.sender_agent_id],
            |row| row.get(0),
        )?;
        if sender_is_live {
            let committed_order = next_delivery_order(transaction, &bounce.sender_agent_id)?;
            let expires_at_ms = now_ms.saturating_add(PEER_DELIVERY_TTL_MS);
            let inserted = transaction.execute(
                "INSERT OR IGNORE INTO agent_delivery(
                    agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,
                    expected_residence_epoch,state,accepted_disposition,committed_order,
                    sender_agent_id,queued_at_ms,expires_at_ms,attempts
                 ) VALUES (?1,?2,?3,?4,'high',NULL,'accepted_queued','queued',?5,NULL,?6,?7,0)",
                params![
                    bounce.sender_agent_id,
                    bounce.bounce_id,
                    bounce.canonical_request_hash,
                    bounce.canonical_body,
                    committed_order,
                    now_ms,
                    expires_at_ms,
                ],
            )?;
            if inserted == 1 {
                inserted_bounce = Some(bounce.bounce_id.clone());
            }
        }
    }
    transaction.execute(
        "UPDATE agent_delivery
            SET bounced_at_ms=?3,failure_reason=?4
          WHERE agent_id=?1 AND delivery_id=?2 AND bounced_at_ms IS NULL",
        params![
            delivery.agent_id,
            delivery.delivery_id,
            now_ms,
            bounce_wire_reason(reason)
        ],
    )?;
    // The inbox mirror is the second half of the same obligation. Left open, the
    // project peer pass (claim_undelivered_for_project) would claim and dispatch
    // an envelope whose sender was just told delivery failed for good.
    transaction.execute(
        "UPDATE peer_messages SET discarded_at=COALESCE(discarded_at,?3)
          WHERE id=?1 AND recipient_agent_id=?2 AND delivered_at IS NULL",
        params![delivery.delivery_id, delivery.agent_id, now_ms],
    )?;
    Ok(inserted_bounce)
}

// Discovery and writer recheck share this predicate; indexed message membership avoids parsing receipt history.
// A move hold (Sleep, a restart window, a move) or an open do-not-disturb
// episode of the recipient pauses the clock, as it pauses the inbox item's;
// the hold's end gives the time back (`inbox::dnd`).
pub(crate) const EXPIRED_DELIVERIES_SQL: &str = concat!(
    "SELECT delivery.agent_id,delivery.delivery_id,delivery.canonical_request_hash,
            delivery.canonical_body_bytes,delivery.urgency,
            delivery.expected_residence_epoch,delivery.state,
            delivery.accepted_disposition,delivery.committed_order,
            delivery.sender_agent_id,delivery.queued_at_ms,delivery.expires_at_ms,
            delivery.attempts,delivery.bounced_at_ms,delivery.failure_reason,agent.name
       FROM agent_delivery AS delivery
       JOIN agent ON agent.agent_id=delivery.agent_id
      WHERE delivery.state='accepted_queued'
        AND delivery.bounced_at_ms IS NULL
        AND delivery.expires_at_ms<=?1 AND NOT ", crate::peer_messages::ended_by_restore!("delivery", receipt), "
        AND NOT EXISTS(SELECT 1 FROM inbox_dnd_layer s WHERE s.agent_id=delivery.agent_id
           AND s.layer='move_hold' AND delivery.expires_at_ms>max(s.created_at_ms,delivery.queued_at_ms))
        AND NOT EXISTS(SELECT 1 FROM inbox_dnd_interval e WHERE e.agent_id=delivery.agent_id
           AND e.ended_at_ms IS NULL AND delivery.expires_at_ms>max(e.started_at_ms,delivery.queued_at_ms))
        AND NOT EXISTS(SELECT 1 FROM inbox_peer_message m JOIN inbox_item i ON i.item_id=m.item_id
           WHERE m.recipient_agent_id=delivery.agent_id AND m.message_id=delivery.delivery_id
               AND i.family='peer_message' AND i.state IN ('in_flight','unconfirmed','landed','handed_off','delivered_remote'))");

/// The queued, unbounced registry deliveries that peer item `?1` carries, with
/// the recipient's name.
const PEER_ITEM_DELIVERIES_SQL: &str = "SELECT delivery.agent_id,delivery.delivery_id,delivery.canonical_request_hash,
        delivery.canonical_body_bytes,delivery.urgency,delivery.expected_residence_epoch,delivery.state,
        delivery.accepted_disposition,delivery.committed_order,delivery.sender_agent_id,delivery.queued_at_ms,
        delivery.expires_at_ms,delivery.attempts,delivery.bounced_at_ms,delivery.failure_reason,agent.name
        FROM inbox_peer_message m JOIN agent_delivery delivery ON delivery.agent_id=m.recipient_agent_id AND delivery.delivery_id=m.message_id
        JOIN agent ON agent.agent_id=delivery.agent_id
        WHERE m.item_id=?1 AND delivery.state='accepted_queued' AND delivery.bounced_at_ms IS NULL";

fn bounce_peer_item_deliveries(
    tx: &Connection,
    sql: &str,
    item: &str,
    cause: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let deliveries = tx
        .prepare(sql)?
        .query_map([item], |row| {
            Ok((row_to_delivery(row)?, row.get::<_, String>(15)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (delivery, name) in deliveries {
        bounce_agent_delivery(tx, &delivery, &name, cause, now)?;
    }
    Ok(())
}

pub(crate) fn expire_fed_peer_item(tx: &Connection, item: &str, now: i64) -> rusqlite::Result<()> {
    bounce_peer_item_deliveries(tx, PEER_ITEM_DELIVERIES_SQL, item, "handoff_expired", now)?;
    // The item may itself have come from another computer, before its
    // recipient moved on from this one.
    received_bounce::bounce(tx, item, "handoff_expired", now)
}

pub(crate) use received_bounce::correct_expired_handoff;

/// The recipient's inbox retired peer item `item` as `undeliverable`. Its
/// registry deliveries would otherwise stay queued until their TTL: a later
/// injection finds this retired item instead of making a new one, so nothing
/// offers the message again. Tell each sender now. A delivery that another
/// item still carries, or that another item already landed, is left to it.
pub(crate) fn bounce_undeliverable_peer_item(
    tx: &Connection,
    item: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let sql = format!(
        "{PEER_ITEM_DELIVERIES_SQL}
        AND NOT EXISTS(SELECT 1 FROM inbox_peer_message o JOIN inbox_item i ON i.item_id=o.item_id
            WHERE o.recipient_agent_id=delivery.agent_id AND o.message_id=delivery.delivery_id
              AND o.item_id<>?1
              AND i.state IN ('pending','in_flight','unconfirmed','landed','handed_off','delivered_remote'))"
    );
    bounce_peer_item_deliveries(tx, &sql, item, INBOX_UNDELIVERABLE, now)
}

/// The bus reader sets the queued message `delivery_id` aside, so nothing offers
/// it to the recipient again: tell its sender. A message whose inbox item is
/// already on its way is left to that item, which settles or bounces it.
pub(crate) fn bounce_set_aside_delivery(
    tx: &Connection,
    agent_id: &str,
    delivery_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let queued = tx
        .query_row(
            "SELECT delivery.agent_id,delivery.delivery_id,delivery.canonical_request_hash,
                delivery.canonical_body_bytes,delivery.urgency,delivery.expected_residence_epoch,delivery.state,
                delivery.accepted_disposition,delivery.committed_order,delivery.sender_agent_id,delivery.queued_at_ms,
                delivery.expires_at_ms,delivery.attempts,delivery.bounced_at_ms,delivery.failure_reason,agent.name
              FROM agent_delivery delivery JOIN agent ON agent.agent_id=delivery.agent_id
              WHERE delivery.agent_id=?1 AND delivery.delivery_id=?2
                AND delivery.state='accepted_queued' AND delivery.bounced_at_ms IS NULL
                AND NOT EXISTS(SELECT 1 FROM inbox_peer_message m JOIN inbox_item i ON i.item_id=m.item_id
                  WHERE m.recipient_agent_id=delivery.agent_id AND m.message_id=delivery.delivery_id
                    AND i.state IN ('in_flight','unconfirmed','landed','handed_off','delivered_remote'))",
            params![agent_id, delivery_id],
            |row| Ok((row_to_delivery(row)?, row.get::<_, String>(15)?)),
        )
        .optional()?;
    if let Some((delivery, name)) = queued {
        bounce_agent_delivery(tx, &delivery, &name, INBOX_UNDELIVERABLE, now)?;
    }
    Ok(())
}

struct PreparedDeliveryExpiry {
    delivery: AgentDeliveryRow,
    target_name: String,
    sender_name: Option<NormalizedAgentName>,
    bounce: Option<PreparedDeliveryBounce>,
}

pub(crate) fn bounce_queued_agent_deliveries_for_target(
    transaction: &Connection,
    agent_id: &str,
    target_name: &str,
    reason: &str,
    now_ms: i64,
) -> rusqlite::Result<usize> {
    let deliveries = {
        let mut statement = transaction.prepare(
            "SELECT agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,expected_residence_epoch,state,accepted_disposition,committed_order,sender_agent_id,queued_at_ms,expires_at_ms,attempts,bounced_at_ms,failure_reason
               FROM agent_delivery
              WHERE agent_id=?1 AND state='accepted_queued' AND bounced_at_ms IS NULL
                AND NOT EXISTS(SELECT 1 FROM inbox_peer_message m JOIN inbox_item i ON i.item_id=m.item_id
                    WHERE m.recipient_agent_id=agent_delivery.agent_id AND m.message_id=agent_delivery.delivery_id
                    AND i.state='handed_off')
              ORDER BY committed_order,delivery_id",
        )?;
        let rows = statement
            .query_map(params![agent_id], row_to_delivery)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };
    let bounced = deliveries.len();
    for delivery in deliveries {
        bounce_agent_delivery(transaction, &delivery, target_name, reason, now_ms)?;
    }
    Ok(bounced)
}

fn live_agent_for_update(
    connection: &Connection,
    agent_id: &str,
) -> rusqlite::Result<Result<AgentRow, AgentRegistryError>> {
    let Some(agent) = load_agent(connection, agent_id)? else {
        return Ok(Err(AgentRegistryError::UnknownAgent {
            agent_id: agent_id.to_owned(),
        }));
    };
    if let Err(error) = validate_agent_row(&agent) {
        return Ok(Err(error));
    }
    if let Some(terminal) = &agent.terminal {
        let reason = match terminal {
            AgentTerminal::Deleted { .. } => GoneReason::Deleted,
            AgentTerminal::Merged { into_agent_id, .. } => GoneReason::Merged {
                into_agent_id: into_agent_id.clone(),
            },
        };
        return Ok(Err(AgentRegistryError::Gone { reason }));
    }
    Ok(Ok(agent))
}

mod runner_head_residence;
pub(crate) use runner_head_residence::SessionResidence;

impl AlfonsoCoreStore {
    pub fn get_local_machine_binding(
        &self,
    ) -> Result<Option<MachineBindingRow>, AgentRegistryError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT machine_id,binding_kind,pairing_state,callo_peer_id,binding_version,transport_binding_digest,source_locator,observed_at_ms,rebind_generation FROM machine_binding WHERE binding_kind='local'",
                    [],
                    row_to_machine_binding,
                )
                .optional()
        })
        .map_err(storage_error)
    }

    /// Change a head's residence without probing a local plugin host. The
    /// caller reserves a runner session before contacting the runner, so a lost
    /// reply can be retried using the residence already committed here.
    pub fn set_runner_head_residence(
        &self,
        agent_id: &str,
        expected: Option<&AgentResidence>,
        destination: &AgentResidence,
        now: i64,
    ) -> Result<(), AgentRegistryError> {
        self.set_runner_head_residence_inner(agent_id, expected, destination, now, false)
    }

    /// Reserve a replacement runner session only while an unexpired move hold
    /// fences inbox delivery. Check the hold in the residence transaction so a
    /// concurrent release cannot leave an unfenced session replacement.
    pub fn set_held_runner_head_residence(
        &self,
        agent_id: &str,
        expected: &AgentResidence,
        destination: &AgentResidence,
        now: i64,
    ) -> Result<(), AgentRegistryError> {
        self.set_runner_head_residence_inner(agent_id, Some(expected), destination, now, true)
    }

    /// Attach an interactive Pi session to the project's live registry head
    /// without replacing an unrelated live residence. The head row is found by
    /// project and role, never by a caller-supplied name, and no row is created:
    /// a project without a registry head reports `NoRegistryHead`.
    /// The caller must hold the in-memory plugin-session lock so lineage
    /// validation and this database update cannot race.
    pub fn claim_pi_plugin_residence(
        &self,
        project_id: &str,
        residence: &AgentResidence,
        previous_registration: Option<&str>,
        now: i64,
    ) -> Result<PiHeadClaim, AgentRegistryError> {
        self.claim_pi_plugin_residence_inner(
            project_id,
            residence,
            previous_registration,
            now,
            None,
        )
    }

    /// A claim read must authorize the exact agent the transaction attaches,
    /// including the no-agent case. A head created/replaced during the network
    /// read requires a retry, not an unchecked residence write for the new head.
    pub fn claim_pi_runner_residence_if_agent(
        &self,
        project_id: &str,
        residence: &AgentResidence,
        previous_registration: Option<&str>,
        now: i64,
        expected_agent: Option<&str>,
    ) -> Result<PiHeadClaim, AgentRegistryError> {
        self.claim_pi_plugin_residence_inner(
            project_id,
            residence,
            previous_registration,
            now,
            Some(expected_agent),
        )
    }

    fn claim_pi_plugin_residence_inner(
        &self,
        project_id: &str,
        residence: &AgentResidence,
        previous_registration: Option<&str>,
        now: i64,
        expected_agent: Option<Option<&str>>,
    ) -> Result<PiHeadClaim, AgentRegistryError> {
        validate_residence(residence)?;
        if residence.harness != ResidenceHarness::Pi {
            return Err(AgentRegistryError::InvalidResidence {
                reason: InvalidResidenceReason::InvalidAddressJson,
            });
        }
        let address: PiRunnerAddress =
            serde_json::from_str(&residence.address_json).map_err(storage_error)?;
        validate_project_id(project_id)?;
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let claim = self.claim_pi_plugin_residence_tx(
                &tx,
                project_id,
                residence,
                &address,
                previous_registration,
                now,
                expected_agent,
            )?;
            tx.commit_at(now)?;
            Ok(claim)
        })
        .map_err(storage_error)
    }

    pub(crate) fn claim_pi_plugin_residence_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        project_id: &str,
        residence: &AgentResidence,
        address: &PiRunnerAddress,
        previous_registration: Option<&str>,
        now: i64,
        expected_agent: Option<Option<&str>>,
    ) -> rusqlite::Result<PiHeadClaim> {
        let cut = self.is_agent_identity_cut();
        if cut
            && !tx.query_row(
                "SELECT state='active' FROM agent_identity_cutover WHERE singleton=1",
                [],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Ok(PiHeadClaim::NoRegistryHead);
        }
        let current = tx
            .query_row(
                &format!(
                    "{} WHERE project_id=?1 AND role='head' AND terminal_reason IS NULL",
                    SELECT_AGENT
                ),
                params![project_id],
                row_to_agent,
            )
            .optional()?;
        if expected_agent.is_some_and(|expected| {
            current.as_ref().map(|agent| agent.agent_id.as_str()) != expected
        }) {
            return Ok(PiHeadClaim::Conflict {
                incumbent: "registry head changed during session registration; retry registration"
                    .into(),
            });
        }
        let claim = match current {
            Some(agent) => {
                if let Some(incumbent) = &agent.residence {
                    let old: serde_json::Value =
                        serde_json::from_str(&incumbent.address_json).unwrap_or_default();
                    let new: serde_json::Value =
                        serde_json::from_str(&residence.address_json).unwrap_or_default();
                    // The same Pi session registering again (a reconnect, or a
                    // core restart that forgot the old registration) takes its
                    // own residence back. A different session only takes it by
                    // naming the previous registration in its switch lineage.
                    let same_session = old["session"]
                        .as_str()
                        .is_some_and(|session| session == address.session);
                    let same = incumbent.harness == ResidenceHarness::Pi
                        && (old["registration_id"] == new["registration_id"]
                            || old["registration_id"].as_str()
                                == previous_registration.filter(|id| !id.is_empty())
                            || same_session);
                    if !same {
                        return Ok(PiHeadClaim::Conflict {
                            incumbent: old["session"].as_str().unwrap_or(&agent.name).to_owned(),
                        });
                    }
                }
                if cut && agent.residence.is_none() {
                    if !crate::agent_identity_replica::first_bind_in_connection(
                        &tx,
                        &agent.agent_id,
                        residence,
                        None,
                        now,
                    )? {
                        return Ok(PiHeadClaim::Conflict {
                            incumbent: agent.name,
                        });
                    }
                } else if cut {
                    agent_identity_replica::write_residence(&tx, &agent.agent_id, residence, now)?;
                    if let Some(incumbent) = &agent.residence {
                        crate::consult::head_session::follow_head_residence(
                            tx,
                            &agent.agent_id,
                            &incumbent.address_json,
                            residence.harness.as_str(),
                            &residence.address_json,
                        )?;
                    }
                } else {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                // The head's scope follows its residence in the same commit.
                crate::session_scope::refresh_agent_scope_tx(&tx, &agent.agent_id, now)?;
                PiHeadClaim::Attached { name: agent.name }
            }
            None => PiHeadClaim::NoRegistryHead,
        };
        tx.execute("INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional,project_id_provisional_since) VALUES (?1,?2,?3,?2,?4,0,NULL) ON CONFLICT(session_id) DO UPDATE SET directory=excluded.directory,last_activity_ms=MAX(primary_session_evidence.last_activity_ms,excluded.last_activity_ms)", params![address.session,prefrontal_core::directory_key(&address.project_root),now,project_id])?;
        Ok(claim)
    }

    pub fn pi_runner_head_agent_id(
        &self,
        project_id: &str,
    ) -> Result<Option<String>, AgentRegistryError> {
        self.with_conn(|connection| {
            if self.is_agent_identity_cut() && !connection.query_row("SELECT state='active' FROM agent_identity_cutover WHERE singleton=1", [], |r| r.get::<_, bool>(0))? {
                return Ok(None);
            }
            connection.query_row("SELECT agent_id FROM agent WHERE project_id=?1 AND role='head' AND terminal_reason IS NULL", params![project_id], |r| r.get(0)).optional()
        }).map_err(storage_error)
    }

    /// Read the existing live residence, without creating a scope or requiring
    /// a live plugin connection. Broca names its host session by lineage.
    /// Ambiguous addresses have no attribution.
    pub fn agent_for_host_session(
        &self,
        harness: ResidenceHarness,
        session: &str,
    ) -> Result<Option<String>, AgentRegistryError> {
        let ids = self.agents_for_host_session(harness, session)?;
        Ok((ids.len() == 1).then(|| ids[0].clone()))
    }

    pub fn unambiguous_agent_for_host_session(
        &self,
        harness: ResidenceHarness,
        session: &str,
    ) -> Result<Option<String>, AgentRegistryError> {
        let mut ids = self.agents_for_host_session(harness, session)?;
        if ids.len() > 1 {
            return Err(storage_error("ambiguous host session"));
        }
        Ok(ids.pop())
    }

    fn agents_for_host_session(
        &self,
        harness: ResidenceHarness,
        session: &str,
    ) -> Result<Vec<String>, AgentRegistryError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare("SELECT agent_id FROM agent WHERE terminal_reason IS NULL AND residence_state='live' AND residence_harness=?1 AND COALESCE(json_extract(residence_address_json,'$.session'),json_extract(residence_address_json,'$.lineage'))=?2 LIMIT 2")?;
            let ids = statement.query_map(params![harness.as_str(), session], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(ids)
        }).map_err(storage_error)
    }

    /// Clear Pi residences whose registration ID is not in the supplied list.
    /// The caller includes active registrations and switch/reload reservations.
    /// Only the extension's own residences (route `pi_plugin`) are judged; a
    /// runner-hosted Pi head has no registration to renew.
    ///
    /// Only registrations minted by the calling core process are judged: their
    /// IDs start with `owned_prefix`. A residence minted by an earlier core
    /// process is not released just because this process never saw its
    /// registration; its session is expected to register again and take the
    /// residence back. The caller passes `release_foreign` once that session
    /// has had long enough to return, and only then are such residences cleared.
    pub fn release_pi_plugin_residences_except(
        &self,
        registrations: &[String],
        owned_prefix: &str,
        release_foreign: bool,
        now: i64,
    ) -> Result<usize, AgentRegistryError> {
        let ids = serde_json::to_string(registrations).map_err(storage_error)?;
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            if self.is_agent_identity_cut() {
                let changed = crate::released_here::release_pi_residences(
                    &tx,
                    &ids,
                    owned_prefix,
                    release_foreign,
                    now,
                )?;
                tx.commit_at(now)?;
                Ok(changed)
            } else {
                return Err(rusqlite::Error::InvalidQuery);
            }
        })
        .map_err(storage_error)
    }

    /// Historical pre-cut fixture path; never compiled into production;
    /// production uses the cut-only open.
    #[cfg(any(test, feature = "fault-seams"))]
    pub fn create_agent_row(&self, input: &CreateAgentRow) -> Result<AgentRow, AgentRegistryError> {
        let prepared = prepare_agent_create(input)?;
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            if let Some(error) = agent_project_conflict(&transaction, &prepared)? {
                return Ok(Err(error));
            }
            let row = insert_prepared_agent(&transaction, &prepared)?;
            if let Err(error) = validate_agent_row(&row) {
                return Ok(Err(error));
            }
            transaction.commit_input()?;
            Ok(Ok(row))
        })
        .map_err(storage_error)?
    }

    /// Resolve one live registry agent by the session address exposed by legacy
    /// projections. Multiple live rows at one address are ambiguous, so callers
    /// receive no identity instead of choosing one arbitrarily.
    pub fn find_live_agent_id_by_residence_session(
        &self,
        harness: &str,
        session_id: &str,
    ) -> Result<Option<String>, AgentRegistryError> {
        if ResidenceHarness::parse(harness).is_none() || session_id.is_empty() {
            return Ok(None);
        }
        let agent_ids = self
            .with_read(|connection| {
                let mut statement = connection.prepare(FIND_LIVE_AGENT_BY_RESIDENCE_SESSION_SQL)?;
                let rows = statement
                    .query_map(params![harness, session_id], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .map_err(storage_error)?;
        Ok((agent_ids.len() == 1).then(|| agent_ids[0].clone()))
    }

    /// Resolve a session across harnesses for consumers that intentionally know
    /// only a session id. Ambiguity remains explicit: choosing an arbitrary
    /// live agent would turn topology uncertainty into authority.
    pub fn resolve_live_agent_id_by_session_id(
        &self,
        session_id: &str,
    ) -> Result<ResolveSessionAgent, AgentRegistryError> {
        if session_id.is_empty() {
            return Ok(ResolveSessionAgent::NotFound);
        }
        self.with_read(|connection| {
            resolve_live_agent_by_session_conn(
                connection,
                session_id,
                resolve_live_agent_by_session_sql(self.is_agent_identity_cut()),
            )
        })
        .map_err(storage_error)
    }

    pub(crate) fn resolve_live_agent_id_by_session_id_tx(
        connection: &Connection,
        session_id: &str,
    ) -> rusqlite::Result<ResolveSessionAgent> {
        resolve_live_agent_by_session_conn(
            connection,
            session_id,
            resolve_live_agent_by_session_sql(true),
        )
    }

    pub fn get_agent_row(&self, agent_id: &str) -> Result<Option<AgentRow>, AgentRegistryError> {
        if let Some(row) = crate::inbox::read_cache::agent(self, agent_id) {
            return Ok(row);
        }
        let _timer = crate::inbox::read_metrics::ReadTimer::new(
            &crate::inbox::InboxTarget::Head(agent_id.to_owned()),
            "agent_row",
        );
        // On the replica schema the list index supplies the GitHub identity
        // without following overflow pages for an avatar this reply does not carry.
        let revision = self.change_feed().current_seq();
        let row = self
            .with_read(|connection| {
                if self.is_agent_identity_cut() {
                    load_board_agent(connection, agent_id)
                } else {
                    load_agent(connection, agent_id)
                }
            })
            .map_err(storage_error)?;
        if let Some(row) = &row {
            validate_agent_row(row)?;
        }
        crate::inbox::read_cache::remember_agent(self, agent_id, &row, revision);
        Ok(row)
    }

    pub fn resolve_agent(&self, agent_id: &str) -> Result<ResolveAgent, AgentRegistryError> {
        Ok(read::resolve_row(self.get_agent_row(agent_id)?))
    }

    /// Read a stable keyset page. The extra row is consumed only as lookahead,
    /// so callers can continue from the last row they actually received.
    pub fn list_agents(
        &self,
        filter: &AgentListFilter,
    ) -> Result<AgentListPage, AgentRegistryError> {
        read::validate_page_limit(filter.limit)?;
        self.with_read(|connection| {
            read::query_agent_page(connection, self.is_agent_identity_cut(), filter)
        })
        .map_err(storage_error)?
    }

    /// List live agents with delivery work: wake fires that are due, OR routed
    /// external events their residence session has not yet seen (those become
    /// fires inside the delivery pass, so an agent with no fire backlog must still
    /// be visited or its new events never fire; the first cut of this query
    /// visited fire-holders only and silently stopped new-issue wakes for every
    /// seat with an empty backlog). Ordered by the oldest delivery opportunity:
    /// a stored skip time moves a blocked agent behind agents that have waited
    /// longer; never-attempted work wins time ties.
    pub fn list_agents_with_pending_wake_fires(
        &self,
        now_ms: i64,
        limit: usize,
    ) -> Result<Vec<AgentRow>, AgentRegistryError> {
        if now_ms < 0 {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidTimestamp));
        }
        if limit == 0 || limit > 200 {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidVersion));
        }

        self.with_conn(|connection| {
            let sql = pending_wake_agents_sql();
            let mut statement = connection.prepare(&sql)?;
            let rows = statement
                .query_map(params![now_ms, limit as i64], row_to_agent)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(crate::residence_session::readable_agents(connection, rows))
        })
        .map_err(storage_error)?
    }
    // The test setters below write `agent_identity_replica_agent`, not the
    // read-only `agent` view over it, and bump `generation` only when the
    // stored value changes, as a registry mutation does.
    #[cfg(any(test, feature = "fault-seams"))]
    pub fn update_agent_tag(
        &self,
        agent_id: &str,
        tag: &str,
        updated_at_ms: i64,
    ) -> Result<AgentRow, AgentRegistryError> {
        if updated_at_ms < 0 {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidTimestamp));
        }
        let tag = validate_agent_tag(tag)?;
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            match live_agent_for_update(&transaction, agent_id)? {
                Ok(_) => {}
                Err(error) => return Ok(Err(error)),
            }
            transaction.execute(
                "UPDATE agent_identity_replica_agent
                    SET tag=?2,updated_at_ms=?3,generation=generation+(tag IS NOT ?2)
                  WHERE agent_id=?1 AND terminal_reason IS NULL",
                params![agent_id, tag, updated_at_ms],
            )?;
            let updated =
                load_agent(&transaction, agent_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            if let Err(error) = validate_agent_row(&updated) {
                return Ok(Err(error));
            }
            transaction.commit()?;
            Ok(Ok(updated))
        })
        .map_err(storage_error)?
    }

    #[cfg(any(test, feature = "fault-seams"))]
    pub fn set_agent_labels(
        &self,
        agent_id: &str,
        labels: &[String],
        updated_at_ms: i64,
    ) -> Result<AgentRow, AgentRegistryError> {
        if updated_at_ms < 0 {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidTimestamp));
        }
        let labels = validate_agent_labels(labels)?;
        let labels_json = serde_json::to_string(&labels)
            .map_err(|error| storage_error(format!("encode agent labels: {error}")))?;
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            match live_agent_for_update(&transaction, agent_id)? {
                Ok(_) => {}
                Err(error) => return Ok(Err(error)),
            }
            transaction.execute(
                "UPDATE agent_identity_replica_agent
                    SET labels_json=?2,updated_at_ms=?3,generation=generation+(labels_json IS NOT ?2)
                  WHERE agent_id=?1 AND terminal_reason IS NULL",
                params![agent_id, labels_json, updated_at_ms],
            )?;
            let updated = load_agent(&transaction, agent_id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            if let Err(error) = validate_agent_row(&updated) {
                return Ok(Err(error));
            }
            transaction.commit()?;
            Ok(Ok(updated))
        })
        .map_err(storage_error)?
    }

    pub fn get_agent_avatar(
        &self,
        agent_id: &str,
    ) -> Result<Option<AgentAvatar>, AgentRegistryError> {
        self.with_conn(|connection| read::query_avatar(connection, agent_id))
            .map_err(storage_error)
    }

    #[cfg(any(test, feature = "fault-seams"))]
    pub fn set_agent_avatar(
        &self,
        agent_id: &str,
        genome: &str,
        avatar_type: &str,
        version: Option<i64>,
        seed_only: bool,
        updated_at_ms: i64,
    ) -> Result<SetAgentAvatarResult, AgentRegistryError> {
        self.with_conn(|connection| {
            // The predicate makes replayable seeding structurally incapable of overwriting a
            // genome that an operator may have re-rolled since the seed was prepared.
            let changed = connection.execute(
                "UPDATE agent_identity_replica_agent
                    SET avatar_genome=?2, avatar_type=?3, avatar_version=?4, updated_at_ms=?5,
                        generation=generation+(avatar_genome IS NOT ?2 OR avatar_type IS NOT ?3
                                               OR avatar_version IS NOT ?4)
                  WHERE agent_id=?1 AND terminal_reason IS NULL
                    AND (?6=0 OR avatar_genome IS NULL)",
                params![
                    agent_id,
                    genome,
                    avatar_type,
                    version,
                    updated_at_ms,
                    seed_only
                ],
            )?;
            if changed > 0 {
                return Ok(Some(SetAgentAvatarResult {
                    avatar: AgentAvatar {
                        genome: genome.to_owned(),
                        avatar_type: Some(avatar_type.to_owned()),
                        version,
                    },
                    applied: true,
                }));
            }
            load_agent(connection, agent_id)?.map(|_| {
                connection.query_row(
                    "SELECT avatar_genome, avatar_type, avatar_version FROM agent WHERE agent_id=?1",
                    params![agent_id],
                    |row| {
                        Ok(SetAgentAvatarResult {
                            avatar: AgentAvatar {
                                genome: row.get(0)?,
                                avatar_type: row.get(1)?,
                                version: row.get(2)?,
                            },
                            applied: false,
                        })
                    },
                )
            }).transpose()
        })
        .map_err(storage_error)?
        .ok_or_else(|| AgentRegistryError::UnknownAgent {
            agent_id: agent_id.to_owned(),
        })
    }

    #[cfg(any(test, feature = "fault-seams"))]
    pub fn set_agent_github_identity(
        &self,
        agent_id: &str,
        github_identity: Option<&GithubIdentity>,
        updated_at_ms: i64,
    ) -> Result<AgentRow, AgentRegistryError> {
        if updated_at_ms < 0 {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidTimestamp));
        }
        let github_identity_json = github_identity
            .map(|identity| {
                validate_github_identity(identity)?;
                serde_json::to_string(identity).map_err(|error| {
                    AgentRegistryError::Storage(format!("encode GitHub identity: {error}"))
                })
            })
            .transpose()?;
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            match live_agent_for_update(&transaction, agent_id)? {
                Ok(_) => {}
                Err(error) => return Ok(Err(error)),
            }
            transaction.execute(
                "UPDATE agent_identity_replica_agent
                    SET github_identity_json=?2,updated_at_ms=?3,
                        generation=generation+(github_identity_json IS NOT ?2)
                  WHERE agent_id=?1 AND terminal_reason IS NULL",
                params![agent_id, github_identity_json, updated_at_ms],
            )?;
            let updated =
                load_agent(&transaction, agent_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            if let Err(error) = validate_agent_row(&updated) {
                return Ok(Err(error));
            }
            transaction.commit()?;
            Ok(Ok(updated))
        })
        .map_err(storage_error)?
    }

    pub fn set_agent_persona_ref(
        &self,
        agent_id: &str,
        persona_ref: Option<&str>,
        updated_at_ms: i64,
    ) -> Result<AgentRow, AgentRegistryError> {
        if updated_at_ms < 0 {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidTimestamp));
        }
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            let agent = match live_agent_for_update(&transaction, agent_id)? {
                Ok(agent) => agent,
                Err(error) => return Ok(Err(error)),
            };
            if agent.persona_ref.as_deref() == persona_ref {
                return Ok(Ok(agent));
            }
            self.write_agent_persona_ref(&transaction, agent_id, persona_ref, updated_at_ms)?;
            let updated =
                load_agent(&transaction, agent_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            if let Err(error) = validate_agent_row(&updated) {
                return Ok(Err(error));
            }
            transaction.commit_input()?;
            Ok(Ok(updated))
        })
        .map_err(storage_error)?
    }

    pub(crate) fn write_agent_persona_ref(
        &self,
        transaction: &Connection,
        agent_id: &str,
        persona_ref: Option<&str>,
        updated_at_ms: i64,
    ) -> rusqlite::Result<()> {
        if self.is_agent_identity_cut() {
            agent_identity_replica::write_persona_ref(
                transaction,
                agent_id,
                persona_ref,
                updated_at_ms,
            )?;
        } else {
            return Err(rusqlite::Error::InvalidQuery);
        }
        Ok(())
    }

    /// Insert the local readiness marker for pre-cut test fixtures; production activates an Entorhinal snapshot.
    #[cfg(any(test, feature = "fault-seams"))]
    pub fn activate_registry_without_ceremony(
        &self,
        activated_at_ms: i64,
    ) -> Result<bool, AgentRegistryError> {
        self.with_conn(|connection| {
            let transaction = connection.unchecked_transaction()?;
            let written = transaction.execute(
                "INSERT OR IGNORE INTO agent_registry_activation_marker(marker_id,activated_at_ms) VALUES (1,?1)",
                params![activated_at_ms],
            )?;
            transaction.commit()?;
            Ok(written == 1)
        })
        .map_err(storage_error)
    }

    /// Insert the activation marker without running a ceremony. Test-support
    /// only: lets consumers pin post-activation behavior (mint refusal, boundary
    /// flips) without constructing a full seed application.
    #[cfg(any(test, feature = "fault-seams"))]
    #[cfg(any(test, feature = "test-support"))]
    pub fn insert_activation_marker_for_test(
        &self,
        activated_at_ms: i64,
    ) -> Result<(), AgentRegistryError> {
        self.with_conn(|connection| {
            connection.execute(
                "INSERT OR IGNORE INTO agent_registry_activation_marker(marker_id,activated_at_ms) VALUES (1,?1)",
                params![activated_at_ms],
            )?;
            Ok(())
        })
        .map_err(storage_error)
    }

    pub fn agent_registry_activation_marker_exists(&self) -> Result<bool, AgentRegistryError> {
        self.with_agent_registry_read(|read| read.activation_marker_exists())
            .map_err(storage_error)?
    }

    pub fn get_residence_flip(
        &self,
        agent_id: &str,
        flip_id: &str,
    ) -> Result<Option<ResidenceFlipRow>, AgentRegistryError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    "SELECT agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,quarantine_locator,quarantine_digest,terminal_status,terminal_payload_json,completed_agent_digest_json,last_refusal_code,last_refusal_payload_json,started_at_ms,updated_at_ms FROM residence_flip WHERE agent_id=?1 AND flip_id=?2",
                    params![agent_id, flip_id],
                    row_to_flip,
                )
                .optional()
        })
        .map_err(storage_error)
    }

    pub fn get_machine_binding(
        &self,
        machine_id: &str,
    ) -> Result<Option<MachineBindingRow>, AgentRegistryError> {
        self.with_conn(|connection| read::query_machine_binding(connection, machine_id))
            .map_err(storage_error)
    }

    /// Return the local machine row, creating it when absent.
    ///
    /// Creation follows what the daemon reported at registration (see
    /// [`LocalMachineIdSource`]): with a daemon id the row is created under that
    /// id; when the daemon predates the machine id the call refuses rather than
    /// inventing one. An existing row is always returned as it is, so a store
    /// served by an older daemon keeps the id it already has.
    pub fn ensure_local_machine_binding(&self) -> Result<MachineBindingRow, AgentRegistryError> {
        let source = self.local_machine_id_source();
        let outcome = self.with_board_input(|connection| {
            if let Some(row) = connection
                .query_row(
                    "SELECT machine_id,binding_kind,pairing_state,callo_peer_id,binding_version,transport_binding_digest,source_locator,observed_at_ms,rebind_generation FROM machine_binding WHERE binding_kind='local'",
                    [],
                    row_to_machine_binding,
                )
                .optional()?
            {
                return Ok(Ok(row));
            }
            let machine_id = match &source {
                LocalMachineIdSource::Daemon(machine_id) => machine_id.clone(),
                LocalMachineIdSource::DaemonPredatesMachineId => {
                    return Ok(Err(AgentRegistryError::LocalMachineIdUnavailable));
                }
                // Only a store never handed to a daemon gets here (unit tests and
                // offline tools); the module records the daemon's answer before it
                // serves anything, so a served store never takes this branch.
                LocalMachineIdSource::Unregistered => mint_id(connection, "machine")?,
            };
            connection.execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES (?1,'local','local')",
                params![machine_id],
            )?;
            connection
                .query_row(
                    "SELECT machine_id,binding_kind,pairing_state,callo_peer_id,binding_version,transport_binding_digest,source_locator,observed_at_ms,rebind_generation FROM machine_binding WHERE machine_id=?1",
                    params![machine_id],
                    row_to_machine_binding,
                )
                .map(Ok)
        })
        .map_err(storage_error)?;
        outcome
    }

    /// What the daemon reported about this machine's id, as last recorded.
    pub fn local_machine_id_source(&self) -> LocalMachineIdSource {
        self.local_machine_id_source
            .lock()
            .expect("local machine id source poisoned")
            .clone()
    }

    /// Record that the daemon registered this module without a machine id
    /// (it predates the id, or sent a malformed one). The existing local row
    /// keeps its id; a store without one refuses to create it.
    pub fn record_daemon_predates_machine_id(&self) {
        *self
            .local_machine_id_source
            .lock()
            .expect("local machine id source poisoned") =
            LocalMachineIdSource::DaemonPredatesMachineId;
    }

    /// Make the daemon's machine id the local machine's id.
    ///
    /// The daemon is the one owner of a machine's name, so the local
    /// `machine_binding` row takes the daemon's id rather than keeping the one
    /// this store minted for itself. The id is only learned at registration, so
    /// this runs at boot rather than inside a SQL migration.
    ///
    /// The row is re-keyed in place, not given a second column: `machine_id` is
    /// the key every reader joins on and the value replication will name the
    /// owner machine by, so a side column would leave two names in circulation.
    /// One transaction renames the row and every column that stores the local
    /// id (`agent.residence_machine_id`, both `residence_flip` machine columns,
    /// `harness_instance.machine_id`), with foreign keys deferred to commit and
    /// `foreign_key_check` required empty before it. The retired id is kept in
    /// `local_machine_id_history` so the copies embedded in historical JSON
    /// (completed flip digests, seed reports, prompts) can still be read back;
    /// those records are left as written.
    ///
    /// A later daemon id that differs (an operator `ck machine adopt`) re-keys
    /// again the same way. The recorded source also governs later creation in
    /// [`Self::ensure_local_machine_binding`].
    pub fn adopt_daemon_machine_id(
        &self,
        daemon_machine_id: &str,
        now_ms: i64,
    ) -> Result<LocalMachineAdoption, AgentRegistryError> {
        if !is_daemon_machine_id(daemon_machine_id) {
            return Err(AgentRegistryError::InvalidLocalMachineId {
                reason: "not 32 lowercase hex characters",
            });
        }
        let outcome = self
            .with_conn(|connection| {
                adopt_daemon_machine_id_in(
                    connection,
                    daemon_machine_id,
                    now_ms,
                    self.is_agent_identity_cut(),
                )
            })
            .map_err(storage_error)?;
        if outcome.is_ok() {
            *self
                .local_machine_id_source
                .lock()
                .expect("local machine id source poisoned") =
                LocalMachineIdSource::Daemon(daemon_machine_id.to_owned());
        }
        outcome
    }

    /// Synthetic remote bindings are a fixture seam; public operations never mint them.
    pub fn insert_machine_binding_fixture(
        &self,
        row: &MachineBindingRow,
    ) -> Result<(), AgentRegistryError> {
        self.with_board_input(|connection| {
            connection.execute(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state,callo_peer_id,binding_version,transport_binding_digest,source_locator,observed_at_ms,rebind_generation) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                params![
                    row.machine_id,
                    row.binding_kind,
                    row.pairing_state,
                    row.callo_peer_id,
                    row.binding_version,
                    row.transport_binding_digest,
                    row.source_locator,
                    row.observed_at_ms,
                    row.rebind_generation,
                ],
            )?;
            Ok(())
        })
        .map_err(storage_error)
    }

    pub fn get_agent_delivery(
        &self,
        agent_id: &str,
        delivery_id: &str,
    ) -> Result<Option<AgentDeliveryRow>, AgentRegistryError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,expected_residence_epoch,state,accepted_disposition,committed_order,sender_agent_id,queued_at_ms,expires_at_ms,attempts,bounced_at_ms,failure_reason FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
                    params![agent_id, delivery_id],
                    row_to_delivery,
                )
                .optional()
        })
        .map_err(storage_error)
    }

    /// Check whether the expiry sweep would bounce this delivery, including hold pauses.
    pub fn agent_delivery_due_for_expiry(
        &self,
        agent_id: &str,
        delivery_id: &str,
        now_ms: i64,
    ) -> Result<bool, AgentRegistryError> {
        self.with_read(|connection| {
            let delivery = connection.query_row(
                &format!("{EXPIRED_DELIVERIES_SQL} AND delivery.agent_id=?2 AND delivery.delivery_id=?3"),
                params![now_ms, agent_id, delivery_id],
                row_to_delivery,
            ).optional()?;
            delivery.map_or(Ok(false), |delivery| self.peer_delivery_expired(connection, &delivery, now_ms))
        })
        .map_err(storage_error)
    }

    /// Request hash and any recorded acceptance receipt, without the body.
    pub fn get_agent_delivery_replay(
        &self,
        agent_id: &str,
        delivery_id: &str,
    ) -> Result<Option<AgentDeliveryReplay>, AgentRegistryError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT canonical_request_hash,accepted_disposition,committed_order FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
                    params![agent_id, delivery_id],
                    |row| Ok(AgentDeliveryReplay {
                        canonical_request_hash: row.get(0)?,
                        accepted_disposition: row.get(1)?,
                        committed_order: row.get(2)?,
                    }),
                )
                .optional()
        })
        .map_err(storage_error)
    }

    /// Accept a delivery directly into the durable queue without requiring a
    /// contactable residence. Peer sends use this path because accepting the
    /// envelope must not depend on transport liveness at send time.
    pub fn queue_agent_delivery(
        &self,
        agent_id: &str,
        delivery_id: Option<&str>,
        canonical_request_hash: &str,
        canonical_body_bytes: &[u8],
        urgency: &str,
        expected_residence_epoch: Option<i64>,
        sender_agent_id: Option<&str>,
        peer_send_id: Option<&str>,
        failed_attempt: bool,
    ) -> Result<BeginDelivery, AgentRegistryError> {
        self.accept_peer_delivery_with_session(
            agent_id,
            delivery_id,
            canonical_request_hash,
            canonical_body_bytes,
            urgency,
            expected_residence_epoch,
            sender_agent_id,
            peer_send_id,
            failed_attempt,
            None,
        )
    }

    pub fn accept_peer_delivery_with_session(
        &self,
        agent_id: &str,
        delivery_id: Option<&str>,
        canonical_request_hash: &str,
        canonical_body_bytes: &[u8],
        urgency: &str,
        expected_residence_epoch: Option<i64>,
        sender_agent_id: Option<&str>,
        peer_send_id: Option<&str>,
        failed_attempt: bool,
        recipient_session: Option<&str>,
    ) -> Result<BeginDelivery, AgentRegistryError> {
        self.accept_peer_delivery_with_attestation(
            agent_id,
            delivery_id,
            canonical_request_hash,
            canonical_body_bytes,
            urgency,
            expected_residence_epoch,
            sender_agent_id,
            peer_send_id,
            failed_attempt,
            recipient_session,
            &[],
        )
    }

    pub fn accept_peer_delivery_with_attestation(
        &self,
        agent_id: &str,
        delivery_id: Option<&str>,
        canonical_request_hash: &str,
        canonical_body_bytes: &[u8],
        urgency: &str,
        expected_residence_epoch: Option<i64>,
        sender_agent_id: Option<&str>,
        peer_send_id: Option<&str>,
        failed_attempt: bool,
        recipient_session: Option<&str>,
        verified: &[prefrontal_core::attestation::VerifiedWords],
    ) -> Result<BeginDelivery, AgentRegistryError> {
        if !matches!(urgency, "low" | "normal" | "high")
            || expected_residence_epoch.is_some_and(|epoch| epoch < 0)
            || delivery_id.is_some_and(str::is_empty)
            || sender_agent_id.is_some_and(str::is_empty)
            || peer_send_id.is_some_and(str::is_empty)
        {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidVersion));
        }
        let peer_stamp =
            registry_peer_inbox_stamp(self, agent_id, canonical_body_bytes, sender_agent_id)?;
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            let delivery_id = match delivery_id {
                Some(delivery_id) => delivery_id.to_owned(),
                None => mint_id(&transaction, "ad")?,
            };
            let existing = transaction
                .query_row(
                    "SELECT agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,expected_residence_epoch,state,accepted_disposition,committed_order,sender_agent_id,queued_at_ms,expires_at_ms,attempts,bounced_at_ms,failure_reason FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
                    params![agent_id, delivery_id],
                    row_to_delivery,
                )
                .optional()?;
            if let Some(existing) = &existing {
                if existing.canonical_request_hash != canonical_request_hash
                    || matches!(
                        (existing.sender_agent_id.as_deref(), sender_agent_id),
                        (Some(recorded), Some(requested)) if recorded != requested
                    )
                {
                    return Ok(Err(AgentRegistryError::IdempotencyConflict));
                }
                if let (Some(disposition), Some(committed_order)) =
                    (&existing.accepted_disposition, existing.committed_order)
                {
                    // Retention drops the mirror and its verified words. The
                    // request hash still covers the words on an aged receipt.
                    if !existing.canonical_body_bytes.is_empty() {
                        crate::peer_messages::check_verified_words_conn(&transaction, &delivery_id, verified)?;
                    }
                    if existing.state == "accepted_queued" && existing.bounced_at_ms.is_none() {
                        insert_registry_peer_inbox(
                            &transaction,
                            &delivery_id,
                            peer_send_id,
                            peer_stamp.as_ref(),
                            urgency,
                            existing.queued_at_ms.unwrap_or_else(crate::now_ms),
                        )?;
                        crate::inbox::record_delivery_conn(&transaction, agent_id, &delivery_id, crate::now_ms())?;
                    }
                    transaction.commit_input()?;
                    return Ok(Ok(BeginDelivery::Recorded {
                        disposition: disposition.clone(),
                        committed_order,
                    }));
                }
            }

            let agent = match live_agent_for_update(&transaction, agent_id)? {
                Ok(agent) => agent,
                Err(error) => return Ok(Err(error)),
            };
            if let Some(residence) = &agent.residence {
                if expected_residence_epoch.is_some_and(|expected|expected!=residence.epoch) {
                    return Ok(Err(AgentRegistryError::ResidenceChanged));
                }
            }
            let committed_order = next_delivery_order(&transaction, agent_id)?;
            let queued_at_ms = crate::now_ms();
            let expires_at_ms = queued_at_ms.saturating_add(PEER_DELIVERY_TTL_MS);
            let failed_attempts = i64::from(failed_attempt);
            if existing.is_some() {
                transaction.execute(
                    "UPDATE agent_delivery
                        SET state='accepted_queued',accepted_disposition='queued',committed_order=?3,
                            sender_agent_id=COALESCE(sender_agent_id,?4),queued_at_ms=?5,
                            expires_at_ms=?6,attempts=attempts+?7
                      WHERE agent_id=?1 AND delivery_id=?2 AND state='prepared'",
                    params![
                        agent_id,
                        delivery_id,
                        committed_order,
                        sender_agent_id,
                        queued_at_ms,
                        expires_at_ms,
                        failed_attempts,
                    ],
                )?;
            } else {
                transaction.execute(
                    "INSERT INTO agent_delivery(
                        agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,
                        expected_residence_epoch,state,accepted_disposition,committed_order,
                        sender_agent_id,queued_at_ms,expires_at_ms,attempts
                     ) VALUES (?1,?2,?3,?4,?5,?6,'accepted_queued','queued',?7,?8,?9,?10,?11)",
                    params![
                        agent_id,
                        delivery_id,
                        canonical_request_hash,
                        canonical_body_bytes,
                        urgency,
                        expected_residence_epoch,
                        committed_order,
                        sender_agent_id,
                        queued_at_ms,
                        expires_at_ms,
                        failed_attempts,
                    ],
                )?;
            }
            insert_registry_peer_inbox(
                &transaction,
                &delivery_id,
                peer_send_id,
                peer_stamp.as_ref(),
                urgency,
                queued_at_ms,
            )?;
            crate::peer_messages::persist_verified_words_conn(&transaction, &delivery_id, verified)?;
            crate::inbox::record_delivery_conn(&transaction, agent_id, &delivery_id, queued_at_ms)?;
            if let Some(session)=recipient_session {
                transaction.execute(SET_PEER_OUTBOX_CONTEXT_SQL,
                    params![agent_id,delivery_id,serde_json::json!({"session":session}).to_string()])?;
            }
            transaction.commit_input()?;
            Ok(Ok(BeginDelivery::Queued { committed_order }))
        })
        .map_err(storage_error)?
    }

    pub fn begin_agent_delivery(
        &self,
        agent_id: &str,
        delivery_id: &str,
        canonical_request_hash: &str,
        canonical_body_bytes: &[u8],
        urgency: &str,
        expected_residence_epoch: Option<i64>,
        sender_agent_id: Option<&str>,
    ) -> Result<BeginDelivery, AgentRegistryError> {
        if !matches!(urgency, "low" | "normal" | "high")
            || expected_residence_epoch.is_some_and(|epoch| epoch < 0)
            || sender_agent_id.is_some_and(str::is_empty)
        {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidVersion));
        }
        let peer_stamp =
            registry_peer_inbox_stamp(self, agent_id, canonical_body_bytes, sender_agent_id)?;
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            let existing = transaction
                .query_row(
                    "SELECT agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,expected_residence_epoch,state,accepted_disposition,committed_order,sender_agent_id,queued_at_ms,expires_at_ms,attempts,bounced_at_ms,failure_reason FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
                    params![agent_id, delivery_id],
                    row_to_delivery,
                )
                .optional()?;
            if let Some(existing) = &existing {
                if existing.canonical_request_hash != canonical_request_hash
                    || matches!(
                        (existing.sender_agent_id.as_deref(), sender_agent_id),
                        (Some(recorded), Some(requested)) if recorded != requested
                    )
                {
                    return Ok(Err(AgentRegistryError::IdempotencyConflict));
                }
                if let (Some(disposition), Some(committed_order)) =
                    (&existing.accepted_disposition, existing.committed_order)
                {
                    // A terminal replay must not recreate a pruned mirror.
                    if existing.state == "accepted_queued" && existing.bounced_at_ms.is_none() {
                        insert_registry_peer_inbox(
                            &transaction,
                            delivery_id,
                            None,
                            peer_stamp.as_ref(),
                            urgency,
                            existing.queued_at_ms.unwrap_or_else(crate::now_ms),
                        )?;
                    }
                    transaction.commit_input()?;
                    return Ok(Ok(BeginDelivery::Recorded {
                        disposition: disposition.clone(),
                        committed_order,
                    }));
                }
            }

            let agent = match live_agent_for_update(&transaction, agent_id)? {
                Ok(agent) => agent,
                Err(error) => return Ok(Err(error)),
            };
            // A dormant agent has no residence to contact, but its inbox
            // delivery still needs to survive until a residence is bound.
            if agent.residence.is_none() {
                let committed_order = next_delivery_order(&transaction, agent_id)?;
                let queued_at_ms = crate::now_ms();
                let expires_at_ms = queued_at_ms.saturating_add(PEER_DELIVERY_TTL_MS);
                if existing.is_some() {
                    transaction.execute(
                        "UPDATE agent_delivery
                            SET state='accepted_queued',accepted_disposition='queued',committed_order=?3,
                                sender_agent_id=COALESCE(sender_agent_id,?4),queued_at_ms=?5,expires_at_ms=?6
                          WHERE agent_id=?1 AND delivery_id=?2 AND state='prepared'",
                        params![
                            agent_id,
                            delivery_id,
                            committed_order,
                            sender_agent_id,
                            queued_at_ms,
                            expires_at_ms,
                        ],
                    )?;
                } else {
                    transaction.execute(
                        "INSERT INTO agent_delivery(
                            agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,
                            expected_residence_epoch,state,accepted_disposition,committed_order,
                            sender_agent_id,queued_at_ms,expires_at_ms,attempts
                         ) VALUES (?1,?2,?3,?4,?5,?6,'accepted_queued','queued',?7,?8,?9,?10,0)",
                        params![
                            agent_id,
                            delivery_id,
                            canonical_request_hash,
                            canonical_body_bytes,
                            urgency,
                            expected_residence_epoch,
                            committed_order,
                            sender_agent_id,
                            queued_at_ms,
                            expires_at_ms,
                        ],
                    )?;
                }
                insert_registry_peer_inbox(
                    &transaction,
                    delivery_id,
                    None,
                    peer_stamp.as_ref(),
                    urgency,
                    queued_at_ms,
                )?;
                transaction.commit_input()?;
                return Ok(Ok(BeginDelivery::Queued { committed_order }));
            }

            let busy: bool = transaction.query_row(
                "SELECT EXISTS(SELECT 1 FROM residence_flip WHERE agent_id=?1 AND phase NOT IN ('completed','quarantined','failed'))",
                params![agent_id],
                |row| row.get(0),
            )?;
            if busy {
                return Ok(Err(AgentRegistryError::ResidenceBusy));
            }
            let residence = agent
                .residence
                .as_ref()
                .expect("validated live agent carries a residence");
            if expected_residence_epoch.is_some_and(|expected| expected != residence.epoch) {
                return Ok(Err(AgentRegistryError::ResidenceChanged));
            }
            if existing.is_none() {
                transaction.execute(
                    "INSERT INTO agent_delivery(
                        agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,
                        expected_residence_epoch,state,sender_agent_id,attempts
                     ) VALUES (?1,?2,?3,?4,?5,?6,'prepared',?7,0)",
                    params![
                        agent_id,
                        delivery_id,
                        canonical_request_hash,
                        canonical_body_bytes,
                        urgency,
                        expected_residence_epoch,
                        sender_agent_id,
                    ],
                )?;
            }
            insert_registry_peer_inbox(
                &transaction,
                delivery_id,
                None,
                peer_stamp.as_ref(),
                urgency,
                crate::now_ms(),
            )?;
            let delivery = transaction.query_row(
                "SELECT agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,expected_residence_epoch,state,accepted_disposition,committed_order,sender_agent_id,queued_at_ms,expires_at_ms,attempts,bounced_at_ms,failure_reason FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
                params![agent_id, delivery_id],
                row_to_delivery,
            )?;
            transaction.commit_input()?;
            Ok(Ok(BeginDelivery::Prepared { agent, delivery }))
        })
        .map_err(storage_error)?
    }

    pub fn accept_agent_delivery(
        &self,
        agent_id: &str,
        delivery_id: &str,
    ) -> Result<i64, AgentRegistryError> {
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            let delivery = transaction.query_row(
                "SELECT agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,expected_residence_epoch,state,accepted_disposition,committed_order,sender_agent_id,queued_at_ms,expires_at_ms,attempts,bounced_at_ms,failure_reason FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
                params![agent_id, delivery_id],
                row_to_delivery,
            )?;
            if delivery.state == "accepted_delivered" {
                mark_registry_peer_inbox_delivered(
                    &transaction,
                    agent_id,
                    delivery_id,
                    crate::now_ms(),
                )?;
                transaction.commit_input()?;
                return Ok(delivery.committed_order.expect("accepted delivery has order"));
            }
            let committed_order = match delivery.committed_order {
                Some(order) => order,
                None => next_delivery_order(&transaction, agent_id)?,
            };
            let changed = transaction.execute(
                "UPDATE agent_delivery
                    SET state='accepted_delivered',accepted_disposition='delivered',committed_order=?3
                  WHERE agent_id=?1 AND delivery_id=?2
                    AND state IN ('prepared','accepted_queued') AND bounced_at_ms IS NULL",
                params![agent_id, delivery_id, committed_order],
            )?;
            if changed != 1 {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            }
            mark_registry_peer_inbox_delivered(
                &transaction,
                agent_id,
                delivery_id,
                crate::now_ms(),
            )?;
            transaction.commit_input()?;
            Ok(committed_order)
        })
        .map_err(storage_error)
    }

    pub fn agent_has_nonterminal_flip(&self, agent_id: &str) -> Result<bool, AgentRegistryError> {
        self.with_conn(|connection| {
            connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM residence_flip WHERE agent_id=?1 AND phase NOT IN ('completed','quarantined','failed'))",
                params![agent_id],
                |row| row.get(0),
            )
        })
        .map_err(storage_error)
    }

    pub fn list_agent_deliveries_by_state(
        &self,
        agent_id: Option<&str>,
        state: &str,
    ) -> Result<Vec<AgentDeliveryRow>, AgentRegistryError> {
        if !matches!(state, "prepared" | "accepted_delivered" | "accepted_queued") {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidVersion));
        }
        self.with_conn(|connection| {
            let mut statement = connection.prepare(
                "SELECT agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,expected_residence_epoch,state,accepted_disposition,committed_order,sender_agent_id,queued_at_ms,expires_at_ms,attempts,bounced_at_ms,failure_reason FROM agent_delivery WHERE state=?1 AND (?2 IS NULL OR agent_id=?2) ORDER BY agent_id,COALESCE(committed_order,9223372036854775807),delivery_id",
            )?;
            let rows = statement
                .query_map(params![state, agent_id], row_to_delivery)?
                .collect();
            rows
        })
        .map_err(storage_error)
    }

    pub fn list_recoverable_agent_deliveries(
        &self,
    ) -> Result<Vec<AgentDeliveryCandidate>, AgentRegistryError> {
        self.with_conn(|connection| {
            let mut statement = connection.prepare(LIST_RECOVERABLE_AGENT_DELIVERIES_SQL)?;
            let rows = statement
                .query_map(params![DELIVERY_FAILURE_CAP], |row| {
                    Ok(AgentDeliveryCandidate {
                        agent_id: row.get(0)?,
                        delivery_id: row.get(1)?,
                        urgency: row.get(2)?,
                    })
                })?
                .collect();
            rows
        })
        .map_err(storage_error)
    }

    /// The body of a delivery that is still queued and unbounced, read at the
    /// moment of injection; `None` when the row settled or bounced since it was
    /// listed as a candidate.
    pub fn load_queued_agent_delivery_body(
        &self,
        agent_id: &str,
        delivery_id: &str,
    ) -> Result<Option<Vec<u8>>, AgentRegistryError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    concat!(
                        "SELECT canonical_body_bytes FROM agent_delivery
                      WHERE agent_id=?1 AND delivery_id=?2
                        AND state IN ('prepared','accepted_queued')
                        AND bounced_at_ms IS NULL AND NOT ",
                        crate::peer_messages::ended_by_restore!("agent_delivery", receipt)
                    ),
                    params![agent_id, delivery_id],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()
        })
        .map_err(storage_error)
    }

    pub fn record_agent_delivery_failure(
        &self,
        agent_id: &str,
        delivery_id: &str,
        now_ms: i64,
    ) -> Result<Option<String>, AgentRegistryError> {
        if now_ms < 0 {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidVersion));
        }
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            let Some(delivery) = transaction
                .query_row(
                    "SELECT agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,expected_residence_epoch,state,accepted_disposition,committed_order,sender_agent_id,queued_at_ms,expires_at_ms,attempts,bounced_at_ms,failure_reason FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
                    params![agent_id, delivery_id],
                    row_to_delivery,
                )
                .optional()?
            else {
                transaction.commit_input()?;
                return Ok(None);
            };
            if delivery.state == "accepted_delivered" || delivery.bounced_at_ms.is_some() {
                transaction.commit_input()?;
                return Ok(None);
            }
            transaction.execute(
                "UPDATE agent_delivery SET attempts=attempts+1
                  WHERE agent_id=?1 AND delivery_id=?2
                    AND state IN ('prepared','accepted_queued') AND bounced_at_ms IS NULL",
                params![agent_id, delivery_id],
            )?;
            let updated = transaction.query_row(
                "SELECT agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,urgency,expected_residence_epoch,state,accepted_disposition,committed_order,sender_agent_id,queued_at_ms,expires_at_ms,attempts,bounced_at_ms,failure_reason FROM agent_delivery WHERE agent_id=?1 AND delivery_id=?2",
                params![agent_id, delivery_id],
                row_to_delivery,
            )?;
            let bounce_id = if updated.attempts
                >= DELIVERY_FAILURE_CAP
            {
                let target_name = transaction.query_row(
                    "SELECT name FROM agent WHERE agent_id=?1",
                    params![agent_id],
                    |row| row.get::<_, String>(0),
                )?;
                bounce_agent_delivery(
                    &transaction,
                    &updated,
                    &target_name,
                    "delivery_attempts_exhausted",
                    now_ms,
                )?
            } else {
                None
            };
            transaction.commit_input()?;
            Ok(bounce_id)
        })
        .map_err(storage_error)
    }

    pub fn expire_agent_deliveries(&self, now_ms: i64) -> Result<Vec<String>, AgentRegistryError> {
        if now_ms < 0 {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidVersion));
        }
        loop {
            let expired = self
                .prepare_delivery_expiries(now_ms)
                .map_err(storage_error)?;
            if expired.is_empty() {
                return Ok(Vec::new());
            }
            if let Some(bounces) = self
                .commit_delivery_expiries(&expired, now_ms)
                .map_err(storage_error)?
            {
                return Ok(bounces);
            }
        }
    }

    fn prepare_delivery_expiries(
        &self,
        now_ms: i64,
    ) -> Result<Vec<PreparedDeliveryExpiry>, crate::CoreStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare(&format!(
                "{EXPIRED_DELIVERIES_SQL} ORDER BY delivery.expires_at_ms,delivery.agent_id,delivery.delivery_id"
            ))?;
            let rows = statement.query_map(params![now_ms], |row| {
                let delivery = row_to_delivery(row)?;
                if !self.peer_delivery_expired(connection, &delivery, now_ms)? {
                    return Ok(None);
                }
                let target_name = row.get::<_, String>(15)?;
                let sender_name = delivery_sender_name(&delivery);
                let sender = resolve_delivery_sender_agent_id(connection, &delivery, sender_name.as_ref())?;
                let bounce = prepare_delivery_bounce(&delivery, &target_name, "delivery_ttl_expired", sender)?;
                Ok(Some(PreparedDeliveryExpiry { delivery, target_name, sender_name, bounce }))
            })?.filter_map(Result::transpose).collect();
            rows
        })
    }

    fn peer_delivery_expired(
        &self,
        conn: &Connection,
        delivery: &AgentDeliveryRow,
        now: i64,
    ) -> rusqlite::Result<bool> {
        let Some(deadline) = delivery.expires_at_ms else {
            return Ok(false);
        };
        let since = delivery
            .queued_at_ms
            .unwrap_or_else(|| deadline.saturating_sub(PEER_DELIVERY_TTL_MS));
        let held = crate::inbox::dnd::expiry_paused_since(
            conn,
            &crate::inbox::InboxTarget::Head(delivery.agent_id.clone()),
            true,
        )?;
        let until = held.map_or(now, |start| start.max(since).min(now));
        self.head_availability.peer_expired(
            conn,
            Some(&delivery.agent_id),
            since,
            deadline,
            until,
            now,
            true,
        )
    }

    fn commit_delivery_expiries(
        &self,
        expired: &[PreparedDeliveryExpiry],
        now_ms: i64,
    ) -> Result<Option<Vec<String>>, crate::CoreStoreError> {
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            let mut bounce_ids = Vec::new();
            for prepared in expired {
                let delivery = &prepared.delivery;
                let current = transaction
                    .query_row(
                        &format!(
                    "{EXPIRED_DELIVERIES_SQL} AND delivery.agent_id=?2 AND delivery.delivery_id=?3"
                ),
                        params![now_ms, delivery.agent_id, delivery.delivery_id],
                        |row| Ok((row_to_delivery(row)?, row.get::<_, String>(15)?)),
                    )
                    .optional()?;
                let Some((current, target_name)) = current else {
                    continue;
                };
                if !self.peer_delivery_expired(&transaction, &current, now_ms)? {
                    continue;
                }
                let sender = resolve_delivery_sender_agent_id(
                    &transaction,
                    &current,
                    prepared.sender_name.as_ref(),
                )?;
                if current != *delivery
                    || target_name != prepared.target_name
                    || sender.as_deref()
                        != prepared
                            .bounce
                            .as_ref()
                            .map(|bounce| bounce.sender_agent_id.as_str())
                {
                    // A rename or sender-claim change invalidates the encoded bounce.
                    // Roll back the batch and prepare fresh bytes without the writer.
                    return Ok(None);
                }
                if let Some(bounce_id) = write_delivery_bounce(
                    &transaction,
                    delivery,
                    prepared.bounce.as_ref(),
                    "delivery_ttl_expired",
                    now_ms,
                )? {
                    bounce_ids.push(bounce_id);
                }
            }
            transaction.commit_input()?;
            Ok(Some(bounce_ids))
        })
    }

    pub fn count_agent_delivery_bounces(
        &self,
        agent_id: &str,
        reason: &str,
    ) -> Result<usize, AgentRegistryError> {
        self.with_conn(|connection| {
            connection.query_row(
                "SELECT COUNT(*) FROM agent_delivery
                  WHERE agent_id=?1 AND bounced_at_ms IS NOT NULL AND failure_reason=?2",
                params![agent_id, reason],
                |row| crate::sql_int::get(row, 0),
            )
        })
        .map_err(storage_error)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn begin_residence_flip(
        &self,
        input: &NewResidenceFlip,
    ) -> Result<ResidenceFlipRow, AgentRegistryError> {
        if input.expected_residence_epoch < 0
            || !matches!(input.mode.as_str(), "graceful" | "forced")
            || input.started_at_ms < 0
            || input.expected_machine_id.is_some() != input.expected_harness.is_some()
        {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidVersion));
        }
        validate_residence(&input.destination)?;
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            if let Some(existing) = transaction
                .query_row(
                    "SELECT agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,quarantine_locator,quarantine_digest,terminal_status,terminal_payload_json,completed_agent_digest_json,last_refusal_code,last_refusal_payload_json,started_at_ms,updated_at_ms FROM residence_flip WHERE agent_id=?1 AND flip_id=?2",
                    params![input.agent_id, input.flip_id],
                    row_to_flip,
                )
                .optional()?
            {
                if existing.canonical_input_hash != input.canonical_input_hash {
                    return Ok(Err(AgentRegistryError::IdempotencyConflict));
                }
                return Ok(Ok(existing));
            }
            let agent = match live_agent_for_update(&transaction, &input.agent_id)? {
                Ok(agent) => agent,
                Err(error) => return Ok(Err(error)),
            };
            crate::agent_move::refuse_released(&transaction, &input.agent_id)?;
            let busy: bool = transaction.query_row(
                "SELECT EXISTS(SELECT 1 FROM residence_flip WHERE agent_id=?1 AND phase NOT IN ('completed','quarantined','failed')) OR EXISTS(SELECT 1 FROM agent_move_freeze WHERE agent_id=?1) OR EXISTS(SELECT 1 FROM agent_move_incoming WHERE agent_id=?1 AND phase<>'done')",
                params![input.agent_id],
                |row| row.get(0),
            )?;
            if busy {
                return Ok(Err(AgentRegistryError::ResidenceBusy));
            }
            let (starting_epoch, source_machine_id, source_harness, source_address_json) =
                match agent.residence.as_ref() {
                    Some(residence) => {
                        if residence.epoch != input.expected_residence_epoch {
                            return Ok(Err(AgentRegistryError::ResidenceChanged));
                        }
                        if input.expected_machine_id.as_deref()
                            != Some(residence.machine_id.as_str())
                            || input.expected_harness != Some(residence.harness)
                        {
                            return Ok(Err(AgentRegistryError::ResidenceMismatch));
                        }
                        (
                            residence.epoch,
                            Some(residence.machine_id.as_str()),
                            Some(residence.harness.as_str()),
                            Some(residence.address_json.as_str()),
                        )
                    }
                    None => {
                        if input.expected_residence_epoch != 0 {
                            return Ok(Err(AgentRegistryError::ResidenceChanged));
                        }
                        if input.expected_machine_id.is_some() || input.expected_harness.is_some() {
                            return Ok(Err(AgentRegistryError::ResidenceMismatch));
                        }
                        (0, None, None, None)
                    }
                };
            transaction.execute(
                "INSERT INTO residence_flip(agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,started_at_ms,updated_at_ms) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,'prepared',?12,?12)",
                params![input.agent_id, input.flip_id, input.canonical_input_hash, starting_epoch, source_machine_id, source_harness, source_address_json, input.destination.machine_id, input.destination.harness.as_str(), input.destination.address_json, input.mode, input.started_at_ms],
            )?;
            if agent.residence.is_some() {
                let state = if input.mode == "forced" {
                    "forced_flip_pending"
                } else {
                    "migrating"
                };
                if self.is_agent_identity_cut() {
                    agent_identity_replica::write_residence_state(&transaction,&input.agent_id,state,input.started_at_ms)?;
                } else {
                    return Err(rusqlite::Error::InvalidQuery)
                }
            }
            let flip = transaction.query_row(
                "SELECT agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,quarantine_locator,quarantine_digest,terminal_status,terminal_payload_json,completed_agent_digest_json,last_refusal_code,last_refusal_payload_json,started_at_ms,updated_at_ms FROM residence_flip WHERE agent_id=?1 AND flip_id=?2",
                params![input.agent_id, input.flip_id],
                row_to_flip,
            )?;
            transaction.commit_at(input.started_at_ms)?;
            Ok(Ok(flip))
        })
        .map_err(storage_error)?
    }

    pub fn list_nonterminal_residence_flips(
        &self,
    ) -> Result<Vec<ResidenceFlipRow>, AgentRegistryError> {
        self.with_read(list_nonterminal_flips)
            .map_err(storage_error)
    }

    pub fn advance_residence_flip(
        &self,
        agent_id: &str,
        flip_id: &str,
        expected_phase: &str,
        next_phase: &str,
        updated_at_ms: i64,
    ) -> Result<ResidenceFlipRow, AgentRegistryError> {
        self.with_conn(|connection| {
            let changed = connection.execute(
                "UPDATE residence_flip SET phase=?4,updated_at_ms=?5 WHERE agent_id=?1 AND flip_id=?2 AND phase=?3",
                params![agent_id, flip_id, expected_phase, next_phase, updated_at_ms],
            )?;
            let row = connection.query_row(
                "SELECT agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,quarantine_locator,quarantine_digest,terminal_status,terminal_payload_json,completed_agent_digest_json,last_refusal_code,last_refusal_payload_json,started_at_ms,updated_at_ms FROM residence_flip WHERE agent_id=?1 AND flip_id=?2",
                params![agent_id, flip_id],
                row_to_flip,
            )?;
            if changed == 0 && row.phase != next_phase {
                return Err(rusqlite::Error::InvalidQuery);
            }
            Ok(row)
        })
        .map_err(storage_error)
    }

    pub fn record_residence_flip_refusal(
        &self,
        agent_id: &str,
        flip_id: &str,
        refusal_code: &str,
        refusal_payload_json: &str,
        updated_at_ms: i64,
    ) -> Result<ResidenceFlipRow, AgentRegistryError> {
        if refusal_code.is_empty() || updated_at_ms < 0 {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidVersion));
        }
        self.with_conn(|connection| {
            let changed = connection.execute(
                "UPDATE residence_flip SET last_refusal_code=?3,last_refusal_payload_json=?4,updated_at_ms=?5 WHERE agent_id=?1 AND flip_id=?2 AND phase NOT IN ('completed','quarantined','failed')",
                params![agent_id, flip_id, refusal_code, refusal_payload_json, updated_at_ms],
            )?;
            let row = connection.query_row(
                "SELECT agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,quarantine_locator,quarantine_digest,terminal_status,terminal_payload_json,completed_agent_digest_json,last_refusal_code,last_refusal_payload_json,started_at_ms,updated_at_ms FROM residence_flip WHERE agent_id=?1 AND flip_id=?2",
                params![agent_id, flip_id],
                row_to_flip,
            )?;
            if changed == 0 && !matches!(row.phase.as_str(), "completed" | "quarantined" | "failed") {
                return Err(rusqlite::Error::InvalidQuery);
            }
            Ok(row)
        })
        .map_err(storage_error)
    }

    pub fn terminalize_prepared_residence_flip(
        &self,
        agent_id: &str,
        flip_id: &str,
        phase: &str,
        terminal_status: &str,
        terminal_payload_json: Option<&str>,
        quarantine: Option<(&str, &str)>,
        updated_at_ms: i64,
    ) -> Result<ResidenceFlipRow, AgentRegistryError> {
        if !matches!(phase, "failed" | "quarantined")
            || (phase == "quarantined") != quarantine.is_some()
        {
            return Err(invalid_shape(InvalidAgentShapeReason::InvalidVersion));
        }
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            let (locator, digest) = quarantine
                .map(|(locator, digest)| (Some(locator), Some(digest)))
                .unwrap_or((None, None));
            let changed = transaction.execute(
                "UPDATE residence_flip SET phase=?3,quarantine_locator=?4,quarantine_digest=?5,terminal_status=?6,terminal_payload_json=?7,updated_at_ms=?8 WHERE agent_id=?1 AND flip_id=?2 AND phase='prepared'",
                params![agent_id, flip_id, phase, locator, digest, terminal_status, terminal_payload_json, updated_at_ms],
            )?;
            if changed == 1 {
                if self.is_agent_identity_cut() {
                    agent_identity_replica::resume_failed_residence(&transaction,agent_id,updated_at_ms)?;
                } else {
                    return Err(rusqlite::Error::InvalidQuery)
                }
            }
            let row = transaction.query_row(
                "SELECT agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,quarantine_locator,quarantine_digest,terminal_status,terminal_payload_json,completed_agent_digest_json,last_refusal_code,last_refusal_payload_json,started_at_ms,updated_at_ms FROM residence_flip WHERE agent_id=?1 AND flip_id=?2",
                params![agent_id, flip_id],
                row_to_flip,
            )?;
            transaction.commit_at(updated_at_ms)?;
            Ok(row)
        })
        .map_err(storage_error)
    }

    pub fn mint_flip_destination(
        &self,
        agent_id: &str,
        flip_id: &str,
        updated_at_ms: i64,
    ) -> Result<AgentRow, AgentRegistryError> {
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            let flip = transaction.query_row(
                "SELECT agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,quarantine_locator,quarantine_digest,terminal_status,terminal_payload_json,completed_agent_digest_json,last_refusal_code,last_refusal_payload_json,started_at_ms,updated_at_ms FROM residence_flip WHERE agent_id=?1 AND flip_id=?2",
                params![agent_id, flip_id],
                row_to_flip,
            )?;
            if flip.phase == "source_revoked" {
                let changed = if self.is_agent_identity_cut() {
                    agent_identity_replica::write_flip_destination(&transaction,&flip,updated_at_ms)?
                } else { return Err(rusqlite::Error::InvalidQuery) };
                if changed != 1 {
                    if self.is_agent_identity_cut() {
                        transaction.execute("UPDATE residence_flip SET phase='failed',terminal_status='residence_changed',terminal_payload_json=?3,updated_at_ms=?4 WHERE agent_id=?1 AND flip_id=?2",params![agent_id,flip_id,serde_json::json!({"agent_id":agent_id}).to_string(),updated_at_ms])?;
                        transaction.commit()?;
                    }
                    return Ok(Err(AgentRegistryError::ResidenceChanged));
                }
                crate::inbox::head_catalog::retire_head(&transaction, agent_id, updated_at_ms)?;
                if let Some(source_address) = &flip.source_address_json {
                    crate::consult::head_session::follow_head_residence(
                        &transaction,
                        agent_id,
                        source_address,
                        flip.destination_harness.as_str(),
                        &flip.destination_address_json,
                    )?;
                }
                if self.is_agent_identity_cut() {
                    crate::session_scope::refresh_agent_scope_tx(&transaction,agent_id,updated_at_ms)?;
                } else {
                    crate::room_residence_identity::follow_flip(&transaction,&flip)?;
                }
                transaction.execute(
                    "UPDATE residence_flip SET phase='destination_minted',updated_at_ms=?3 WHERE agent_id=?1 AND flip_id=?2 AND phase='source_revoked'",
                    params![agent_id, flip_id, updated_at_ms],
                )?;
            } else if !matches!(flip.phase.as_str(), "destination_minted" | "destination_materialized" | "completed") {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let agent = load_agent(&transaction, agent_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            transaction.commit_at(updated_at_ms)?;
            Ok(Ok(agent))
        })
        .map_err(storage_error)?
    }

    pub fn complete_residence_flip(
        &self,
        agent_id: &str,
        flip_id: &str,
        completed_agent_digest_json: &str,
        updated_at_ms: i64,
    ) -> Result<ResidenceFlipRow, AgentRegistryError> {
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            let changed = transaction.execute(
                "UPDATE residence_flip SET phase='completed',terminal_status='completed',completed_agent_digest_json=?3,updated_at_ms=?4 WHERE agent_id=?1 AND flip_id=?2 AND phase='destination_materialized'",
                params![agent_id, flip_id, completed_agent_digest_json, updated_at_ms],
            )?;
            if changed == 1 {
                if self.is_agent_identity_cut() {
                    agent_identity_replica::write_residence_state(&transaction,agent_id,"live",updated_at_ms)?;
                } else {
                    return Err(rusqlite::Error::InvalidQuery)
                }
            }
            let row = transaction.query_row(
                "SELECT agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,quarantine_locator,quarantine_digest,terminal_status,terminal_payload_json,completed_agent_digest_json,last_refusal_code,last_refusal_payload_json,started_at_ms,updated_at_ms FROM residence_flip WHERE agent_id=?1 AND flip_id=?2",
                params![agent_id, flip_id],
                row_to_flip,
            )?;
            if changed == 1 {
                crate::room_residence_identity::follow_flip(&transaction, &row)?;
                if let (Some(harness), Some(address)) = (row.source_harness, row.source_address_json.as_deref()) {
                    self.stage_hub_residence(&transaction, agent_id, harness.as_str(), address, &AgentResidence {
                        machine_id: row.destination_machine_id.clone(), harness: row.destination_harness,
                        address_json: row.destination_address_json.clone(), epoch: row.starting_epoch + 1,
                        state: ResidenceState::Live,
                    }, updated_at_ms)?;
                }
                rehome_parent_routes_after_flip(&transaction, &row)?;
            }
            transaction.commit_at(updated_at_ms)?;
            Ok(row)
        })
        .map_err(storage_error)
    }
}

mod residence_route;
pub(crate) use residence_route::rehome_open_routes;
use residence_route::rehome_parent_routes_after_flip;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod list_cover_tests;

pub(crate) fn pending_wake_agents_sql() -> String {
    format!(
        "SELECT agent_row.*
         FROM ({}) AS agent_row
         JOIN (
           SELECT agent_id,
                  CASE WHEN COUNT(last_delivery_skip_at) < COUNT(*) THEN 0 ELSE 1 END
                    AS all_attempted,
                  MIN(COALESCE(last_delivery_skip_at,due_at)) AS oldest_attempt_at,
                  MIN(due_at) AS oldest_due_at
           FROM wake_fire
           WHERE delivered_at IS NULL AND acked_at IS NULL
             AND superseded_at IS NULL AND due_at <= ?1
           GROUP BY agent_id
         ) AS pending ON pending.agent_id=agent_row.agent_id
         WHERE agent_row.terminal_reason IS NULL
         ORDER BY pending.oldest_attempt_at, pending.all_attempted,
                  pending.oldest_due_at,agent_row.agent_id
         LIMIT ?2",
        SELECT_AGENT
    )
}

pub(crate) const REGISTRY_PEER_INBOX_RESIDENCE_SQL: &str = "SELECT directory,origin_dir,project_id,project_id_provisional,project_id_provisional_since FROM primary_session_evidence WHERE session_id=?1";

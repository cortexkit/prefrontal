//! Durable wake-policy substrate: per-source delivery policy rows plus the
//! schedule source instances the wake composer evaluates.
//!
//! Policy rows live on a scope ladder (`global > workspace > project >
//! agent`). Resolution is most-specific-wins PER FIELD: a narrower row whose
//! field is NULL inherits the broader scope's value for that field. A row's
//! `source_key` specializes one source instance (a subscription, condition, or
//! schedule id); the empty `source_key` row is the source-kind default for its
//! scope. [`resolve_effective_policy`] is the pure walk; the wire op carries
//! its provenance so clients never recompute the ladder.

use std::fmt;

use chrono_tz::Tz;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use crate::{policy_domain::bump_policy_revision_conn, AlfonsoCoreStore};

/// The resolution discriminator carried on the wire for every effective wake
/// policy field. The MCP exposure contract uses the same field name with a
/// different literal ("ceiling_narrowing"); renderers branch on the value, so
/// this spelling is pinned verbatim.
pub const RESOLUTION_MOST_SPECIFIC_WINS: &str = "most_specific_wins";
/// Authored sidekick plans remain inspectable and committable for one day.
pub const WAKE_PLAN_TTL_MS: i64 = 24 * 60 * 60 * 1_000;

/// Where a policy row sits on the ladder. Global rows carry an empty key;
/// every other scope stamps the id of the workspace, project, or agent it
/// covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeScopeKind {
    Global,
    Workspace,
    Project,
    Agent,
}

impl WakeScopeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Workspace => "workspace",
            Self::Project => "project",
            Self::Agent => "agent",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "global" => Some(Self::Global),
            "workspace" => Some(Self::Workspace),
            "project" => Some(Self::Project),
            "agent" => Some(Self::Agent),
            _ => None,
        }
    }
}

/// The kind of source that can trigger a wake; all source kinds resolve
/// policy through the same scope ladder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeSourceKind {
    Schedule,
    ExternalEvent,
    Condition,
    Idleness,
    RoomPost,
    Flow,
    /// A message from another agent or an external sender. Reserved: the table
    /// accepts the kind, but no producer writes it yet; the peer-delivery port
    /// will be the first. A binary must know the kind before any row exists,
    /// because reading a fire fails closed on an unknown kind.
    PeerMessage,
    /// An answer to a question the agent asked. Reserved like `PeerMessage`;
    /// no producer writes it yet.
    AskAnswer,
    /// Notice that delegated work finished. Reserved like `PeerMessage`; no
    /// producer writes it yet.
    Completion,
}

impl WakeSourceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Schedule => "schedule",
            Self::ExternalEvent => "external_event",
            Self::Condition => "condition",
            Self::Idleness => "idleness",
            Self::RoomPost => "room_post",
            Self::Flow => "flow",
            Self::PeerMessage => "peer_message",
            Self::AskAnswer => "ask_answer",
            Self::Completion => "completion",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "schedule" => Some(Self::Schedule),
            "external_event" => Some(Self::ExternalEvent),
            "condition" => Some(Self::Condition),
            "idleness" => Some(Self::Idleness),
            "room_post" => Some(Self::RoomPost),
            "flow" => Some(Self::Flow),
            "peer_message" => Some(Self::PeerMessage),
            "ask_answer" => Some(Self::AskAnswer),
            "completion" => Some(Self::Completion),
            _ => None,
        }
    }
}

/// How a wake from the source reaches the agent once policy admits it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrgencyAction {
    Wake,
    Piggyback,
    Silent,
}

impl UrgencyAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Wake => "wake",
            Self::Piggyback => "piggyback",
            Self::Silent => "silent",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "wake" => Some(Self::Wake),
            "piggyback" => Some(Self::Piggyback),
            "silent" => Some(Self::Silent),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeWhenKind {
    Cron,
    Interval,
    Instant,
}

impl WakeWhenKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cron => "cron",
            Self::Interval => "interval",
            Self::Instant => "instant",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "cron" => Some(Self::Cron),
            "interval" => Some(Self::Interval),
            "instant" => Some(Self::Instant),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakePayloadKind {
    WakePrompt,
    MintWork,
}

impl WakePayloadKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WakePrompt => "wake_prompt",
            Self::MintWork => "mint_work",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "wake_prompt" => Some(Self::WakePrompt),
            "mint_work" => Some(Self::MintWork),
            _ => None,
        }
    }
}

/// Who authored a schedule. Agents author one-shots only; cron and recurring
/// schedules stay user-authored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeScheduleCreator {
    User,
    Agent,
}

impl WakeScheduleCreator {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Agent => "agent",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "user" => Some(Self::User),
            "agent" => Some(Self::Agent),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakePolicyStoreError {
    /// scope_key must be empty for global scope and non-empty for every other
    /// scope.
    InvalidScopeKey {
        scope_kind: WakeScopeKind,
    },
    /// A quiet-window time was not `HH:MM`.
    InvalidLocalTime {
        field: &'static str,
    },
    /// Some but not all quiet-window fields were set. The schema CHECK encodes
    /// the same rule; a window never exists without its zone.
    QuietWindowIncomplete,
    InvalidQuietZone {
        zone: String,
    },
    InvalidScheduleZone {
        zone: String,
    },
    NegativeDuration {
        field: &'static str,
    },
    AgentScheduleMustBeOneShot,
    InvalidWhenExpr {
        when_kind: WakeWhenKind,
    },
    InvalidPayloadJson,
    /// Sidekick plan parking requires validated object JSON, a durable author
    /// stamp, and a non-negative creation time.
    InvalidPendingPlan,
    Storage(String),
}

impl fmt::Display for WakePolicyStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidScopeKey { scope_kind } => write!(
                f,
                "scope_key must be empty for scope_kind '{}' and non-empty otherwise",
                scope_kind.as_str()
            ),
            Self::InvalidLocalTime { field } => {
                write!(f, "{field} must be a local wall-clock time in HH:MM form")
            }
            Self::QuietWindowIncomplete => write!(
                f,
                "quiet window fields (start, end, zone) must all be set or all be null"
            ),
            Self::InvalidQuietZone { zone } => {
                write!(
                    f,
                    "quiet_zone {zone:?} is not an IANA zone recognized by this build"
                )
            }
            Self::InvalidScheduleZone { zone } => {
                write!(f, "tz {zone:?} is not an IANA zone recognized by this build")
            }
            Self::NegativeDuration { field } => write!(f, "{field} must be zero or positive"),
            Self::AgentScheduleMustBeOneShot => {
                write!(f, "agent-authored schedules must be one-shot")
            }
            Self::InvalidWhenExpr { when_kind } => write!(
                f,
                "when_expr does not match when_kind '{}'",
                when_kind.as_str()
            ),
            Self::InvalidPayloadJson => write!(f, "payload_json must be a JSON object"),
            Self::InvalidPendingPlan => write!(
                f,
                "pending wake plan requires object JSON, a non-empty author, and a non-negative creation time"
            ),
            Self::Storage(message) => write!(f, "wake policy storage: {message}"),
        }
    }
}

impl std::error::Error for WakePolicyStoreError {}

fn storage_error(error: impl fmt::Display) -> WakePolicyStoreError {
    WakePolicyStoreError::Storage(error.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakePolicyRow {
    pub policy_id: String,
    pub scope_kind: WakeScopeKind,
    pub scope_key: String,
    pub source_kind: WakeSourceKind,
    pub source_key: String,
    /// NULL policy fields mean "inherit from the next broader scope".
    pub urgency_action: Option<UrgencyAction>,
    pub min_interval_ms: Option<i64>,
    pub coalesce_window_ms: Option<i64>,
    pub debounce_ms: Option<i64>,
    pub debounce_cap_ms: Option<i64>,
    pub quiet_start_local: Option<String>,
    pub quiet_end_local: Option<String>,
    pub quiet_zone: Option<String>,
    /// NULL inherits a broader scope. Delivery defaults absence at every scope
    /// to false, so quiet-window piercing stays opt-in without making this one
    /// policy field impossible to inherit.
    pub break_through: Option<bool>,
    pub created_by: String,
    pub created_at: i64,
    pub updated_at: i64,
}
prefrontal_core::held_bytes!(WakePolicyRow {
    policy_id,
    scope_key,
    source_key,
    quiet_start_local,
    quiet_end_local,
    quiet_zone,
    created_by
});

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeScheduleRow {
    pub schedule_id: String,
    pub tz: Option<String>,
    pub scope_kind: WakeScopeKind,
    pub scope_key: String,
    pub when_kind: WakeWhenKind,
    pub when_expr: String,
    pub condition_ref: Option<String>,
    pub payload_kind: WakePayloadKind,
    pub payload_json: String,
    pub mint_work_allowed: bool,
    pub created_by_kind: WakeScheduleCreator,
    pub one_shot: bool,
    pub in_flight_slot: Option<String>,
    pub next_fire_at: Option<i64>,
    pub last_fired_at: Option<i64>,
    pub failed_at: Option<i64>,
    pub created_by: String,
    pub created_at: i64,
    pub updated_at: i64,
}

impl WakeScheduleRow {
    /// A legacy session author isn't a durable identity for a non-agent scope.
    pub fn target_agent_id(&self) -> Option<&str> {
        if self.scope_kind == WakeScopeKind::Agent {
            Some(&self.scope_key)
        } else {
            self.created_by
                .strip_prefix("agent:")
                .filter(|id| !id.is_empty())
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpsertWakePolicyInput {
    pub scope_kind: WakeScopeKind,
    pub scope_key: String,
    pub source_kind: WakeSourceKind,
    pub source_key: String,
    pub urgency_action: Option<UrgencyAction>,
    pub min_interval_ms: Option<i64>,
    pub coalesce_window_ms: Option<i64>,
    pub debounce_ms: Option<i64>,
    pub debounce_cap_ms: Option<i64>,
    pub quiet_start_local: Option<String>,
    pub quiet_end_local: Option<String>,
    pub quiet_zone: Option<String>,
    pub break_through: Option<bool>,
    pub created_by: String,
    pub now: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WakePolicyFilter {
    pub scope_kind: Option<WakeScopeKind>,
    pub scope_key: Option<String>,
    pub source_kind: Option<WakeSourceKind>,
    pub source_key: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateWakeScheduleInput {
    pub tz: Option<String>,
    pub scope_kind: WakeScopeKind,
    pub scope_key: String,
    pub when_kind: WakeWhenKind,
    pub when_expr: String,
    pub condition_ref: Option<String>,
    pub payload_kind: WakePayloadKind,
    pub payload_json: String,
    pub mint_work_allowed: bool,
    pub created_by_kind: WakeScheduleCreator,
    pub one_shot: bool,
    pub created_by: String,
    pub now: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WakeScheduleFilter {
    pub scope_kind: Option<WakeScopeKind>,
    pub scope_key: Option<String>,
    pub created_by_kind: Option<WakeScheduleCreator>,
}

/// Everything one `wake.create` commit writes, in one transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitWakePlanInput {
    pub policy: UpsertWakePolicyInput,
    pub schedule: Option<CreateWakeScheduleInput>,
}

/// The rows one plan commit produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedWakePlan {
    pub policy: WakePolicyRow,
    pub schedule: Option<WakeScheduleRow>,
}

/// A validated wake-author plan waiting for its author's explicit sidekick
/// commit. Committed rows remain as the idempotency receipt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingWakePlanRow {
    pub plan_id: String,
    pub plan_json: String,
    pub created_by: String,
    pub created_at: i64,
    pub expires_at: i64,
    pub committed_at: Option<i64>,
    pub committed_policy_id: Option<String>,
    pub committed_schedule_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParkWakePlanInput {
    pub plan_json: String,
    pub created_by: String,
    pub now: i64,
}

/// Inputs prepared by the same wake.create rules used by the direct wire op.
/// The parked plan identity and bytes are rechecked inside the commit
/// transaction before any policy or schedule row is written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitParkedWakePlanInput {
    pub plan_id: String,
    pub plan_json: String,
    pub created_by: String,
    pub now: i64,
    pub commit: CommitWakePlanInput,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitParkedWakePlanOutcome {
    Committed(CommittedWakePlan),
    AlreadyCommitted {
        policy_id: String,
        schedule_id: Option<String>,
        committed_at: i64,
    },
    UnknownPlan,
    Expired {
        expires_at: i64,
    },
    AuthorMismatch,
    PlanMismatch,
}

// ── validation ──────────────────────────────────────────────────────────────

pub(crate) fn validate_scope_stamp(
    scope_kind: WakeScopeKind,
    scope_key: &str,
) -> Result<(), WakePolicyStoreError> {
    let global = scope_kind == WakeScopeKind::Global;
    if global == scope_key.is_empty() {
        Ok(())
    } else {
        Err(WakePolicyStoreError::InvalidScopeKey { scope_kind })
    }
}

/// `HH:MM` wall-clock form, validated by hand so the store stays free of a
/// time crate. Ranges matter (25:00 is not a wall-clock time), digits only.
pub(crate) fn validate_local_time(
    field: &'static str,
    raw: &str,
) -> Result<(), WakePolicyStoreError> {
    let bytes = raw.as_bytes();
    let valid = bytes.len() == 5
        && bytes[0].is_ascii_digit()
        && bytes[1].is_ascii_digit()
        && bytes[2] == b':'
        && bytes[3].is_ascii_digit()
        && bytes[4].is_ascii_digit()
        && raw[..2].parse::<u32>().is_ok_and(|hours| hours < 24)
        && raw[3..].parse::<u32>().is_ok_and(|minutes| minutes < 60);
    if valid {
        Ok(())
    } else {
        Err(WakePolicyStoreError::InvalidLocalTime { field })
    }
}

/// Parse a named zone with the same IANA database used to validate quiet
/// windows and schedule writes, so evaluation and persistence agree.
pub fn parse_named_zone(raw: &str) -> Result<Tz, ()> {
    raw.parse::<Tz>().map_err(|_| ())
}

pub(crate) fn validate_quiet_zone(raw: &str) -> Result<(), WakePolicyStoreError> {
    parse_named_zone(raw)
        .map(|_| ())
        .map_err(|_| WakePolicyStoreError::InvalidQuietZone {
            zone: raw.to_owned(),
        })
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct QuietWindowValidationProbe {
    pub rows_examined: usize,
    pub invalid_rows: usize,
    pub incomplete_windows: usize,
    pub invalid_local_times: usize,
    pub invalid_zones: usize,
}

/// Inspect rows that predate store-boundary validation. The migration installs
/// the view, and startup reports aggregate evidence without rewriting policy.
pub(crate) fn probe_invalid_quiet_windows(
    conn: &Connection,
) -> rusqlite::Result<QuietWindowValidationProbe> {
    let mut statement = conn.prepare(
        "SELECT quiet_start_local, quiet_end_local, quiet_zone
         FROM wake_policy_quiet_window_validation_probe",
    )?;
    let rows = statement.query_map([], |row| {
        Ok((
            row.get::<_, Option<String>>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<String>>(2)?,
        ))
    })?;
    let mut report = QuietWindowValidationProbe::default();
    for row in rows {
        let (start, end, zone) = row?;
        report.rows_examined += 1;
        let complete = start.is_some() && end.is_some() && zone.is_some();
        let mut invalid = false;
        if !complete {
            report.incomplete_windows += 1;
            invalid = true;
        }
        for (field, value) in [
            ("quiet_start_local", start.as_deref()),
            ("quiet_end_local", end.as_deref()),
        ] {
            if value.is_some_and(|raw| validate_local_time(field, raw).is_err()) {
                report.invalid_local_times += 1;
                invalid = true;
            }
        }
        if zone
            .as_deref()
            .is_some_and(|raw| validate_quiet_zone(raw).is_err())
        {
            report.invalid_zones += 1;
            invalid = true;
        }
        if invalid {
            report.invalid_rows += 1;
        }
    }
    Ok(report)
}

pub(crate) fn quiet_window_validation_probe_warning(
    report: &QuietWindowValidationProbe,
) -> Option<String> {
    (report.invalid_rows > 0).then(|| {
        format!(
            "wake policy quiet-window validation probe found invalid legacy rows: rows_examined={} invalid_rows={} incomplete_windows={} invalid_local_times={} invalid_zones={}; rows were retained",
            report.rows_examined,
            report.invalid_rows,
            report.incomplete_windows,
            report.invalid_local_times,
            report.invalid_zones,
        )
    })
}

pub(crate) fn validate_when_expr(
    when_kind: WakeWhenKind,
    when_expr: &str,
) -> Result<(), WakePolicyStoreError> {
    let invalid = || WakePolicyStoreError::InvalidWhenExpr { when_kind };
    match when_kind {
        // Full cron evaluation belongs to the wake composer; the store only
        // refuses an empty expression.
        WakeWhenKind::Cron => {
            if when_expr.trim().is_empty() {
                return Err(invalid());
            }
        }
        WakeWhenKind::Interval => {
            if when_expr.parse::<u64>().map_or(true, |ms| ms == 0) {
                return Err(invalid());
            }
        }
        WakeWhenKind::Instant => {
            if !is_iso_instant(when_expr) {
                return Err(invalid());
            }
        }
    }
    Ok(())
}

/// Minimal ISO-8601 instant shape check: `YYYY-MM-DDTHH:MM:SS` with an
/// optional fractional part and either `Z` or a numeric offset. Field ranges
/// are checked; calendar validity (days per month) is left to the composer's
/// fire-time evaluation.
fn is_iso_instant(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.len() < 20 {
        return false;
    }
    let digits = |range: std::ops::Range<usize>| -> Option<u32> {
        bytes
            .get(range.clone())
            .filter(|slice| slice.iter().all(u8::is_ascii_digit))
            .and_then(|slice| std::str::from_utf8(slice).ok())
            .and_then(|text| text.parse().ok())
    };
    let year_ok = digits(0..4).is_some();
    let month = digits(5..7).unwrap_or(0);
    let day = digits(8..10).unwrap_or(0);
    let hour = digits(11..13).unwrap_or(0);
    let minute = digits(14..16).unwrap_or(0);
    let second = digits(17..19).unwrap_or(0);
    if !(year_ok
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes[10] == b'T'
        && bytes[13] == b':'
        && bytes[16] == b':'
        && (1..=12).contains(&month)
        && (1..=31).contains(&day)
        && hour < 24
        && minute < 60
        && second <= 60)
    {
        return false;
    }
    // Suffix: optional `.fff...` then `Z` or `±HH:MM`.
    let mut index = 19;
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let start = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if index == start {
            return false;
        }
    }
    match bytes.get(index) {
        Some(b'Z') => index + 1 == bytes.len(),
        Some(b'+') | Some(b'-') => {
            let offset = digits(index + 1..index + 3).unwrap_or(99);
            let offset_minutes = digits(index + 4..index + 6).unwrap_or(99);
            bytes.get(index + 3) == Some(&b':')
                && offset < 24
                && offset_minutes < 60
                && index + 6 == bytes.len()
        }
        _ => false,
    }
}

fn validate_policy_input(input: &UpsertWakePolicyInput) -> Result<(), WakePolicyStoreError> {
    validate_scope_stamp(input.scope_kind, &input.scope_key)?;
    let quiet_fields = [
        input.quiet_start_local.is_some(),
        input.quiet_end_local.is_some(),
        input.quiet_zone.is_some(),
    ];
    let set_count = quiet_fields.iter().filter(|set| **set).count();
    match set_count {
        0 => {}
        3 => {
            validate_local_time(
                "quiet_start_local",
                input.quiet_start_local.as_deref().unwrap_or_default(),
            )?;
            validate_local_time(
                "quiet_end_local",
                input.quiet_end_local.as_deref().unwrap_or_default(),
            )?;
            validate_quiet_zone(input.quiet_zone.as_deref().unwrap_or_default())?;
        }
        _ => return Err(WakePolicyStoreError::QuietWindowIncomplete),
    }
    if input.min_interval_ms.is_some_and(|value| value < 0) {
        return Err(WakePolicyStoreError::NegativeDuration {
            field: "min_interval_ms",
        });
    }
    if input.coalesce_window_ms.is_some_and(|value| value < 0) {
        return Err(WakePolicyStoreError::NegativeDuration {
            field: "coalesce_window_ms",
        });
    }
    if input.debounce_ms.is_some_and(|value| value < 0) {
        return Err(WakePolicyStoreError::NegativeDuration {
            field: "debounce_ms",
        });
    }
    if input.debounce_cap_ms.is_some_and(|value| value < 0) {
        return Err(WakePolicyStoreError::NegativeDuration {
            field: "debounce_cap_ms",
        });
    }
    Ok(())
}

fn validate_schedule_input(input: &CreateWakeScheduleInput) -> Result<(), WakePolicyStoreError> {
    validate_scope_stamp(input.scope_kind, &input.scope_key)?;
    if input.created_by_kind == WakeScheduleCreator::Agent && !input.one_shot {
        return Err(WakePolicyStoreError::AgentScheduleMustBeOneShot);
    }
    validate_when_expr(input.when_kind, &input.when_expr)?;
    if let Some(zone) = &input.tz {
        parse_named_zone(zone)
            .map_err(|_| WakePolicyStoreError::InvalidScheduleZone { zone: zone.clone() })?;
    }
    let payload: Result<Value, _> = serde_json::from_str(&input.payload_json);
    if payload.map(|value| value.is_object()).unwrap_or(false) {
        Ok(())
    } else {
        Err(WakePolicyStoreError::InvalidPayloadJson)
    }
}

// ── id minting ──────────────────────────────────────────────────────────────

/// Mint `wp_`/`ws_` ids with 16 hex chars from SQLite's randomblob.
fn mint_wake_id(conn: &Connection, prefix: &str) -> rusqlite::Result<String> {
    let hex: String = conn.query_row("SELECT lower(hex(randomblob(8)))", [], |row| row.get(0))?;
    Ok(format!("{prefix}_{hex}"))
}

// ── row decoding ────────────────────────────────────────────────────────────

fn parse_enum<T>(
    raw: String,
    what: &'static str,
    parse: impl Fn(&str) -> Option<T>,
) -> Result<T, rusqlite::Error> {
    parse(&raw).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Text,
            Box::new(WakePolicyStoreError::Storage(format!(
                "stored {what} '{raw}' is unknown"
            ))),
        )
    })
}

const POLICY_COLUMNS: &str = "policy_id, scope_kind, scope_key, source_kind, source_key,
    urgency_action, min_interval_ms, coalesce_window_ms, debounce_ms, debounce_cap_ms,
    quiet_start_local, quiet_end_local, quiet_zone,
    break_through, created_by, created_at, updated_at";

fn read_policy_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WakePolicyRow> {
    let scope_kind = parse_enum(
        row.get::<_, String>("scope_kind")?,
        "scope_kind",
        WakeScopeKind::parse,
    )?;
    let source_kind = parse_enum(
        row.get::<_, String>("source_kind")?,
        "source_kind",
        WakeSourceKind::parse,
    )?;
    let urgency_action = match row.get::<_, Option<String>>("urgency_action")? {
        Some(raw) => Some(parse_enum(raw, "urgency_action", UrgencyAction::parse)?),
        None => None,
    };
    Ok(WakePolicyRow {
        policy_id: row.get("policy_id")?,
        scope_kind,
        scope_key: row.get("scope_key")?,
        source_kind,
        source_key: row.get("source_key")?,
        urgency_action,
        min_interval_ms: row.get("min_interval_ms")?,
        coalesce_window_ms: row.get("coalesce_window_ms")?,
        debounce_ms: row.get("debounce_ms")?,
        debounce_cap_ms: row.get("debounce_cap_ms")?,
        quiet_start_local: row.get("quiet_start_local")?,
        quiet_end_local: row.get("quiet_end_local")?,
        quiet_zone: row.get("quiet_zone")?,
        break_through: row
            .get::<_, Option<i64>>("break_through")?
            .map(|value| value != 0),
        created_by: row.get("created_by")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

const SCHEDULE_COLUMNS: &str = "schedule_id, tz, scope_kind, scope_key, when_kind, when_expr,
    condition_ref, payload_kind, payload_json, mint_work_allowed, created_by_kind, one_shot,
    in_flight_slot, next_fire_at, last_fired_at, failed_at, created_by, created_at, updated_at";

const NEXT_WAKE_SCHEDULE_SQL: &str = "SELECT MIN(next_fire_at) FROM wake_schedule
    INDEXED BY idx_wake_schedule_next_fire WHERE next_fire_at > ?1";

const WAKE_SCHEDULE_PASS_SQL: &str =
    "SELECT * FROM wake_schedule INDEXED BY idx_wake_schedule_next_fire
    WHERE next_fire_at <= ?1
    UNION ALL
    SELECT * FROM wake_schedule INDEXED BY idx_wake_schedule_unarmed
    WHERE next_fire_at IS NULL AND last_fired_at IS NULL AND failed_at IS NULL
    ORDER BY created_at, schedule_id";

fn read_schedule_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WakeScheduleRow> {
    let scope_kind = parse_enum(
        row.get::<_, String>("scope_kind")?,
        "scope_kind",
        WakeScopeKind::parse,
    )?;
    let when_kind = parse_enum(
        row.get::<_, String>("when_kind")?,
        "when_kind",
        WakeWhenKind::parse,
    )?;
    let payload_kind = parse_enum(
        row.get::<_, String>("payload_kind")?,
        "payload_kind",
        WakePayloadKind::parse,
    )?;
    let created_by_kind = parse_enum(
        row.get::<_, String>("created_by_kind")?,
        "created_by_kind",
        WakeScheduleCreator::parse,
    )?;
    Ok(WakeScheduleRow {
        schedule_id: row.get("schedule_id")?,
        tz: row.get("tz")?,
        scope_kind,
        scope_key: row.get("scope_key")?,
        when_kind,
        when_expr: row.get("when_expr")?,
        condition_ref: row.get("condition_ref")?,
        payload_kind,
        payload_json: row.get("payload_json")?,
        mint_work_allowed: row.get::<_, i64>("mint_work_allowed")? != 0,
        created_by_kind,
        one_shot: row.get::<_, i64>("one_shot")? != 0,
        in_flight_slot: row.get("in_flight_slot")?,
        next_fire_at: row.get("next_fire_at")?,
        last_fired_at: row.get("last_fired_at")?,
        failed_at: row.get("failed_at")?,
        created_by: row.get("created_by")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

// ── store methods ───────────────────────────────────────────────────────────

/// The policy upsert on one connection, so a plan commit can run it inside the
/// same transaction as the schedule and pending-registration inserts.
fn upsert_wake_policy_conn(
    conn: &Connection,
    input: &UpsertWakePolicyInput,
) -> rusqlite::Result<WakePolicyRow> {
    if input.scope_kind == WakeScopeKind::Agent {
        crate::agent_move::refuse_released(conn, &input.scope_key)?;
    }
    let policy_id = mint_wake_id(conn, "wp")?;
    conn.execute(
        "INSERT INTO wake_policy (
            policy_id, scope_kind, scope_key, source_kind, source_key,
            urgency_action, min_interval_ms, coalesce_window_ms,
            debounce_ms, debounce_cap_ms,
            quiet_start_local, quiet_end_local, quiet_zone,
            break_through, created_by, created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?16)
         ON CONFLICT(scope_kind, scope_key, source_kind, source_key) DO UPDATE SET
            urgency_action = excluded.urgency_action,
            min_interval_ms = excluded.min_interval_ms,
            coalesce_window_ms = excluded.coalesce_window_ms,
            debounce_ms = excluded.debounce_ms,
            debounce_cap_ms = excluded.debounce_cap_ms,
            quiet_start_local = excluded.quiet_start_local,
            quiet_end_local = excluded.quiet_end_local,
            quiet_zone = excluded.quiet_zone,
            break_through = excluded.break_through,
            updated_at = excluded.updated_at",
        params![
            policy_id,
            input.scope_kind.as_str(),
            input.scope_key,
            input.source_kind.as_str(),
            input.source_key,
            input.urgency_action.map(UrgencyAction::as_str),
            input.min_interval_ms,
            input.coalesce_window_ms,
            input.debounce_ms,
            input.debounce_cap_ms,
            input.quiet_start_local,
            input.quiet_end_local,
            input.quiet_zone,
            input.break_through.map(i64::from),
            input.created_by,
            input.now,
        ],
    )?;
    conn.query_row(
        &format!(
            "SELECT {POLICY_COLUMNS} FROM wake_policy
             WHERE scope_kind = ?1 AND scope_key = ?2
               AND source_kind = ?3 AND source_key = ?4"
        ),
        params![
            input.scope_kind.as_str(),
            input.scope_key,
            input.source_kind.as_str(),
            input.source_key,
        ],
        read_policy_row,
    )
}

/// The schedule insert on one connection, for the same reason.
fn create_wake_schedule_conn(
    conn: &Connection,
    input: &CreateWakeScheduleInput,
) -> rusqlite::Result<WakeScheduleRow> {
    if input.scope_kind == WakeScopeKind::Agent {
        crate::agent_move::refuse_released(conn, &input.scope_key)?;
    }
    let schedule_id = mint_wake_id(conn, "ws")?;
    conn.execute(
        "INSERT INTO wake_schedule (
            schedule_id, scope_kind, scope_key, when_kind, when_expr,
            condition_ref, payload_kind, payload_json, mint_work_allowed,
            created_by_kind, one_shot, created_by, created_at, updated_at, tz
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?13, ?14)",
        params![
            schedule_id,
            input.scope_kind.as_str(),
            input.scope_key,
            input.when_kind.as_str(),
            input.when_expr,
            input.condition_ref,
            input.payload_kind.as_str(),
            input.payload_json,
            i64::from(input.mint_work_allowed),
            input.created_by_kind.as_str(),
            i64::from(input.one_shot),
            input.created_by,
            input.now,
            input.tz,
        ],
    )?;
    conn.query_row(
        &format!("SELECT {SCHEDULE_COLUMNS} FROM wake_schedule WHERE schedule_id = ?1"),
        params![schedule_id],
        read_schedule_row,
    )
}

const PENDING_PLAN_COLUMNS: &str = "plan_id, plan_json, created_by, created_at, expires_at,
    committed_at, committed_policy_id, committed_schedule_id";

fn read_pending_plan_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<PendingWakePlanRow> {
    Ok(PendingWakePlanRow {
        plan_id: row.get("plan_id")?,
        plan_json: row.get("plan_json")?,
        created_by: row.get("created_by")?,
        created_at: row.get("created_at")?,
        expires_at: row.get("expires_at")?,
        committed_at: row.get("committed_at")?,
        committed_policy_id: row.get("committed_policy_id")?,
        committed_schedule_id: row.get("committed_schedule_id")?,
    })
}

fn validate_commit_wake_plan_input(
    input: &CommitWakePlanInput,
) -> Result<(), WakePolicyStoreError> {
    validate_policy_input(&input.policy)?;
    if let Some(schedule) = &input.schedule {
        validate_schedule_input(schedule)?;
    }
    Ok(())
}

/// Shared transaction body for direct wake.create and sidekick's parked-plan
/// commit. Keeping one body prevents the confirm leg from drifting from the
/// public commit operation's policy and schedule semantics.
fn commit_wake_plan_conn(
    conn: &Connection,
    input: &CommitWakePlanInput,
) -> rusqlite::Result<CommittedWakePlan> {
    let policy = upsert_wake_policy_conn(conn, &input.policy)?;
    bump_policy_revision_conn(conn)?;
    let schedule = match &input.schedule {
        Some(schedule_input) => Some(create_wake_schedule_conn(conn, schedule_input)?),
        None => None,
    };
    Ok(CommittedWakePlan { policy, schedule })
}

impl AlfonsoCoreStore {
    /// Insert or replace the policy row for one (scope, source) coordinate.
    /// The conflict update replaces every policy field wholesale: NULL is a
    /// load-bearing value ("inherit from a broader scope"), so a field-merge
    /// upsert could never reset a field back to inheritance. The original
    /// author and creation time survive re-authoring.
    #[cfg(any(test, feature = "test-support"))]
    pub fn upsert_wake_policy(
        &self,
        input: &UpsertWakePolicyInput,
    ) -> Result<WakePolicyRow, WakePolicyStoreError> {
        validate_policy_input(input)?;
        self.with_conn(|conn| {
            let transaction = conn.unchecked_transaction()?;
            let row = upsert_wake_policy_conn(&transaction, input)?;
            bump_policy_revision_conn(&transaction)?;
            transaction.commit()?;
            Ok(row)
        })
        .map_err(storage_error)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn get_wake_policy(
        &self,
        policy_id: &str,
    ) -> Result<Option<WakePolicyRow>, WakePolicyStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                &format!("SELECT {POLICY_COLUMNS} FROM wake_policy WHERE policy_id = ?1"),
                params![policy_id],
                read_policy_row,
            )
            .optional()
        })
        .map_err(storage_error)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn list_wake_policies(
        &self,
        filter: &WakePolicyFilter,
    ) -> Result<Vec<WakePolicyRow>, WakePolicyStoreError> {
        self.with_conn(|conn| {
            let mut clauses: Vec<&str> = Vec::new();
            let mut values: Vec<String> = Vec::new();
            if let Some(scope_kind) = filter.scope_kind {
                clauses.push("scope_kind = ?");
                values.push(scope_kind.as_str().to_owned());
            }
            if let Some(scope_key) = &filter.scope_key {
                clauses.push("scope_key = ?");
                values.push(scope_key.clone());
            }
            if let Some(source_kind) = filter.source_kind {
                clauses.push("source_kind = ?");
                values.push(source_kind.as_str().to_owned());
            }
            if let Some(source_key) = &filter.source_key {
                clauses.push("source_key = ?");
                values.push(source_key.clone());
            }
            let where_sql = if clauses.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", clauses.join(" AND "))
            };
            let mut statement = conn.prepare(&format!(
                "SELECT {POLICY_COLUMNS} FROM wake_policy{where_sql}
                 ORDER BY scope_kind, scope_key, source_kind, source_key"
            ))?;
            let rows = statement
                .query_map(rusqlite::params_from_iter(values), read_policy_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(storage_error)
    }

    /// Rows that can participate in resolving one source: the source-kind
    /// default rows (empty key) plus the rows keyed to the given instance.
    pub fn wake_policy_rows_for_source(
        &self,
        source_kind: WakeSourceKind,
        source_key: &str,
    ) -> Result<Vec<WakePolicyRow>, WakePolicyStoreError> {
        if let Some(rows) = crate::inbox::read_cache::policies(self, source_kind, source_key) {
            return Ok(rows);
        }
        let revision = self.change_feed().current_seq();
        let _timer = crate::inbox::read_metrics::ReadTimer::new(
            &crate::inbox::InboxTarget::Head(source_key.to_owned()),
            "wake_policy_rows",
        );
        let rows = self
            .with_read(|conn| {
                let mut statement = conn.prepare(&format!(
                    "SELECT {POLICY_COLUMNS} FROM wake_policy
                 WHERE source_kind = ?1 AND (source_key = '' OR source_key = ?2)
                 ORDER BY scope_kind, scope_key, source_key"
                ))?;
                let rows = statement
                    .query_map(params![source_kind.as_str(), source_key], read_policy_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .map_err(storage_error)?;
        crate::inbox::read_cache::remember_policies(self, source_kind, source_key, &rows, revision);
        Ok(rows)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn create_wake_schedule(
        &self,
        input: &CreateWakeScheduleInput,
    ) -> Result<WakeScheduleRow, WakePolicyStoreError> {
        validate_schedule_input(input)?;
        self.with_conn(|conn| create_wake_schedule_conn(conn, input))
            .map_err(storage_error)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn get_wake_schedule(
        &self,
        schedule_id: &str,
    ) -> Result<Option<WakeScheduleRow>, WakePolicyStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                &format!("SELECT {SCHEDULE_COLUMNS} FROM wake_schedule WHERE schedule_id = ?1"),
                params![schedule_id],
                read_schedule_row,
            )
            .optional()
        })
        .map_err(storage_error)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn list_wake_schedules(
        &self,
        filter: &WakeScheduleFilter,
    ) -> Result<Vec<WakeScheduleRow>, WakePolicyStoreError> {
        self.with_conn(|conn| {
            let mut clauses: Vec<&str> = Vec::new();
            let mut values: Vec<String> = Vec::new();
            if let Some(scope_kind) = filter.scope_kind {
                clauses.push("scope_kind = ?");
                values.push(scope_kind.as_str().to_owned());
            }
            if let Some(scope_key) = &filter.scope_key {
                clauses.push("scope_key = ?");
                values.push(scope_key.clone());
            }
            if let Some(created_by_kind) = filter.created_by_kind {
                clauses.push("created_by_kind = ?");
                values.push(created_by_kind.as_str().to_owned());
            }
            let where_sql = if clauses.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", clauses.join(" AND "))
            };
            let mut statement = conn.prepare(&format!(
                "SELECT {SCHEDULE_COLUMNS} FROM wake_schedule{where_sql}
                 ORDER BY created_at, schedule_id"
            ))?;
            let rows = statement
                .query_map(rusqlite::params_from_iter(values), read_schedule_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(storage_error)
    }

    /// Read payloads only for schedules ready to fire or not yet armed, and
    /// return the earliest future deadline from the same snapshot.
    pub fn wake_schedule_pass_inputs(
        &self,
        now: i64,
    ) -> Result<(Vec<WakeScheduleRow>, Option<i64>), WakePolicyStoreError> {
        self.with_read(|conn| {
            let rows = conn
                .prepare_cached(WAKE_SCHEDULE_PASS_SQL)?
                .query_map([now], read_schedule_row)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let next = conn
                .prepare_cached(NEXT_WAKE_SCHEDULE_SQL)?
                .query_row([now], |row| row.get(0))?;
            Ok((rows, next))
        })
        .map_err(storage_error)
    }

    /// Commit one wake plan: the policy row, optionally the schedule row, and
    /// optionally the parked registration intent, all in ONE transaction. A
    /// failure anywhere rolls everything back, so a plan never commits half:
    /// a schedule with no policy row, or a parked registration pointing at a
    /// policy that does not exist.
    pub fn commit_wake_plan(
        &self,
        input: &CommitWakePlanInput,
    ) -> Result<CommittedWakePlan, WakePolicyStoreError> {
        validate_commit_wake_plan_input(input)?;
        self.with_conn(|conn| {
            let transaction = conn.unchecked_transaction()?;
            let committed = commit_wake_plan_conn(&transaction, input)?;
            transaction.commit()?;
            Ok(committed)
        })
        .map_err(storage_error)
    }

    /// Park one validated author-lane plan for explicit confirmation. The
    /// caller supplies canonical plan JSON so the later commit can compare the
    /// exact inspected bytes inside its transaction.
    pub fn park_wake_plan(
        &self,
        input: &ParkWakePlanInput,
    ) -> Result<PendingWakePlanRow, WakePolicyStoreError> {
        let plan_is_object = serde_json::from_str::<Value>(&input.plan_json)
            .map(|value| value.is_object())
            .unwrap_or(false);
        let expires_at = input.now.checked_add(WAKE_PLAN_TTL_MS);
        if !plan_is_object || input.created_by.is_empty() || input.now < 0 || expires_at.is_none() {
            return Err(WakePolicyStoreError::InvalidPendingPlan);
        }
        let expires_at = expires_at.unwrap_or(input.now);
        self.with_conn(|conn| {
            let plan_id = mint_wake_id(conn, "wp")?;
            conn.execute(
                "INSERT INTO wake_pending_plan
                 (plan_id, plan_json, created_by, created_at, expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    plan_id,
                    input.plan_json,
                    input.created_by,
                    input.now,
                    expires_at,
                ],
            )?;
            conn.query_row(
                &format!("SELECT {PENDING_PLAN_COLUMNS} FROM wake_pending_plan WHERE plan_id = ?1"),
                params![plan_id],
                read_pending_plan_row,
            )
        })
        .map_err(storage_error)
    }

    /// Confirm one parked plan exactly once. The receipt update and every
    /// wake.create row share the transaction, so retries after success can only
    /// return the existing identifiers; they cannot duplicate a schedule.
    pub fn commit_parked_wake_plan(
        &self,
        input: &CommitParkedWakePlanInput,
    ) -> Result<CommitParkedWakePlanOutcome, WakePolicyStoreError> {
        validate_commit_wake_plan_input(&input.commit)?;
        self.with_conn(|conn| {
            let transaction = conn.unchecked_transaction()?;
            let row = transaction
                .query_row(
                    &format!(
                        "SELECT {PENDING_PLAN_COLUMNS} FROM wake_pending_plan WHERE plan_id = ?1"
                    ),
                    params![input.plan_id],
                    read_pending_plan_row,
                )
                .optional()?;
            let Some(row) = row else {
                transaction.commit()?;
                return Ok(CommitParkedWakePlanOutcome::UnknownPlan);
            };
            if row.created_by != input.created_by {
                transaction.commit()?;
                return Ok(CommitParkedWakePlanOutcome::AuthorMismatch);
            }
            if let (Some(committed_at), Some(policy_id)) =
                (row.committed_at, row.committed_policy_id)
            {
                transaction.commit()?;
                return Ok(CommitParkedWakePlanOutcome::AlreadyCommitted {
                    policy_id,
                    schedule_id: row.committed_schedule_id,
                    committed_at,
                });
            }
            if input.now >= row.expires_at {
                transaction.commit()?;
                return Ok(CommitParkedWakePlanOutcome::Expired {
                    expires_at: row.expires_at,
                });
            }
            if row.plan_json != input.plan_json {
                transaction.commit()?;
                return Ok(CommitParkedWakePlanOutcome::PlanMismatch);
            }

            let committed = commit_wake_plan_conn(&transaction, &input.commit)?;
            transaction.execute(
                "UPDATE wake_pending_plan
                 SET committed_at = ?2,
                     committed_policy_id = ?3,
                     committed_schedule_id = ?4
                 WHERE plan_id = ?1 AND committed_at IS NULL",
                params![
                    input.plan_id,
                    input.now,
                    committed.policy.policy_id,
                    committed
                        .schedule
                        .as_ref()
                        .map(|row| row.schedule_id.clone()),
                ],
            )?;
            transaction.commit()?;
            Ok(CommitParkedWakePlanOutcome::Committed(committed))
        })
        .map_err(storage_error)
    }

    /// Arm a schedule that has never fired and has no owed occurrence yet.
    /// The `last_fired_at IS NULL` fence is what distinguishes a fresh row
    /// from a retired one-shot, since both intentionally carry NULL in
    /// `next_fire_at`.
    pub fn arm_wake_schedule(
        &self,
        schedule_id: &str,
        next_fire_at_ms: i64,
        now_ms: i64,
    ) -> Result<bool, WakePolicyStoreError> {
        if next_fire_at_ms < 0 || now_ms < 0 {
            return Err(WakePolicyStoreError::Storage(
                "schedule arm timestamps must be non-negative".to_string(),
            ));
        }
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE wake_schedule
                 SET next_fire_at = ?2, updated_at = ?3
                 WHERE schedule_id = ?1
                   AND next_fire_at IS NULL
                   AND last_fired_at IS NULL
                   AND failed_at IS NULL",
                params![schedule_id, next_fire_at_ms, now_ms],
            )
        })
        .map(|changed| changed == 1)
        .map_err(storage_error)
    }

    /// Retire the observed schedule without recording a fire that never happened.
    pub fn fail_wake_schedule(
        &self,
        row: &WakeScheduleRow,
        now: i64,
    ) -> Result<bool, WakePolicyStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE wake_schedule SET failed_at = ?2, next_fire_at = NULL, updated_at = ?2
                 WHERE schedule_id = ?1 AND failed_at IS NULL
                   AND next_fire_at IS ?3 AND last_fired_at IS ?4",
                params![row.schedule_id, now, row.next_fire_at, row.last_fired_at],
            )
        })
        .map(|changed| changed == 1)
        .map_err(storage_error)
    }

    /// End an observed schedule only if its durable target is still terminal
    /// on the writer. An absent identity may return, so it is not proof.
    pub fn fail_wake_schedule_for_gone_target(
        &self,
        row: &WakeScheduleRow,
        now: i64,
    ) -> Result<bool, WakePolicyStoreError> {
        let Some(agent_id) = row.target_agent_id() else {
            return Ok(false);
        };
        let ended = self
            .with_conn(|conn| {
                let tx = rusqlite::Transaction::new_unchecked(
                    conn,
                    rusqlite::TransactionBehavior::Immediate,
                )?;
                let target: Option<Option<String>> = tx
                    .query_row(
                        "SELECT merged_into_agent_id FROM agent
                   WHERE agent_id=?1 AND terminal_reason IN ('retired','deleted','merged')",
                        [agent_id],
                        |r| r.get(0),
                    )
                    .optional()?;
                let Some(survivor) = target else {
                    return Ok(None);
                };
                let count = tx.execute(
                    "UPDATE wake_schedule SET failed_at=?2,next_fire_at=NULL,updated_at=?2
                  WHERE schedule_id=?1 AND failed_at IS NULL
                    AND next_fire_at IS ?3 AND last_fired_at IS ?4
                    AND scope_kind=?5 AND scope_key=?6 AND created_by=?7",
                    params![
                        row.schedule_id,
                        now,
                        row.next_fire_at,
                        row.last_fired_at,
                        row.scope_kind.as_str(),
                        row.scope_key,
                        row.created_by
                    ],
                )?;
                tx.commit()?;
                Ok(EndedWakeSchedules::new(
                    agent_id,
                    survivor.as_deref(),
                    count,
                ))
            })
            .map_err(storage_error)?;
        if let Some(ended) = ended {
            ended.log();
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Stamp a schedule when one of its registrations fires. `last_fired_at`
    /// only ever advances (a redriven or out-of-order stamp never rewinds the
    /// durable record), and `next_fire_at` carries the next owed evaluation
    /// for recurring sources or is reset to NULL when nothing further is owed.
    /// A schedule that never fires keeps NULL: absence, never fabrication.
    pub fn stamp_wake_schedule_fired(
        &self,
        schedule_id: &str,
        fired_at_ms: i64,
        next_fire_at_ms: Option<i64>,
    ) -> Result<bool, WakePolicyStoreError> {
        if fired_at_ms < 0 || next_fire_at_ms.is_some_and(|value| value < 0) {
            return Err(WakePolicyStoreError::Storage(
                "schedule fire timestamps must be non-negative".to_string(),
            ));
        }
        self.with_conn(|conn| {
            stamp_wake_schedule_fired_conn(conn, schedule_id, fired_at_ms, next_fire_at_ms)
        })
        .map(|changed| changed == 1)
        .map_err(storage_error)
    }
}

pub(crate) struct EndedWakeSchedules {
    agent_id: String,
    survivor: Option<String>,
    count: usize,
}

impl EndedWakeSchedules {
    fn new(agent_id: &str, survivor: Option<&str>, count: usize) -> Option<Self> {
        (count != 0).then(|| Self {
            agent_id: agent_id.to_owned(),
            survivor: survivor.map(str::to_owned),
            count,
        })
    }

    pub(crate) fn log(self) {
        let Self {
            agent_id,
            survivor,
            count,
        } = self;
        match survivor {
            Some(survivor) => {
                tracing::info!(%agent_id, %survivor, count, "the timers of this Fonso ended because it was merged into another one")
            }
            None => {
                tracing::info!(%agent_id, count, "the timers of this Fonso ended because it is gone for good")
            }
        }
    }
}

pub(crate) fn end_wake_schedules_for_agent_conn(
    conn: &Connection,
    agent_id: &str,
    survivor: Option<&str>,
    now: i64,
) -> rusqlite::Result<Option<EndedWakeSchedules>> {
    // A non-agent scope routes to its stamped author. On an agent-scoped
    // schedule, the scope is the target even when another agent authored it.
    let count = conn.execute(
        "UPDATE wake_schedule SET failed_at=?2,next_fire_at=NULL,updated_at=?2
          WHERE failed_at IS NULL AND (next_fire_at IS NOT NULL OR last_fired_at IS NULL)
            AND ((scope_kind='agent' AND scope_key=?1) OR (scope_kind<>'agent' AND created_by=?3))",
        params![agent_id, now, format!("agent:{agent_id}")],
    )?;
    Ok(EndedWakeSchedules::new(agent_id, survivor, count))
}

/// Connection-scoped schedule stamp shared by the public API and the atomic
/// schedule-fire transaction. Keeping one SQL definition prevents the direct
/// stamp and the fire lane from drifting on retirement semantics.
pub(crate) fn stamp_wake_schedule_fired_conn(
    conn: &Connection,
    schedule_id: &str,
    fired_at_ms: i64,
    next_fire_at_ms: Option<i64>,
) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE wake_schedule
         SET last_fired_at = CASE
                 WHEN last_fired_at IS NULL OR last_fired_at < ?2 THEN ?2
                 ELSE last_fired_at
             END,
             next_fire_at = ?3,
             updated_at = ?2
         WHERE schedule_id = ?1",
        params![schedule_id, fired_at_ms, next_fire_at_ms],
    )
}

// ── resolution ──────────────────────────────────────────────────────────────

/// One rung of the resolution ladder, stamped with the scope it covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeStamp {
    pub kind: WakeScopeKind,
    pub key: String,
}

/// One resolved policy field with its wire provenance: the value, the scope
/// that won it, and the discriminator literal shared with the MCP exposure
/// contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveField<T> {
    pub value: Option<T>,
    pub winning_scope: Option<ScopeStamp>,
    pub resolution: &'static str,
}

/// A complete quiet window. The schema refuses partial windows, so a row
/// either contributes the whole window or nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuietWindow {
    pub start_local: String,
    pub end_local: String,
    pub zone: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveWakePolicy {
    pub urgency_action: EffectiveField<UrgencyAction>,
    pub min_interval_ms: EffectiveField<i64>,
    pub coalesce_window_ms: EffectiveField<i64>,
    /// Rolling pending-burst debounce. This is separate from coalescing because
    /// coalescing is anchored once, while this clock resets on every UPDATE.
    pub debounce_ms: EffectiveField<i64>,
    /// Maximum age of the first pending UPDATE before the burst must deliver.
    pub debounce_cap_ms: EffectiveField<i64>,
    pub quiet: EffectiveField<QuietWindow>,
    pub break_through: EffectiveField<bool>,
}

fn find_policy_row<'a>(
    rows: &'a [WakePolicyRow],
    scope: &ScopeStamp,
    source_kind: WakeSourceKind,
    source_key: &str,
) -> Option<&'a WakePolicyRow> {
    rows.iter().find(|row| {
        row.scope_kind == scope.kind
            && row.scope_key == scope.key
            && row.source_kind == source_kind
            && row.source_key == source_key
    })
}

fn first_present<T>(
    ordered: &[&WakePolicyRow],
    mut pick: impl FnMut(&WakePolicyRow) -> Option<T>,
) -> EffectiveField<T> {
    for row in ordered {
        if let Some(value) = pick(row) {
            return EffectiveField {
                value: Some(value),
                winning_scope: Some(ScopeStamp {
                    kind: row.scope_kind,
                    key: row.scope_key.clone(),
                }),
                resolution: RESOLUTION_MOST_SPECIFIC_WINS,
            };
        }
    }
    EffectiveField {
        value: None,
        winning_scope: None,
        resolution: RESOLUTION_MOST_SPECIFIC_WINS,
    }
}

/// Walk a narrow→broad scope chain and resolve each policy field
/// independently. At each scope the `source_key` row outranks the source-kind
/// default row; a NULL field falls through to the next rung. `source_key`
/// empty resolves against default rows only. Rows outside the chain are
/// ignored. Pure: no store access, fully determined by its arguments.
pub fn resolve_effective_policy(
    scope_chain: &[ScopeStamp],
    source_kind: WakeSourceKind,
    source_key: &str,
    rows: &[WakePolicyRow],
) -> EffectiveWakePolicy {
    // Precedence order: chain order (narrow first), keyed row before the
    // default row within each scope. With an empty requested key the keyed
    // and default lookups collapse to the same row, so nothing duplicates.
    let mut ordered: Vec<&WakePolicyRow> = Vec::new();
    for scope in scope_chain {
        if !source_key.is_empty() {
            if let Some(row) = find_policy_row(rows, scope, source_kind, source_key) {
                ordered.push(row);
            }
        }
        if let Some(row) = find_policy_row(rows, scope, source_kind, "") {
            ordered.push(row);
        }
    }

    EffectiveWakePolicy {
        urgency_action: first_present(&ordered, |row| row.urgency_action),
        min_interval_ms: first_present(&ordered, |row| row.min_interval_ms),
        coalesce_window_ms: first_present(&ordered, |row| row.coalesce_window_ms),
        debounce_ms: first_present(&ordered, |row| row.debounce_ms),
        debounce_cap_ms: first_present(&ordered, |row| row.debounce_cap_ms),
        quiet: first_present(&ordered, |row| {
            match (
                row.quiet_start_local.as_deref(),
                row.quiet_end_local.as_deref(),
                row.quiet_zone.as_deref(),
            ) {
                (Some(start), Some(end), Some(zone)) => Some(QuietWindow {
                    start_local: start.to_owned(),
                    end_local: end.to_owned(),
                    zone: zone.to_owned(),
                }),
                // A partial window cannot win the field; the schema CHECK
                // keeps such rows out of the table in the first place.
                _ => None,
            }
        }),
        break_through: first_present(&ordered, |row| row.break_through),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::dev_descriptor;

    static NEXT_DATABASE: AtomicU64 = AtomicU64::new(0);

    fn fresh_store() -> AlfonsoCoreStore {
        let serial = NEXT_DATABASE.fetch_add(1, Ordering::Relaxed);
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let scratch = crate::ScratchDir::new("prefrontal-wake-policy");
        let path = scratch.path().join("store.sqlite");
        crate::open_migrated_for_tests(&dev_descriptor(
            &format!("wake-policy-test-{}-{serial}-{nonce}", std::process::id()),
            path.to_string_lossy().to_string(),
        ))
        .unwrap()
        .with_test_scratch(scratch)
    }

    fn policy_input(
        scope_kind: WakeScopeKind,
        scope_key: &str,
        source_kind: WakeSourceKind,
        source_key: &str,
    ) -> UpsertWakePolicyInput {
        UpsertWakePolicyInput {
            scope_kind,
            scope_key: scope_key.to_owned(),
            source_kind,
            source_key: source_key.to_owned(),
            urgency_action: None,
            min_interval_ms: None,
            coalesce_window_ms: None,
            debounce_ms: None,
            debounce_cap_ms: None,
            quiet_start_local: None,
            quiet_end_local: None,
            quiet_zone: None,
            break_through: None,
            created_by: "user:test".to_owned(),
            now: 1_000,
        }
    }

    fn scope(kind: WakeScopeKind, key: &str) -> ScopeStamp {
        ScopeStamp {
            kind,
            key: key.to_owned(),
        }
    }

    fn ladder_chain() -> Vec<ScopeStamp> {
        vec![
            scope(WakeScopeKind::Agent, "agent-1"),
            scope(WakeScopeKind::Project, "project-1"),
            scope(WakeScopeKind::Workspace, "workspace-1"),
            scope(WakeScopeKind::Global, ""),
        ]
    }

    /// The 4-scope fixture: every rung sets urgency to a distinct value and
    /// leaves min_interval NULL except the global rung. Narrow non-NULL wins;
    /// narrow NULL inherits.
    fn four_scope_fixture() -> Vec<WakePolicyRow> {
        let row =
            |kind: WakeScopeKind, key: &str, urgency: UrgencyAction, min_interval: Option<i64>| {
                WakePolicyRow {
                    policy_id: format!("wp_{}", key.replace('-', "0")),
                    scope_kind: kind,
                    scope_key: key.to_owned(),
                    source_kind: WakeSourceKind::Schedule,
                    source_key: String::new(),
                    urgency_action: Some(urgency),
                    min_interval_ms: min_interval,
                    coalesce_window_ms: None,
                    debounce_ms: None,
                    debounce_cap_ms: None,
                    quiet_start_local: None,
                    quiet_end_local: None,
                    quiet_zone: None,
                    break_through: None,
                    created_by: "user:test".to_owned(),
                    created_at: 1,
                    updated_at: 1,
                }
            };
        vec![
            row(WakeScopeKind::Agent, "agent-1", UrgencyAction::Silent, None),
            row(
                WakeScopeKind::Project,
                "project-1",
                UrgencyAction::Piggyback,
                None,
            ),
            row(
                WakeScopeKind::Workspace,
                "workspace-1",
                UrgencyAction::Wake,
                None,
            ),
            row(
                WakeScopeKind::Global,
                "",
                UrgencyAction::Silent,
                Some(60_000),
            ),
        ]
    }

    #[test]
    fn room_post_seed_allows_an_agent_debounce_override_on_the_existing_ladder() {
        let store = fresh_store();
        let mut agent = policy_input(
            WakeScopeKind::Agent,
            "agent-1",
            WakeSourceKind::RoomPost,
            "",
        );
        agent.debounce_ms = Some(5 * 60 * 1_000);
        store.upsert_wake_policy(&agent).unwrap();

        let rows = store
            .wake_policy_rows_for_source(WakeSourceKind::RoomPost, "")
            .unwrap();
        let resolved =
            resolve_effective_policy(&ladder_chain(), WakeSourceKind::RoomPost, "", &rows);
        assert_eq!(resolved.debounce_ms.value, Some(5 * 60 * 1_000));
        assert_eq!(
            resolved.debounce_ms.winning_scope,
            Some(scope(WakeScopeKind::Agent, "agent-1"))
        );
        assert_eq!(resolved.debounce_cap_ms.value, Some(60 * 60 * 1_000));
        assert_eq!(
            resolved.debounce_cap_ms.winning_scope,
            Some(scope(WakeScopeKind::Global, ""))
        );
        assert_eq!(resolved.min_interval_ms.value, Some(0));
        assert_eq!(resolved.break_through.value, Some(true));
    }

    /// PER-FIELD inheritance: the agent rung sets urgency but leaves
    /// min_interval NULL, so min_interval must be inherited from the global
    /// rung while urgency comes from the agent rung. A whole-row override
    /// (the narrowest row replacing the entire ladder) would resolve
    /// min_interval to NULL and this test reddens.
    #[test]
    fn ladder_narrow_null_field_inherits_broader_value_per_field() {
        let resolved = resolve_effective_policy(
            &ladder_chain(),
            WakeSourceKind::Schedule,
            "",
            &four_scope_fixture(),
        );
        assert_eq!(
            resolved.min_interval_ms.value,
            Some(60_000),
            "a NULL narrow field inherits the broader scope's value"
        );
        assert_eq!(
            resolved.min_interval_ms.winning_scope,
            Some(scope(WakeScopeKind::Global, ""))
        );
        assert_eq!(
            resolved.urgency_action.value,
            Some(UrgencyAction::Silent),
            "the narrow rung's own value still wins for its field"
        );
        assert_eq!(
            resolved.urgency_action.winning_scope,
            Some(scope(WakeScopeKind::Agent, "agent-1"))
        );
    }

    /// PER-FIELD precedence: every rung sets urgency; the narrowest wins.
    /// A whole-row override tied to the broadest row with a value would pick
    /// differently and this test reddens.
    #[test]
    fn ladder_narrow_non_null_field_wins_over_broader_per_field() {
        let resolved = resolve_effective_policy(
            &ladder_chain(),
            WakeSourceKind::Schedule,
            "",
            &four_scope_fixture(),
        );
        assert_eq!(resolved.urgency_action.value, Some(UrgencyAction::Silent));
        assert_eq!(
            resolved.urgency_action.winning_scope,
            Some(scope(WakeScopeKind::Agent, "agent-1"))
        );

        // Drop the agent rung: the project rung now wins urgency, and the
        // global rung still supplies min_interval across two empty rungs.
        let rows: Vec<WakePolicyRow> = four_scope_fixture()
            .into_iter()
            .filter(|row| row.scope_kind != WakeScopeKind::Agent)
            .collect();
        let resolved =
            resolve_effective_policy(&ladder_chain(), WakeSourceKind::Schedule, "", &rows);
        assert_eq!(
            resolved.urgency_action.value,
            Some(UrgencyAction::Piggyback)
        );
        assert_eq!(
            resolved.urgency_action.winning_scope,
            Some(scope(WakeScopeKind::Project, "project-1"))
        );
        assert_eq!(resolved.min_interval_ms.value, Some(60_000));
        assert_eq!(
            resolved.min_interval_ms.winning_scope,
            Some(scope(WakeScopeKind::Global, ""))
        );
    }

    #[test]
    fn ladder_break_through_inherits_broader_true_and_explicit_false_overrides() {
        let mut rows = four_scope_fixture();
        rows.last_mut().unwrap().break_through = Some(true);

        let inherited =
            resolve_effective_policy(&ladder_chain(), WakeSourceKind::Schedule, "", &rows);
        assert_eq!(inherited.break_through.value, Some(true));
        assert_eq!(
            inherited.break_through.winning_scope,
            Some(scope(WakeScopeKind::Global, ""))
        );

        rows.first_mut().unwrap().break_through = Some(false);
        let overridden =
            resolve_effective_policy(&ladder_chain(), WakeSourceKind::Schedule, "", &rows);
        assert_eq!(overridden.break_through.value, Some(false));
        assert_eq!(
            overridden.break_through.winning_scope,
            Some(scope(WakeScopeKind::Agent, "agent-1"))
        );
    }

    #[test]
    fn ladder_source_key_row_overrides_source_kind_default_at_same_scope() {
        let mut rows = four_scope_fixture();
        // A keyed row at the GLOBAL rung (the broadest) specializes one source
        // instance against the global default row.
        let mut keyed = rows.last().unwrap().clone();
        keyed.policy_id = "wp_keyed000000000001".to_owned();
        keyed.source_key = "sub_1".to_owned();
        keyed.urgency_action = Some(UrgencyAction::Wake);
        keyed.min_interval_ms = Some(5_000);
        rows.push(keyed);

        // With only the global rung on the chain, the keyed row must outrank
        // the same-scope default row for its instance.
        let global_only = vec![scope(WakeScopeKind::Global, "")];
        let resolved =
            resolve_effective_policy(&global_only, WakeSourceKind::Schedule, "sub_1", &rows);
        assert_eq!(resolved.urgency_action.value, Some(UrgencyAction::Wake));
        assert_eq!(
            resolved.urgency_action.winning_scope,
            Some(scope(WakeScopeKind::Global, ""))
        );
        assert_eq!(resolved.min_interval_ms.value, Some(5_000));
        let resolved = resolve_effective_policy(&global_only, WakeSourceKind::Schedule, "", &rows);
        assert_eq!(resolved.urgency_action.value, Some(UrgencyAction::Silent));
        assert_eq!(resolved.min_interval_ms.value, Some(60_000));

        // On the full ladder the narrower rungs still win urgency for the
        // keyed instance, but min_interval (set nowhere narrower) comes from
        // the keyed global row, not the global default.
        let resolved =
            resolve_effective_policy(&ladder_chain(), WakeSourceKind::Schedule, "sub_1", &rows);
        assert_eq!(resolved.urgency_action.value, Some(UrgencyAction::Silent));
        assert_eq!(
            resolved.urgency_action.winning_scope,
            Some(scope(WakeScopeKind::Agent, "agent-1"))
        );
        assert_eq!(resolved.min_interval_ms.value, Some(5_000));

        // The default resolution for other instances is untouched.
        let resolved =
            resolve_effective_policy(&ladder_chain(), WakeSourceKind::Schedule, "", &rows);
        assert_eq!(resolved.min_interval_ms.value, Some(60_000));
    }

    #[test]
    fn ladder_fields_absent_everywhere_resolve_null_with_no_winning_scope() {
        let resolved = resolve_effective_policy(
            &ladder_chain(),
            WakeSourceKind::ExternalEvent,
            "",
            &four_scope_fixture(),
        );
        assert_eq!(resolved.urgency_action.value, None);
        assert_eq!(resolved.urgency_action.winning_scope, None);
        assert_eq!(resolved.quiet.value, None);
        assert_eq!(resolved.quiet.winning_scope, None);
        assert_eq!(resolved.break_through.value, None);
        // The discriminator is a statement about the walk, not the outcome:
        // every field carries it, including fields nothing set.
        assert_eq!(
            resolved.urgency_action.resolution,
            RESOLUTION_MOST_SPECIFIC_WINS
        );
        assert_eq!(resolved.quiet.resolution, RESOLUTION_MOST_SPECIFIC_WINS);
    }

    #[test]
    fn ladder_quiet_window_wins_as_one_unit() {
        let mut rows = four_scope_fixture();
        let global = rows.last_mut().unwrap();
        global.quiet_start_local = Some("22:00".to_owned());
        global.quiet_end_local = Some("07:00".to_owned());
        global.quiet_zone = Some("Europe/Lisbon".to_owned());
        // The project rung sets a different policy field but NO quiet window,
        // so the window must be inherited whole from global.
        let resolved =
            resolve_effective_policy(&ladder_chain(), WakeSourceKind::Schedule, "", &rows);
        let window = resolved.quiet.value.expect("quiet window resolves");
        assert_eq!(window.start_local, "22:00");
        assert_eq!(window.end_local, "07:00");
        assert_eq!(window.zone, "Europe/Lisbon");
        assert_eq!(
            resolved.quiet.winning_scope,
            Some(scope(WakeScopeKind::Global, ""))
        );
    }

    #[test]
    fn quiet_window_without_zone_refused_at_store() {
        let store = fresh_store();
        let mut input = policy_input(WakeScopeKind::Global, "", WakeSourceKind::Idleness, "");
        input.quiet_start_local = Some("22:00".to_owned());
        input.quiet_end_local = Some("07:00".to_owned());
        // No zone: the store refuses the partial window.
        let error = store
            .upsert_wake_policy(&input)
            .expect_err("quiet window without a zone is refused");
        assert_eq!(error, WakePolicyStoreError::QuietWindowIncomplete);

        // The schema CHECK is the backstop: a raw insert bypassing Rust
        // validation must also fail.
        let check = store.with_conn(|conn| {
            conn.execute(
                "INSERT INTO wake_policy (
                    policy_id, scope_kind, scope_key, source_kind, source_key,
                    quiet_start_local, quiet_end_local, quiet_zone,
                    break_through, created_by, created_at, updated_at
                 ) VALUES ('wp_0000000000000001', 'global', '', 'idleness', '',
                           '22:00', '07:00', NULL, 0, 'user:test', 1, 1)",
                [],
            )
        });
        let message = check
            .expect_err("schema CHECK refuses the partial window")
            .to_string();
        assert!(
            message.contains("CHECK"),
            "expected a CHECK constraint failure, got: {message}"
        );
    }

    #[test]
    fn quiet_window_with_zone_round_trips() {
        let store = fresh_store();
        let mut input = policy_input(WakeScopeKind::Global, "", WakeSourceKind::Idleness, "");
        input.quiet_start_local = Some("22:00".to_owned());
        input.quiet_end_local = Some("07:00".to_owned());
        input.quiet_zone = Some("Europe/Lisbon".to_owned());
        let row = store.upsert_wake_policy(&input).unwrap();
        assert_eq!(row.quiet_zone.as_deref(), Some("Europe/Lisbon"));
        assert!(row.policy_id.starts_with("wp_"));
        assert_eq!(row.policy_id.len(), 19);
    }

    #[test]
    fn quiet_local_times_must_be_wall_clock_hh_mm() {
        let store = fresh_store();
        for bad in ["25:00", "12:60", "1200", "12:0", "12:000"] {
            let mut input = policy_input(WakeScopeKind::Global, "", WakeSourceKind::Idleness, "");
            input.quiet_start_local = Some(bad.to_owned());
            input.quiet_end_local = Some("07:00".to_owned());
            input.quiet_zone = Some("UTC".to_owned());
            let error = store
                .upsert_wake_policy(&input)
                .expect_err("invalid HH:MM refused");
            assert!(
                matches!(error, WakePolicyStoreError::InvalidLocalTime { .. }),
                "unexpected error for {bad}: {error}"
            );
        }
    }

    #[test]
    fn direct_store_write_rejects_unknown_quiet_zone() {
        let store = fresh_store();
        let mut input = policy_input(WakeScopeKind::Global, "", WakeSourceKind::Idleness, "");
        input.quiet_start_local = Some("22:00".to_owned());
        input.quiet_end_local = Some("07:00".to_owned());
        input.quiet_zone = Some("Not/AZone".to_owned());

        let error = store
            .upsert_wake_policy(&input)
            .expect_err("the store boundary must reject an unknown IANA zone");
        assert_eq!(
            error,
            WakePolicyStoreError::InvalidQuietZone {
                zone: "Not/AZone".to_owned()
            }
        );
    }

    #[test]
    fn migration_probe_logs_existing_invalid_quiet_windows_without_deleting_them() {
        let store = fresh_store();
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO wake_policy (
                        policy_id, scope_kind, scope_key, source_kind, source_key,
                        quiet_start_local, quiet_end_local, quiet_zone,
                        break_through, created_by, created_at, updated_at
                     ) VALUES ('wp_00000000000000ff', 'global', '', 'idleness', '',
                               '25:00', '07:00', 'Not/AZone', 0, 'migration:test', 1, 1)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();

        let report = store.with_conn(probe_invalid_quiet_windows).unwrap();
        assert_eq!(report.rows_examined, 1);
        assert_eq!(report.invalid_rows, 1);
        assert_eq!(report.incomplete_windows, 0);
        assert_eq!(report.invalid_local_times, 1);
        assert_eq!(report.invalid_zones, 1);
        let warning = quiet_window_validation_probe_warning(&report)
            .expect("invalid legacy rows must produce countable log evidence");
        assert!(warning.contains("invalid_rows=1"));
        assert!(warning.contains("invalid_local_times=1"));
        assert!(warning.contains("invalid_zones=1"));
        assert!(warning.contains("rows were retained"));
        assert!(store
            .get_wake_policy("wp_00000000000000ff")
            .unwrap()
            .is_some());
    }

    #[test]
    fn scope_stamp_rules_enforced_at_store() {
        let store = fresh_store();
        let error = store
            .upsert_wake_policy(&policy_input(
                WakeScopeKind::Global,
                "not-empty",
                WakeSourceKind::Schedule,
                "",
            ))
            .expect_err("global scope with a key is refused");
        assert_eq!(
            error,
            WakePolicyStoreError::InvalidScopeKey {
                scope_kind: WakeScopeKind::Global
            }
        );
        let error = store
            .upsert_wake_policy(&policy_input(
                WakeScopeKind::Project,
                "",
                WakeSourceKind::Schedule,
                "",
            ))
            .expect_err("non-global scope without a key is refused");
        assert_eq!(
            error,
            WakePolicyStoreError::InvalidScopeKey {
                scope_kind: WakeScopeKind::Project
            }
        );
    }

    #[test]
    fn policy_upsert_replaces_fields_and_keeps_original_author() {
        let store = fresh_store();
        let mut input = policy_input(
            WakeScopeKind::Project,
            "project-1",
            WakeSourceKind::ExternalEvent,
            "",
        );
        input.urgency_action = Some(UrgencyAction::Wake);
        input.min_interval_ms = Some(60_000);
        input.created_by = "user:creator".to_owned();
        let created = store.upsert_wake_policy(&input).unwrap();

        // Re-author: the replacement is wholesale (NULL resets a field back to
        // inheritance), the id/author/creation time survive.
        let mut replacement = input.clone();
        replacement.urgency_action = None;
        replacement.min_interval_ms = Some(5_000);
        replacement.break_through = Some(true);
        replacement.created_by = "user:editor".to_owned();
        replacement.now = 2_000;
        let replaced = store.upsert_wake_policy(&replacement).unwrap();

        assert_eq!(replaced.policy_id, created.policy_id);
        assert_eq!(replaced.urgency_action, None);
        assert_eq!(replaced.min_interval_ms, Some(5_000));
        assert_eq!(replaced.break_through, Some(true));
        assert_eq!(replaced.created_by, "user:creator");
        assert_eq!(replaced.created_at, created.created_at);
        assert_eq!(replaced.updated_at, 2_000);
    }

    #[test]
    fn policy_delete_and_list_filters() {
        let store = fresh_store();
        let mut global = policy_input(WakeScopeKind::Global, "", WakeSourceKind::Schedule, "");
        global.urgency_action = Some(UrgencyAction::Piggyback);
        let global_row = store.upsert_wake_policy(&global).unwrap();
        let mut project = policy_input(
            WakeScopeKind::Project,
            "project-1",
            WakeSourceKind::ExternalEvent,
            "sub_9",
        );
        project.urgency_action = Some(UrgencyAction::Wake);
        store.upsert_wake_policy(&project).unwrap();

        let all = store
            .list_wake_policies(&WakePolicyFilter::default())
            .unwrap();
        // The room-post cadence default remains beside the two policies created here.
        assert_eq!(all.len(), 3);
        let schedules = store
            .list_wake_policies(&WakePolicyFilter {
                source_kind: Some(WakeSourceKind::Schedule),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(schedules.len(), 1);
        assert_eq!(schedules[0].policy_id, global_row.policy_id);
    }

    fn schedule_input(
        scope_kind: WakeScopeKind,
        scope_key: &str,
        created_by_kind: WakeScheduleCreator,
        one_shot: bool,
    ) -> CreateWakeScheduleInput {
        CreateWakeScheduleInput {
            tz: None,
            scope_kind,
            scope_key: scope_key.to_owned(),
            when_kind: WakeWhenKind::Instant,
            when_expr: "2026-08-15T09:00:00Z".to_owned(),
            condition_ref: None,
            payload_kind: WakePayloadKind::WakePrompt,
            payload_json: "{\"prompt\":\"stand up\"}".to_owned(),
            mint_work_allowed: false,
            created_by_kind,
            one_shot,
            created_by: "user:test".to_owned(),
            now: 1_000,
        }
    }

    #[test]
    fn schedule_pass_reads_only_due_or_unarmed_payloads() {
        use std::time::Instant;

        let store = fresh_store();
        store.with_conn(|conn| conn.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<5120)
             INSERT INTO wake_schedule(schedule_id,scope_kind,when_kind,when_expr,payload_kind,
                payload_json,created_by_kind,one_shot,next_fire_at,last_fired_at,created_by,created_at,updated_at)
             SELECT printf('ws_%016x',i),'global','instant','2026-08-15T09:00:00Z','wake_prompt',
                json_object('prompt',hex(zeroblob(4096))),'user',1,
                CASE WHEN i>4096 THEN 10000+i END, CASE WHEN i<=4096 THEN 1 END,'user:test',1,1 FROM n;"
        )).unwrap();

        let mut input = schedule_input(WakeScopeKind::Global, "", WakeScheduleCreator::User, true);
        input.now = 2;
        let due = store.create_wake_schedule(&input).unwrap();
        assert!(store.arm_wake_schedule(&due.schedule_id, 10, 2).unwrap());
        input.now = 3;
        let unarmed = store.create_wake_schedule(&input).unwrap();
        input.now = 4;
        let future = store.create_wake_schedule(&input).unwrap();
        assert!(store.arm_wake_schedule(&future.schedule_id, 11, 4).unwrap());

        store
            .with_conn(|conn| {
                conn.execute_batch("DROP INDEX idx_wake_schedule_unarmed;")?;
                let start = Instant::now();
                conn.execute_batch(&format!(
                    "BEGIN IMMEDIATE;{}COMMIT;",
                    crate::baseline::objects_sql(&["idx_wake_schedule_unarmed"])
                ))?;
                eprintln!(
                    "wake schedule migration on 5123 rows: {:?}",
                    start.elapsed()
                );
                Ok(())
            })
            .unwrap();

        let start = Instant::now();
        let (rows, next) = store.wake_schedule_pass_inputs(10).unwrap();
        let indexed_elapsed = start.elapsed();
        assert_eq!(next, Some(11));
        assert_eq!(
            rows.iter()
                .map(|row| row.schedule_id.as_str())
                .collect::<Vec<_>>(),
            [&*due.schedule_id, &*unarmed.schedule_id]
        );
        assert_eq!(
            rows.iter()
                .map(|row| row.payload_json.as_str())
                .collect::<Vec<_>>(),
            [&*input.payload_json; 2]
        );
        let start = Instant::now();
        let previous = store
            .list_wake_schedules(&WakeScheduleFilter::default())
            .unwrap();
        eprintln!("wake schedule snapshot (4096 fired, 1025 future): indexed {indexed_elapsed:?}, previous {:?}", start.elapsed());
        assert_eq!(previous.len(), 5123);

        store
            .with_read(|conn| {
                let plan = |sql: &str| -> rusqlite::Result<Vec<String>> {
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                        .query_map([10], |row| row.get(3))?
                        .collect()
                };
                let rows = plan(WAKE_SCHEDULE_PASS_SQL)?;
                assert!(
                    rows.iter().any(|line| line
                        .contains("SEARCH wake_schedule USING INDEX idx_wake_schedule_next_fire")),
                    "{rows:?}"
                );
                assert!(
                    rows.iter()
                        .any(|line| line.contains("USING INDEX idx_wake_schedule_unarmed")),
                    "{rows:?}"
                );
                let deadline = plan(NEXT_WAKE_SCHEDULE_SQL)?;
                assert!(
                    deadline
                        .iter()
                        .any(|line| line.contains("COVERING INDEX idx_wake_schedule_next_fire")),
                    "{deadline:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn fail_schedule_fences_stale_snapshot_and_removes_it_from_passes() {
        let store = fresh_store();
        let input = schedule_input(WakeScopeKind::Global, "", WakeScheduleCreator::User, true);
        let snapshot = store.create_wake_schedule(&input).unwrap();
        assert!(store
            .arm_wake_schedule(&snapshot.schedule_id, 2000, 1000)
            .unwrap());
        assert!(!store.fail_wake_schedule(&snapshot, 1001).unwrap());
        let armed = store
            .get_wake_schedule(&snapshot.schedule_id)
            .unwrap()
            .unwrap();
        assert!(store.fail_wake_schedule(&armed, 1002).unwrap());
        assert!(!store.fail_wake_schedule(&armed, 1003).unwrap());
        let failed = store
            .get_wake_schedule(&snapshot.schedule_id)
            .unwrap()
            .unwrap();
        assert_eq!(
            (failed.failed_at, failed.next_fire_at, failed.last_fired_at),
            (Some(1002), None, None)
        );
        assert!(!store
            .arm_wake_schedule(&snapshot.schedule_id, 2000, 1003)
            .unwrap());
        let (rows, next) = store.wake_schedule_pass_inputs(2000).unwrap();
        assert!(rows.is_empty());
        assert_eq!(next, None);
    }

    #[test]
    fn schedule_zone_is_validated_at_store_boundary() {
        let store = fresh_store();
        let mut input = schedule_input(WakeScopeKind::Global, "", WakeScheduleCreator::User, false);
        input.tz = Some("Mars/Olympus".to_owned());
        assert_eq!(
            store.create_wake_schedule(&input).unwrap_err(),
            WakePolicyStoreError::InvalidScheduleZone {
                zone: "Mars/Olympus".to_owned()
            }
        );
        input.tz = Some("Europe/Madrid".to_owned());
        let row = store.create_wake_schedule(&input).unwrap();
        assert_eq!(row.tz, input.tz);
        assert_eq!(
            store
                .get_wake_schedule(&row.schedule_id)
                .unwrap()
                .unwrap()
                .tz,
            input.tz
        );
    }

    #[test]
    fn agent_schedule_requires_one_shot() {
        let store = fresh_store();
        let error = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Agent,
                "agent-1",
                WakeScheduleCreator::Agent,
                false,
            ))
            .expect_err("agent-authored recurring schedule is refused");
        assert_eq!(error, WakePolicyStoreError::AgentScheduleMustBeOneShot);

        // Schema CHECK backstop: a raw insert with created_by_kind='agent'
        // and one_shot=0 must fail below the Rust validation too.
        let check = store.with_conn(|conn| {
            conn.execute(
                "INSERT INTO wake_schedule (
                    schedule_id, scope_kind, scope_key, when_kind, when_expr,
                    payload_kind, payload_json, created_by_kind, one_shot,
                    created_by, created_at, updated_at
                 ) VALUES ('ws_0000000000000001', 'agent', 'agent-1', 'instant',
                           '2026-08-15T09:00:00Z', 'wake_prompt', '{}', 'agent', 0,
                           'agent:agent-1', 1, 1)",
                [],
            )
        });
        let message = check
            .expect_err("schema CHECK refuses agent cron")
            .to_string();
        assert!(
            message.contains("CHECK"),
            "expected a CHECK constraint failure, got: {message}"
        );

        // The one-shot form is admitted.
        let row = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Agent,
                "agent-1",
                WakeScheduleCreator::Agent,
                true,
            ))
            .unwrap();
        assert!(row.one_shot);
        assert_eq!(row.created_by_kind, WakeScheduleCreator::Agent);
    }

    #[test]
    fn schedule_when_expr_validated_per_kind() {
        let store = fresh_store();
        let mut input = schedule_input(WakeScopeKind::Global, "", WakeScheduleCreator::User, false);

        input.when_kind = WakeWhenKind::Interval;
        input.when_expr = "not-a-number".to_owned();
        assert!(matches!(
            store.create_wake_schedule(&input).unwrap_err(),
            WakePolicyStoreError::InvalidWhenExpr {
                when_kind: WakeWhenKind::Interval
            }
        ));
        input.when_expr = "0".to_owned();
        assert!(store.create_wake_schedule(&input).is_err());
        input.when_expr = "30000".to_owned();
        assert!(store.create_wake_schedule(&input).is_ok());

        input.when_kind = WakeWhenKind::Instant;
        input.when_expr = "tomorrow at nine".to_owned();
        assert!(store.create_wake_schedule(&input).is_err());
        input.when_expr = "2026-08-15T09:00:00+03:00".to_owned();
        assert!(store.create_wake_schedule(&input).is_ok());

        input.when_kind = WakeWhenKind::Cron;
        input.when_expr = "   ".to_owned();
        assert!(store.create_wake_schedule(&input).is_err());
        input.when_expr = "0 9 * * *".to_owned();
        assert!(store.create_wake_schedule(&input).is_ok());
    }

    #[test]
    fn schedule_payload_must_be_a_json_object() {
        let store = fresh_store();
        let mut input = schedule_input(WakeScopeKind::Global, "", WakeScheduleCreator::User, false);
        input.payload_json = "[1,2,3]".to_owned();
        assert_eq!(
            store.create_wake_schedule(&input).unwrap_err(),
            WakePolicyStoreError::InvalidPayloadJson
        );
        input.payload_json = "not json".to_owned();
        assert_eq!(
            store.create_wake_schedule(&input).unwrap_err(),
            WakePolicyStoreError::InvalidPayloadJson
        );
    }

    #[test]
    fn schedule_list_filters() {
        let store = fresh_store();
        store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Global,
                "",
                WakeScheduleCreator::User,
                false,
            ))
            .unwrap();
        let agent_row = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Agent,
                "agent-1",
                WakeScheduleCreator::Agent,
                true,
            ))
            .unwrap();

        let agents = store
            .list_wake_schedules(&WakeScheduleFilter {
                created_by_kind: Some(WakeScheduleCreator::Agent),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(agents.len(), 1);
        assert_eq!(agents[0].schedule_id, agent_row.schedule_id);
    }

    #[test]
    fn iso_instant_shape_check() {
        assert!(is_iso_instant("2026-08-15T09:00:00Z"));
        assert!(is_iso_instant("2026-08-15T09:00:00.123Z"));
        assert!(is_iso_instant("2026-08-15T09:00:00+03:00"));
        assert!(is_iso_instant("2026-08-15T09:00:00-08:30"));
        assert!(!is_iso_instant("2026-13-15T09:00:00Z"));
        assert!(!is_iso_instant("2026-08-15T25:00:00Z"));
        assert!(!is_iso_instant("2026-08-15T09:00:00"));
        assert!(!is_iso_instant("2026-08-15 09:00:00Z"));
        assert!(!is_iso_instant("2026-08-15T09:00:00.Z"));
        assert!(!is_iso_instant("2026-08-15T09:00:00+25:00"));
    }

    #[test]
    fn rows_outside_the_chain_are_ignored() {
        let mut rows = four_scope_fixture();
        // A row for a DIFFERENT project must not leak into this chain.
        let mut foreign = rows[1].clone();
        foreign.policy_id = "wp_foreign00000000001".to_owned();
        foreign.scope_key = "project-other".to_owned();
        foreign.urgency_action = Some(UrgencyAction::Wake);
        foreign.min_interval_ms = Some(1);
        rows.push(foreign);

        let resolved =
            resolve_effective_policy(&ladder_chain(), WakeSourceKind::Schedule, "", &rows);
        assert_eq!(
            resolved.urgency_action.winning_scope,
            Some(scope(WakeScopeKind::Agent, "agent-1"))
        );
        assert_eq!(resolved.min_interval_ms.value, Some(60_000));
    }

    #[test]
    fn schedule_last_fired_at_starts_null_and_only_advances() {
        let store = fresh_store();
        let row = store
            .create_wake_schedule(&schedule_input(
                WakeScopeKind::Project,
                "project-1",
                WakeScheduleCreator::User,
                false,
            ))
            .unwrap();
        // A schedule with no fires keeps NULL: absence, never fabrication.
        assert_eq!(row.last_fired_at, None);
        assert_eq!(row.next_fire_at, None);

        assert!(store
            .stamp_wake_schedule_fired(&row.schedule_id, 100, Some(160))
            .unwrap());
        let stamped = store.get_wake_schedule(&row.schedule_id).unwrap().unwrap();
        assert_eq!(stamped.last_fired_at, Some(100));
        assert_eq!(stamped.next_fire_at, Some(160));

        // A redriven or out-of-order stamp never rewinds the durable record.
        assert!(store
            .stamp_wake_schedule_fired(&row.schedule_id, 90, Some(150))
            .unwrap());
        let held = store.get_wake_schedule(&row.schedule_id).unwrap().unwrap();
        assert_eq!(held.last_fired_at, Some(100));

        // The next owed evaluation is replaced, and a one-shot's completion
        // resets it to NULL: no further fire is owed.
        assert!(store
            .stamp_wake_schedule_fired(&row.schedule_id, 200, None)
            .unwrap());
        let advanced = store.get_wake_schedule(&row.schedule_id).unwrap().unwrap();
        assert_eq!(advanced.last_fired_at, Some(200));
        assert_eq!(advanced.next_fire_at, None);

        assert!(!store
            .stamp_wake_schedule_fired("ws_missing0000000001", 300, None)
            .unwrap());
    }

    /// The pending-plan expiry check is a write fence: at the exact 24-hour
    /// boundary it returns the named expiry and leaves both wake rows absent.
    #[test]
    fn pending_plan_expiry_fence_prevents_commit_rows() {
        let store = fresh_store();
        let parked = store
            .park_wake_plan(&ParkWakePlanInput {
                plan_json: r#"{"fixture":"author-output"}"#.to_string(),
                created_by: "user:test".to_string(),
                now: 1_000,
            })
            .unwrap();
        let outcome = store
            .commit_parked_wake_plan(&CommitParkedWakePlanInput {
                plan_id: parked.plan_id,
                plan_json: parked.plan_json,
                created_by: parked.created_by,
                now: parked.expires_at,
                commit: CommitWakePlanInput {
                    policy: policy_input(
                        WakeScopeKind::Project,
                        "project-1",
                        WakeSourceKind::Schedule,
                        "expired-plan",
                    ),
                    schedule: Some(schedule_input(
                        WakeScopeKind::Project,
                        "project-1",
                        WakeScheduleCreator::User,
                        false,
                    )),
                },
            })
            .unwrap();
        assert_eq!(
            outcome,
            CommitParkedWakePlanOutcome::Expired {
                expires_at: 1_000 + WAKE_PLAN_TTL_MS
            }
        );
        assert!(store
            .list_wake_policies(&WakePolicyFilter {
                source_kind: Some(WakeSourceKind::Schedule),
                ..Default::default()
            })
            .unwrap()
            .is_empty());
        assert!(store
            .list_wake_schedules(&WakeScheduleFilter::default())
            .unwrap()
            .is_empty());
    }
}

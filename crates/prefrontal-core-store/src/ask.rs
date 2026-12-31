//! The `ask` domain's SQLite implementation over the shared `AlfonsoCoreStore`
//! handle. The lifecycle transitions (persist_answer / mark_consumed /
//! mark_auto_proceeded / resolve) are compare-and-set, so of two racing
//! writers only one settles an ask.

use std::collections::HashMap;

use prefrontal_core::ask::form::{AskForm, FormAnswerError, FormError, FormQuestion};
use prefrontal_core::ask::store::{AskStore, AskStoreError};
use prefrontal_core::ask::types::{
    AskAnswerKind, AskOption, AskPurpose, AskRecipientKind, AskRequest, AskSilencePolicy,
    AskUrgency, PersistAnswerResult, RecordAskInput, RecordCampaignApprovalAskInput,
    ResolveUserAskResult, SilencePolicyMode,
};
use rusqlite::{params, types::Value as SqlValue, Connection, OptionalExtension, Params, Row};

pub(crate) fn cancel_open_task_asks(
    conn: &Connection,
    task_id: &str,
    now: i64,
    resolution: &str,
) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE ask_requests SET canceled_at = ?1, resolution = ?3,
             resolution_at = MAX(?1, COALESCE(answered_at, 0), COALESCE(auto_proceeded_at, 0))
         WHERE task_id = ?2 AND consumed_at IS NULL AND canceled_at IS NULL",
        params![now, task_id, resolution],
    )
}

use crate::{mint_id, now_ms, AlfonsoCoreStore};

mod answer;
mod closed;
pub(crate) mod open_again;
pub(crate) use answer::{
    answer_revision_conflict_conn, persist_answer_by_conn, record_answer_channel_conn,
};
pub(crate) use closed::ask_closed_state_conn;
pub use closed::AskClosedState;
pub use open_again::FAMILY as ASK_OPENED_AGAIN_FAMILY;
pub(crate) mod hire_decision;
pub use hire_decision::DECLINE_REPLY_REFUSAL;

mod app_list;
mod ownership;
mod projection;
pub mod review_news;
pub use app_list::{AppAskCursor, AppAskScope, APP_ASK_PAGE_SIZE};
pub(crate) use ownership::{ask_visible_to_head, head_owns_user_ask_in};
pub(crate) use projection::{ask_wire_projection_in, ask_wire_projections_in, WORKER_ASK_SQL};

mod attestation;
mod context_append;
mod departed_alerts;
pub use context_append::{AskContextAppend, ASK_APPEND_REPEAT_WINDOW_MS};
pub use departed_alerts::departed_ask_key;
pub(crate) use departed_alerts::owe_departed_ask_withdrawals;
#[cfg(test)]
#[path = "ask/attribution_tests.rs"]
mod attribution_tests;
#[cfg(test)]
mod drains_tests;
mod forms;
pub(crate) mod keep_for_later;
pub use keep_for_later::{
    CountdownClock, KeepForLaterChange, KeptForLater, ASK_KEPT_FOR_LATER_FAMILY,
};
mod tool_completion;
pub use tool_completion::{AskCompletionCall, AskCompletionOrigin, AskToolCompletion};
pub(crate) mod lineage;
pub(crate) mod list;
mod parent_reminder;
pub(crate) mod response_photos;
mod retention;
pub(crate) mod slept_countdown;
pub use slept_countdown::RunningCountdown;
mod stored_policy;
pub mod supervisor;
pub(crate) mod thread;
mod veto_timer;
pub use list::{
    AskListFilter, AskListKey, AskListPage, AskListRow, AskListScope, AskListTo,
    ASK_LIST_EXCERPT_CHARS, ASK_LIST_LIMIT,
};
pub(crate) use retention::resolve_finished_campaign_asks_tx;
pub use retention::PRUNE_RESOLVED_ASKS_SQL;
pub use thread::AskThreadEntry;
mod push;
pub use forms::AskProceedSnapshot;
pub(crate) use push::delete_push_records_conn;
pub use push::{
    is_retryable_push_status, push_retry_backoff_ms, DuePushRedispatch, MissingAskPush,
    PushPhoneAck, PushRetryPolicy,
};

const ASK_OWNER_LEASE_TTL_MS: i64 = 60_000;

// Legacy delivery claims set both consumed_at and claimed_at so delivery can retry
// after the two-minute lease. Publishing a held worker answer to the late-results
// feed sets consumed_at and clears claimed_at; only that feed drives delivery then.
pub(crate) const ANSWERED_FOR_OWNER_SQL: &str = "SELECT * FROM ask_requests
    WHERE owner_instance_id = ?1 AND answered_at IS NOT NULL AND delivered_at IS NULL
      AND inbox_answer_retired_reason IS NULL
      AND (consumed_at IS NULL OR claimed_at IS NOT NULL)
      AND (claimed_at IS NULL OR claimed_at < ?2 - 120000) AND canceled_at IS NULL
    ORDER BY answered_at ASC, request_id ASC";
pub(crate) const ANSWERED_UNCONSUMED_SQL: &str = "SELECT * FROM ask_requests
    WHERE answered_at IS NOT NULL AND delivered_at IS NULL
      AND inbox_answer_retired_reason IS NULL
      AND (consumed_at IS NULL OR claimed_at IS NOT NULL)
      AND (claimed_at IS NULL OR claimed_at < ?1 - 120000) AND canceled_at IS NULL
    ORDER BY answered_at ASC, request_id ASC";
pub(crate) const ANSWERED_FOR_RECIPIENT_SQL: &str = "SELECT * FROM ask_requests
    WHERE recipient_kind = ?1 AND answered_at IS NOT NULL AND delivered_at IS NULL
      AND inbox_answer_retired_reason IS NULL
      AND (consumed_at IS NULL OR claimed_at IS NOT NULL)
      AND (claimed_at IS NULL OR claimed_at < ?3 - 120000) AND canceled_at IS NULL
      AND NOT EXISTS(SELECT 1 FROM manager_task_pause p WHERE p.background_task_id=ask_requests.task_id AND p.resumed_at IS NULL)
    ORDER BY answered_at ASC, request_id ASC LIMIT ?2";
pub(crate) const PARENT_DELIVERY_PAGE_SQL: &str = "SELECT * FROM ask_requests INDEXED BY ask_parent_answer_revival_candidates_idx
    WHERE recipient_kind = 'parent_session' AND blocking = 1 AND task_id IS NOT NULL
      AND answered_at IS NOT NULL AND delivered_at IS NULL AND resolution_at IS NULL
      AND inbox_answer_retired_reason IS NULL
      AND (consumed_at IS NULL OR claimed_at IS NOT NULL)
      AND (claimed_at IS NULL OR claimed_at < ?2 - 120000) AND canceled_at IS NULL
      AND (?3 IS NULL OR (answered_at, request_id) > (?3, ?4))
      AND NOT EXISTS(SELECT 1 FROM manager_task_pause p WHERE p.background_task_id=ask_requests.task_id AND p.resumed_at IS NULL)
    ORDER BY answered_at ASC, request_id ASC LIMIT ?1";

// Keep answers handled by other flows out of the bounded inbox recovery page.
const RESOLVED_USER_DELIVERY_SQL: &str = "SELECT * FROM ask_requests INDEXED BY ask_resolved_user_delivery_idx
    WHERE recipient_kind = 'user'
      AND ((answered_at IS NOT NULL AND canceled_at IS NULL)
        OR (operator_dismissed = 1 AND canceled_at IS NOT NULL AND resolution = 'dismissed'))
      AND purpose NOT IN ('campaign_approval','provider_consent','flow_install_policy','hire_decision')
      AND delivered_at IS NULL AND (claimed_at IS NULL OR claimed_at < ?2 - 120000)
      AND inbox_answer_retired_reason IS NULL AND inbox_resolution_retired_reason IS NULL
      AND NOT EXISTS(SELECT 1 FROM manager_task_pause p WHERE p.background_task_id=ask_requests.task_id AND p.resumed_at IS NULL)
    ORDER BY COALESCE(answered_at, canceled_at) ASC, request_id ASC LIMIT ?1";

fn err(e: impl std::fmt::Display) -> AskStoreError {
    AskStoreError(e.to_string())
}

/// The ask is closed: answered, dismissed, cancelled, or proceeded on silence.
pub const ASK_NOT_OPEN: &str = "ask_not_open";
/// No ask has the requested id.
pub const ASK_NOT_FOUND: &str = "ask_not_found";
/// The verb applies only to asks addressed to the user.
pub const ASK_NOT_USER_ASK: &str = "ask_not_user_ask";
/// The ask's attachments would exceed their total byte budget.
pub const ASK_ATTACHMENT_TOO_LARGE: &str = "attachment_too_large";
/// The clarification thread points at the ask's inline attachments by index, so
/// they cannot be replaced.
pub const ASK_THREAD_ATTACHMENTS_REFERENCED: &str = "ask_thread_attachments_referenced";
/// A tool-permission ask is answered through work(prompt), not a prose answer.
pub const ASK_TOOL_PERMISSION_ANSWER: &str = "ask_tool_permission_answer";
/// The answer to a campaign approval ask is not one of its accepted verdicts.
pub const ASK_INVALID_CAMPAIGN_APPROVAL_ANSWER: &str = "ask_invalid_campaign_approval_answer";
/// A campaign approval ask's answer and consumption belong to the approval
/// transaction alone, and its recorded bytes never change.
pub const ASK_CAMPAIGN_APPROVAL_IMMUTABLE: &str = "ask_campaign_approval_immutable";
/// The asking campaign has a refire successor that owns the answer for now.
pub const ASK_SPEC_REFIRE_PENDING: &str = "ask_spec_refire_pending";

/// An ask write that the store refused on purpose: the request was well formed
/// and storage is healthy, but the ask's state does not allow it. `code` is the
/// stable value callers branch on; `message` is the sentence they show.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AskRefusal {
    pub code: &'static str,
    pub message: String,
    /// Set for `ask_not_open`: the state that closed the ask.
    pub closed: Option<AskClosedState>,
    pub form_errors: Vec<FormError>,
    pub answer_errors: Vec<FormAnswerError>,
    pub detail: Option<serde_json::Value>,
}

impl AskRefusal {
    pub(crate) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            closed: None,
            form_errors: Vec::new(),
            answer_errors: Vec::new(),
            detail: None,
        }
    }

    fn not_open(request_id: &str, state: AskClosedState) -> Self {
        Self {
            code: ASK_NOT_OPEN,
            message: format!("{request_id} {}", state.describe()),
            closed: Some(state),
            form_errors: Vec::new(),
            answer_errors: Vec::new(),
            detail: None,
        }
    }

    fn not_found(request_id: &str) -> Self {
        Self::new(ASK_NOT_FOUND, format!("no ask has id {request_id}"))
    }
}

impl std::fmt::Display for AskRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for AskRefusal {}

/// The error of an ask write whose refusals callers act on: either a typed
/// refusal or a storage failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AskWriteError {
    Refused(AskRefusal),
    Store(AskStoreError),
}

impl AskWriteError {
    pub fn refusal(&self) -> Option<&AskRefusal> {
        match self {
            Self::Refused(refusal) => Some(refusal),
            Self::Store(_) => None,
        }
    }
}

impl std::fmt::Display for AskWriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(refusal) => refusal.fmt(f),
            Self::Store(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for AskWriteError {}

/// Trait methods keep the plain string error; a refusal keeps its code and
/// sentence in it rather than a storage-layer wrapper.
impl From<AskWriteError> for AskStoreError {
    fn from(error: AskWriteError) -> Self {
        match error {
            AskWriteError::Refused(refusal) => AskStoreError(refusal.to_string()),
            AskWriteError::Store(error) => error,
        }
    }
}

/// Raise a refusal from inside a connection closure. It travels as a boxed
/// user error so `with_ask_conn` can recover it with its type; a boundary that
/// only stringifies the error still shows the refusal's own sentence, since
/// rusqlite displays a boxed user error as that error.
pub(crate) fn refuse(refusal: AskRefusal) -> rusqlite::Error {
    rusqlite::Error::UserFunctionError(Box::new(refusal))
}

fn take_refusal(error: rusqlite::Error) -> Result<AskRefusal, rusqlite::Error> {
    match error {
        rusqlite::Error::UserFunctionError(inner) => inner
            .downcast::<AskRefusal>()
            .map(|refusal| *refusal)
            .map_err(rusqlite::Error::UserFunctionError),
        other => Err(other),
    }
}

fn approval_revision(request_id: &str) -> Result<i64, AskStoreError> {
    request_id
        .rsplit_once("-r")
        .and_then(|(_, revision)| revision.parse::<i64>().ok())
        .filter(|revision| *revision > 0)
        .ok_or_else(|| err("campaign approval ask id must end with a positive revision"))
}

#[derive(Debug, Clone, PartialEq)]
pub enum CampaignApprovalAnswer {
    Approve,
    Amend(serde_json::Value),
    Reject,
}

/// The persisted form retains content for the dedicated content operation; list
/// projections derive a digest and never serialize `content_b64`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AskAttachment {
    pub title: String,
    pub mime: String,
    pub content_b64: String,
    pub byte_count: i64,
}

pub const ASK_ATTACHMENTS_MAX_BYTES: i64 = 262_144;

pub(crate) fn replace_review_subject_conn(
    conn: &Connection,
    request_id: &str,
    artifact_id: &str,
    at: i64,
) -> rusqlite::Result<()> {
    let extras = ask_extras_for_mutation_conn(conn, request_id)?
        .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    let existing = get_ask_conn(conn, request_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    let artifact = crate::artifact::artifact_in_connection(conn, artifact_id)?
        .filter(|record| record.sealed && record.kind == crate::ArtifactKind::File)
        .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if artifact.byte_count.unwrap_or(0) > ASK_ATTACHMENTS_MAX_BYTES {
        return Err(refuse(AskRefusal::new(
            ASK_ATTACHMENT_TOO_LARGE,
            "The reviewed file or diff is larger than the 256 KiB an ask can attach, so the review's question wasn't updated. Nothing was changed. Review a smaller file or a narrower diff.",
        )));
    }
    if extras.thread.iter().any(|entry| {
        entry
            .attachment_indexes
            .as_ref()
            .is_some_and(|indexes| !indexes.is_empty())
    }) {
        return Err(refuse(AskRefusal::new(
            ASK_THREAD_ATTACHMENTS_REFERENCED,
            "A clarification on this review's question points at its current attachment, so a new round can't replace it. Nothing was changed. File a new review for the new version.",
        )));
    }
    // Clarification artifacts remain attached when the reviewed subject changes.
    let mut thread_artifacts = ask_artifacts_conn(conn, request_id)?
        .into_iter()
        .skip(1)
        .map(|record| record.artifact_id)
        .collect::<Vec<_>>();
    thread_artifacts.retain(|id| id != artifact_id);
    // The reviewed subject keeps ordinal zero; clarification evidence follows it.
    thread_artifacts.insert(0, artifact_id.to_string());
    let previous_subject: Option<String> = conn
        .query_row(
            "SELECT artifact_id FROM ask_artifact WHERE request_id=?1 AND is_current=1
         AND COALESCE(current_ordinal,ordinal)=0",
            [request_id],
            |row| row.get(0),
        )
        .optional()?;
    let unchanged_bytes = previous_subject
        .as_deref()
        .map(|previous| crate::artifact::artifact_in_connection(conn, previous))
        .transpose()?
        .flatten()
        .is_some_and(|previous| previous.digest.is_some() && previous.digest == artifact.digest);
    conn.execute(
        "UPDATE ask_artifact SET is_current=0 WHERE request_id=?1",
        [request_id],
    )?;
    let mut revisions = extras.revisions;
    revisions.push(AskRevision {
        revision: extras.revision,
        question: existing.question,
        options: existing.options,
        default_decision: existing.default_decision,
        superseded_at_ms: at,
        title: None,
        questions: None,
        previous: None,
    });
    let changed = conn.execute(
        "UPDATE ask_requests SET attachments_json=NULL, revision=revision+1, updated_at=?2, revisions_json=?3
         WHERE request_id=?1",
        params![
            request_id,
            at,
            serde_json::to_string(&revisions).map_err(json_err)?,
        ],
    )?;
    if changed != 1 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }
    if let Some(previous) = previous_subject {
        lineage::record_in(
            conn,
            request_id,
            &previous,
            artifact_id,
            extras.revision + 1,
        )?;
    }
    insert_ask_artifacts_conn(conn, request_id, &thread_artifacts)?;
    if !unchanged_bytes {
        review_news::attachment_changed_in(conn, request_id, at)?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AskAttachmentDigest {
    pub index: usize,
    pub title: String,
    pub mime: String,
    pub byte_count: i64,
}

/// The content-free pointer an ask (and the board's ask block) carries for an
/// attached artifact. `kind` tells a reader whether bytes exist: a `file`
/// pointer carries `byteCount` and its bytes are fetched with `artifact.read`;
/// a `link` pointer carries `url` instead and has no bytes, so it never
/// carries `byteCount` (a reader that saw no kind used to mistake a link for a
/// file and hit `artifact_not_byte_backed`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AskArtifactPointer {
    pub artifact_id: String,
    pub title: String,
    pub mime: String,
    pub kind: crate::ArtifactKind,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub byte_count: Option<i64>,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub image_dimensions: Option<crate::ImageDimensions>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub url: Option<String>,
    /// The absolute path on this machine that core read when attaching the file.
    /// It may have changed or been deleted, including when a worker checkout is
    /// reclaimed. The attachment always shows stored bytes, never re-reads it.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub source_path: Option<String>,
    pub sealed: bool,
}

impl From<&crate::ArtifactRecord> for AskArtifactPointer {
    fn from(record: &crate::ArtifactRecord) -> Self {
        // Each kind publishes only its own locator: the store's shape check
        // already keeps a file's url and a link's byte count empty, and this
        // keeps the pointer honest even if a record ever slipped past it.
        let (byte_count, url) = match record.kind {
            crate::ArtifactKind::File => (record.byte_count, None),
            crate::ArtifactKind::Link => (None, record.url.clone()),
        };
        Self {
            artifact_id: record.artifact_id.clone(),
            title: record.title.clone(),
            mime: record.mime.clone(),
            kind: record.kind,
            byte_count,
            image_dimensions: record.image_dimensions,
            url,
            source_path: record.source_path.clone(),
            sealed: record.sealed,
        }
    }
}

/// One superseded revision of an open user ask. An in-place update keeps the ask's
/// id, so the question, options and default it replaced are kept here, with the
/// time they were superseded, as the record of what was asked at that point.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AskRevision {
    pub revision: i64,
    pub question: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub options: Option<Vec<AskOption>>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub default_decision: Option<String>,
    pub superseded_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub questions: Option<Vec<FormQuestion>>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub previous: Option<open_again::PreviousOutcome>,
}

/// Durable reminder policy, separate from the dead-parent delivery-attempt cap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AskReminderState {
    pub count: i64,
    pub last_reminded_at: Option<i64>,
    pub revision: i64,
    pub updated_at: Option<i64>,
    /// Response-deadline anchor, absent until confirmed delivery. Proven legacy
    /// deliveries use the original ask time to preserve the old deadline.
    pub parent_delivered_at: Option<i64>,
}

pub const ASK_REMINDER_BASE_INTERVAL_MS: i64 = 3 * 60_000;
pub const ASK_REMINDER_MAX_INTERVAL_MS: i64 = 24 * 60 * 60_000;
pub const ASK_REMINDER_DEADLINE_WARNING_MS: i64 = 30_000;

impl AskReminderState {
    /// The first reminder keeps the old cadence; subsequent intervals double.
    pub fn interval_ms(&self) -> i64 {
        ASK_REMINDER_BASE_INTERVAL_MS
            .saturating_mul(1_i64 << self.count.clamp(0, 10))
            .min(ASK_REMINDER_MAX_INTERVAL_MS)
    }

    /// Fresh asks may use the immediate wake or the first busy-to-idle reminder.
    /// A veto-window warning is delivery-critical, not an ordinary periodic ping:
    /// allow one in the final cadence tick even if exponential backoff is longer.
    pub fn is_due(&self, ask: &AskRequest, now: i64) -> bool {
        self.deadline_warning_due(ask, now)
            || self.count == 0
            || self
                .last_reminded_at
                .is_none_or(|last| now.saturating_sub(last) >= self.interval_ms())
    }

    pub fn deadline_warning_due(&self, ask: &AskRequest, now: i64) -> bool {
        ask.silence_policy.as_ref().is_some_and(|policy| {
            policy.mode == SilencePolicyMode::VetoWindow
                && policy.wait_until.is_some_and(|deadline| {
                    let warning_at = deadline.saturating_sub(ASK_REMINDER_DEADLINE_WARNING_MS);
                    now >= warning_at
                        && now < deadline
                        && self.last_reminded_at.is_none_or(|last| last < warning_at)
                })
        })
    }
}

pub(crate) fn ask_reminder_state_conn(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Option<AskReminderState>> {
    conn.query_row(
        "SELECT reminder_count, last_reminded_at, revision, updated_at, parent_delivered_at
         FROM ask_requests WHERE request_id = ?1",
        [id],
        |row| {
            Ok(AskReminderState {
                count: row.get(0)?,
                last_reminded_at: row.get(1)?,
                revision: row.get(2)?,
                updated_at: row.get(3)?,
                parent_delivered_at: row.get(4)?,
            })
        },
    )
    .optional()
}

fn ask_revision_mismatch_conn(
    conn: &Connection,
    id: &str,
    expected_revision: Option<i64>,
) -> rusqlite::Result<bool> {
    let Some(expected) = expected_revision else {
        return Ok(false);
    };
    Ok(ask_reminder_state_conn(conn, id)?.is_some_and(|state| state.revision != expected))
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AskExtras {
    pub attachments: Vec<AskAttachment>,
    pub thread: Vec<AskThreadEntry>,
    pub resolution_at: Option<i64>,
    pub resolution: Option<String>,
    /// 1 for an ask as created; each in-place update adds one.
    pub revision: i64,
    pub updated_at: Option<i64>,
    /// Superseded revisions, oldest first.
    pub revisions: Vec<AskRevision>,
    /// The revision that was current when the answer landed.
    pub answered_revision: Option<i64>,
}

impl AskExtras {
    /// Option labels an earlier revision offered that the current one no longer does.
    fn removed_option_labels(&self, current: Option<&[AskOption]>) -> Vec<String> {
        let mut removed = Vec::new();
        for option in self
            .revisions
            .iter()
            .flat_map(|revision| revision.options.iter().flatten())
        {
            let still_offered = current
                .unwrap_or_default()
                .iter()
                .any(|current| current.label == option.label);
            if !still_offered && !removed.contains(&option.label) {
                removed.push(option.label.clone());
            }
        }
        removed
    }
}

/// The new decision framing for an open user ask. Every field is the full new
/// value (the caller has already merged omitted fields from the stored row).
/// `attachments` and `artifact_ids` replace the whole evidence set when present
/// and leave it untouched when absent.
#[derive(Debug, Clone)]
pub struct UpdateUserAskInput {
    pub request_id: String,
    pub asker_session_id: String,
    pub question: String,
    pub context: Option<String>,
    pub why_it_matters: Option<String>,
    pub reversibility: Option<f64>,
    pub scope: Option<String>,
    pub material_damage: Option<bool>,
    pub default_decision: Option<String>,
    pub options: Option<Vec<AskOption>>,
    pub answer_kind: Option<AskAnswerKind>,
    pub urgency: Option<AskUrgency>,
    /// The silence policy recomputed for the new framing. It is applied only when
    /// the framing actually changed, so a replayed update does not restart a veto window.
    pub silence_policy: Option<AskSilencePolicy>,
    pub attachments: Option<Vec<AskAttachment>>,
    pub artifact_ids: Option<Vec<String>>,
    pub at: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum UpdateUserAskResult {
    /// The ask was revised in place; its revision counter moved.
    Updated(AskRequest),
    /// The requested framing equals the stored one; nothing was written.
    Unchanged(AskRequest),
    NotFound,
    /// The ask exists but is not this session's user ask.
    NotAsker,
    AlreadyAnswered(AskRequest),
    /// Dismissed, canceled, auto-proceeded or consumed: no longer open.
    AlreadyResolved(AskRequest),
}

impl AskExtras {
    fn attachment_digests(&self) -> Vec<AskAttachmentDigest> {
        self.attachments
            .iter()
            .enumerate()
            .map(|(index, attachment)| AskAttachmentDigest {
                index,
                title: attachment.title.clone(),
                mime: attachment.mime.clone(),
                byte_count: attachment.byte_count,
            })
            .collect()
    }
}

/// Parse the strict vocabulary used by plan-approval asks and the Athena decision path.
pub fn parse_campaign_approval_answer(
    answer: &str,
) -> Result<CampaignApprovalAnswer, AskStoreError> {
    match answer.trim().to_ascii_lowercase().as_str() {
        "approve" | "approved" => return Ok(CampaignApprovalAnswer::Approve),
        "reject" | "rejected" => return Ok(CampaignApprovalAnswer::Reject),
        _ => {}
    }
    let value: serde_json::Value = serde_json::from_str(answer.trim())
        .map_err(|_| err("campaign approval answer must be approve, reject, or structured JSON"))?;
    match value.get("decision").and_then(serde_json::Value::as_str) {
        Some("approve" | "approved") => Ok(CampaignApprovalAnswer::Approve),
        Some("reject" | "rejected") => Ok(CampaignApprovalAnswer::Reject),
        Some("amend") => value
            .get("feedback")
            .filter(|feedback| {
                feedback
                    .as_object()
                    .is_some_and(|feedback| !feedback.is_empty())
            })
            .cloned()
            .map(CampaignApprovalAnswer::Amend)
            .ok_or_else(|| {
                err("campaign approval amendment requires a non-empty structured feedback object")
            }),
        _ => Err(err(
            "campaign approval decision must be approve, amend, or reject",
        )),
    }
}

fn json_err(e: impl std::fmt::Display) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(format!("ask json: {e}"))
}

/// Serialize an optional value to a JSON text column (None -> SQL NULL).
fn to_json<T: serde::Serialize>(v: &Option<T>) -> rusqlite::Result<SqlValue> {
    match v {
        None => Ok(SqlValue::Null),
        Some(value) => Ok(SqlValue::Text(
            serde_json::to_string(value).map_err(json_err)?,
        )),
    }
}

fn refs_json_for_new_ask(input: &RecordAskInput) -> rusqlite::Result<SqlValue> {
    to_json(&refs_for_new_ask(input))
}

fn refs_for_new_ask(input: &RecordAskInput) -> Option<&Vec<String>> {
    #[cfg(test)]
    if refs_write_enabled_for_mutation_proof() {
        return input.refs.as_ref();
    }
    let _ = input;
    None
}

#[cfg(test)]
thread_local! {
    static ENABLE_REFS_WRITE_FOR_MUTATION_PROOF: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn refs_write_enabled_for_mutation_proof() -> bool {
    ENABLE_REFS_WRITE_FOR_MUTATION_PROOF.with(std::cell::Cell::get)
}

#[cfg(test)]
fn set_refs_write_enabled_for_mutation_proof(value: bool) {
    ENABLE_REFS_WRITE_FOR_MUTATION_PROOF.with(|enabled| enabled.set(value));
}

/// Parse an optional JSON text column (NULL or malformed -> None, matching the
/// TS `parseJson` which swallows parse errors).
fn parse_json<T: serde::de::DeserializeOwned>(value: Option<String>) -> Option<T> {
    value.and_then(|s| serde_json::from_str(&s).ok())
}

fn extras_list_from_row<T: serde::de::DeserializeOwned>(
    row: &Row<'_>,
    column: &str,
    reject_invalid_json: bool,
) -> rusqlite::Result<Vec<T>> {
    let Some(json) = row.get::<_, Option<String>>(column)? else {
        return Ok(Vec::new());
    };
    match serde_json::from_str(&json) {
        Ok(entries) => Ok(entries),
        Err(error) if reject_invalid_json => Err(json_err(format!("invalid {column}: {error}"))),
        Err(_) => Ok(Vec::new()),
    }
}

fn extras_from_row(row: &Row<'_>, reject_invalid_json: bool) -> rusqlite::Result<AskExtras> {
    Ok(AskExtras {
        attachments: extras_list_from_row(row, "attachments_json", reject_invalid_json)?,
        thread: extras_list_from_row(row, "thread_json", reject_invalid_json)?,
        resolution_at: row.get("resolution_at")?,
        resolution: row.get("resolution")?,
        revision: row.get("revision")?,
        updated_at: row.get("updated_at")?,
        revisions: extras_list_from_row(row, "revisions_json", reject_invalid_json)?,
        answered_revision: row.get("answered_revision")?,
    })
}

pub(crate) fn ask_extras_conn(conn: &Connection, id: &str) -> rusqlite::Result<Option<AskExtras>> {
    ask_extras_conn_with_json_mode(conn, id, false)
}

// Mutations must not serialize a fallback empty list over unreadable stored data.
// Read-only projections stay lenient so historical asks remain displayable.
fn ask_extras_for_mutation_conn(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Option<AskExtras>> {
    ask_extras_conn_with_json_mode(conn, id, true)
}

fn ask_extras_conn_with_json_mode(
    conn: &Connection,
    id: &str,
    reject_invalid_json: bool,
) -> rusqlite::Result<Option<AskExtras>> {
    conn.prepare_cached(
        "SELECT attachments_json, thread_json, resolution_at, resolution, revision, updated_at,
                revisions_json, answered_revision
         FROM ask_requests WHERE request_id = ?1",
    )?
    .query_row(params![id], |row| {
        extras_from_row(row, reject_invalid_json)
            .map_err(|error| json_err(format!("ask {id}: {error}")))
    })
    .optional()
}

fn ask_artifacts_conn(
    conn: &Connection,
    request_id: &str,
) -> rusqlite::Result<Vec<crate::ArtifactRecord>> {
    map_ask_artifacts_conn(conn, request_id, |record, _| record)
}

fn map_ask_artifacts_conn<T>(
    conn: &Connection,
    request_id: &str,
    mut map: impl FnMut(crate::ArtifactRecord, i64) -> T,
) -> rusqlite::Result<Vec<T>> {
    let mut statement =
        conn.prepare_cached("SELECT artifact_id,ordinal FROM ask_artifact WHERE request_id=?1 AND is_current=1 ORDER BY COALESCE(current_ordinal,ordinal)")?;
    let artifact_ids = statement
        .query_map(params![request_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    artifact_ids
        .into_iter()
        .map(|(artifact_id, ordinal)| {
            crate::artifact::artifact_in_connection(conn, &artifact_id)?
                .map(|record| map(record, ordinal))
                .ok_or(rusqlite::Error::QueryReturnedNoRows)
        })
        .collect()
}

// Updates can put new evidence before older attachments kept for the thread.
// Choose by first-association order, retaining the display index for reviews.
fn newest_ask_artifact_pointers_conn(
    conn: &Connection,
    request_id: &str,
) -> rusqlite::Result<Vec<(usize, AskArtifactPointer)>> {
    let pointers = map_ask_artifacts_conn(conn, request_id, |record, ordinal| {
        (AskArtifactPointer::from(&record), ordinal)
    })?;
    Ok(newest_ask_artifact_pointers(pointers))
}

fn newest_ask_artifact_pointers(
    pointers: Vec<(AskArtifactPointer, i64)>,
) -> Vec<(usize, AskArtifactPointer)> {
    let mut newest_by_path = HashMap::new();
    for (pointer, ordinal) in &pointers {
        if let Some(path) = &pointer.source_path {
            let newest = newest_by_path.entry(path.clone()).or_insert(*ordinal);
            *newest = (*newest).max(*ordinal);
        }
    }
    pointers
        .into_iter()
        .enumerate()
        .filter_map(|(index, (pointer, ordinal))| {
            pointer
                .source_path
                .as_ref()
                .is_none_or(|path| newest_by_path.get(path) == Some(&ordinal))
                .then_some((index, pointer))
        })
        .collect()
}

fn existing_associations(artifact_ids: &[String]) -> Vec<crate::ArtifactAssociation> {
    artifact_ids
        .iter()
        .cloned()
        .map(crate::ArtifactAssociation::Existing)
        .collect()
}

fn insert_ask_artifacts_conn(
    conn: &Connection,
    request_id: &str,
    artifact_ids: &[String],
) -> rusqlite::Result<()> {
    let mut ordinal: i64 = conn.query_row(
        "SELECT COALESCE(MAX(ordinal) + 1, 0) FROM ask_artifact WHERE request_id=?1",
        params![request_id],
        |row| row.get(0),
    )?;
    let mut current_ordinal: i64 = conn.query_row(
        "SELECT COALESCE(MAX(COALESCE(current_ordinal,ordinal)) + 1, 0) FROM ask_artifact WHERE request_id=?1 AND is_current=1",
        [request_id],
        |row| row.get(0),
    )?;
    let revision: i64 = conn.query_row(
        "SELECT revision FROM ask_requests WHERE request_id=?1",
        [request_id],
        |row| row.get(0),
    )?;
    for artifact_id in artifact_ids {
        // Reactivating a former attachment preserves the revision that first
        // carried it. An already-current duplicate still fails the unique key.
        let restored = conn.execute(
            "UPDATE ask_artifact SET current_ordinal=?3,is_current=1
             WHERE request_id=?1 AND artifact_id=?2 AND is_current=0",
            params![request_id, artifact_id, current_ordinal],
        )?;
        if restored == 0 {
            conn.execute(
                "INSERT INTO ask_artifact(request_id,ordinal,artifact_id,current_ordinal,added_revision) VALUES (?1,?2,?3,?4,?5)",
                params![request_id, ordinal, artifact_id, current_ordinal, revision],
            )?;
        }
        ordinal = ordinal
            .checked_add(1)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        current_ordinal = current_ordinal
            .checked_add(1)
            .ok_or(rusqlite::Error::InvalidQuery)?;
    }
    Ok(())
}

/// Add only fields stored for this ask, preserving the legacy envelope without inventing response keys.
pub(crate) fn add_ask_extras_to_projection(
    conn: &Connection,
    request: &AskRequest,
    projection: &mut serde_json::Value,
) -> rusqlite::Result<()> {
    let Some(extras) = ask_extras_conn(conn, &request.request_id)? else {
        return Ok(());
    };
    let revision_deliver = conn.prepare_cached(
        "SELECT revision_deliver_revision,revision_deliver FROM ask_requests
         WHERE request_id=?1 AND revision_deliver_revision IS NOT NULL AND revision_deliver IS NOT NULL",
    )?.query_row([&request.request_id], |row| Ok((row.get(0)?, row.get(1)?))).optional()?;
    add_loaded_ask_extras(
        conn,
        request,
        projection,
        &WireExtras {
            extras,
            revision_deliver,
            answer_ids: response_photos::answer_artifact_ids_conn(conn, &request.request_id)?,
            form: forms::get_form_conn(conn, &request.request_id)?,
        },
        &newest_ask_artifact_pointers_conn(conn, &request.request_id)?,
    )
}

struct WireExtras {
    extras: AskExtras,
    revision_deliver: Option<(i64, String)>,
    answer_ids: Vec<String>,
    form: Option<AskForm>,
}

fn add_loaded_ask_extras(
    conn: &Connection,
    request: &AskRequest,
    projection: &mut serde_json::Value,
    loaded: &WireExtras,
    artifacts: &[(usize, AskArtifactPointer)],
) -> rusqlite::Result<()> {
    let WireExtras {
        extras,
        revision_deliver,
        answer_ids,
        form,
    } = loaded;
    let object = projection
        .as_object_mut()
        .ok_or_else(|| json_err("ask projection is not an object"))?;
    let mut digests = extras
        .attachment_digests()
        .into_iter()
        .map(|attachment| serde_json::to_value(attachment).map_err(json_err))
        .collect::<rusqlite::Result<Vec<_>>>()?;
    digests.extend(
        artifacts
            .iter()
            .map(|(_, pointer)| pointer)
            .map(|pointer| serde_json::to_value(pointer).map_err(json_err))
            .collect::<rusqlite::Result<Vec<_>>>()?,
    );
    if !digests.is_empty() {
        object.insert("attachments".to_string(), serde_json::Value::Array(digests));
    }
    if !extras.thread.is_empty() {
        object.insert(
            "thread".to_string(),
            thread::wire_entries(conn, &extras.thread)?,
        );
    }
    if let Some((revision, deliver)) = revision_deliver {
        object.insert(
            "revisionDeliver".into(),
            serde_json::json!({"revision":revision,"deliver":deliver}),
        );
    }
    if let Some(answered_at) = request.answered_at {
        object.insert("answeredAtMs".to_string(), serde_json::json!(answered_at));
    }
    if let (Some(resolution_at), Some(resolution)) = (extras.resolution_at, &extras.resolution) {
        object.insert(
            "resolutionAtMs".to_string(),
            serde_json::json!(resolution_at),
        );
        object.insert("resolution".to_string(), serde_json::json!(resolution));
    }
    // Revision fields appear only once an ask has been updated in place, so the
    // envelope of a never-edited ask is byte-identical to what readers saw before.
    if extras.revision > 1 {
        object.insert("revision".to_string(), serde_json::json!(extras.revision));
        if let Some(updated_at) = extras.updated_at {
            object.insert("updatedAtMs".to_string(), serde_json::json!(updated_at));
        }
        let mut revisions = serde_json::to_value(&extras.revisions).map_err(json_err)?;
        if let Some(revisions) = revisions.as_array_mut() {
            for revision in revisions {
                if let Some(revision) = revision.as_object_mut() {
                    revision.remove("previous");
                }
            }
        }
        object.insert("revisions".to_string(), revisions);
        if let Some(answered_revision) = extras.answered_revision {
            object.insert(
                "answeredRevision".to_string(),
                serde_json::json!(answered_revision),
            );
        }
    }
    if !answer_ids.is_empty() {
        projection["answerArtifactIds"] = serde_json::json!(answer_ids);
        projection["answerAttachments"] = response_photos::photo_pointers_conn(conn, answer_ids)?;
    }
    if let Some(form) = form {
        forms::add_form_projection(form, projection)?;
    }
    Ok(())
}

/// `list_pending_for_user`'s rows read on `conn`.
pub(crate) fn pending_for_user_in(
    c: &Connection,
    asker_session_id: Option<&str>,
) -> rusqlite::Result<Vec<AskRequest>> {
    match asker_session_id {
        Some(sid) => collect_asks(
            c,
            "SELECT * FROM ask_requests
             WHERE ((recipient_kind = 'user' AND asker_session_id = ?1)
                OR (recipient_kind = 'parent_session' AND parent_session_id = ?1))
               AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
             ORDER BY asked_at ASC",
            params![sid],
        ),
        None => collect_asks(
            c,
            "SELECT * FROM ask_requests WHERE recipient_kind = 'user' AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL ORDER BY asked_at ASC",
            [],
        ),
    }
}

/// Every ask that `list_pending_for_user` returns under some filter: pending
/// asks addressed to the user or to a parent session, whichever session asked.
pub(crate) fn pending_for_any_user_filter_in(c: &Connection) -> rusqlite::Result<Vec<AskRequest>> {
    collect_asks(
        c,
        "SELECT * FROM ask_requests
         WHERE recipient_kind IN ('user', 'parent_session')
           AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
         ORDER BY asked_at ASC, request_id ASC",
        [],
    )
}

/// One ask by id read on `conn`, whatever its state.
pub(crate) fn ask_by_id_in(
    c: &Connection,
    request_id: &str,
) -> rusqlite::Result<Option<AskRequest>> {
    c.query_row(
        "SELECT * FROM ask_requests WHERE request_id = ?1",
        [request_id],
        row_to_ask,
    )
    .optional()
}

/// Prepare + run a SELECT mapping each row to an AskRequest. Binding `stmt` to a
/// named local here (rather than as a trailing block expression in each method)
/// avoids the borrow-outlives-stmt lifetime error across the many list methods.
fn collect_asks(c: &Connection, sql: &str, p: impl Params) -> rusqlite::Result<Vec<AskRequest>> {
    let mut stmt = c.prepare(sql)?;
    let rows = stmt
        .query_map(p, row_to_ask)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

pub(crate) fn row_to_ask(row: &Row<'_>) -> rusqlite::Result<AskRequest> {
    #[cfg(feature = "test-support")]
    veto_timer::count_ask_body_read();
    let recipient_kind = AskRecipientKind::parse(&row.get::<_, String>("recipient_kind")?)
        .ok_or_else(|| json_err("bad recipient_kind"))?;
    let answer_kind = AskAnswerKind::parse(&row.get::<_, String>("answer_kind")?)
        .ok_or_else(|| json_err("bad answer_kind"))?;
    let urgency = AskUrgency::parse_or_normal(row.get::<_, Option<String>>("urgency")?.as_deref());
    let material_damage = row
        .get::<_, Option<i64>>("material_damage")?
        .map(|n| n != 0);
    let purpose = AskPurpose::parse(&row.get::<_, String>("purpose")?)
        .ok_or_else(|| json_err("bad purpose"))?;
    Ok(AskRequest {
        request_id: row.get("request_id")?,
        purpose,
        recipient_kind,
        asker_session_id: row.get("asker_session_id")?,
        task_id: row.get("task_id")?,
        parent_session_id: row.get("parent_session_id")?,
        owner_instance_id: row.get("owner_instance_id")?,
        question: row.get("question")?,
        context: row.get("context")?,
        why_it_matters: row.get("why_it_matters")?,
        reversibility: row.get("reversibility")?,
        scope: row.get("scope")?,
        material_damage,
        refs: parse_json::<Vec<String>>(row.get("refs_json")?),
        default_decision: row.get("default_decision")?,
        silence_policy: if recipient_kind == AskRecipientKind::Supervisor {
            None
        } else {
            parse_json::<AskSilencePolicy>(row.get("silence_policy_json")?)
        },
        options: parse_json::<Vec<AskOption>>(row.get("options_json")?),
        answer_kind,
        urgency,
        blocking: row.get::<_, i64>("blocking")? != 0,
        asked_at: row.get("asked_at")?,
        answered_at: row.get("answered_at")?,
        consumed_at: row.get("consumed_at")?,
        canceled_at: row.get("canceled_at")?,
        auto_proceeded_at: row.get("auto_proceeded_at")?,
        answer: row.get("answer")?,
        answered_by: row.get("answered_by")?,
        renudge_attempts: row.get("renudge_attempts")?,
        last_renudged_at: row.get("last_renudged_at")?,
    })
}

pub(crate) fn active_for_task_conn(
    c: &Connection,
    task_id: &str,
) -> rusqlite::Result<Option<AskRequest>> {
    // An active blocking parent ask holds the worker open, regardless of purpose.
    // Keep this predicate identical to claim_completing's active-ask guard.
    // Worker prompts answer prose asks first; tool-permission decisions are
    // addressed separately by their request IDs.
    c.query_row(
        "SELECT * FROM ask_requests
         WHERE task_id = ?1 AND blocking = 1 AND recipient_kind = 'parent_session'
           AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
         ORDER BY CASE WHEN purpose = 'tool_permission' THEN 1 ELSE 0 END,
                  asked_at DESC LIMIT 1",
        params![task_id],
        row_to_ask,
    )
    .optional()
}

pub(crate) fn latest_resolved_ask_at_conn(
    c: &Connection,
    task_id: &str,
) -> rusqlite::Result<Option<i64>> {
    // A resolution releases the worker before delivery is acknowledged, so use
    // the event timestamps rather than resolution_at (the delivery timestamp).
    // Keep this predicate identical to claim_completing's resolved-ask guard.
    c.query_row(
        "SELECT MAX(MAX(COALESCE(answered_at, 0), COALESCE(canceled_at, 0),
                     COALESCE(auto_proceeded_at, 0)))
         FROM ask_requests
         WHERE task_id = ?1 AND blocking = 1 AND recipient_kind = 'parent_session'
           AND (answered_at IS NOT NULL OR canceled_at IS NOT NULL
                OR auto_proceeded_at IS NOT NULL)",
        params![task_id],
        |row| row.get(0),
    )
}

pub(crate) fn record_ask_owner_seen_conn(
    conn: &Connection,
    request_id: &str,
    caller_session: &str,
    at_ms: i64,
    expected_revision: Option<i64>,
) -> rusqlite::Result<bool> {
    conn.execute(
        "UPDATE ask_requests SET owner_seen_at_ms=?3
         WHERE request_id=?1
           AND (?4 IS NULL OR revision=?4)
           AND (owner_seen_at_ms IS NULL OR owner_seen_at_ms < COALESCE(updated_at,asked_at))
           AND ?3 >= COALESCE(updated_at,asked_at)
           AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
           AND ?2 != '' AND
            ((recipient_kind='parent_session' AND parent_session_id=?2)
              OR (recipient_kind='user' AND asker_session_id=?2))",
        params![request_id, caller_session, at_ms, expected_revision],
    )
    .map(|changed| changed != 0)
}

pub(crate) fn get_ask_conn(conn: &Connection, id: &str) -> rusqlite::Result<Option<AskRequest>> {
    conn.query_row(
        "SELECT * FROM ask_requests WHERE request_id = ?1",
        params![id],
        row_to_ask,
    )
    .optional()
}

/// Board-visible asks of one session, pinned to the partial index that holds exactly
/// those rows (the plan test executes this constant).
pub const LIST_BOARD_ASKS_SQL: &str =
    "SELECT * FROM ask_requests INDEXED BY ask_requests_board_visible_idx
         WHERE recipient_kind = 'user'
           AND asker_session_id = ?1
           AND canceled_at IS NULL
           AND consumed_at IS NULL
         ORDER BY asked_at ASC, request_id ASC";

/// Board projection reads user asks that are still relevant to the session. Resolved
/// asks stay visible until consumed so the human can see the answer or default path.
pub(crate) fn list_board_asks_conn(
    conn: &Connection,
    asker_session_id: &str,
) -> rusqlite::Result<Vec<AskRequest>> {
    collect_asks(conn, LIST_BOARD_ASKS_SQL, params![asker_session_id])
}

pub(crate) fn record_ask_conn(
    conn: &Connection,
    input: &RecordAskInput,
) -> rusqlite::Result<AskRequest> {
    record_ask_conn_with_purpose_and_attachments(conn, AskPurpose::General, input, &[])
}

pub(crate) fn record_spec_convergence_ask_conn(
    conn: &Connection,
    input: &RecordAskInput,
    round: i64,
) -> rusqlite::Result<AskRequest> {
    if let Some(id) = input.request_id.as_deref() {
        if let Some(existing) = conn
            .query_row(
                "SELECT * FROM ask_requests WHERE request_id=?1",
                [id],
                row_to_ask,
            )
            .optional()?
        {
            return Ok(existing);
        }
    }
    let request = record_ask_conn(conn, input)?;
    conn.execute(
        "UPDATE ask_requests SET spec_round=?2 WHERE request_id=?1",
        params![request.request_id, round],
    )?;
    Ok(request)
}

/// Ask a campaign's owner about the slice plan of a round. A question already closed
/// under this id was about another plan of the same round, so it is opened again as a
/// new revision with its own wake; the earlier answer stays in the decision ledger.
/// Handing back the closed question would let that answer decide on the new plan.
pub(crate) fn ask_spec_owner_about_plan_conn(
    conn: &Connection,
    input: &RecordAskInput,
    round: i64,
    at: i64,
) -> rusqlite::Result<AskRequest> {
    let existing = record_spec_convergence_ask_conn(conn, input, round)?;
    if existing.answered_at.is_none()
        && existing.canceled_at.is_none()
        && existing.auto_proceeded_at.is_none()
        && existing.consumed_at.is_none()
    {
        return Ok(existing);
    }
    let extras = ask_extras_for_mutation_conn(conn, &existing.request_id)?.unwrap_or_default();
    let mut revisions = extras.revisions;
    revisions.push(AskRevision {
        revision: extras.revision,
        question: existing.question,
        options: existing.options,
        default_decision: existing.default_decision,
        superseded_at_ms: at,
        title: None,
        questions: None,
        previous: None,
    });
    conn.execute(
        "UPDATE ask_requests SET
           answer = NULL, answer_artifact_ids_json = NULL, answered_at = NULL, answered_by = NULL,
           answered_revision = NULL, answer_channel = NULL, resolution_at = NULL, resolution = NULL,
           delivered_at = NULL, consumed_at = NULL, canceled_at = NULL, auto_proceeded_at = NULL,
           asked_at = ?2, updated_at = ?2, revision = revision + 1, revisions_json = ?3
         WHERE request_id = ?1",
        params![
            existing.request_id,
            at,
            serde_json::to_string(&revisions).map_err(json_err)?
        ],
    )?;
    // The schema keeps the text of a closed question fixed, so it changes only now.
    conn.execute(
        "UPDATE ask_requests SET question = ?2, context = ?3, options_json = ?4,
           default_decision = ?5, silence_policy_json = ?6
         WHERE request_id = ?1",
        params![
            existing.request_id,
            repair_double_escaped_newlines(&input.question),
            repaired_prose(&input.context),
            to_json(&input.options)?,
            repaired_prose(&input.default_decision),
            to_json(&input.silence_policy)?,
        ],
    )?;
    let request =
        get_ask_conn(conn, &existing.request_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    crate::inbox::record_ask_wake_conn(conn, &request, at, false)?;
    Ok(request)
}

fn heartbeat_owner_lease_conn(
    conn: &Connection,
    owner_instance_id: &str,
    expires_at: i64,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO ask_owner_lease (owner_instance_id, expires_at, updated_at)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(owner_instance_id) DO UPDATE SET
           expires_at = excluded.expires_at,
           updated_at = excluded.updated_at",
        params![owner_instance_id, expires_at, now],
    )?;
    Ok(())
}

/// A pending refire owns the source's recovery path, including the interval
/// before it has a campaign row. Refuse competing owner answers in the same
/// transaction that would persist or consume them, rather than racing promotion.
pub(crate) fn ensure_no_spec_refire_for_ask_conn(
    connection: &Connection,
    ask: &AskRequest,
) -> rusqlite::Result<()> {
    if let Some(successor) =
        crate::campaign::live_spec_refire_successor_conn(connection, &ask.asker_session_id, None)?
    {
        return Err(refuse(AskRefusal::new(
            ASK_SPEC_REFIRE_PENDING,
            format!(
                "campaign {} has pending refire successor {successor}; wait for it to promote or terminalize before answering this source ask",
                ask.asker_session_id,
            ),
        )));
    }
    Ok(())
}

/// Repair model double-escaped newlines in a prose field bound for human
/// display. The discriminator is based on field content: a field with ZERO real
/// newlines that carries literal backslash-n pairs is unambiguously
/// double-escaped prose and would display visible \n\n; a field that already
/// has real newlines keeps its literal sequences verbatim, so an ask ABOUT
/// escape sequences survives its own subject matter.
fn repair_double_escaped_newlines(field: &str) -> String {
    if field.contains('\n') || !field.contains("\\n") {
        return field.to_string();
    }
    field.replace("\\n", "\n")
}

fn repaired_prose(field: &Option<String>) -> Option<String> {
    field.as_deref().map(repair_double_escaped_newlines)
}

pub(crate) fn record_ask_conn_with_purpose_and_attachments(
    conn: &Connection,
    purpose: AskPurpose,
    input: &RecordAskInput,
    attachments: &[AskAttachment],
) -> rusqlite::Result<AskRequest> {
    record_ask_conn_with_prepared_wake(
        conn,
        purpose,
        input,
        &new_ask_attachment_json(attachments)?,
        None,
    )
}

fn new_ask_attachment_json(attachments: &[AskAttachment]) -> rusqlite::Result<SqlValue> {
    if attachments.is_empty() {
        Ok(SqlValue::Null)
    } else {
        Ok(SqlValue::Text(
            serde_json::to_string(attachments).map_err(json_err)?,
        ))
    }
}

fn record_ask_conn_with_prepared_wake(
    conn: &Connection,
    purpose: AskPurpose,
    input: &RecordAskInput,
    attachments_json: &SqlValue,
    wake: Option<crate::inbox::PreparedAskWake>,
) -> rusqlite::Result<AskRequest> {
    // Derive answer shape from the ask when it was not explicitly chosen. An ask
    // carrying options is a choice for the external picker, not free text.
    let answer_kind = input.answer_kind.unwrap_or_else(|| {
        if input
            .options
            .as_ref()
            .is_some_and(|options| !options.is_empty())
        {
            AskAnswerKind::Single
        } else {
            AskAnswerKind::FreeForm
        }
    });
    let urgency = input.urgency.unwrap_or(AskUrgency::Normal);
    let asked_at = input.asked_at.unwrap_or_else(now_ms);
    let auto_proceeded_at = input
        .silence_policy
        .as_ref()
        .and_then(|policy| (policy.mode == SilencePolicyMode::Fyi).then_some(asked_at));
    let refs_json = refs_json_for_new_ask(input)?;
    let silence_json = to_json(&input.silence_policy)?;
    let options_json = to_json(&input.options)?;
    let id = match &input.request_id {
        Some(id) => id.clone(),
        None => mint_id(conn, "ask")?,
    };
    conn.execute(
        "INSERT INTO ask_requests (
           request_id, purpose, recipient_kind, asker_session_id, task_id, parent_session_id,
           owner_instance_id, question, context, why_it_matters, reversibility,
           scope, material_damage, refs_json, default_decision, silence_policy_json,
            options_json, answer_kind, urgency, blocking, asked_at, auto_proceeded_at, resolution_at,
            attachments_json
          ) VALUES (?1, ?24, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23)",
        params![
            id,
            input.recipient_kind.as_str(),
            input.asker_session_id,
            input.task_id,
            input.parent_session_id,
            input.owner_instance_id,
            repair_double_escaped_newlines(&input.question),
            repaired_prose(&input.context),
            repaired_prose(&input.why_it_matters),
            input.reversibility,
            input.scope,
            if input.material_damage.unwrap_or(false) { 1 } else { 0 },
            refs_json,
            repaired_prose(&input.default_decision),
            silence_json,
            options_json,
            answer_kind.as_str(),
            urgency.as_str(),
            if input.blocking.unwrap_or(false) { 1 } else { 0 },
            asked_at,
            auto_proceeded_at,
            auto_proceeded_at,
            attachments_json,
            purpose.as_str(),
        ],
    )?;
    if input.recipient_kind == AskRecipientKind::ParentSession {
        if let Some(owner_instance_id) = input.owner_instance_id.as_deref() {
            heartbeat_owner_lease_conn(
                conn,
                owner_instance_id,
                asked_at.saturating_add(ASK_OWNER_LEASE_TTL_MS),
                asked_at,
            )?;
        }
    }
    let request = conn.query_row(
        "SELECT * FROM ask_requests WHERE request_id = ?1",
        params![id],
        row_to_ask,
    )?;
    crate::inbox::record_ask_wake_with_body_conn(conn, &request, asked_at, false, wake)?;
    Ok(request)
}

/// Campaign drives have no plugin-side ask coordinator to wake their head. File the
/// initial reminder in the ask's transaction, so a crash cannot leave a durable ask
/// without its notification. The consult's caller owns delivery, not Broca, which
/// only owns consumption of the answer. Slice-local asks route through the asker
/// consult too: their task_id names a work item rather than the caller's session.
pub(crate) fn record_campaign_ask_wake_conn(
    conn: &Connection,
    ask: &AskRequest,
) -> rusqlite::Result<()> {
    crate::inbox::record_ask_wake_conn(conn, ask, ask.asked_at, false)?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilingHead {
    Inherited,
    Trusted(String),
    Unavailable,
}

pub(crate) fn record_filing_head(
    conn: &Connection,
    id: &str,
    filing_head: &FilingHead,
) -> rusqlite::Result<()> {
    // NULL keeps legacy and non-head inheritance. The empty value marks an
    // unavailable identity so edits cannot mistake it for inheritance.
    let head = match filing_head {
        FilingHead::Inherited => None,
        FilingHead::Trusted(head) if !head.trim().is_empty() => Some(head.as_str()),
        FilingHead::Trusted(_) => return Err(rusqlite::Error::InvalidQuery),
        FilingHead::Unavailable => Some(""),
    };
    if let Some(head) = head {
        conn.execute(
            "UPDATE ask_requests SET filing_head_agent_id=?2 WHERE request_id=?1",
            params![id, head],
        )?;
    }
    Ok(())
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AskPushDelivery {
    pub ask_id: String,
    /// The receipt key for one phone route: the attested fingerprint, suffixed
    /// with the route environment when the phone has several routes. Legacy
    /// rows and roster-read failures carry a name here instead.
    pub device: String,
    pub sent_at: i64,
    pub kind: String,
    pub apns_status: String,
    /// The phone's attested Callosum fingerprint. `None` marks a receipt that
    /// names no phone (a failed roster read), which never skips a phone.
    pub device_fingerprint: Option<String>,
    /// The Callosum peer name, kept for audit only; names are not unique.
    pub device_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WorkSurfacePendingAsks {
    pub parent_asks: Vec<AskRequest>,
    pub user_asks: Vec<AskRequest>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AskAnswerAuthority {
    Authorized,
    NotFound,
    SupervisorOnly,
    Denied {
        required_authority: &'static str,
    },
    /// No caller identity reached the check at all. Distinct from Denied
    /// because the two need OPPOSITE responses: an audience refusal means
    /// stop, an identity gap means the transport dropped the caller and a
    /// retry (or the relief valve) may work. A predicate given nothing must
    /// not render as a policy verdict - the caller it misdirects would hunt an
    /// outage instead of retrying the transport or supplying caller identity.
    IdentityMissing {
        required_authority: &'static str,
    },
}

const USER_ANSWER_AUTHORITY: &str = "the operator's authenticated device";
const PARENT_ANSWER_AUTHORITY: &str =
    "the addressed parent session or the operator's authenticated device";

// Binary prefix bounds let SQLite seek the request-id primary key. LIKE would
// fold ASCII case and cannot use that index's binary collation.
const PENDING_OWNER_LOOP_ASKS_SQL: &str = "SELECT * FROM ask_requests
    WHERE request_id >= 'owner-loop-' AND request_id < 'owner-loop.'
      AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
    ORDER BY asked_at ASC";

/// The unanswered asks a consult raised to its owner (`?1` is the consult id),
/// newest first. A campaign accepts work(action="prompt") only while one of
/// these is pending, so the stall notice reads the same predicate before it
/// suggests a prompt.
const PENDING_CONSULT_OWNER_ASKS_SQL: &str = "SELECT * FROM ask_requests
    WHERE asker_session_id = ?1 AND recipient_kind = 'parent_session'
      AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
    ORDER BY asked_at DESC, rowid DESC";

/// Whether `list_pending_consult_owner_asks` would return any ask for this consult.
pub(crate) fn has_pending_consult_owner_ask_conn(
    connection: &Connection,
    consult_id: &str,
) -> rusqlite::Result<bool> {
    connection.query_row(
        &format!("SELECT EXISTS({PENDING_CONSULT_OWNER_ASKS_SQL})"),
        params![consult_id],
        |row| row.get(0),
    )
}

const WORK_SURFACE_PARENT_ASKS_SQL: &str =
    "SELECT a.* FROM ask_requests a INDEXED BY ask_requests_parent_pending_idx
     WHERE a.recipient_kind = 'parent_session'
       AND a.parent_session_id = ?1
       AND a.answered_at IS NULL
       AND a.canceled_at IS NULL
       AND a.auto_proceeded_at IS NULL
       AND (
         EXISTS (
           SELECT 1 FROM manager_task t
            WHERE t.background_task_id = a.task_id
              AND t.parent_directory = ?2
         )
         OR EXISTS (
           SELECT 1 FROM consult c
           WHERE c.consult_id = COALESCE(a.task_id, a.asker_session_id)
             AND c.caller_directory = ?2
         )
       )
     ORDER BY a.asked_at ASC, a.request_id ASC";

const WORK_SURFACE_USER_ASKS_SQL: &str = "SELECT scoped.* FROM (
       SELECT a.*
       FROM primary_session_evidence n
       JOIN ask_requests a INDEXED BY ask_requests_user_asker_pending_idx
         ON a.asker_session_id = n.session_id
       WHERE n.directory = ?1
         AND a.recipient_kind = 'user'
         AND a.answered_at IS NULL
         AND a.canceled_at IS NULL
         AND a.auto_proceeded_at IS NULL
       UNION
       SELECT a.*
       FROM consult c
       JOIN ask_requests a INDEXED BY ask_requests_user_asker_pending_idx
         ON a.asker_session_id = c.consult_id
       WHERE c.caller_directory = ?1
         AND a.recipient_kind = 'user'
         AND a.answered_at IS NULL
         AND a.canceled_at IS NULL
         AND a.auto_proceeded_at IS NULL
       UNION
       SELECT a.*
       FROM manager_task t
       JOIN ask_requests a INDEXED BY ask_requests_user_task_pending_idx
         ON a.task_id = t.background_task_id
       WHERE t.parent_directory = ?1
         AND a.recipient_kind = 'user'
         AND a.answered_at IS NULL
         AND a.canceled_at IS NULL
         AND a.auto_proceeded_at IS NULL
     ) scoped
     ORDER BY scoped.asked_at ASC, scoped.request_id ASC";

impl AlfonsoCoreStore {
    /// Repair a campaign's initial notification without creating a second wake.
    pub fn ensure_campaign_ask_wake(&self, ask: &AskRequest) -> Result<(), AskStoreError> {
        self.inbox_record_ask_wake(&ask.request_id, ask.asked_at, false)
            .map(|_| ())
            .map_err(err)
    }

    pub fn ask_reminder_state(&self, id: &str) -> Result<Option<AskReminderState>, AskStoreError> {
        self.with_read(|conn| ask_reminder_state_conn(conn, id))
            .map_err(err)
    }
    pub fn record_ask_push_delivery(&self, row: &AskPushDelivery) -> Result<(), AskStoreError> {
        self.record_ask_push_delivery_with_key(row, None)
    }

    pub fn record_ask_push_delivery_with_key(
        &self,
        row: &AskPushDelivery,
        delivery_key: Option<&str>,
    ) -> Result<(), AskStoreError> {
        self.record_ask_push_delivery_with_retry_policy(row, delivery_key, PushRetryPolicy::Status)
    }

    pub fn record_ask_push_delivery_with_retry_policy(
        &self,
        row: &AskPushDelivery,
        delivery_key: Option<&str>,
        retry_policy: PushRetryPolicy,
    ) -> Result<(), AskStoreError> {
        self.record_push_receipts(delivery_key, [(row, retry_policy)])
    }

    /// The `device` values that already hold an accepted (`200`) or possibly-sent
    /// receipt for this ask and delivery key. A keyed redispatch sends only to
    /// devices outside this set, so a phone whose earlier push failed is retried
    /// while a phone that already received the push is not sent it again.
    /// Only receipts that name an attested phone fingerprint count: a legacy
    /// receipt keyed by a peer name cannot say which of two same-named phones
    /// it covered.
    pub fn ask_accepted_push_devices_for_key(
        &self,
        id: &str,
        delivery_key: &str,
    ) -> Result<std::collections::HashSet<String>, AskStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT DISTINCT device FROM ask_push_delivery WHERE ask_id=?1 AND delivery_key=?2 AND device_fingerprint IS NOT NULL AND (apns_status LIKE '200%' OR apns_status LIKE 'may_have_been_sent:%')",
            )?;
            let devices = statement
                .query_map(params![id, delivery_key], |row| row.get::<_, String>(0))?
                .collect::<Result<_, _>>()?;
            Ok(devices)
        })
        .map_err(err)
    }

    pub fn list_pending_owner_loop_asks(&self) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|connection| collect_asks(connection, PENDING_OWNER_LOOP_ASKS_SQL, []))
            .map_err(err)
    }

    /// The unanswered asks a consult raised to its owner, newest first. Campaign
    /// parks use many request-id formats, so identity comes from the asker and
    /// recipient, not a prefix allowlist. A slice-local ask can name a work item
    /// in `task_id` while still being raised by the campaign to its owner.
    pub fn list_pending_consult_owner_asks(
        &self,
        consult_id: &str,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|connection| {
            collect_asks(
                connection,
                PENDING_CONSULT_OWNER_ASKS_SQL,
                params![consult_id],
            )
        })
        .map_err(err)
    }

    /// Pending asks visible to this caller. Parent asks are limited to the current project and
    /// addressed to the caller's session; user asks are also limited to the project but are
    /// returned separately rather than as asks addressed to that session.
    pub fn list_pending_work_surface_asks(
        &self,
        caller_session_id: &str,
        caller_directory: &str,
    ) -> Result<WorkSurfacePendingAsks, AskStoreError> {
        let directory = prefrontal_core::directory_key(caller_directory);
        self.with_read(|connection| {
            Ok(WorkSurfacePendingAsks {
                parent_asks: collect_asks(
                    connection,
                    WORK_SURFACE_PARENT_ASKS_SQL,
                    params![caller_session_id, directory],
                )?,
                user_asks: collect_asks(
                    connection,
                    WORK_SURFACE_USER_ASKS_SQL,
                    params![directory],
                )?,
            })
        })
        .map_err(err)
    }

    /// Only a named parent or the operator can answer. The asker of a user ask
    /// is not its addressee.
    pub fn ask_answer_authority(
        &self,
        request_id: &str,
        caller_session_id: Option<&str>,
        operator_authenticated: bool,
    ) -> Result<AskAnswerAuthority, AskStoreError> {
        self.with_read(|connection| {
            let Some(request) = get_ask_conn(connection, request_id)? else {
                return Ok(AskAnswerAuthority::NotFound);
            };
            if request.recipient_kind == AskRecipientKind::Supervisor {
                return Ok(AskAnswerAuthority::SupervisorOnly);
            }
            let caller_session_id = caller_session_id.filter(|session| !session.is_empty());
            let exact_addressee = match request.recipient_kind {
                AskRecipientKind::User | AskRecipientKind::Supervisor => false,
                AskRecipientKind::ParentSession => {
                    // Both sides must be present: a parentless record and an unstamped
                    // caller compare equal as absences, which is not an addressee match.
                    match (caller_session_id, request.parent_session_id.as_deref()) {
                        (Some(caller), Some(parent)) => !parent.is_empty() && caller == parent,
                        _ => false,
                    }
                }
            };
            if exact_addressee || operator_authenticated {
                return Ok(AskAnswerAuthority::Authorized);
            }

            let required_authority = match request.recipient_kind {
                AskRecipientKind::User | AskRecipientKind::Supervisor => USER_ANSWER_AUTHORITY,
                AskRecipientKind::ParentSession => PARENT_ANSWER_AUTHORITY,
            };
            if caller_session_id.is_none() {
                return Ok(AskAnswerAuthority::IdentityMissing { required_authority });
            }
            Ok(AskAnswerAuthority::Denied { required_authority })
        })
        .map_err(err)
    }

    pub fn ask_has_accepted_push(&self, ask_id: &str, kind: &str) -> Result<bool, AskStoreError> {
        // This query gates settlement cleanup, not a delivery receipt. An
        // ambiguous submit can have left a visible banner and needs cleanup too.
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_push_delivery WHERE ask_id=?1 AND kind=?2 AND (apns_status LIKE '200%' OR apns_status LIKE 'may_have_been_sent:%'))",
                params![ask_id, kind],
                |row| row.get::<_, i64>(0),
            ).map(|present| present != 0)
        }).map_err(err)
    }

    /// Round zero can predate keyed receipts; later rounds must never inherit
    /// an earlier round's accepted delivery when deciding whether to retract.
    pub fn ask_has_accepted_push_for_key(
        &self,
        ask_id: &str,
        kind: &str,
        delivery_key: &str,
        include_legacy: bool,
    ) -> Result<bool, AskStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_push_delivery WHERE ask_id=?1 AND kind=?2
                 AND (delivery_key=?3 OR (?4 AND delivery_key IS NULL))
                 AND (apns_status LIKE '200%' OR apns_status LIKE 'may_have_been_sent:%'))",
                params![ask_id, kind, delivery_key, include_legacy],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    fn ask_get_row(&self, id: &str) -> rusqlite::Result<Option<AskRequest>> {
        self.with_read(|c| {
            c.query_row(
                "SELECT * FROM ask_requests WHERE request_id = ?1",
                params![id],
                row_to_ask,
            )
            .optional()
        })
        .map_err(|e| rusqlite::Error::InvalidParameterName(e.to_string()))
    }

    /// Record a convergence ask and its explicit round in the same transaction,
    /// leaving the context available for the prose shown to the campaign owner.
    pub fn record_spec_convergence_ask(
        &self,
        input: &RecordAskInput,
        round: i64,
    ) -> Result<AskRequest, AskStoreError> {
        self.with_conn(|conn| {
            let transaction = crate::board_generations::transaction(conn)?;
            let request = record_spec_convergence_ask_conn(&transaction, input, round)?;
            transaction.commit()?;
            Ok(request)
        })
        .map_err(err)
    }

    /// Record an ask and its already-validated attachment snapshot in one SQLite write.
    pub fn record_with_attachments(
        &self,
        input: &RecordAskInput,
        attachments: &[AskAttachment],
        max_total_bytes: i64,
    ) -> Result<AskRequest, AskStoreError> {
        self.record_with_attachments_and_artifacts(input, attachments, &[], max_total_bytes)
    }

    /// Record inline compatibility bytes and durable artifact associations atomically.
    pub fn record_with_attachments_and_artifacts(
        &self,
        input: &RecordAskInput,
        attachments: &[AskAttachment],
        artifact_ids: &[String],
        max_total_bytes: i64,
    ) -> Result<AskRequest, AskStoreError> {
        self.record_with_purpose_attachments_and_artifacts(
            AskPurpose::General,
            input,
            attachments,
            artifact_ids,
            max_total_bytes,
        )
    }

    pub fn record_with_purpose_attachments_and_artifacts(
        &self,
        purpose: AskPurpose,
        input: &RecordAskInput,
        attachments: &[AskAttachment],
        artifact_ids: &[String],
        max_total_bytes: i64,
    ) -> Result<AskRequest, AskStoreError> {
        self.record_with_tool_completion(
            purpose,
            input,
            attachments,
            artifact_ids,
            max_total_bytes,
            None,
        )
    }

    pub fn record_with_tool_completion(
        &self,
        purpose: AskPurpose,
        input: &RecordAskInput,
        attachments: &[AskAttachment],
        artifact_ids: &[String],
        max_total_bytes: i64,
        completion: Option<&AskCompletionCall>,
    ) -> Result<AskRequest, AskStoreError> {
        self.record_with_head_routing(
            purpose,
            input,
            attachments,
            artifact_ids,
            max_total_bytes,
            completion,
            None,
            &FilingHead::Inherited,
        )
    }

    pub fn record_with_head_routing(
        &self,
        purpose: AskPurpose,
        input: &RecordAskInput,
        attachments: &[AskAttachment],
        artifact_ids: &[String],
        max_total_bytes: i64,
        completion: Option<&AskCompletionCall>,
        head: Option<&str>,
        filing_head: &FilingHead,
    ) -> Result<AskRequest, AskStoreError> {
        let associations = existing_associations(artifact_ids);
        self.record_ask_and_hold(
            purpose,
            input,
            attachments,
            &associations,
            max_total_bytes,
            None,
            completion,
            head,
            filing_head,
            None,
        )
        .map(|(request, _)| request)
    }

    /// Record the question of a requested review and the review itself, or neither.
    pub fn record_with_review(
        &self,
        purpose: AskPurpose,
        input: &RecordAskInput,
        artifact_ids: &[String],
        max_total_bytes: i64,
        completion: Option<&AskCompletionCall>,
        head: Option<&str>,
        filing_head: &FilingHead,
        review: &crate::reviews::CreateReviewInput,
    ) -> Result<AskRequest, AskStoreError> {
        let associations = existing_associations(artifact_ids);
        self.record_ask_and_hold(
            purpose,
            input,
            &[],
            &associations,
            max_total_bytes,
            None,
            completion,
            head,
            filing_head,
            Some(review),
        )
        .map(|(request, _)| request)
    }

    /// Record an ask, its inline attachments, and its artifact associations in
    /// one transaction, minting any committed uploads in that same transaction.
    /// A failed insert (for example a second open question for the task) leaves
    /// no ask, no artifact and every upload still committed for a retry.
    /// Returns the ask and the associated artifact ids in association order.
    pub fn record_with_attachments_and_associations(
        &self,
        input: &RecordAskInput,
        attachments: &[AskAttachment],
        associations: &[crate::ArtifactAssociation],
        max_total_bytes: i64,
    ) -> Result<(AskRequest, Vec<String>), AskStoreError> {
        self.record_with_purpose_attachments_and_associations(
            AskPurpose::General,
            input,
            attachments,
            associations,
            max_total_bytes,
        )
    }

    pub fn record_held_worker_ask(
        &self,
        input: &RecordAskInput,
        attachments: &[AskAttachment],
        associations: &[crate::ArtifactAssociation],
        max_total_bytes: i64,
        hold: &crate::held_worker_ask::HeldWorkerAsk<'_>,
    ) -> Result<(AskRequest, Vec<String>), AskStoreError> {
        self.record_ask_and_hold(
            AskPurpose::General,
            input,
            attachments,
            associations,
            max_total_bytes,
            Some(hold),
            None,
            None,
            &FilingHead::Inherited,
            None,
        )
    }

    fn record_with_purpose_attachments_and_associations(
        &self,
        purpose: AskPurpose,
        input: &RecordAskInput,
        attachments: &[AskAttachment],
        associations: &[crate::ArtifactAssociation],
        max_total_bytes: i64,
    ) -> Result<(AskRequest, Vec<String>), AskStoreError> {
        self.record_ask_and_hold(
            purpose,
            input,
            attachments,
            associations,
            max_total_bytes,
            None,
            None,
            None,
            &FilingHead::Inherited,
            None,
        )
    }

    fn record_ask_and_hold(
        &self,
        purpose: AskPurpose,
        input: &RecordAskInput,
        attachments: &[AskAttachment],
        associations: &[crate::ArtifactAssociation],
        max_total_bytes: i64,
        hold: Option<&crate::held_worker_ask::HeldWorkerAsk<'_>>,
        completion: Option<&AskCompletionCall>,
        head: Option<&str>,
        filing_head: &FilingHead,
        review: Option<&crate::reviews::CreateReviewInput>,
    ) -> Result<(AskRequest, Vec<String>), AskStoreError> {
        let total: i64 = attachments
            .iter()
            .map(|attachment| attachment.byte_count)
            .sum();
        if total > max_total_bytes {
            return Err(AskStoreError(format!(
                "ask attachments exceed total limit of {max_total_bytes} bytes"
            )));
        }
        crate::artifact::validate_artifact_associations(associations)
            .map_err(|error| AskStoreError(error.to_string()))?;
        let attachments_json = new_ask_attachment_json(attachments).map_err(err)?;
        let prepare_wake = input.recipient_kind == AskRecipientKind::ParentSession
            && !input
                .silence_policy
                .as_ref()
                .is_some_and(|p| p.mode == SilencePolicyMode::Fyi)
            && (purpose != AskPurpose::ToolPermission || input.blocking == Some(true));
        let mut input = std::borrow::Cow::Borrowed(input);
        if prepare_wake && input.request_id.is_none() {
            input.to_mut().request_id =
                Some(self.with_read(|conn| mint_id(conn, "ask")).map_err(err)?);
        }
        loop {
            let (work, wake) = if prepare_wake {
                let work = self
                    .with_read(|conn| {
                        crate::inbox::ask_wake_work_item(conn, input.task_id.as_deref())
                    })
                    .map_err(err)?;
                let wake = crate::inbox::WorkerQuestion {
                    request_id: input
                        .request_id
                        .as_deref()
                        .expect("prepared asks have an id"),
                    task_id: input.task_id.as_deref(),
                    purpose,
                    question: &repair_double_escaped_newlines(&input.question),
                    context: repaired_prose(&input.context).as_deref(),
                    why_it_matters: repaired_prose(&input.why_it_matters).as_deref(),
                    options: &input.options,
                    default_decision: repaired_prose(&input.default_decision).as_deref(),
                    refs: refs_for_new_ask(&input).map(Vec::as_slice),
                    scope: input.scope.as_deref(),
                }
                .prepare_initial_wake(work.as_deref())
                .map_err(err)?;
                (work, Some(wake))
            } else {
                (None, None)
            };
            let written = self
                .with_conn(|conn| {
                    let transaction = crate::board_generations::transaction(conn)?;
                    // Rebuild the wake outside the writer if the worker's work item changed.
                    if wake.is_some()
                        && crate::inbox::ask_wake_work_item(&transaction, input.task_id.as_deref())?
                            != work
                    {
                        return Ok(None);
                    }
                    if let Some(review) = review {
                        crate::reviews::create_with_question_tx(&transaction, review)?;
                    }
                    let routing = if purpose == AskPurpose::General {
                        supervisor::routed_input(
                            &transaction,
                            &input,
                            head,
                            self.send_supervisor_v2(),
                        )?
                    } else {
                        None
                    };
                    let request = record_ask_conn_with_prepared_wake(
                        &transaction,
                        purpose,
                        routing
                            .as_ref()
                            .map_or(input.as_ref(), |(_, routed)| routed),
                        &attachments_json,
                        wake,
                    )?;
                    crate::agent_move::refuse_new_released_ask(&transaction, &request.request_id)?;
                    record_filing_head(&transaction, &request.request_id, filing_head)?;
                    let artifact_ids =
                        crate::artifact::resolve_artifact_associations_in_transaction(
                            &transaction,
                            associations,
                        )?;
                    insert_ask_artifacts_conn(&transaction, &request.request_id, &artifact_ids)?;
                    if let Some((recipient, _)) = routing {
                        supervisor::finish_filing(
                            &transaction,
                            &request,
                            head.unwrap(),
                            &recipient,
                            input.silence_policy,
                        )?;
                    }
                    if let Some(origin) = completion {
                        tool_completion::arm(&transaction, &request, origin, false)?;
                    }
                    if let Some(hold) = hold {
                        let mut metadata = serde_json::json!({});
                        let minted_ids: Vec<_> = artifact_ids
                            .iter()
                            .zip(associations)
                            .filter_map(|(id, association)| {
                                (!matches!(association, crate::ArtifactAssociation::Existing(_)))
                                    .then_some(id)
                            })
                            .collect();
                        if !minted_ids.is_empty() {
                            metadata["artifact_ids"] = serde_json::json!(minted_ids);
                            if minted_ids.len() == 1 {
                                metadata["artifact_id"] = serde_json::json!(minted_ids[0]);
                            }
                        }
                        crate::held_worker_ask::record_conn(
                            &transaction,
                            hold,
                            &request.request_id,
                            request
                                .task_id
                                .as_deref()
                                .ok_or(rusqlite::Error::InvalidQuery)?,
                            &metadata,
                        )?;
                    }
                    transaction.commit()?;
                    Ok(Some((request, artifact_ids)))
                })
                .map_err(err)?;
            if let Some(written) = written {
                return Ok(written);
            }
        }
    }

    /// Render the ask envelope, including its answer-photo capability.
    pub fn ask_wire_projection(
        &self,
        request: &AskRequest,
    ) -> Result<serde_json::Value, AskStoreError> {
        self.ask_wire_projection_with_hire_titles(request, false)
    }

    pub fn ask_wire_projection_with_hire_titles(
        &self,
        request: &AskRequest,
        include_hire_change_titles: bool,
    ) -> Result<serde_json::Value, AskStoreError> {
        self.with_read(|conn| ask_wire_projection_in(conn, request, include_hire_change_titles))
            .map_err(err)
    }

    /// Check if the initial notice was still awaiting its receipt when the prompt arrived.
    pub fn initial_ask_notice_was_in_flight(
        &self,
        ask: &AskRequest,
        revision: i64,
        prompt_at_ms: i64,
    ) -> Result<bool, AskStoreError> {
        let Some(parent) = ask.parent_session_id.as_deref() else {
            return Ok(false);
        };
        let framing = crate::effects::ask_reminder_framing_key(ask, revision);
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(
                  SELECT 1 FROM inbox_item i JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
                  JOIN inbox_attempt_member m ON m.attempt_id=a.attempt_id AND m.item_id=i.item_id
                  WHERE i.family='ask_wake' AND m.kept=1 AND m.classification='body'
                    AND json_extract(i.source_json,'$.key')=?1
                    AND json_extract(a.address_json,'$.session')=?2
                    AND json_extract(i.source_json,'$.framing_key')=?3
                    AND ?4<>'' AND instr(json_extract(i.notice_json,'$.content.text'),?4)>0
                    AND a.sending_at_ms < ?5
                    AND ((i.state='in_flight' AND a.phase='sending' AND a.body_cleared=0)
                         OR (i.state='landed' AND i.landing_kind='body' AND i.terminal_at_ms>=?5)))",
                rusqlite::params![ask.request_id, parent, framing, ask.question, prompt_at_ms],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    /// Render a list with one shared delivery and answer-photo capability query.
    pub fn ask_wire_projections(
        &self,
        requests: &[AskRequest],
    ) -> Result<Vec<serde_json::Value>, AskStoreError> {
        self.ask_wire_projections_with_hire_titles(requests, false)
    }

    pub fn ask_wire_projections_with_hire_titles(
        &self,
        requests: &[AskRequest],
        include_hire_change_titles: bool,
    ) -> Result<Vec<serde_json::Value>, AskStoreError> {
        #[cfg(feature = "test-support")]
        self.ask_list_projected_rows
            .fetch_add(requests.len(), std::sync::atomic::Ordering::Relaxed);
        self.with_read(|conn| ask_wire_projections_in(conn, requests, include_hire_change_titles))
            .map_err(err)
    }

    #[cfg(feature = "test-support")]
    pub fn ask_list_projected_row_count(&self) -> usize {
        self.ask_list_projected_rows
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Remember the addressee's first explicit read of the question's current version.
    /// Project-wide visibility alone does not prove that the answering session
    /// saw the question, so this uses the same exact addressee as work prompts.
    pub fn record_ask_owner_seen(
        &self,
        request_id: &str,
        caller_session: &str,
        at_ms: i64,
    ) -> Result<bool, AskStoreError> {
        self.with_board_input(|conn| {
            record_ask_owner_seen_conn(conn, request_id, caller_session, at_ms, None)
        })
        .map_err(err)
    }

    /// The transport resolves the subject before calling this seam. A repeated
    /// filing cannot move an already attributed ask to a different head.
    pub fn bind_ask_head_agent(&self, id: &str, agent_id: &str) -> Result<bool, AskStoreError> {
        self.with_board_input(|conn| {
            conn.execute(
                "UPDATE ask_requests SET head_agent_id=?2 WHERE request_id=?1 AND head_agent_id IS NULL",
                params![id, agent_id],
            )
        })
        .map(|changed| changed != 0)
        .map_err(err)
    }

    pub fn ask_filing_head(&self, id: &str) -> Result<FilingHead, AskStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT filing_head_agent_id FROM ask_requests WHERE request_id=?1",
                [id],
                |row| {
                    Ok(match row.get::<_, Option<String>>(0)? {
                        None => FilingHead::Inherited,
                        Some(head) if head.is_empty() => FilingHead::Unavailable,
                        Some(head) => FilingHead::Trusted(head),
                    })
                },
            )
        })
        .map_err(err)
    }

    #[cfg(feature = "fault-seams")]
    pub fn fail_next_head_user_ask_activity_lookup(&self) {
        self.fail_next_head_user_ask_activity_lookup
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn is_head_user_ask(&self, id: &str) -> Result<bool, AskStoreError> {
        #[cfg(feature = "fault-seams")]
        if self
            .fail_next_head_user_ask_activity_lookup
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(AskStoreError(
                "injected head user ask activity lookup failure".into(),
            ));
        }
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1 AND recipient_kind='user' AND head_agent_id IS NOT NULL)",
                [id],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    /// The last answer for a worker, including consumed answers. A newly pending
    /// question must not hide the receipt for the answer the parent just sent.
    pub fn latest_answered_ask_for_task(
        &self,
        task_id: &str,
    ) -> Result<Option<AskRequest>, AskStoreError> {
        self.with_conn(|conn| conn.query_row(
            "SELECT * FROM ask_requests WHERE task_id=?1 AND answered_at IS NOT NULL ORDER BY answered_at DESC, request_id DESC LIMIT 1",
            [task_id], row_to_ask).optional()).map_err(err)
    }

    pub fn ask_attachment_content(
        &self,
        request_id: &str,
        index: usize,
    ) -> Result<Option<AskAttachment>, AskStoreError> {
        self.with_conn(|conn| {
            Ok(ask_extras_conn(conn, request_id)?
                .and_then(|extras| extras.attachments.get(index).cloned()))
        })
        .map_err(err)
    }

    pub fn ask_artifact_pointers(
        &self,
        request_id: &str,
    ) -> Result<Vec<AskArtifactPointer>, AskStoreError> {
        self.with_conn(|conn| {
            map_ask_artifacts_conn(conn, request_id, |record, _| {
                AskArtifactPointer::from(&record)
            })
        })
        .map_err(err)
    }

    /// One current copy per source path, with its original display index so
    /// the first attachment can still be recognized as the linked review's subject.
    pub fn ask_artifact_refresh_candidates(
        &self,
        request_id: &str,
    ) -> Result<Vec<(usize, AskArtifactPointer)>, AskStoreError> {
        self.with_conn(|conn| newest_ask_artifact_pointers_conn(conn, request_id))
            .map_err(err)
    }

    /// Publish bytes prepared outside the writer only while the compared copy
    /// is still current. Historical associations and notes remain untouched.
    pub fn refresh_ask_artifact(
        &self,
        request_id: &str,
        session: &str,
        previous: &str,
        artifact_id: &str,
        round: Option<&crate::reviews::RoundInput>,
        at: i64,
    ) -> Result<bool, AskWriteError> {
        let outcome = self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let Some(ask) = get_ask_conn(&tx, request_id)? else {
                return Ok(false);
            };
            if ask.asker_session_id != session
                || ask.answered_at.is_some()
                || ask.canceled_at.is_some()
                || ask.auto_proceeded_at.is_some()
                || ask.consumed_at.is_some()
            {
                return Ok(false);
            }
            let current = ask_artifacts_conn(&tx, request_id)?;
            // Deduplication can return a copy the ask already holds. Replacing
            // another slot with it would duplicate the (request, artifact) link.
            if current
                .iter()
                .any(|record| record.artifact_id == artifact_id)
            {
                return Ok(false);
            }
            let Some(index) = current
                .iter()
                .position(|record| record.artifact_id == previous)
            else {
                return Ok(false);
            };
            // File artifacts have a size cap at creation. The limit on bytes
            // included inline in an ask does not apply to artifact associations.
            crate::artifact::artifact_in_connection(&tx, artifact_id)?
                .filter(|record| record.sealed && record.kind == crate::ArtifactKind::File)
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            if let Some(round) = round {
                let linked = crate::reviews::review_id_for_ask(&tx, request_id)?;
                if index != 0 || linked.as_deref() != Some(round.review_id.as_str()) {
                    return Ok(false);
                }
                crate::reviews::round_tx(&tx, round)?
                    .map_err(|refusal| json_err(format!("{refusal:?}")))?;
                replace_review_subject_conn(&tx, request_id, artifact_id, at)?;
            } else {
                lineage::replace_current_in(&tx, ask, current, index, artifact_id, at)?;
            }
            tx.commit()?;
            Ok(true)
        });
        if let Some(round) = round {
            self.release_unused_review_snapshot(round.snapshot.as_ref())
                .map_err(|error| AskWriteError::Store(err(error)))?;
        }
        outcome
    }

    pub fn ask_has_artifact(
        &self,
        request_id: &str,
        artifact_id: &str,
    ) -> Result<bool, AskStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_artifact WHERE request_id=?1 AND artifact_id=?2)",
                params![request_id, artifact_id],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    /// The first ask revision that carried this file, and the question from that
    /// revision. Review provenance must not be relabeled with today's question.
    /// Pre-migration associations return an unknown revision and no question.
    pub fn ask_artifact_source_revision(
        &self,
        request_id: &str,
        artifact_id: &str,
    ) -> Result<Option<(Option<i64>, String)>, AskStoreError> {
        self.with_conn(|conn| {
            let revision: Option<Option<i64>> = conn.query_row(
                "SELECT added_revision FROM ask_artifact WHERE request_id=?1 AND artifact_id=?2",
                params![request_id, artifact_id],
                |row| row.get(0),
            ).optional()?;
            let Some(revision) = revision else {
                return Ok(None);
            };
            // A pre-migration association has no recorded ask revision.
            let Some(revision) = revision else {
                return Ok(Some((None, String::new())));
            };
            let ask =
                get_ask_conn(conn, request_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            let extras =
                ask_extras_conn(conn, request_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            let question = if revision == extras.revision {
                ask.question
            } else {
                extras
                    .revisions
                    .into_iter()
                    .find(|entry| entry.revision == revision)
                    .ok_or(rusqlite::Error::QueryReturnedNoRows)?
                    .question
            };
            Ok(Some((Some(revision), question)))
        })
        .map_err(err)
    }

    /// Source asks for an attachment, newest first. Read authority is checked by
    /// the module's `ask::authorized_attachment_artifact` before using an ask.
    pub fn asks_for_artifact(&self, artifact_id: &str) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|c| {
            collect_asks(
                c,
                "SELECT a.* FROM ask_requests a JOIN ask_artifact f ON f.request_id=a.request_id
                 WHERE f.artifact_id=?1 ORDER BY a.asked_at DESC, a.request_id DESC",
                [artifact_id],
            )
        })
        .map_err(err)
    }

    pub fn ask_attachment_count(&self, request_id: &str) -> Result<usize, AskStoreError> {
        self.with_conn(|conn| {
            Ok(ask_extras_conn(conn, request_id)?
                .map(|extras| extras.attachments.len())
                .unwrap_or(0))
        })
        .map_err(err)
    }

    pub fn ask_attachment_total_bytes(
        &self,
        request_id: &str,
    ) -> Result<Option<i64>, AskStoreError> {
        self.with_conn(|conn| {
            Ok(ask_extras_conn(conn, request_id)?.map(|extras| {
                extras
                    .attachments
                    .iter()
                    .map(|attachment| attachment.byte_count)
                    .sum()
            }))
        })
        .map_err(err)
    }

    /// Run an ask write whose refusals the caller acts on. A refusal raised with
    /// `refuse` inside `f` comes back typed instead of flattened into the storage
    /// layer's error string; `f`'s uncommitted transaction rolls back either way.
    #[track_caller]
    fn with_ask_conn<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, AskWriteError> {
        let mut refusal = None;
        let result = self.with_conn(|conn| {
            f(conn).map_err(|error| match take_refusal(error) {
                Ok(found) => {
                    refusal = Some(found);
                    rusqlite::Error::QueryReturnedNoRows
                }
                Err(other) => other,
            })
        });
        if let Some(refusal) = refusal {
            return Err(AskWriteError::Refused(refusal));
        }
        result.map_err(|error| AskWriteError::Store(err(error)))
    }

    /// User clarification is intentionally a separate lifecycle verb from answer submission:
    /// it appends context while leaving the ask pending and answerable.
    pub fn request_ask_clarification(
        &self,
        request_id: &str,
        request_text: &str,
        at_ms: i64,
    ) -> Result<Vec<AskThreadEntry>, AskWriteError> {
        self.request_ask_clarification_with(request_id, request_text, at_ms, |_, thread| Ok(thread))
    }

    /// Return the same entries as an ask read so the app can replace its thread
    /// from this reply without losing attachment pointers.
    pub fn request_ask_clarification_wire(
        &self,
        request_id: &str,
        request_text: &str,
        at_ms: i64,
    ) -> Result<serde_json::Value, AskWriteError> {
        self.request_ask_clarification_with(request_id, request_text, at_ms, |conn, thread| {
            thread::wire_entries(conn, &thread)
        })
    }

    fn request_ask_clarification_with<T>(
        &self,
        request_id: &str,
        request_text: &str,
        at_ms: i64,
        render: impl FnOnce(&Connection, Vec<AskThreadEntry>) -> rusqlite::Result<T>,
    ) -> Result<T, AskWriteError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let conn = &tx;
            let request = get_ask_conn(conn, request_id)?
                .ok_or_else(|| refuse(AskRefusal::not_found(request_id)))?;
            if request.recipient_kind != AskRecipientKind::User {
                return Err(refuse(AskRefusal::new(
                    ASK_NOT_USER_ASK,
                    format!("ask {request_id} is not addressed to the user, so the user cannot request clarification on it"),
                )));
            }
            let mut extras = ask_extras_for_mutation_conn(conn, request_id)?.unwrap_or_default();
            // An app that lost the reply sends the same words with the same time
            // again. They are in the thread already, also when the ask has closed since.
            if extras.thread.iter().any(|entry| {
                entry.who == "user" && entry.at_ms == at_ms && entry.text == request_text
            }) {
                return Ok(render(conn, extras.thread)?);
            }
            if let Some(state) = ask_closed_state_conn(conn, &request)? {
                return Err(refuse(AskRefusal::not_open(request_id, state)));
            }
            extras.thread.push(AskThreadEntry {
                who: "user".to_string(),
                text: request_text.to_string(),
                at_ms,
                deliver: None,
                delivered_ms: None,
                attachment_indexes: None,
                artifact_ids: None,
            });
            conn.execute(
                "UPDATE ask_requests SET thread_json=?1 WHERE request_id=?2",
                params![
                    serde_json::to_string(&extras.thread).map_err(json_err)?,
                    request_id
                ],
            )?;
            crate::inbox::record_clarification_conn(conn, &request, extras.thread.len() - 1, request_text, at_ms)?;
            // A reply that cannot be rendered must not leave a committed write
            // that the app could unknowingly repeat.
            let thread = render(conn, extras.thread)?;
            tx.commit()?;
            Ok(thread)
        })
    }

    /// Reopen an answered campaign ask whose answer the campaign could not act
    /// on, so its owner is asked again under the same id and options. One
    /// transaction clears the answer, replaces the context, and moves the ask to
    /// a new revision: the superseded framing is kept in the revision history,
    /// the reminder cadence restarts, and a receipt of the old notice no longer
    /// counts as the owner having seen this one. A fresh initial wake is filed
    /// in the same transaction so the reopened ask is announced like a new one.
    /// Returns the reopened ask, or `None` when the ask no longer carries
    /// `answer` or has settled in another way.
    pub fn reopen_campaign_ask(
        &self,
        request_id: &str,
        answer: &str,
        context: &str,
        at: i64,
    ) -> Result<Option<AskRequest>, AskStoreError> {
        self.with_conn(|conn| {
            let transaction = crate::board_generations::transaction(conn)?;
            let Some(existing) = get_ask_conn(&transaction, request_id)? else {
                return Ok(None);
            };
            let extras =
                ask_extras_for_mutation_conn(&transaction, request_id)?.unwrap_or_default();
            let mut revisions = extras.revisions.clone();
            revisions.push(AskRevision {
                revision: extras.revision,
                question: existing.question.clone(),
                options: existing.options.clone(),
                default_decision: existing.default_decision.clone(),
                superseded_at_ms: at,
                title: None,
                questions: None,
                previous: None,
            });
            let reopened = transaction.execute(
                "UPDATE ask_requests SET
                   answer = NULL, answer_artifact_ids_json = NULL, answered_at = NULL, answered_by = NULL, answered_revision = NULL, answer_channel = NULL,
                   resolution_at = NULL, resolution = NULL, delivered_at = NULL,
                   context = ?3, asked_at = ?4, updated_at = ?4,
                   revision = revision + 1, revisions_json = ?5
                 WHERE request_id = ?1 AND answer = ?2 AND answered_at IS NOT NULL
                   AND revision = ?6 AND consumed_at IS NULL AND canceled_at IS NULL
                   AND auto_proceeded_at IS NULL",
                params![
                    request_id,
                    answer,
                    context,
                    at,
                    serde_json::to_string(&revisions).map_err(json_err)?,
                    extras.revision,
                ],
            )?;
            if reopened != 1 {
                return Ok(None);
            }
            let request = get_ask_conn(&transaction, request_id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            // The reopen bumped the revision, so the wake's idempotency key
            // (which carries the revision) names a new item.
            crate::inbox::record_ask_wake_conn(&transaction, &request, at, false)?;
            transaction.commit()?;
            Ok(Some(request))
        })
        .map_err(err)
    }

    /// Revise an open user ask in place. The ask keeps its id, so board waits,
    /// messages and anything else that references it stay valid; the revision
    /// counter and `updated_at` move so readers can tell it changed, and the
    /// superseded question, options and default are appended to the revision
    /// history. The asking session or the owning head of a finished worker may
    /// update only while the ask is open; once closed, its framing is fixed.
    pub fn update_user_ask(
        &self,
        input: &UpdateUserAskInput,
        max_total_bytes: i64,
    ) -> Result<UpdateUserAskResult, AskWriteError> {
        self.update_user_ask_inner(input, max_total_bytes, None)
    }

    fn update_user_ask_inner(
        &self,
        input: &UpdateUserAskInput,
        max_total_bytes: i64,
        form_patch: Option<forms::FormUpdate<'_>>,
    ) -> Result<UpdateUserAskResult, AskWriteError> {
        if let Some(attachments) = input.attachments.as_ref() {
            let total: i64 = attachments
                .iter()
                .map(|attachment| attachment.byte_count)
                .sum();
            if total > max_total_bytes {
                return Err(AskWriteError::Refused(AskRefusal::new(
                    ASK_ATTACHMENT_TOO_LARGE,
                    format!("ask attachments exceed the total limit of {max_total_bytes} bytes"),
                )));
            }
        }
        self.with_ask_conn(|conn| {
            let transaction = crate::board_generations::transaction(conn)?;
            let Some(existing) = get_ask_conn(&transaction, &input.request_id)? else {
                return Ok(UpdateUserAskResult::NotFound);
            };
            if !existing.recipient_kind.is_head_ask()
                || existing.purpose != AskPurpose::General
                || (existing.asker_session_id != input.asker_session_id
                    && !crate::inbox::stale_user_asks::finished_worker_parent_can_act(
                        &transaction, &existing.asker_session_id, &input.asker_session_id,
                    )?)
            {
                return Ok(UpdateUserAskResult::NotAsker);
            }
            let form = forms::get_form_conn(&transaction, &input.request_id)?;
            if form.is_some() != form_patch.is_some() {
                return Err(refuse(AskRefusal::new("answer_kind_change", "An update cannot change the ask's answer kind.")));
            }
            let replacement = match (&form, &form_patch) {
                (Some(form), Some(patch)) => {
                    if !forms::revision_matches_conn(&transaction, &input.request_id, patch.expected_revision)? {
                        return Err(refuse(AskRefusal::new("conflict", "The form revision changed.")));
                    }
                    Some(forms::replacement_round(form, patch)?)
                }
                _ => None,
            };
            if existing.answered_at.is_some() {
                return Ok(UpdateUserAskResult::AlreadyAnswered(existing));
            }
            if existing.canceled_at.is_some()
                || existing.auto_proceeded_at.is_some()
                || existing.consumed_at.is_some()
            {
                return Ok(UpdateUserAskResult::AlreadyResolved(existing));
            }
            if crate::runner_head::follow_newest::open_choice_for_ask(&transaction, &input.request_id)?.is_some() {
                return Err(refuse(AskRefusal::new("newest_chat_choice_owned", "CortexKit asked this question itself, so its text and its answers can't be changed.")));
            }
            let extras = ask_extras_for_mutation_conn(&transaction, &input.request_id)?.unwrap_or_default();
            // Clarification thread entries point at evidence they carried, by artifact id
            // or by inline attachment index. Replacing the ask's evidence must not orphan
            // them: thread artifacts stay associated, and an inline set that the thread
            // indexes into cannot be swapped out from under it.
            let thread_artifacts = extras
                .thread
                .iter()
                .flat_map(|entry| entry.artifact_ids.iter().flatten().cloned())
                .collect::<Vec<_>>();
            let thread_indexes_inline = extras
                .thread
                .iter()
                .any(|entry| entry.attachment_indexes.as_ref().is_some_and(|i| !i.is_empty()));
            if thread_indexes_inline
                && input
                    .attachments
                    .as_ref()
                    .is_some_and(|attachments| *attachments != extras.attachments)
            {
                return Err(refuse(AskRefusal::new(
                    ASK_THREAD_ATTACHMENTS_REFERENCED,
                    "the clarification thread references this ask's inline attachments, so an update cannot replace them; attach evidence as artifacts instead",
                )));
            }
            let requested_artifacts = input.artifact_ids.as_ref().map(|ids| {
                let mut ids = ids.clone();
                for artifact_id in &thread_artifacts {
                    // Historical thread evidence remains associated, but must
                    // not displace its refreshed copy in the current set.
                    let current: bool = transaction.query_row(
                        "SELECT EXISTS(SELECT 1 FROM ask_artifact WHERE request_id=?1 AND artifact_id=?2 AND is_current=1)",
                        params![input.request_id, artifact_id], |row| row.get(0))?;
                    if current && !ids.contains(artifact_id) {
                        ids.push(artifact_id.clone());
                    }
                }
                Ok::<_, rusqlite::Error>(ids)
            }).transpose()?;
            let existing_artifacts = {
                let mut statement = transaction.prepare(
                    "SELECT artifact_id FROM ask_artifact WHERE request_id=?1 AND is_current=1 ORDER BY COALESCE(current_ordinal,ordinal)",
                )?;
                let ids = statement
                    .query_map(params![input.request_id], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                ids
            };

            let question = replacement.as_ref().map(|(title, _)| title.clone())
                .unwrap_or_else(|| repair_double_escaped_newlines(&input.question));
            let context = repaired_prose(&input.context);
            let why_it_matters = repaired_prose(&input.why_it_matters);
            let default_decision = repaired_prose(&input.default_decision);
            let answer_kind = input.answer_kind.unwrap_or_else(|| {
                if input
                    .options
                    .as_ref()
                    .is_some_and(|options| !options.is_empty())
                {
                    AskAnswerKind::Single
                } else {
                    AskAnswerKind::FreeForm
                }
            });
            let urgency = input.urgency.unwrap_or(existing.urgency);
            let attachments_changed = input
                .attachments
                .as_ref()
                .is_some_and(|attachments| *attachments != extras.attachments);
            let artifacts_changed = requested_artifacts
                .as_ref()
                .is_some_and(|ids| *ids != existing_artifacts);
            let form_changed = form.as_ref().zip(replacement.as_ref()).is_some_and(|(form, (title, questions))|
                form.title != *title || form.rounds.last().map(|round| &round.questions) != Some(questions));
            let framing_changed = form_changed || question != existing.question
                || context != existing.context
                || why_it_matters != existing.why_it_matters
                || input.reversibility != existing.reversibility
                || input.scope != existing.scope
                || input.material_damage.unwrap_or(false)
                    != existing.material_damage.unwrap_or(false)
                || default_decision != existing.default_decision
                || input.options != existing.options
                || answer_kind != existing.answer_kind
                || urgency != existing.urgency;
            if !framing_changed && !attachments_changed && !artifacts_changed {
                transaction.commit()?;
                return Ok(UpdateUserAskResult::Unchanged(existing));
            }

            let mut revisions = extras.revisions.clone();
            revisions.push(AskRevision {
                revision: extras.revision,
                question: existing.question.clone(),
                options: existing.options.clone(),
                default_decision: existing.default_decision.clone(),
                superseded_at_ms: input.at,
                title: form.as_ref().map(|form| form.title.clone()),
                questions: form.as_ref().and_then(|form| form.rounds.last().map(|round| round.questions.clone())),
                previous: None,
            });
            // A changed framing gets the freshly computed silence policy, so a veto
            // window restarts from the update the user is now looking at. An
            // evidence-only change keeps the running policy.
            let routed = existing.recipient_kind == AskRecipientKind::Supervisor;
            let silence_policy = if extras.revisions.iter().any(|revision| revision.previous.is_some()) {
                Some(open_again::block_policy(existing.silence_policy))
            } else if routed {
                let paused = supervisor::read_paused_policy(&transaction, &input.request_id)?;
                if framing_changed {
                    supervisor::paused_policy(input.silence_policy, input.at).or(paused)
                } else { paused }
            } else if framing_changed {
                input
                    .silence_policy
                    .clone()
                    .or_else(|| existing.silence_policy.clone())
            } else {
                existing.silence_policy.clone()
            };
            // The person put this question aside or waits for a reply to theirs, so an update
            // must not close it. It waits for them instead.
            let silence_policy = match silence_policy {
                Some(policy) if !routed && policy.mode == SilencePolicyMode::Fyi
                    && (keep_for_later::is_kept(&transaction, &input.request_id)?
                        || veto_timer::timer_suspended(&transaction, &input.request_id)?) =>
                {
                    Some(AskSilencePolicy { mode: SilencePolicyMode::Block, wait_until: None, ..policy })
                }
                policy => policy,
            };
            // Mirrors record: an FYI ask proceeds as soon as it is filed.
            let auto_proceeded_at = silence_policy
                .as_ref()
                .and_then(|policy| (!routed && policy.mode == SilencePolicyMode::Fyi).then_some(input.at));
            let attachments_json = match input.attachments.as_ref() {
                Some(attachments) if attachments.is_empty() => SqlValue::Null,
                Some(attachments) => {
                    SqlValue::Text(serde_json::to_string(attachments).map_err(json_err)?)
                }
                None => match extras.attachments.is_empty() {
                    true => SqlValue::Null,
                    false => SqlValue::Text(
                        serde_json::to_string(&extras.attachments).map_err(json_err)?,
                    ),
                },
            };
            let changes = transaction.execute(
                "UPDATE ask_requests SET
                   question = ?1, context = ?2, why_it_matters = ?3, reversibility = ?4,
                   scope = ?5, material_damage = ?6, default_decision = ?7,
                   options_json = ?8, answer_kind = ?9, urgency = ?10,
                   silence_policy_json = ?11, attachments_json = ?12,
                   auto_proceeded_at = ?13, resolution_at = COALESCE(?13, resolution_at),
                   revision = revision + 1, updated_at = ?14, revisions_json = ?15
                 WHERE request_id = ?16 AND revision = ?17
                   AND answered_at IS NULL AND canceled_at IS NULL
                   AND auto_proceeded_at IS NULL AND consumed_at IS NULL",
                params![
                    question,
                    context,
                    why_it_matters,
                    input.reversibility,
                    input.scope,
                    if input.material_damage.unwrap_or(false) { 1 } else { 0 },
                    default_decision,
                    to_json(&input.options)?,
                    answer_kind.as_str(),
                    urgency.as_str(),
                    stored_policy::updated(&transaction, &input.request_id, &silence_policy, input.at)?,
                    attachments_json,
                    auto_proceeded_at,
                    input.at,
                    serde_json::to_string(&revisions).map_err(json_err)?,
                    input.request_id,
                    extras.revision,
                ],
            )?;
            if changes == 0 {
                // The guarded columns were read inside this transaction, so a zero-row
                // write means the row settled underneath it: report what it became.
                let current = get_ask_conn(&transaction, &input.request_id)?
                    .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
                transaction.commit()?;
                return Ok(if current.answered_at.is_some() {
                    UpdateUserAskResult::AlreadyAnswered(current)
                } else {
                    UpdateUserAskResult::AlreadyResolved(current)
                });
            }
            if let Some(artifact_ids) = requested_artifacts.as_ref() {
                if artifacts_changed {
                    lineage::record_update_in(
                        &transaction, &input.request_id, &existing_artifacts,
                        artifact_ids, extras.revision + 1,
                    )?;
                    transaction.execute(
                        "UPDATE ask_artifact SET is_current=0 WHERE request_id=?1",
                        params![input.request_id],
                    )?;
                    insert_ask_artifacts_conn(&transaction, &input.request_id, artifact_ids)?;
                }
            }
            if attachments_changed || artifacts_changed {
                review_news::attachment_changed_in(&transaction, &input.request_id, input.at)?;
            }
            if let (Some(mut form), Some((title, questions))) = (form, replacement) {
                form.title = title;
                form.revision += 1;
                if let Some(round) = form.rounds.last_mut() {
                    round.questions = questions;
                    round.answers = None;
                }
                forms::write_form_conn(&transaction, &input.request_id, &form)?;
                if auto_proceeded_at.is_some() {
                    forms::resolve_recommended_conn(&transaction, &input.request_id, &mut form)?;
                }
            }
            let updated = get_ask_conn(&transaction, &input.request_id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            if routed {
                supervisor::notify_question(&transaction, &updated, input.at)?;
            }
            transaction.commit()?;
            Ok(UpdateUserAskResult::Updated(updated))
        })
    }

    /// Observe committed ask changes, regardless of which answer entry point wrote them.
    pub fn subscribe_ask_changes(&self) -> crate::change_feed::ChangeSubscription {
        self.change_feed().subscribe(Some(&["ask_requests"]))
    }

    /// Delivery confirmation, rather than answer recording, makes an ask terminal.
    pub fn mark_answer_delivered(
        &self,
        request_id: &str,
        at_ms: i64,
    ) -> Result<bool, AskStoreError> {
        self.mark_answer_delivered_at_revision(request_id, at_ms, None)
    }

    /// The persist-answer CAS with an optional ANSWERER stamp. `answered_by` is the
    /// session that supplied the answer when the answering surface identifies itself
    /// (the work(prompt) answer leg stamps its own session); surfaces that do not
    /// identify (the phone) pass None and leave the column NULL. The stamp lets a
    /// consumer avoid notifying a session about its own answer.
    pub fn persist_answer_by(
        &self,
        id: &str,
        answer: &str,
        answered_at: i64,
        answered_by: Option<&str>,
    ) -> Result<PersistAnswerResult, AskWriteError> {
        self.persist_answer_by_at_revision(id, answer, answered_at, answered_by, None)
    }

    /// Refuse an answer if the question changed after the answering surface read it.
    pub fn persist_answer_by_at_revision(
        &self,
        id: &str,
        answer: &str,
        answered_at: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
    ) -> Result<PersistAnswerResult, AskWriteError> {
        self.persist_answer_by_at_revision_with_channel(
            id,
            answer,
            answered_at,
            answered_by,
            expected_revision,
            None,
        )
    }

    pub fn persist_answer_by_at_revision_with_channel(
        &self,
        id: &str,
        answer: &str,
        answered_at: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
        channel: Option<prefrontal_core::attestation::AnswerChannel>,
    ) -> Result<PersistAnswerResult, AskWriteError> {
        self.persist_answer_at_revision_with_reply(
            id,
            answer,
            answered_at,
            answered_by,
            expected_revision,
            channel,
            None,
        )
    }

    /// Answer a review-request ask and write the round of notes sent with the
    /// answer, in one transaction: either both are stored or neither is. A
    /// repeat of an answer already stored writes no second round.
    pub fn persist_answer_with_review_round_at_revision(
        &self,
        id: &str,
        answer: &str,
        answered_at: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
        notes: &[crate::reviews::NoteInput],
    ) -> Result<
        (
            PersistAnswerResult,
            Option<Result<crate::reviews::ReviewWrite, crate::reviews::ReviewRefusal>>,
        ),
        AskWriteError,
    > {
        self.persist_answer_with_review_round_at_revision_with_channel(
            id,
            answer,
            answered_at,
            answered_by,
            expected_revision,
            notes,
            None,
        )
    }

    pub fn persist_answer_with_review_round_at_revision_with_channel(
        &self,
        id: &str,
        answer: &str,
        answered_at: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
        notes: &[crate::reviews::NoteInput],
        channel: Option<prefrontal_core::attestation::AnswerChannel>,
    ) -> Result<
        (
            PersistAnswerResult,
            Option<Result<crate::reviews::ReviewWrite, crate::reviews::ReviewRefusal>>,
        ),
        AskWriteError,
    > {
        self.with_ask_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            if let Some(conflict) =
                answer_revision_conflict_conn(&transaction, id, answer, expected_revision)?
            {
                return Ok((conflict, None));
            }
            let result =
                persist_answer_by_conn(&transaction, id, answer, answered_at, answered_by)?;
            record_answer_channel_conn(&transaction, &result, channel)?;
            let round = match &result {
                PersistAnswerResult::Ok {
                    already_answered: false,
                    ..
                } => {
                    let round =
                        crate::reviews::answer_round_tx(&transaction, id, notes, answered_at)?;
                    if round.is_err() {
                        // No review for this ask: nothing is stored.
                        return Ok((result, Some(round)));
                    }
                    Some(round)
                }
                _ => None,
            };
            transaction.commit()?;
            Ok((result, round))
        })
    }

    /// Close every open ask of a task whose execution ended, recording why in
    /// `resolution` (for example `execution_superseded` or `execution_cancelled`).
    /// Readers then tell an ask closed because its worker is gone from one the
    /// asker dismissed, and no wake keeps asking the head to answer a dead
    /// worker. Only asks that are still open (not consumed, not cancelled) change.
    pub fn mark_canceled_for_task_with_resolution(
        &self,
        task_id: &str,
        canceled_at: i64,
        resolution: &str,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_board_input(|c| {
            let existing = collect_asks(
                c,
                "SELECT * FROM ask_requests WHERE task_id = ?1 AND consumed_at IS NULL AND canceled_at IS NULL",
                params![task_id],
            )?;
            if existing.is_empty() {
                return Ok(Vec::new());
            }
            cancel_open_task_asks(c, task_id, canceled_at, resolution)?;
            Ok(existing)
        })
        .map_err(err)
    }

    /// A User recipient denotes the operator, not a worker's parent session.
    /// The authenticated operator may dismiss these asks regardless of which
    /// session filed them. Session-based callers must match the asker session
    /// or be the owning head of a finished worker. The operator flag must
    /// come from the authenticated route.
    pub fn resolve_user_ask_by(
        &self,
        id: &str,
        asker_session_id: &str,
        operator_authenticated: bool,
        resolution: Option<&str>,
        at: i64,
    ) -> Result<ResolveUserAskResult, AskStoreError> {
        self.resolve_user_ask_as(
            id,
            asker_session_id,
            None,
            operator_authenticated,
            resolution,
            at,
            None,
        )
    }

    /// Scoped heads can also dismiss their own user asks from a new session.
    /// The head id and operator flag must come from the authenticated route.
    #[allow(clippy::too_many_arguments)]
    pub fn resolve_user_ask_as(
        &self,
        id: &str,
        asker_session_id: &str,
        caller_head_agent: Option<&str>,
        operator_authenticated: bool,
        resolution: Option<&str>,
        at: i64,
        expected_revision: Option<i64>,
    ) -> Result<ResolveUserAskResult, AskStoreError> {
        self.resolve_user_ask_with_keep_guard(
            id,
            asker_session_id,
            caller_head_agent,
            operator_authenticated,
            resolution,
            at,
            expected_revision,
            false,
        )
    }

    pub fn dismiss_user_ask_from_tool(
        &self,
        id: &str,
        asker_session_id: &str,
        caller_head_agent: Option<&str>,
        resolution: Option<&str>,
        at: i64,
    ) -> Result<ResolveUserAskResult, AskStoreError> {
        self.resolve_user_ask_with_keep_guard(
            id,
            asker_session_id,
            caller_head_agent,
            false,
            resolution,
            at,
            None,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_user_ask_with_keep_guard(
        &self,
        id: &str,
        asker_session_id: &str,
        caller_head_agent: Option<&str>,
        operator_authenticated: bool,
        resolution: Option<&str>,
        at: i64,
        expected_revision: Option<i64>,
        protect_kept_by_user: bool,
    ) -> Result<ResolveUserAskResult, AskStoreError> {
        self.with_conn(|c| {
            let tx=crate::board_generations::transaction(c)?;
            let c=&tx;
            let Some(existing) = get_ask_conn(c, id)? else {
                return Ok(ResolveUserAskResult::NotFound);
            };
            if !existing.recipient_kind.is_head_ask()
                || (existing.recipient_kind == AskRecipientKind::Supervisor && operator_authenticated)
            {
                return Ok(ResolveUserAskResult::NotUserAsk(existing));
            }
            if !operator_authenticated && existing.asker_session_id != asker_session_id
                && !head_owns_user_ask_in(c, id, caller_head_agent)?
                && !crate::inbox::stale_user_asks::finished_worker_parent_can_act(
                    c, &existing.asker_session_id, asker_session_id,
                )? {
                return Ok(ResolveUserAskResult::NotFound);
            }
            if existing.answered_at.is_some() {
                return Ok(ResolveUserAskResult::AlreadyAnswered(existing));
            }
            // Only a still-open question can have changed under the caller; a
            // closed one keeps reporting how it closed.
            let open = existing.canceled_at.is_none() && existing.auto_proceeded_at.is_none();
            if open && ask_revision_mismatch_conn(c, id, expected_revision)? {
                return Ok(ResolveUserAskResult::RevisionConflict(existing));
            }
            if open && protect_kept_by_user && c.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_kept_for_later WHERE request_id=?1 AND by='person')",
                [id],
                |row| row.get::<_, bool>(0),
            )? {
                return Ok(ResolveUserAskResult::KeptByUser);
            }
            let changes = c.execute(
                "UPDATE ask_requests SET canceled_at = ?1, resolution_at = ?1, resolution = 'dismissed', answer = COALESCE(?2, answer), operator_dismissed = ?5
                   WHERE request_id = ?3 AND asker_session_id = ?4 AND recipient_kind IN ('user','supervisor')
                    AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL AND consumed_at IS NULL",
                params![at, resolution, id, existing.asker_session_id, operator_authenticated],
            )?;
            if changes == 0 {
                return Ok(ResolveUserAskResult::AlreadyResolved);
            }
            crate::runner_head::follow_newest::apply_follow_newest_answer(c, id, None, at)?;
            crate::policy_domain::forget_closed_policy_park_conn(c, id)?;
            if existing.recipient_kind == AskRecipientKind::Supervisor {
                supervisor::remote::close_route(c, id, at)?;
                crate::effects::retire_ask_reminders_for_resolved_ask_conn(c, id, at)?;
            }
            let result=match get_ask_conn(c, id)? {
                Some(r) => {
                    crate::inbox::record_ask_resolution_conn(c,&r,"dismissed",None,at)?;
                    ResolveUserAskResult::Ok(r)
                },
                None => ResolveUserAskResult::NotFound,
            };
            tx.commit_input()?;
            Ok(result)
        })
        .map_err(err)
    }
}

/// Withdraw obsolete questions without inventing an answer or a cancellation
/// instruction. The canceled rows close the app surfaces; reminder retirement
/// prevents a queued copy of the old question from waking its owner again.
pub(crate) fn withdraw_asks_conn(
    conn: &rusqlite::Connection,
    request_ids: &[String],
    now: i64,
) -> rusqlite::Result<()> {
    for request_id in request_ids {
        conn.execute(
            "UPDATE ask_requests SET canceled_at=?2,
                resolution_at=MAX(?2,COALESCE(answered_at,0),COALESCE(auto_proceeded_at,0))
             WHERE request_id=?1 AND consumed_at IS NULL AND canceled_at IS NULL",
            params![request_id, now],
        )?;
        crate::effects::retire_ask_reminders_for_resolved_ask_conn(conn, request_id, now)?;
        crate::policy_domain::forget_closed_policy_park_conn(conn, request_id)?;
    }
    Ok(())
}

impl AskStore for AlfonsoCoreStore {
    fn record(&self, input: &RecordAskInput) -> Result<AskRequest, AskStoreError> {
        self.with_conn(|conn| {
            let transaction = crate::board_generations::transaction(conn)?;
            let request = record_ask_conn(&transaction, input)?;
            crate::agent_move::refuse_new_released_ask(&transaction, &request.request_id)?;
            transaction.commit()?;
            Ok(request)
        })
        .map_err(err)
    }

    fn owner_lease_expires_at(
        &self,
        owner_instance_id: &str,
    ) -> Result<Option<i64>, AskStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT expires_at FROM ask_owner_lease WHERE owner_instance_id = ?1",
                params![owner_instance_id],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(err)
    }

    fn prune_expired_owner_leases(&self, now: i64) -> Result<usize, AskStoreError> {
        // Quiet ticks usually have nothing prunable. Probe on a reader first so an
        // empty prune never takes the writer; an expiry after the empty read waits
        // for the next tick. The DELETE below re-evaluates the same predicate, so
        // a lease renewed between the probe and the write survives.
        let has_candidate: bool = self
            .with_read(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM ask_owner_lease WHERE expires_at <= ?1 AND COALESCE(boot_grace_until, 0) <= ?1)",
                    params![now],
                    |row| row.get(0),
                )
            })
            .map_err(err)?;
        if !has_candidate {
            return Ok(0);
        }
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM ask_owner_lease WHERE expires_at <= ?1 AND COALESCE(boot_grace_until, 0) <= ?1",
                params![now],
            )
        })
        .map_err(err)
    }

    fn record_campaign_approval(
        &self,
        input: &RecordCampaignApprovalAskInput,
    ) -> Result<AskRequest, AskStoreError> {
        if input.request_id
            != format!(
                "approve-{}-r{}",
                input.campaign_id,
                approval_revision(&input.request_id)?
            )
            || input.question.trim().is_empty()
            || input.context.trim().is_empty()
        {
            return Err(err("campaign approval ask identity and body are required"));
        }
        let silence_policy = AskSilencePolicy {
            mode: SilencePolicyMode::Block,
            wait_until: None,
            effective_autonomy: 0.0,
        };
        let silence_json = serde_json::to_string(&silence_policy).map_err(err)?;
        self.with_ask_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            tx.execute(
                "INSERT OR IGNORE INTO ask_requests (
                   request_id,purpose,recipient_kind,asker_session_id,task_id,parent_session_id,
                   owner_instance_id,question,context,why_it_matters,reversibility,scope,
                   material_damage,refs_json,default_decision,silence_policy_json,options_json,
                   answer_kind,urgency,blocking,asked_at,auto_proceeded_at,resolution_at
                 ) VALUES (
                   ?1,'campaign_approval','user',?2,NULL,NULL,NULL,?3,?4,
                   'Approval arms the exact immutable campaign plan for machine acquisition and execution.',
                    0.0,'campaign plan approval',0,NULL,NULL,?5,NULL,'free_form','high',1,?6,NULL,NULL
                 )",
                params![
                    input.request_id,
                    input.campaign_id,
                    input.question,
                    input.context,
                    silence_json,
                    input.asked_at,
                ],
            )?;
            let stored = tx.query_row(
                "SELECT * FROM ask_requests WHERE request_id=?1",
                params![input.request_id],
                row_to_ask,
            )?;
            let expected = AskRequest {
                request_id: input.request_id.clone(),
                purpose: AskPurpose::CampaignApproval,
                recipient_kind: AskRecipientKind::User,
                asker_session_id: input.campaign_id.clone(),
                task_id: None,
                parent_session_id: None,
                owner_instance_id: None,
                question: input.question.clone(),
                context: Some(input.context.clone()),
                why_it_matters: Some("Approval arms the exact immutable campaign plan for machine acquisition and execution.".to_string()),
                reversibility: Some(0.0),
                scope: Some("campaign plan approval".to_string()),
                material_damage: Some(false),
                refs: None,
                default_decision: None,
                silence_policy: Some(silence_policy),
                options: None,
                answer_kind: AskAnswerKind::FreeForm,
                urgency: AskUrgency::High,
                blocking: true,
                asked_at: input.asked_at,
                answered_at: None,
                consumed_at: None,
                canceled_at: None,
                auto_proceeded_at: None,
                answer: None,
                answered_by: None,
                renudge_attempts: Some(0),
                last_renudged_at: None,
            };
            let mut immutable_stored = stored.clone();
            immutable_stored.answered_at = None;
            immutable_stored.consumed_at = None;
            immutable_stored.canceled_at = None;
            immutable_stored.answer = None;
            immutable_stored.answered_by = None;
            immutable_stored.renudge_attempts = Some(0);
            immutable_stored.last_renudged_at = None;
            // Historical approval rows may retain references written before the cutover.
            // They remain readable, but do not participate in replay equality for new writes.
            immutable_stored.refs = None;
            if immutable_stored != expected {
                return Err(refuse(AskRefusal::new(
                    ASK_CAMPAIGN_APPROVAL_IMMUTABLE,
                    "existing campaign approval ask differs from immutable bytes",
                )));
            }
            tx.commit_input()?;
            Ok(stored)
        })
        .map_err(AskStoreError::from)
    }

    fn get(&self, id: &str) -> Result<Option<AskRequest>, AskStoreError> {
        self.ask_get_row(id).map_err(err)
    }

    fn get_active_for_task(&self, task_id: &str) -> Result<Option<AskRequest>, AskStoreError> {
        self.with_read(|c| active_for_task_conn(c, task_id))
            .map_err(err)
    }

    fn list_pending_parent_asks_for_task(
        &self,
        task_id: &str,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|c| {
            collect_asks(
                c,
                "SELECT * FROM ask_requests
                 WHERE task_id = ?1 AND blocking = 1 AND recipient_kind = 'parent_session'
                   AND answered_at IS NULL AND canceled_at IS NULL
                   AND consumed_at IS NULL AND auto_proceeded_at IS NULL
                 ORDER BY asked_at ASC, request_id ASC",
                params![task_id],
            )
        })
        .map_err(err)
    }

    fn get_current_for_task(&self, task_id: &str) -> Result<Option<AskRequest>, AskStoreError> {
        self.with_conn(|c| {
            c.query_row(
                "SELECT * FROM ask_requests
                 WHERE task_id = ?1 AND canceled_at IS NULL AND consumed_at IS NULL
                 ORDER BY
                   CASE WHEN answered_at IS NULL AND auto_proceeded_at IS NULL THEN 0 ELSE 1 END,
                   CASE WHEN answered_at IS NULL AND auto_proceeded_at IS NULL THEN asked_at END ASC,
                   asked_at DESC
                 LIMIT 1",
                params![task_id],
                row_to_ask,
            )
            .optional()
        })
        .map_err(err)
    }

    fn latest_resolved_ask_at(&self, task_id: &str) -> Result<Option<i64>, AskStoreError> {
        self.with_read(|c| latest_resolved_ask_at_conn(c, task_id))
            .map_err(err)
    }

    fn list_pending_for_parent(
        &self,
        parent_session_id: Option<&str>,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        // An AUTO-PROCEEDED ask is resolved (its default decision was delivered), so it must NOT
        // feed the renudge loop: `auto_proceeded_at IS NULL` alongside answered/canceled, else the
        // parent keeps getting nudged for a question that already proceeded on default.
        self.with_read(|c| match parent_session_id {
            Some(pid) => collect_asks(
                c,
                "SELECT * FROM ask_requests WHERE parent_session_id = ?1 AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL ORDER BY asked_at ASC",
                params![pid],
            ),
            None => collect_asks(
                c,
                "SELECT * FROM ask_requests WHERE recipient_kind = 'parent_session' AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL ORDER BY parent_session_id ASC, asked_at ASC",
                [],
            ),
        })
        .map_err(err)
    }

    fn list_answered_unconsumed(
        &self,
        owner_instance_id: Option<&str>,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|c| match owner_instance_id {
            Some(oid) => collect_asks(c, ANSWERED_FOR_OWNER_SQL, params![oid, now_ms()]),
            None => collect_asks(c, ANSWERED_UNCONSUMED_SQL, params![now_ms()]),
        })
        .map_err(err)
    }

    fn list_answered_unconsumed_for_recipient(
        &self,
        recipient_kind: &str,
        limit: usize,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_conn(|c| {
            collect_asks(
                c,
                ANSWERED_FOR_RECIPIENT_SQL,
                params![recipient_kind, limit.max(1) as i64, now_ms()],
            )
        })
        .map_err(err)
    }

    fn list_resolved_unconsumed_user_asks(
        &self,
        limit: usize,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|c| {
            collect_asks(
                c,
                RESOLVED_USER_DELIVERY_SQL,
                params![limit.max(1) as i64, now_ms()],
            )
        })
        .map_err(err)
    }

    fn list_answered_substrate_parent_asks(
        &self,
        limit: usize,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|c| {
            collect_asks(
                c,
                "SELECT a.* FROM ask_requests a
                 WHERE a.recipient_kind = 'parent_session' AND a.answered_at IS NOT NULL
                   AND a.delivered_at IS NULL AND (a.claimed_at IS NULL OR a.claimed_at < ?2 - 120000)
                   AND a.consumed_at IS NULL AND a.inbox_answer_retired_reason IS NULL
                    AND a.canceled_at IS NULL
                    AND NOT EXISTS(SELECT 1 FROM manager_task_pause p WHERE p.background_task_id=a.task_id AND p.resumed_at IS NULL)
                   AND EXISTS (SELECT 1 FROM manager_task t
                               WHERE t.background_task_id = a.task_id
                                  AND t.substrate IN ('broca','thalamus-opencode'))
                 ORDER BY a.answered_at ASC, a.request_id ASC LIMIT ?1",
                params![limit.max(1) as i64, now_ms()],
            )
        })
        .map_err(err)
    }

    fn list_answered_parent_revival_candidates(
        &self,
        limit: usize,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.list_parent_delivery_page(limit, None, now_ms())
    }

    fn list_parent_delivery_page(
        &self,
        limit: usize,
        after: Option<(i64, &str)>,
        now: i64,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|c| {
            let sql =
                crate::startup_indexes::PARENT_ANSWER_REVIVAL.sql(c, PARENT_DELIVERY_PAGE_SQL)?;
            collect_asks(
                c,
                &sql,
                params![limit as i64, now, after.map(|v| v.0), after.map(|v| v.1)],
            )
        })
        .map_err(err)
    }

    fn list_pending_for_user(
        &self,
        asker_session_id: Option<&str>,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|c| pending_for_user_in(c, asker_session_id))
            .map_err(err)
    }

    fn list_pending_user_asks_for_proceed(
        &self,
        owner_instance_id: Option<&str>,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        // Same predicate as list_pending_for_user but scoped by OWNER (the proceed
        // timer only acts on asks whose asker session this instance runs).
        self.with_read(|c| match owner_instance_id {
            Some(oid) => collect_asks(
                c,
                "SELECT * FROM ask_requests WHERE recipient_kind = 'user' AND owner_instance_id = ?1 AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL ORDER BY asked_at ASC",
                params![oid],
            ),
            None => collect_asks(
                c,
                "SELECT * FROM ask_requests WHERE recipient_kind = 'user' AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL ORDER BY asked_at ASC",
                [],
            ),
        })
        .map_err(err)
    }

    fn list_reclaimable_user_asks(
        &self,
        current_owner: &str,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_conn(|c| {
            collect_asks(
                c,
                "SELECT * FROM ask_requests
                 WHERE recipient_kind = 'user'
                   AND canceled_at IS NULL AND consumed_at IS NULL AND auto_proceeded_at IS NULL
                   AND (owner_instance_id IS NULL OR owner_instance_id != ?1)",
                params![current_owner],
            )
        })
        .map_err(err)
    }

    fn persist_answer(
        &self,
        id: &str,
        answer: &str,
        answered_at: i64,
    ) -> Result<PersistAnswerResult, AskStoreError> {
        self.persist_answer_by(id, answer, answered_at, None)
            .map_err(AskStoreError::from)
    }

    fn mark_consumed(&self, id: &str, consumed_at: i64) -> Result<bool, AskStoreError> {
        self.mark_consumed_by(id, consumed_at, None)
    }

    fn mark_consumed_by(
        &self,
        id: &str,
        consumed_at: i64,
        claimant: Option<&str>,
    ) -> Result<bool, AskStoreError> {
        self.mark_consumed_by_at_revision(id, consumed_at, claimant, None)
    }

    fn mark_auto_proceeded(&self, id: &str, at: i64) -> Result<bool, AskStoreError> {
        self.mark_auto_proceeded_at_revision(id, at, None)
            .map(|snapshot| snapshot.is_some())
    }

    fn clear_auto_proceeded(&self, id: &str) -> Result<(), AskStoreError> {
        self.clear_auto_proceeded_at_revision(id, None).map(|_| ())
    }

    fn resolve_user_ask(
        &self,
        id: &str,
        asker_session_id: &str,
        resolution: Option<&str>,
        at: i64,
    ) -> Result<ResolveUserAskResult, AskStoreError> {
        self.resolve_user_ask_by(id, asker_session_id, false, resolution, at)
    }

    fn mark_canceled_for_task(
        &self,
        task_id: &str,
        canceled_at: i64,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_board_input(|c| {
            let existing = collect_asks(
                c,
                "SELECT * FROM ask_requests WHERE task_id = ?1 AND consumed_at IS NULL AND canceled_at IS NULL",
                params![task_id],
            )?;
            if existing.is_empty() {
                return Ok(Vec::new());
            }
            c.execute(
                "UPDATE ask_requests SET canceled_at = ?1,
                    resolution_at = MAX(?1, COALESCE(answered_at, 0), COALESCE(auto_proceeded_at, 0))
                 WHERE task_id = ?2 AND consumed_at IS NULL AND canceled_at IS NULL",
                params![canceled_at, task_id],
            )?;
            Ok(existing)
        })
        .map_err(err)
    }

    fn mark_pending_canceled_for_task(
        &self,
        task_id: &str,
        canceled_at: i64,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let c = &tx;
            let changed = c.execute(
                "UPDATE ask_requests SET canceled_at = ?1, resolution_at = ?1
                 WHERE task_id = ?2
                   AND answered_at IS NULL AND auto_proceeded_at IS NULL
                   AND canceled_at IS NULL AND consumed_at IS NULL",
                params![canceled_at, task_id],
            )?;
            if changed == 0 {
                return Ok(Vec::new());
            }
            let asks = collect_asks(
                c,
                "SELECT * FROM ask_requests
                 WHERE task_id = ?1 AND canceled_at = ?2
                   AND answered_at IS NULL AND auto_proceeded_at IS NULL
                   AND consumed_at IS NULL",
                params![task_id, canceled_at],
            )?;
            for ask in &asks {
                crate::inbox::record_ask_resolution_conn(c, ask, "canceled", None, canceled_at)?;
            }
            tx.commit_input()?;
            Ok(asks)
        })
        .map_err(err)
    }

    fn mark_pending_canceled_by_request_id(
        &self,
        request_id: &str,
        canceled_at: i64,
    ) -> Result<Option<AskRequest>, AskStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let c = &tx;
            let changed = c.execute(
                "UPDATE ask_requests SET canceled_at = ?1, resolution_at = ?1
                 WHERE request_id = ?2
                   AND answered_at IS NULL AND auto_proceeded_at IS NULL
                   AND canceled_at IS NULL AND consumed_at IS NULL",
                params![canceled_at, request_id],
            )?;
            if changed == 0 {
                return Ok(None);
            }
            crate::policy_domain::forget_closed_policy_park_conn(c, request_id)?;
            let ask = c
                .query_row(
                    "SELECT * FROM ask_requests WHERE request_id = ?1 AND canceled_at = ?2",
                    params![request_id, canceled_at],
                    row_to_ask,
                )
                .optional()?;
            if let Some(ask) = &ask {
                crate::inbox::record_ask_resolution_conn(c, ask, "canceled", None, canceled_at)?;
            }
            tx.commit_input()?;
            Ok(ask)
        })
        .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests};

    pub(super) fn fresh_store(name: &str) -> AlfonsoCoreStore {
        // Key on (pid, nanos), not nanos alone: macOS clocks tick in
        // microseconds, and parallel nextest processes launched in the same
        // tick collided on the module id, so the storage lease refused the
        // second process as a live-writer conflict.
        let pid = std::process::id();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let scratch = crate::ScratchDir::new("ask-push");
        let path = scratch.path().join(format!("{name}.db"));
        open_migrated_for_tests(&dev_descriptor(
            &format!("ask-push-test-{pid}-{nanos}"),
            path.to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch)
    }

    #[test]
    fn review_subject_artifact_links_commit_with_the_ask_and_round() {
        use crate::reviews::{CreateReviewInput, ReviewParty, RoundInput};
        use crate::{ArtifactKind, CreateArtifact};

        let store = fresh_store("review-subject-atomic");
        store
            .register_inbox_test_head("head", "opencode", "session-a")
            .unwrap();
        let artifact = |title: &str, digest: char| {
            store
                .create_artifact(&CreateArtifact {
                    owner_agent_id: "head".into(),
                    project_id: None,
                    title: title.into(),
                    mime: "text/markdown".into(),
                    kind: ArtifactKind::File,
                    sealed: true,
                    digest: Some(digest.to_string().repeat(64)),
                    byte_count: Some(10),
                    url: None,
                    staged_from: None,
                    source_path: None,
                    declared_size: None,
                    created_at: 1,
                    sealed_at: Some(1),
                })
                .unwrap()
                .artifact_id
        };
        let first = artifact("first.md", 'a');
        let second = artifact("second.md", 'b');
        let input = refs_input("review-ask");
        let reject_link = || {
            store
                .with_conn(|conn| {
                    conn.execute_batch(
                        "CREATE TEMP TRIGGER reject_review_subject BEFORE INSERT ON ask_artifact
             BEGIN SELECT RAISE(ABORT, 'subject link refused'); END;",
                    )
                })
                .unwrap()
        };
        let accept_link = || {
            store
                .with_conn(|conn| conn.execute_batch("DROP TRIGGER reject_review_subject;"))
                .unwrap()
        };
        reject_link();
        assert!(store
            .record_with_attachments_and_artifacts(
                &input,
                &[],
                std::slice::from_ref(&first),
                ASK_ATTACHMENTS_MAX_BYTES
            )
            .is_err());
        assert!(store.get("review-ask").unwrap().is_none());
        accept_link();
        store
            .record_with_attachments_and_artifacts(
                &input,
                &[],
                std::slice::from_ref(&first),
                ASK_ATTACHMENTS_MAX_BYTES,
            )
            .unwrap();
        store
            .review_create(&CreateReviewInput {
                review_id: Some("review".into()),
                agent_id: "head".into(),
                opened_by: ReviewParty::agent("head"),
                subject_kind: "file".into(),
                subject: serde_json::json!({"kind": "file"}),
                file_computer: None,
                file_path: None,
                attachment_source: None,
                version: "first".into(),
                snapshot: None,
                notes: vec![],
                send: None,
                ask_request_id: Some("review-ask".into()),
                notify_agent: false,
                now: 1,
            })
            .unwrap()
            .unwrap();
        let round = RoundInput {
            review_id: "review".into(),
            version: "second".into(),
            sender: ReviewParty::agent("head"),
            subject: serde_json::json!({"kind": "file"}),
            snapshot: None,
            notes: vec![],
            send: None,
            notify_agent: false,
            now: 2,
        };
        let linked = || {
            store
                .with_read(|conn| {
                    conn.query_row(
            "SELECT COALESCE(current_ordinal,ordinal),artifact_id FROM ask_artifact WHERE request_id='review-ask' AND is_current=1",
            [], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        )
                })
                .unwrap()
        };
        assert_eq!(linked(), (0, first.clone()));
        reject_link();
        assert!(store
            .review_round_with_ask_artifact(&round, "review-ask", &second)
            .is_err());
        assert_eq!(store.review_get("review").unwrap().unwrap().rounds.len(), 1);
        assert_eq!(linked(), (0, first.clone()));
        accept_link();
        store
            .review_round_with_ask_artifact(&round, "review-ask", &second)
            .unwrap()
            .unwrap();
        assert_eq!(store.review_get("review").unwrap().unwrap().rounds.len(), 2);
        assert_eq!(linked(), (0, second.clone()));
        assert_eq!(store.ask_artifact_pointers("review-ask").unwrap().len(), 1);
        assert!(store.ask_has_artifact("review-ask", &first).unwrap());
        assert_eq!(
            store
                .ask_artifact_source_revision("review-ask", &first)
                .unwrap()
                .unwrap()
                .0,
            Some(1)
        );
        assert_eq!(
            store
                .ask_artifact_source_revision("review-ask", &second)
                .unwrap()
                .unwrap()
                .0,
            Some(2)
        );
        let third_round = RoundInput {
            version: "first-again".into(),
            now: 3,
            ..round
        };
        store
            .review_round_with_ask_artifact(&third_round, "review-ask", &first)
            .unwrap()
            .unwrap();
        assert_eq!(linked(), (0, first.clone()));
        assert!(store.ask_has_artifact("review-ask", &second).unwrap());
        assert_eq!(
            store
                .ask_artifact_source_revision("review-ask", &first)
                .unwrap()
                .unwrap()
                .0,
            Some(1)
        );
        assert_eq!(store.ask_attachment_count("review-ask").unwrap(), 0);
        store.with_board_write_for_test(|conn| conn.execute(
            "UPDATE ask_artifact SET added_revision=NULL,current_ordinal=NULL WHERE request_id='review-ask' AND artifact_id=?1",
            [&first],
        )).unwrap();
        assert_eq!(linked(), (0, first.clone()));
        assert!(store.ask_has_artifact("review-ask", &first).unwrap());
        assert_eq!(
            store
                .ask_artifact_source_revision("review-ask", &first)
                .unwrap(),
            Some((None, String::new()))
        );
    }

    #[test]
    fn ask_owner_seen_requires_addressee_and_keeps_first_read() {
        let store = fresh_store("owner-seen");
        let ask = store
            .record(&RecordAskInput {
                recipient_kind: AskRecipientKind::ParentSession,
                parent_session_id: Some("head".into()),
                ..refs_input("owner-seen-ask")
            })
            .unwrap();
        assert!(!store
            .record_ask_owner_seen(&ask.request_id, "other-head", 1_010)
            .unwrap());
        assert!(!store
            .record_ask_owner_seen(&ask.request_id, "", 1_011)
            .unwrap());
        assert!(store
            .ask_wire_projection(&ask)
            .unwrap()
            .get("ownerSeenAtMs")
            .is_none());
        assert!(store
            .record_ask_owner_seen(&ask.request_id, "head", 1_012)
            .unwrap());
        assert!(!store
            .record_ask_owner_seen(&ask.request_id, "head", 1_013)
            .unwrap());
        assert_eq!(
            store.ask_wire_projection(&ask).unwrap()["ownerSeenAtMs"],
            1_012
        );
    }

    #[test]
    fn spec_convergence_round_is_atomic_and_context_stays_prose() {
        let store = fresh_store("spec-round");
        let prose =
            "Owner-loop decision for spec round 2; full findings remain in /workspace/round.md.";
        let input = RecordAskInput {
            recipient_kind: AskRecipientKind::ParentSession,
            parent_session_id: Some("head".into()),
            scope: Some("spec convergence decision".into()),
            context: Some(prose.into()),
            ..refs_input("opaque-round-ask")
        };
        let ask = store.record_spec_convergence_ask(&input, 2).unwrap();
        assert_eq!(ask.context.as_deref(), Some(prose));
        let round: Option<i64> = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT spec_round FROM ask_requests WHERE request_id=?1",
                    [&ask.request_id],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(round, Some(2));
        assert_eq!(
            store.get(&ask.request_id).unwrap().unwrap().context,
            ask.context
        );

        let invalid = RecordAskInput {
            request_id: Some("invalid-round-ask".into()),
            ..input
        };
        assert!(store.record_spec_convergence_ask(&invalid, -1).is_err());
        assert!(
            store.get("invalid-round-ask").unwrap().is_none(),
            "failed metadata must roll back the whole ask"
        );
        store.record(&invalid).unwrap();
        let round: Option<i64> = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT spec_round FROM ask_requests WHERE request_id='invalid-round-ask'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(round, None, "ordinary asks retain the nullable default");
    }

    #[test]
    fn pending_owner_loop_asks_seek_the_request_id_prefix_and_keep_pending_order() {
        let store = fresh_store("owner-loop-prefix");
        let plan = store
            .with_conn(|connection| {
                let mut statement = connection
                    .prepare(&format!("EXPLAIN QUERY PLAN {PENDING_OWNER_LOOP_ASKS_SQL}"))?;
                let details = statement
                    .query_map([], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(details)
            })
            .unwrap();
        assert!(
            plan.iter()
                .any(|detail| detail.contains("SEARCH ask_requests")
                    && detail.contains("(request_id>? AND request_id<?)")),
            "owner-loop listing must seek the request-id prefix: {plan:?}"
        );

        for (id, asked_at) in [
            ("owner-loop-z", 1_000),
            ("owner-loop-a", 3_000),
            ("owner-loop-", 2_000),
            ("OWNER-LOOP-wrong-case", 0),
            ("owner-loop.", 0),
            ("owner-loop,", 0),
            ("unrelated", 0),
            ("owner-loop-answered", 0),
            ("owner-loop-canceled", 0),
            ("owner-loop-proceeded", 0),
        ] {
            store
                .record(&RecordAskInput {
                    asked_at: Some(asked_at),
                    ..refs_input(id)
                })
                .unwrap();
        }
        store
            .persist_answer("owner-loop-answered", "done", 4_000)
            .unwrap();
        store
            .mark_pending_canceled_by_request_id("owner-loop-canceled", 4_000)
            .unwrap();
        store
            .mark_auto_proceeded("owner-loop-proceeded", 4_000)
            .unwrap();
        let ids = store
            .list_pending_owner_loop_asks()
            .unwrap()
            .into_iter()
            .map(|ask| ask.request_id)
            .collect::<Vec<_>>();
        assert_eq!(ids, ["owner-loop-z", "owner-loop-", "owner-loop-a"]);
    }

    #[test]
    fn work_surface_ask_queries_use_scoped_pending_indexes() {
        let store = fresh_store("work-surface-indexes");
        let (parent_plan, user_plan) = store
            .with_conn(|connection| {
                let explain = |sql: &str, parameters: &[&str]| -> rusqlite::Result<Vec<String>> {
                    let mut statement = connection.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                    let details = statement
                        .query_map(rusqlite::params_from_iter(parameters.iter()), |row| {
                            row.get::<_, String>(3)
                        })?
                        .collect();
                    details
                };
                Ok((
                    explain(
                        WORK_SURFACE_PARENT_ASKS_SQL,
                        &["ses_parent", "/project/local"],
                    )?,
                    explain(WORK_SURFACE_USER_ASKS_SQL, &["/project/local"])?,
                ))
            })
            .unwrap();

        assert!(
            parent_plan
                .iter()
                .any(|detail| detail.contains("ask_requests_parent_pending_idx")),
            "parent ask projection did not use its recipient-scoped pending index: {parent_plan:?}"
        );
        assert!(
            user_plan
                .iter()
                .any(|detail| detail.contains("ask_requests_user_asker_pending_idx")),
            "user ask projection did not use its asker-scoped pending index: {user_plan:?}"
        );
        assert!(
            user_plan
                .iter()
                .any(|detail| detail.contains("ask_requests_user_task_pending_idx")),
            "task-owned user ask projection did not use its task-scoped pending index: {user_plan:?}"
        );
    }

    #[test]
    fn task_cancellation_seeks_only_unconsumed_uncanceled_asks() {
        let store = fresh_store("ask-task-cancellation-seek");
        store.with_read(|conn| {
            for sql in [
                "SELECT * FROM ask_requests WHERE task_id='task' AND consumed_at IS NULL AND canceled_at IS NULL",
                "UPDATE ask_requests SET canceled_at=1000, resolution_at=MAX(1000,COALESCE(answered_at,0),COALESCE(auto_proceeded_at,0)) WHERE task_id='task' AND consumed_at IS NULL AND canceled_at IS NULL",
                "UPDATE ask_requests SET canceled_at=1000, resolution='execution_cancelled', resolution_at=MAX(1000,COALESCE(answered_at,0),COALESCE(auto_proceeded_at,0)) WHERE task_id='task' AND consumed_at IS NULL AND canceled_at IS NULL",
            ] {
                let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map([], |r| r.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?.join("\n");
                assert!(plan.contains("ask_requests_task_unsettled_idx (task_id=?)"), "{plan}");
                assert!(!plan.contains("SCAN ask_requests"), "{plan}");
            }
            Ok(())
        }).unwrap();
    }

    #[test]
    fn unpushed_absence_no_delivery_accounting_row_is_not_treated_as_pushed() {
        let store = fresh_store("absence");
        assert!(!store
            .ask_has_accepted_push("ask_without_delivery", "delivery")
            .unwrap());

        store
            .record_ask_push_delivery(&AskPushDelivery {
                ask_id: "ask_refused".into(),
                device: "phone".into(),
                sent_at: 1_000,
                kind: "delivery".into(),
                apns_status: "400:BadDeviceToken".into(),
                ..Default::default()
            })
            .unwrap();
        assert!(!store
            .ask_has_accepted_push("ask_refused", "delivery")
            .unwrap());

        store
            .record_ask_push_delivery(&AskPushDelivery {
                ask_id: "ask_accepted".into(),
                device: "phone".into(),
                sent_at: 1_001,
                kind: "delivery".into(),
                apns_status: "200:apns-id".into(),
                ..Default::default()
            })
            .unwrap();
        assert!(store
            .ask_has_accepted_push("ask_accepted", "delivery")
            .unwrap());
    }

    #[test]
    fn accepted_thread_update_is_available_to_the_settlement_retraction_sweep() {
        let store = fresh_store("thread-update");
        store
            .record_ask_push_delivery(&AskPushDelivery {
                ask_id: "ask_thread_update".into(),
                device: "phone".into(),
                sent_at: 2_000,
                kind: "thread_update".into(),
                apns_status: "200:apns-id".into(),
                ..Default::default()
            })
            .unwrap();
        assert!(store
            .ask_has_accepted_push("ask_thread_update", "thread_update")
            .unwrap());
    }

    #[test]
    fn hosted_push_outcomes_preserve_ambiguous_banner_cleanup() {
        let store = fresh_store("hosted-push-outcomes");
        for (i, status, visible) in [
            (0, "200", true),
            (
                1,
                "may_have_been_sent:{\"error\":\"upstream_indeterminate\"}",
                true,
            ),
            (
                2,
                "may_have_been_sent:{\"error\":\"rendezvous_indeterminate\"}",
                true,
            ),
            (3, "retryable:{\"error\":\"rate_limited\"}", false),
            (4, "route_gone:{\"error\":\"no_route\"}", false),
            (5, "terminal:{\"error\":\"token_rejected\"}", false),
        ] {
            let ask_id = format!("ask_hosted_{i}");
            store
                .record_ask_push_delivery(&AskPushDelivery {
                    ask_id: ask_id.clone(),
                    device: "phone".into(),
                    sent_at: 1000,
                    kind: "delivery".into(),
                    apns_status: status.into(),
                    ..Default::default()
                })
                .unwrap();
            assert_eq!(
                store.ask_has_accepted_push(&ask_id, "delivery").unwrap(),
                visible,
                "{status}"
            );
        }
    }

    #[test]
    fn no_route_wait_accounting_kind_is_persisted_without_counting_as_delivery() {
        let store = fresh_store("no-route-wait");
        store
            .record_ask_push_delivery(&AskPushDelivery {
                ask_id: "ask_no_route".into(),
                device: "phone".into(),
                sent_at: 2_000,
                kind: "no_route_wait".into(),
                apns_status: "no_route_wait".into(),
                ..Default::default()
            })
            .unwrap();

        assert!(!store
            .ask_has_accepted_push("ask_no_route", "delivery")
            .unwrap());
    }

    #[test]
    fn double_escaped_newlines_repair_only_when_no_real_newlines_exist() {
        let store = fresh_store("ask-newline-repair");
        // Double-escaped JSON leaves literal backslash-n pairs in the stored
        // bytes. Without this repair, a recipient sees visible \n\n instead of
        // paragraph breaks.
        let mut input = refs_input("ask-repair-1");
        input.context =
            Some("credential works and the balance is empty.\\n\\nOptions follow.".to_string());
        let recorded = store.record(&input).unwrap();
        assert_eq!(
            recorded.context.as_deref(),
            Some("credential works and the balance is empty.\n\nOptions follow."),
            "a field with zero real newlines and literal backslash-n pairs is \
             unambiguously double-escaped prose and gets repaired",
        );

        // An ask ABOUT escape sequences survives its own subject matter: real
        // newlines present means the literal sequences are intentional.
        let mut mixed = refs_input("ask-repair-2");
        mixed.context =
            Some("Ask fields show \\n\\n instead of real new lines.\nSee the phone.".to_string());
        let recorded = store.record(&mixed).unwrap();
        assert_eq!(
            recorded.context.as_deref(),
            Some("Ask fields show \\n\\n instead of real new lines.\nSee the phone."),
            "real newlines alongside literal sequences mean the literals are the \
             subject, not an escaping accident",
        );
    }

    pub(super) fn refs_input(request_id: &str) -> RecordAskInput {
        RecordAskInput {
            request_id: Some(request_id.to_string()),
            recipient_kind: AskRecipientKind::User,
            asker_session_id: "session-a".to_string(),
            task_id: None,
            parent_session_id: None,
            owner_instance_id: None,
            question: "refs cutover".to_string(),
            context: None,
            why_it_matters: None,
            reversibility: None,
            scope: None,
            material_damage: None,
            refs: Some(vec!["legacy://reference".to_string()]),
            default_decision: None,
            silence_policy: None,
            options: None,
            answer_kind: None,
            urgency: None,
            blocking: None,
            asked_at: Some(1_000),
        }
    }

    #[test]
    fn head_ask_list_bounds_history_and_excerpts_without_changing_shared_reads() {
        let store = fresh_store("session-ask-list-bounds");
        let question = "🦀".repeat(10_000);
        for i in 0..60 {
            let mut input = refs_input(&format!("ask-{i:03}"));
            input.question = question.clone();
            input.context = Some(question.clone());
            input.asked_at = Some(i);
            store.record(&input).unwrap();
            store
                .persist_answer_by(input.request_id.as_deref().unwrap(), &question, 1000, None)
                .unwrap();
        }
        let asks = store
            .list_ask_summaries(
                AskListScope::Session {
                    session: "session-a",
                    is_head: true,
                },
                "answered",
            )
            .unwrap();
        assert_eq!(
            store
                .count_ask_list(
                    AskListScope::Session {
                        session: "session-a",
                        is_head: false
                    },
                    "answered"
                )
                .unwrap(),
            60
        );
        assert_eq!(asks.len(), 25);
        assert_eq!(asks[0]["requestID"], "ask-059");
        assert_eq!(asks[24]["requestID"], "ask-035");
        assert!(asks
            .windows(2)
            .all(|pair| pair[0]["askedAt"].as_i64() > pair[1]["askedAt"].as_i64()));
        for ask in asks {
            assert_eq!(ask["question"], "🦀".repeat(256));
            assert_eq!(ask["context"], "🦀".repeat(256));
            assert_eq!(ask["answer"], "🦀".repeat(256));
        }
        let shared = store
            .list_asks_for_session("session-a", true, "answered")
            .unwrap();
        assert_eq!(shared.len(), 60);
        assert_eq!(shared[0].request_id, "ask-000");
        assert_eq!(shared[59].request_id, "ask-059");
        assert_eq!(shared[0].question, question);
        assert_eq!(shared[0].context.as_deref(), Some(question.as_str()));
        assert_eq!(shared[0].answer.as_deref(), Some(question.as_str()));
        let full = store.get("ask-059").unwrap().unwrap();
        assert_eq!(full.question, question);
        assert_eq!(full.context.as_deref(), Some(question.as_str()));
        assert_eq!(full.answer.as_deref(), Some(question.as_str()));
    }

    #[test]
    fn session_ask_lists_scope_every_state_to_the_filer_or_head_addressee() {
        let store = fresh_store("session-ask-lists");
        for id in [
            "ask-open",
            "ask-answered",
            "ask-dismissed",
            "ask-default",
            "ask-foreign",
            "ask-parent",
        ] {
            let mut input = refs_input(id);
            if id == "ask-foreign" {
                input.asker_session_id = "session-other".into();
            }
            if id == "ask-parent" {
                input.recipient_kind = AskRecipientKind::ParentSession;
                input.asker_session_id = "session-child".into();
                input.parent_session_id = Some("session-a".into());
            }
            store.record(&input).unwrap();
        }
        store
            .persist_answer_by("ask-answered", "Ship", 2000, Some("session-a"))
            .unwrap();
        store
            .resolve_user_ask_by(
                "ask-dismissed",
                "session-a",
                false,
                Some("Keep the design"),
                3000,
            )
            .unwrap();
        store.mark_auto_proceeded("ask-default", 4000).unwrap();
        let ids = |head, state| {
            store
                .list_asks_for_session("session-a", head, state)
                .unwrap()
                .into_iter()
                .map(|a| a.request_id)
                .collect::<std::collections::BTreeSet<_>>()
        };
        assert_eq!(ids(false, "open"), ["ask-open".to_string()].into());
        assert_eq!(
            ids(false, "answered"),
            ["ask-answered".to_string(), "ask-default".to_string()].into()
        );
        assert_eq!(
            ids(false, "all"),
            ["ask-open", "ask-answered", "ask-dismissed", "ask-default"]
                .map(str::to_string)
                .into()
        );
        assert_eq!(
            ids(true, "open"),
            ["ask-open".to_string(), "ask-parent".to_string()].into()
        );
        assert_eq!(
            store
                .list_asks_for_session("session-child", false, "all")
                .unwrap()[0]
                .request_id,
            "ask-parent"
        );
    }

    #[test]
    fn consult_owner_asks_are_scoped_to_the_consult_and_listed_newest_first() {
        let store = fresh_store("consult-owner-asks");
        let ask = |request_id: &str, task_id: &str, asked_at: i64| {
            let mut input = refs_input(request_id);
            input.refs = None;
            input.recipient_kind = AskRecipientKind::ParentSession;
            input.asker_session_id = task_id.to_string();
            input.task_id = Some(task_id.to_string());
            input.parent_session_id = Some("ses_owner".to_string());
            input.question = format!("question for {request_id}");
            input.asked_at = Some(asked_at);
            store.record(&input).unwrap()
        };
        ask("clarify-ct_a-n1", "ct_a", 1_000);
        ask("owner-loop-ct_a-r2", "ct_a", 3_000);
        ask("owner-loop-ct_a-r1", "ct_a", 2_000);
        // Another consult's ask and a worker ask under the same task id stay out,
        // even when the worker uses an owner-loop-shaped request id.
        ask("owner-loop-ct_b-r1", "ct_b", 4_000);
        let mut worker = refs_input("owner-loop-worker-shaped");
        worker.recipient_kind = AskRecipientKind::ParentSession;
        worker.task_id = Some("ct_a".to_string());
        worker.parent_session_id = Some("ses_owner".to_string());
        store.record(&worker).unwrap();
        let mut user = refs_input("owner-loop-user-shaped");
        user.asker_session_id = "ct_a".to_string();
        user.task_id = Some("ct_a".to_string());
        store.record(&user).unwrap();
        ask("spec-ruling-application-failed-ct_a", "ct_a", 5_000);
        let mut slice = refs_input("spec-dispatch-check-wi_slice-0");
        slice.recipient_kind = AskRecipientKind::ParentSession;
        slice.asker_session_id = "ct_a".to_string();
        slice.task_id = Some("wi_slice".to_string());
        slice.parent_session_id = Some("ses_owner".to_string());
        slice.asked_at = Some(5_000);
        store.record(&slice).unwrap();
        let answered = ask("clarify-ct_a-n2", "ct_a", 6_000);
        store
            .persist_answer_by(&answered.request_id, "done", 6_500, None)
            .unwrap();

        let listed = store
            .list_pending_consult_owner_asks("ct_a")
            .unwrap()
            .into_iter()
            .map(|ask| ask.request_id)
            .collect::<Vec<_>>();
        assert_eq!(
            listed,
            [
                "spec-dispatch-check-wi_slice-0",
                "spec-ruling-application-failed-ct_a",
                "owner-loop-ct_a-r2",
                "owner-loop-ct_a-r1",
                "clarify-ct_a-n1"
            ]
        );
        assert!(store
            .list_pending_consult_owner_asks("ct_missing")
            .unwrap()
            .is_empty());
    }

    #[test]
    fn refs_write_path_removal_ignores_inbound_and_preserves_historical_rows_mutation_proof() {
        let store = fresh_store("refs-cutover");
        let created = store.record(&refs_input("ask_refs_ignored")).unwrap();
        assert!(created.refs.is_none(), "new inbound refs must be ignored");
        let raw: Option<String> = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT refs_json FROM ask_requests WHERE request_id=?1",
                    params![created.request_id],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert!(raw.is_none(), "new refs must not be persisted");

        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET refs_json=?2 WHERE request_id=?1",
                    params![created.request_id, "[\"historical://exact\"]"],
                )?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            store.get(&created.request_id).unwrap().unwrap().refs,
            Some(vec!["historical://exact".to_string()])
        );

        set_refs_write_enabled_for_mutation_proof(true);
        let mutated = store.record(&refs_input("ask_refs_mutated")).unwrap();
        set_refs_write_enabled_for_mutation_proof(false);
        assert_eq!(
            mutated.refs,
            Some(vec!["legacy://reference".to_string()]),
            "re-enabling refs persistence must redden the named cutover test"
        );
    }

    #[test]
    fn permanent_credential_error_is_accounted_as_operator_work_not_acceptance() {
        let store = fresh_store("permanent-credential");
        let status = "credential_error:credential_permanent: credential was revoked or is unknown";
        store
            .record_ask_push_delivery(&AskPushDelivery {
                ask_id: "ask_revoked_handle".into(),
                device: "phone".into(),
                sent_at: 2_000,
                kind: "retraction".into(),
                apns_status: status.into(),
                ..Default::default()
            })
            .unwrap();

        let stored_status = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT apns_status FROM ask_push_delivery WHERE ask_id=?1",
                    params!["ask_revoked_handle"],
                    |row| row.get::<_, String>(0),
                )
            })
            .unwrap();
        assert_eq!(stored_status, status);
        assert!(!store
            .ask_has_accepted_push("ask_revoked_handle", "retraction")
            .unwrap());
    }
}

impl AlfonsoCoreStore {
    /// Advance across skipped live owners without an unbounded scan in one cadence pass.
    pub fn next_parent_revival_page(&self, now: i64) -> Result<Vec<AskRequest>, AskStoreError> {
        let mut cursor = self
            .ask_revival_cursor
            .lock()
            .map_err(|_| AskStoreError("ask cursor poisoned".into()))?;
        let asks = self.list_parent_delivery_page(
            200,
            cursor.as_ref().map(|(at, id)| (*at, id.as_str())),
            now,
        )?;
        *cursor = if asks.len() < 200 {
            None
        } else {
            asks.last()
                .map(|ask| (ask.answered_at.unwrap(), ask.request_id.clone()))
        };
        Ok(asks)
    }

    /// Give retained, expired owners one heartbeat/reconnection opportunity on runtime boot.
    pub fn seed_ask_owner_boot_grace(&self, now: i64) -> Result<(), AskStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE ask_owner_lease SET boot_grace_until = ?1 + 90000 WHERE expires_at <= ?1",
                params![now],
            )
            .map(|_| ())
        })
        .map_err(err)
    }
}

impl AlfonsoCoreStore {
    /// Provider consent asks whose outcome is settled but whose asking head has
    /// not been told yet, oldest first.
    ///
    /// A dismissed, closed or auto-proceeded ask is settled as soon as it is
    /// written. An answered one waits until its carrier has taken the answer
    /// (`consumed_at`), so the head is not told to retry before the provider
    /// has been given the answer; `answered_before` is the fallback for an
    /// answer no carrier will ever take (the carrier died with the core), so
    /// the head still hears the outcome. Asks older than `asked_after` are left
    /// alone: a head that never became reachable does not want a stale notice.
    pub fn list_unnotified_provider_consent(
        &self,
        answered_before: i64,
        asked_after: i64,
        limit: usize,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        // Pure read: the quiet cadence tick runs this discovery every 30s even
        // with nothing due, so it must not take the shared writer.
        self.with_read(|conn| {
            collect_asks(
                conn,
                "SELECT * FROM ask_requests
                 WHERE purpose = 'provider_consent' AND consent_notified_at IS NULL
                   AND asked_at >= ?2
                   AND (canceled_at IS NOT NULL OR auto_proceeded_at IS NOT NULL
                        OR (answered_at IS NOT NULL
                            AND (consumed_at IS NOT NULL OR answered_at <= ?1)))
                 ORDER BY asked_at ASC, request_id ASC LIMIT ?3",
                params![answered_before, asked_after, limit.max(1) as i64],
            )
        })
        .map_err(err)
    }

    /// Record that the asking head was told how its consent ask ended. Returns
    /// false when the ask was already marked, so a caller can tell a repeat.
    pub fn mark_provider_consent_notified(
        &self,
        request_id: &str,
        at: i64,
    ) -> Result<bool, AskStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE ask_requests SET consent_notified_at = ?2
                 WHERE request_id = ?1 AND purpose = 'provider_consent' AND consent_notified_at IS NULL",
                params![request_id, at],
            )? > 0)
        })
        .map_err(err)
    }

    /// When the asking head was told how its consent ask ended, if it was.
    pub fn provider_consent_notified_at(
        &self,
        request_id: &str,
    ) -> Result<Option<i64>, AskStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT consent_notified_at FROM ask_requests WHERE request_id = ?1",
                params![request_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()
            .map(Option::flatten)
        })
        .map_err(err)
    }
    /// Test seam: forget that a notice landed, as if the core stopped between
    /// delivering it and recording it.
    #[doc(hidden)]
    pub fn clear_provider_consent_notified_for_tests(
        &self,
        request_id: &str,
    ) -> Result<(), AskStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            tx.execute(
                "UPDATE ask_requests SET consent_notified_at = NULL WHERE request_id = ?1",
                params![request_id],
            )?;
            tx.commit()
        })
        .map_err(err)
    }
}

impl AlfonsoCoreStore {
    pub fn ask_owner_boot_grace_active(
        &self,
        owner: &str,
        now: i64,
    ) -> Result<bool, AskStoreError> {
        self.with_conn(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM ask_owner_lease WHERE owner_instance_id = ?1 AND boot_grace_until > ?2)",
            params![owner, now], |row| row.get(0),
        )).map_err(err)
    }
}

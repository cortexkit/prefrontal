//! Hosted Callosum delivery for encrypted user-ask pointers.
//!
//! Callosum discovers paired phones and supplies their routes on every send.
//! It also passes on the sealing key that the push service has for each phone,
//! which counts only for a phone that never named its key to this computer
//! itself. Core never uses configured devices as a fallback.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use prefrontal_core::ask::types::{AskRecipientKind, AskRequest, AskUrgency};
use prefrontal_core_store::confirmation_push::CONFIRMATION_PUSH_LIFETIME_MS;
use prefrontal_core_store::PushRetryPolicy;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::callosum_consumer::{PushDeviceReadResult, PushRouteEnvironment, PushTargetsLookup};

pub type PushFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Approval-card ids repeat across computers. When possible, the encrypted
/// banner and retraction include a notification id scoped to the machine.
pub const SCOPE_ELICITATION_PUSH_NOTIFICATIONS: bool = true;

enum CollapseId<'a> {
    Exact(&'a str),
    /// For records that only their computer tells apart, such as the fifth notice.
    /// The id then ends in a digest of the computer's id, and the sealed text
    /// carries it as `notificationId`.
    PerComputer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushKind {
    Delivery,
    ThreadUpdate,
    Retraction,
    AskResolved,
    /// A channel or meeting post that names the person. Its own kind, not a
    /// `delivery`, because its card opens the room at the post rather than an ask.
    RoomMention,
    Notice,
    NoticeSummary,
    AgentMessage,
    ConfirmationWaiting {
        expires_at_ms: i64,
    },
    ConfirmationRetraction,
}

impl PushKind {
    pub(crate) fn is_confirmation(self) -> bool {
        matches!(
            self,
            Self::ConfirmationWaiting { .. } | Self::ConfirmationRetraction
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Delivery => "delivery",
            Self::ThreadUpdate => "thread_update",
            Self::Retraction => "retraction",
            Self::AskResolved => "ask_resolved",
            Self::RoomMention => "room_mention",
            Self::Notice => "notice",
            Self::NoticeSummary => "notice_summary",
            Self::AgentMessage => "agent_message",
            Self::ConfirmationWaiting { .. } => "confirmation_waiting",
            Self::ConfirmationRetraction => "retraction",
        }
    }

    pub fn hosted_kind(self) -> &'static str {
        match self {
            Self::AskResolved => "resolved",
            // The phone opens an agent message, but Callosum routes it as a notice.
            Self::AgentMessage => "notice",
            _ => self.as_str(),
        }
    }

    fn is_silent(self) -> bool {
        match self {
            Self::Delivery
            | Self::ThreadUpdate
            | Self::RoomMention
            | Self::Notice
            | Self::AgentMessage
            | Self::ConfirmationWaiting { .. }
            | Self::NoticeSummary => false,
            Self::Retraction | Self::AskResolved | Self::ConfirmationRetraction => true,
        }
    }
}

/// The largest v1 (HPKE Base) frame: version byte, 32-byte encapsulated key,
/// 2048 bytes of plaintext and the 16-byte AEAD tag.
pub const SEALED_PAYLOAD_V1_MAX_BYTES: usize = 2097;
/// The largest v2 (HPKE Auth) frame: the v1 frame plus the 8-byte sender key id.
/// A v3 (HPKE AuthPSK) frame has the same layout and the same limits.
pub const SEALED_PAYLOAD_V2_MAX_BYTES: usize = 2105;
/// The smallest v2 frame the hosted route accepts: version byte, key id and one
/// more byte.
pub const SEALED_PAYLOAD_V2_MIN_BYTES: usize = 10;

pub fn validate_confirmation_expiry(expires_at_ms: i64, now: i64) -> Result<(), &'static str> {
    if expires_at_ms <= now {
        Err("params.expires_at_ms must be in the future")
    } else if expires_at_ms > now.saturating_add(CONFIRMATION_PUSH_LIFETIME_MS) {
        Err("params.expires_at_ms must be at most 5 minutes ahead")
    } else {
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct PushSubmission {
    pub target_x25519_pubkey_hex: String,
    pub environment: PushRouteEnvironment,
    pub kind: PushKind,
    pub collapse_id: String,
    pub sealed_payload: Vec<u8>,
    pub interruption_level: String,
}

impl PushSubmission {
    fn is_version_3(&self) -> bool {
        self.sealed_payload.first() == Some(&cortexkit_push_seal::VERSION_AUTH_PSK)
    }

    /// Validate against the clock at the local transport boundary, not just
    /// when the alert was queued or sealed.
    pub fn request_at(&self, now: i64) -> Result<serde_json::Value, String> {
        if let PushKind::ConfirmationWaiting { expires_at_ms } = self.kind {
            validate_confirmation_expiry(expires_at_ms, now)?;
        }
        self.request()
    }

    pub fn request(&self) -> Result<serde_json::Value, String> {
        if self.target_x25519_pubkey_hex.len() != 64
            || !self
                .target_x25519_pubkey_hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(
                "target_x25519_pubkey_hex must be exactly 32 bytes of lowercase hex".into(),
            );
        }
        if self.collapse_id.is_empty()
            || self.collapse_id.len() > 64
            || !self.collapse_id.bytes().all(|b| (0x20..=0x7e).contains(&b))
        {
            return Err("collapse_id must be 1..64 printable ASCII bytes".into());
        }
        // Each envelope version has its own framing around the same 2048-byte
        // plaintext budget, so the cap depends on the version byte. The
        // messages match Callosum's local op (push-submit-vectors-v2.1).
        let limit = match self.sealed_payload.first() {
            Some(&cortexkit_push_seal::VERSION) if !self.kind.is_confirmation() => {
                SEALED_PAYLOAD_V1_MAX_BYTES
            }
            Some(
                &version @ (cortexkit_push_seal::VERSION_AUTH
                | cortexkit_push_seal::VERSION_AUTH_PSK),
            ) => {
                if self.sealed_payload.len() < SEALED_PAYLOAD_V2_MIN_BYTES {
                    return Err(format!(
                        "sealed_payload_base64 is too short for version {version}"
                    ));
                }
                SEALED_PAYLOAD_V2_MAX_BYTES
            }
            _ => return Err("sealed_payload_base64 has unknown version".into()),
        };
        if self.sealed_payload.len() > limit {
            return Err(format!(
                "sealed_payload_base64 exceeds {limit} decoded bytes"
            ));
        }
        if !matches!(
            self.interruption_level.as_str(),
            "active" | "time-sensitive"
        ) {
            return Err("interruption_level is invalid for kind".into());
        }
        // Settlement is a background update, never a new time-sensitive banner.
        let interruption_level = if self.kind.is_silent() || self.kind == PushKind::NoticeSummary {
            "active"
        } else {
            &self.interruption_level
        };
        let mut request = json!({"method": "callosum.push_submit", "params": {
            "target_x25519_pubkey_hex": self.target_x25519_pubkey_hex,
            "environment": self.environment.as_str(),
            "sealed_payload_base64": base64::engine::general_purpose::STANDARD.encode(&self.sealed_payload),
            "kind": self.kind.hosted_kind(), "collapse_id": self.collapse_id,
            "interruption_level": interruption_level,
        }});
        if let PushKind::ConfirmationWaiting { expires_at_ms } = self.kind {
            request["params"]["expires_at_ms"] = json!(expires_at_ms.to_string());
        }
        Ok(request)
    }
}

/// Only explicit acceptance counts as sent. Typed replies follow `retryable`;
/// replies without a retry decision stay indeterminate to avoid blind resubmits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushOutcome {
    Sent,
    Retryable,
    Terminal,
    RouteGone,
    Indeterminate,
}

pub enum ConfirmationPreparationError {
    DeviceUnknown,
    NoAcknowledgedKey,
    Retry,
    NotSent,
}

pub enum ConfirmationSubmitOutcome {
    Sent,
    Retry { delay_ms: Option<i64> },
    NotSent,
    Indeterminate,
}

/// A receipt key for the log: the start of the phone's fingerprint, with the
/// route's environment when the key has one.
fn short_device(device: &str) -> String {
    match device.split_once(':') {
        Some((phone, environment)) => {
            format!("{}:{environment}", crate::push_auth::short_phone(phone))
        }
        None => crate::push_auth::short_phone(device).to_owned(),
    }
}

fn push_reply_code(reply: &serde_json::Value) -> Option<&str> {
    reply
        .get("error")
        .or_else(|| reply.get("code"))
        .and_then(serde_json::Value::as_str)
}

pub fn decode_push_reply(reply: &serde_json::Value) -> PushOutcome {
    if reply.get("ok").and_then(serde_json::Value::as_bool) == Some(true) {
        return PushOutcome::Sent;
    }
    let error = push_reply_code(reply);
    match reply.get("retryable").and_then(serde_json::Value::as_bool) {
        // Even an indeterminate reply can follow an APNs accept. Callosum's
        // collapse id deduplicates resubmission, so honor its retry decision.
        Some(true) => PushOutcome::Retryable,
        Some(false) if error == Some("no_route") => PushOutcome::RouteGone,
        Some(false) => PushOutcome::Terminal,
        // Local management-operation errors use `code`, without `retryable`.
        None if error == Some("fed_target_unavailable") => PushOutcome::Retryable,
        None if matches!(error, Some("fed_bad_request" | "fed_not_authorized")) => {
            PushOutcome::Terminal
        }
        // Unknown/malformed replies may have followed a successful send. Never
        // reinterpret a protocol failure as definitely-not-sent.
        _ => PushOutcome::Indeterminate,
    }
}

/// The sentence of Connected Devices for an envelope version it doesn't know.
/// Its code is the general one for a bad request. Newer versions also say it in
/// `detail.reason`; the ones before version 3 say it only here.
const UNKNOWN_VERSION_MESSAGE: &str = "params.sealed_payload_base64 has unknown version";

/// Whether a version 3 alert was refused because Connected Devices or the push
/// service doesn't know that version. Both call it final, but it ends when they
/// are updated, and until then every alert of the phone would be lost.
fn refuses_version_3(reply: &serde_json::Value) -> bool {
    match push_reply_code(reply) {
        Some("unknown_version") => true,
        Some("fed_bad_request") => match reply["detail"]["reason"].as_str() {
            Some(reason) => reason == "unknown_version",
            None => management_refusal_message(reply) == Some(UNKNOWN_VERSION_MESSAGE),
        },
        _ => false,
    }
}

fn hosted_retry_hint(reply: &serde_json::Value, now_ms: i64) -> Option<i64> {
    reply["retry_after_ms"]
        .as_i64()
        .filter(|delay| *delay >= 0 && now_ms.checked_add(*delay).is_some())
}

fn delivery_status(
    reply: &serde_json::Value,
    outcome: PushOutcome,
    retry_hint: Option<i64>,
    log_failure: impl FnOnce(&str, &serde_json::Value),
) -> String {
    let prefix = match outcome {
        PushOutcome::Sent => return "200".into(),
        PushOutcome::Retryable => "retryable",
        PushOutcome::Terminal => "terminal",
        PushOutcome::RouteGone => "route_gone",
        PushOutcome::Indeterminate => "may_have_been_sent",
    };
    let code = match push_reply_code(reply) {
        Some("no_route") => "no_route",
        Some("key_mismatch") => "key_mismatch",
        Some("rate_limited") => "rate_limited",
        Some("token_rejected") => "token_rejected",
        Some("rendezvous_unavailable") => "rendezvous_unavailable",
        Some("rendezvous_indeterminate") => "rendezvous_indeterminate",
        Some("rendezvous_refused") => "rendezvous_refused",
        Some("upstream_indeterminate") => "upstream_indeterminate",
        Some("upstream_unavailable") => "upstream_unavailable",
        Some("upstream_rejected") => "upstream_rejected",
        Some("too_large") => "too_large",
        Some("unknown_version") => "unknown_version",
        Some("internal") => "internal",
        Some("fed_target_unavailable") => "fed_target_unavailable",
        Some("fed_bad_request") => "fed_bad_request",
        Some("fed_not_authorized") => "fed_not_authorized",
        _ => "unknown",
    };
    // Keep the status prefix and retry hint readable by older receipt readers.
    let mut receipt = serde_json::json!({"code":code});
    if let Some(delay) = retry_hint {
        receipt["retry_after_ms"] = serde_json::json!(delay);
    }
    log_failure(prefix, &receipt);
    if let Some(message) = management_refusal_message(reply) {
        receipt["message"] = json!(message);
    }
    format!("{prefix}:{receipt}")
}

fn management_refusal_message(reply: &serde_json::Value) -> Option<&str> {
    if reply.get("error").is_some()
        || reply.get("retryable").is_some()
        || reply["code"] != "fed_bad_request"
    {
        return None;
    }
    let message = reply["message"].as_str()?;
    // These fixed push_submit diagnostics name fields, never their values. Do
    // not copy free-form reply text, which can include request or route secrets.
    matches!(
        message,
        "params.collapse_id must be 1..64 printable ASCII bytes"
            | "params.collapse_id must be a string"
            | "params.environment must be a string"
            | "params.environment must be sandbox or production"
            | "params.interruption_level is invalid for kind"
            | "params.interruption_level must be a string"
            | "params.kind is unknown"
            | "params.kind must be a string"
            | "params.sealed_payload_base64 exceeds 2097 decoded bytes"
            | "params.sealed_payload_base64 exceeds 2105 decoded bytes"
            | UNKNOWN_VERSION_MESSAGE
            | "params.sealed_payload_base64 is too short for version 2"
            | "params.sealed_payload_base64 is too short for version 3"
            | "params.sealed_payload_base64 must be a string"
            | "params.sealed_payload_base64 must be non-empty standard base64"
            | "params.target_x25519_pubkey_hex must be a string"
            | "params.target_x25519_pubkey_hex must be exactly 32 bytes of lowercase hex"
            | "params.title is unknown"
    )
    .then_some(message)
}

fn notice_issue_due(kind: &str, now: i64) -> bool {
    static LAST: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, i64>>> =
        std::sync::OnceLock::new();
    let mut last = prefrontal_core::held_memory::once("push.notice_log", &LAST)
        .lock()
        .expect("notice log poisoned");
    if last
        .get(kind)
        .is_some_and(|at| now.saturating_sub(*at) < 3_600_000)
    {
        return false;
    }
    last.insert(kind.into(), now);
    true
}

/// Trim the final JSON after `machineId` and the durable, increasing `eventAtMs`
/// timestamp are added, so those fields count toward the seal budget too.
/// Unicode scalars are removed rather than bytes, including JSON escape overhead.
fn fit_user_notice_plaintext(value: &mut serde_json::Value) {
    let budget = cortexkit_push_seal::MAX_PLAINTEXT_BYTES;
    match value["kind"].as_str() {
        Some("notice" | "agent_message") => {
            let paths = if value["kind"] == "notice" {
                if value.get("words").is_some() && serialized_len(value) > budget {
                    value.as_object_mut().unwrap().remove("words");
                }
                ["/body", "/title", "/sender/name"]
            } else {
                ["/excerpt", "/sender/name", "/excerpt"]
            };
            for path in paths {
                trim_text_to_budget(value, path, budget);
            }
        }
        Some("notice_summary") => {
            for field in ["senderNames", "noticeIds"] {
                while serialized_len(value) > budget {
                    if value[field].as_array_mut().unwrap().pop().is_none() {
                        break;
                    }
                }
            }
        }
        _ => {}
    }
}

/// Shorten the string at `path` from its end until `value` serializes within
/// `budget`. Each pass measures the overshoot once and removes just enough
/// characters, counting each by its JSON-escaped length, so a long body costs
/// a few serializations rather than one per removed character.
fn trim_text_to_budget(value: &mut serde_json::Value, path: &str, budget: usize) {
    loop {
        let over = serialized_len(value).saturating_sub(budget);
        if over == 0 {
            return;
        }
        let Some(text) = value.pointer(path).and_then(|v| v.as_str()) else {
            return;
        };
        if text.is_empty() {
            return;
        }
        let mut cut = text.len();
        let mut removed = 0;
        for (index, character) in text.char_indices().rev() {
            cut = index;
            removed += escaped_len(character);
            if removed >= over {
                break;
            }
        }
        let trimmed = text[..cut].to_owned();
        *value.pointer_mut(path).unwrap() = json!(trimmed);
    }
}

/// The bytes `character` takes inside a serialized JSON string.
fn escaped_len(character: char) -> usize {
    match character {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
        c if (c as u32) < 0x20 => 6,
        c => c.len_utf8(),
    }
}

#[cfg(test)]
thread_local! {
    /// How many times this thread serialized a payload to measure it.
    pub static PAYLOAD_MEASUREMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn serialized_len(value: &serde_json::Value) -> usize {
    #[cfg(test)]
    PAYLOAD_MEASUREMENTS.with(|count| count.set(count.get() + 1));
    value.to_string().len()
}

pub trait PushTransport: Send + Sync {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, serde_json::Value>;
}

pub struct SharedPushTransport(Arc<dyn PushTransport>);

impl SharedPushTransport {
    pub fn new(transport: Arc<dyn PushTransport>) -> Self {
        Self(transport)
    }
}

impl PushTransport for SharedPushTransport {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, serde_json::Value> {
        self.0.submit(submission)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushResult {
    /// The receipt key: the phone's attested fingerprint, suffixed with the
    /// route environment when the phone has several routes. A failed roster
    /// read reports `callosum.push_targets_read` here and no fingerprint.
    pub device: String,
    /// The phone's attested Callosum fingerprint.
    pub fingerprint: Option<String>,
    /// The Callosum peer name, for audit; not unique between phones.
    pub device_name: String,
    pub kind: PushKind,
    /// The durable accounting kind. Most rows preserve the ask transition kind;
    /// `no_route_wait` is distinct so a benign missing route is countable.
    pub accounting_kind: String,
    pub apns_status: String,
    pub retry_policy: PushRetryPolicy,
}

/// Whether a banner push may now be on a phone: APNs accepted it, or the
/// submission's outcome is unknown. A banner pushed while its record closed
/// must then be retracted by the sender, since the closing pass found no
/// receipt for it.
pub fn results_show_banner(results: &[PushResult]) -> bool {
    results.iter().any(|result| {
        result.apns_status.starts_with("200")
            || result.apns_status.starts_with("may_have_been_sent:")
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushAgentAttribution {
    pub agent_id: String,
    pub agent_name: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PlannedAskPush {
    pub ask: AskRequest,
    pub kind: PushKind,
    pub event_at_ms: i64,
    pub delivery_key: Option<String>,
    pub form: Option<prefrontal_core::ask::form::AskForm>,
    /// The appended entry, captured before another thread entry can replace it.
    pub thread_update_text: Option<String>,
    pub presence_target: Option<prefrontal_core_store::presence_delivery::AskPresenceTarget>,
}

fn decode_push_ask_request(
    mut request: serde_json::Value,
    fallback_id: Option<&str>,
    log: &mut impl FnMut(String),
) -> Option<(AskRequest, Option<prefrontal_core::ask::form::AskForm>)> {
    // Forms have a richer public projection, but the push planner only needs
    // the common ask fields. Keep the legacy AskRequest wire contract unchanged.
    let is_form = request
        .get("answerKind")
        .and_then(serde_json::Value::as_str)
        == Some("form");
    if is_form {
        request["answerKind"] = json!("free_form");
    }
    let decoded = serde_json::from_value::<AskRequest>(request.clone()).and_then(|ask| {
        let form = if is_form {
            Some(serde_json::from_value(request.clone())?)
        } else {
            None
        };
        Ok((ask, form))
    });
    match decoded {
        Ok(decoded) => Some(decoded),
        Err(error) => {
            let id = request
                .get("requestID")
                .and_then(serde_json::Value::as_str)
                .or(fallback_id)
                .unwrap_or("<missing requestID>");
            let key = ask_delivery_key(
                id,
                request["revision"].as_i64().unwrap_or(1),
                request["round"].as_i64().unwrap_or(1),
            );
            log_delivery_issue_once(&key, &format!("record_decode_failed: {error}"), log);
            None
        }
    }
}

pub fn ask_delivery_eligible(ask: &AskRequest) -> bool {
    ask.recipient_kind == AskRecipientKind::User && (ask.urgency != AskUrgency::Low || ask.blocking)
}

pub fn ask_delivery_key(id: &str, revision: i64, round: i64) -> String {
    format!("{id}:revision:{revision}:round:{round}")
}

/// A set that forgets its oldest entries once it holds `cap` of them. Log-once
/// and duplicate-suppression memory uses it so it cannot grow for the life of
/// the daemon; a forgotten entry only means one more log line or one more send.
pub struct BoundedSet<T> {
    items: HashSet<T>,
    order: std::collections::VecDeque<T>,
    cap: usize,
}

impl<T: prefrontal_core::held_memory::HeldBytes> prefrontal_core::held_memory::HeldBytes
    for BoundedSet<T>
{
    fn held_bytes(&self, meter: &mut prefrontal_core::held_memory::Meter) -> usize {
        self.items.held_bytes(meter) + self.order.held_bytes(meter)
    }
}

impl<T: prefrontal_core::held_memory::HeldBytes> prefrontal_core::held_memory::Collection
    for BoundedSet<T>
{
    fn entries(&self) -> usize {
        self.items.len()
    }
}

impl<T> Default for BoundedSet<T> {
    fn default() -> Self {
        Self {
            items: HashSet::new(),
            order: std::collections::VecDeque::new(),
            cap: BOUNDED_SET_CAP,
        }
    }
}

/// How many entries a [`BoundedSet`] keeps by default.
pub const BOUNDED_SET_CAP: usize = 4096;

impl<T: std::hash::Hash + Eq + Clone> BoundedSet<T> {
    #[cfg(test)]
    pub fn with_cap(cap: usize) -> Self {
        Self {
            cap,
            ..Self::default()
        }
    }

    /// Add `item`; true when it was not already present.
    pub fn insert(&mut self, item: T) -> bool {
        if self.items.contains(&item) {
            return false;
        }
        if self.order.len() >= self.cap {
            if let Some(oldest) = self.order.pop_front() {
                self.items.remove(&oldest);
            }
        }
        self.items.insert(item.clone());
        self.order.push_back(item);
        true
    }

    pub fn contains(&self, item: &T) -> bool {
        self.items.contains(item)
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.items.len()
    }
}

/// A failed transition may be retried on every cadence. Keep one diagnostic
/// per revision and round, rather than filling the daemon log during an outage.
pub fn log_delivery_issue_once(key: &str, reason: &str, mut log: impl FnMut(String)) {
    static LOGGED: std::sync::OnceLock<Mutex<BoundedSet<String>>> = std::sync::OnceLock::new();
    if prefrontal_core::held_memory::once("push.issue_log", &LOGGED)
        .lock()
        .expect("push log poisoned")
        .insert(key.into())
    {
        let reason = reason.replace(['\r', '\n'], " ");
        log(format!("[push] delivery {key} reason={reason}"));
    }
}

/// A post can be retried after a missed reply. Keep one room diagnostic per
/// post, with bounded memory even when a room produces many mentions.
#[doc(hidden)]
pub fn log_room_mention_issue_once(
    room_id: &str,
    seq: &str,
    reason: &str,
    mut log: impl FnMut(String),
) {
    static LOGGED: std::sync::OnceLock<Mutex<std::collections::VecDeque<(String, String)>>> =
        std::sync::OnceLock::new();
    let mut logged = prefrontal_core::held_memory::once("push.room_log", &LOGGED)
        .lock()
        .expect("push log poisoned");
    let key = (room_id.to_owned(), seq.to_owned());
    if logged.contains(&key) {
        return;
    }
    if logged.len() == 4096 {
        logged.pop_front();
    }
    logged.push_back(key);
    drop(logged);
    let clean = |text: &str| text.replace(['\r', '\n'], " ");
    log(format!(
        "[push] room mention room={} seq={} skipped: {}",
        clean(room_id),
        clean(seq),
        clean(reason)
    ));
}

/// Decide which completed ask operations should reach the push transport.
///
/// The module binary supplies store lookups through closures so trigger selection
/// stays independent of storage ownership and asynchronous transport delivery.
pub fn plan_ask_push_transitions<GetAsk, HasAcceptedPush>(
    method: &str,
    params: &serde_json::Value,
    result: &serde_json::Value,
    get_ask: GetAsk,
    has_accepted_push: HasAcceptedPush,
) -> Vec<PlannedAskPush>
where
    GetAsk: FnMut(&str) -> Option<AskRequest>,
    HasAcceptedPush: FnMut(&str, PushKind) -> bool,
{
    plan_ask_push_transitions_with_log(
        method,
        params,
        result,
        get_ask,
        has_accepted_push,
        |message| {
            eprintln!("{message}");
        },
    )
}

/// The push that clears a settled ask's banner, stamped with the time it
/// settled. An ask that has not settled has none. Phones take the banner away
/// on `ask_resolved` alone, so no retraction goes with it.
pub fn settlement_transition(ask: AskRequest) -> Option<PlannedAskPush> {
    let event_at_ms = ask
        .answered_at
        .or(ask.canceled_at)
        .or(ask.auto_proceeded_at)?;
    Some(PlannedAskPush {
        ask,
        kind: PushKind::AskResolved,
        event_at_ms,
        delivery_key: None,
        form: None,
        thread_update_text: None,
        presence_target: None,
    })
}

fn plan_ask_push_transitions_with_log<GetAsk, HasAcceptedPush>(
    method: &str,
    params: &serde_json::Value,
    result: &serde_json::Value,
    mut get_ask: GetAsk,
    mut has_accepted_push: HasAcceptedPush,
    mut log: impl FnMut(String),
) -> Vec<PlannedAskPush>
where
    GetAsk: FnMut(&str) -> Option<AskRequest>,
    HasAcceptedPush: FnMut(&str, PushKind) -> bool,
{
    if method == "ask.append_context" {
        // A repeated append wrote nothing, and the phone was already told
        // about the entry it repeats.
        if result.get("duplicate_of_recent") == Some(&serde_json::Value::Bool(true)) {
            return Vec::new();
        }
        let appended_entry = result
            .get("thread")
            .and_then(serde_json::Value::as_array)
            .and_then(|thread| thread.last());
        let appended_by_agent = appended_entry
            .and_then(|entry| entry.get("who"))
            .and_then(serde_json::Value::as_str)
            == Some("agent");
        let event_at_ms = appended_entry
            .and_then(|entry| entry.get("atMs"))
            .and_then(serde_json::Value::as_i64);
        let ask = result
            .get("requestID")
            .or_else(|| params.get("requestID"))
            .and_then(serde_json::Value::as_str)
            .and_then(&mut get_ask);
        return match ask {
            Some(ask)
                if appended_by_agent
                    && ask.recipient_kind == AskRecipientKind::User
                    // Low non-blocking asks opted out of lock-screen alerts at creation,
                    // so their later context must not create a new banner.
                    && (ask.urgency != AskUrgency::Low || ask.blocking)
                    && event_at_ms.is_some() =>
            {
                vec![PlannedAskPush {
                    ask,
                    kind: PushKind::ThreadUpdate,
                    event_at_ms: event_at_ms.expect("checked above"),
                    delivery_key: None,
                    form: None,
                    thread_update_text: appended_entry
                        .and_then(|entry| entry.get("text"))
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned),
                    presence_target: result["thread"].as_array().map(|thread| {
                        prefrontal_core_store::presence_delivery::AskPresenceTarget::ThreadEntry(
                            thread.len() - 1,
                        )
                    }),
                }]
            }
            _ => Vec::new(),
        };
    }

    let request = match method {
        "ask.record" | "ask.supervisor_escalate" => result.get("request").cloned(),
        "ask.update_user_ask"
            if result.get("followUp").and_then(serde_json::Value::as_bool) == Some(true)
                && result.get("status").and_then(serde_json::Value::as_str) == Some("updated") =>
        {
            result.get("request").cloned()
        }
        "ask.persist_answer" | "ask.resolve_user_ask" | "ask.resolve_user_ask_checked"
            if result.get("ok").and_then(serde_json::Value::as_bool) == Some(true) =>
        {
            result.get("request").cloned()
        }
        _ => None,
    };
    let Some(request) = request else {
        if method == "ask.record" {
            let key = ask_delivery_key(
                params["requestID"]
                    .as_str()
                    .unwrap_or("<missing requestID>"),
                result["revision"].as_i64().unwrap_or(1),
                result["round"].as_i64().unwrap_or(1),
            );
            log_delivery_issue_once(&key, "record_decode_failed: missing request", &mut log);
        }
        return Vec::new();
    };
    let Some((ask, form)) =
        decode_push_ask_request(request.clone(), params["requestID"].as_str(), &mut log)
    else {
        return Vec::new();
    };

    if matches!(
        method,
        "ask.record" | "ask.update_user_ask" | "ask.supervisor_escalate"
    ) {
        // Ask operations do not create wake-fire notifications, so this path sends the
        // delivery push directly. A user ask is a decision waiting on the operator, so
        // every urgency pushes except low: low is the ask-side opt-out for FYI-grade
        // questions that can wait for the operator to open the app on their own.
        if ask_delivery_eligible(&ask) {
            let delivery_key = ask_delivery_key(
                &ask.request_id,
                request
                    .get("revision")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(1),
                request
                    .get("round")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(1),
            );
            // Always plan the keyed delivery. Whether each paired phone still needs
            // it depends on that phone's own receipt, which the sender checks under
            // the delivery lock once it has read the current roster. A planner-side
            // "some phone accepted" check would drop the retry for a phone whose
            // first attempt failed, and for a phone paired since the first attempt.
            return vec![PlannedAskPush {
                event_at_ms: match method {
                    "ask.supervisor_escalate" => {
                        result["escalatedAtMs"].as_i64().unwrap_or(ask.asked_at)
                    }
                    "ask.update_user_ask" => result["request"]["updatedAtMs"]
                        .as_i64()
                        .unwrap_or(ask.asked_at),
                    _ => ask.asked_at,
                },
                ask,
                kind: PushKind::Delivery,
                delivery_key: Some(delivery_key),
                form,
                thread_update_text: None,
                presence_target: Some(
                    prefrontal_core_store::presence_delivery::AskPresenceTarget::Revision(
                        request["revision"].as_i64().unwrap_or(1),
                    ),
                ),
            }];
        }
        return Vec::new();
    }

    let has_visible_banner = [PushKind::Delivery, PushKind::ThreadUpdate]
        .into_iter()
        .any(|kind| has_accepted_push(&ask.request_id, kind));
    if !has_visible_banner {
        return Vec::new();
    }
    settlement_transition(ask).into_iter().collect()
}

/// How one phone's push is sealed. Production uses the vault-backed Auth-mode
/// sealer `push_auth::PushAuth`.
pub trait PushSealAuthority: Send + Sync {
    /// Seal `plaintext` for the phone with this attested fingerprint, to the
    /// key that the phone named itself. `service_key` is the push service's
    /// answer as it came, empty when it named none; only a phone that named no
    /// key is sealed to it.
    fn seal_for<'a>(
        &'a self,
        fingerprint: &'a str,
        service_key: &'a str,
        plaintext: &'a [u8],
    ) -> PushFuture<'a, SealOutcome>;

    /// Whether the phone named its sealing key itself, so that the push
    /// service's answer is needed for its routes only.
    fn phone_named_key(&self, fingerprint: &str) -> bool;

    /// Whether Connected Devices was seen running, so that it's known which
    /// versions it accepts. Until then nothing is sealed.
    fn devices_module_seen(&self) -> PushFuture<'_, bool> {
        Box::pin(std::future::ready(true))
    }

    /// The answer to a version 3 alert for this phone: accepted, or `refused`
    /// because the receiver doesn't know that version.
    fn version_3_answered(&self, _fingerprint: &str, _refused: bool) {}

    /// The `eventAtMs` to seal for the next push of one ask or elicitation:
    /// strictly larger than the last stamp sealed for that record.
    fn stamp_event(&self, record_id: &str, proposed: i64) -> Result<i64, String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SealOutcome {
    Sealed(Vec<u8>),
    /// Auth-mode sealing is not possible now (vault unreachable, no acknowledged
    /// key served). Nothing is sent. Never answered by falling back to Base.
    Unavailable(String),
    /// The input cannot be sealed at all (bad key, oversized plaintext).
    Invalid(String),
}

/// Which phones one send may reach. `accepted` holds receipt keys that already
/// hold an accepted receipt; `only`, when set, restricts the send to these
/// receipt keys (a phone's bare fingerprint covers all of its routes).
#[derive(Clone, Copy, Default)]
pub struct DeviceFilter<'a> {
    pub accepted: Option<&'a HashSet<String>>,
    pub only: Option<&'a HashSet<String>>,
}

/// Daemon-attested card data; the phone chooses the presentation for each kind.
#[derive(Clone, Copy)]
pub struct ElicitationCard<'a> {
    pub card_kind: &'a str,
    pub subject: &'a str,
    pub via_worker: bool,
}

impl DeviceFilter<'_> {
    fn skips(&self, fingerprint: &str, device: &str) -> bool {
        let named = |set: &HashSet<String>| set.contains(fingerprint) || set.contains(device);
        self.accepted.is_some_and(named) || self.only.is_some_and(|only| !named(only))
    }
}

/// The receipt key a push reports when the phone roster could not be read.
pub const ROSTER_READ_DEVICE: &str = "callosum.push_targets_read";

/// A push sealed for every reachable phone, not yet submitted. Sealing may
/// wait on the vault, so it happens before the delivery lock is taken;
/// [`PushSender::deliver`] submits under the lock.
pub struct PreparedPush {
    results: Vec<PushResult>,
    sends: Vec<PreparedSend>,
    empty_roster: bool,
    left_out: Vec<String>,
}

/// How [`PreparedPush::reached`] names a phone that an incomplete list left out.
pub fn left_out_key(device: &str) -> String {
    format!("left_out:{device}")
}

struct PreparedSend {
    result: PushResult,
    route_id: String,
    event_id: String,
    submission: PushSubmission,
}

impl PreparedPush {
    pub fn no_submission_reason(&self, accepted: &HashSet<String>) -> Option<String> {
        let filter = DeviceFilter {
            accepted: Some(accepted),
            only: None,
        };
        if self.sends.iter().any(|send| {
            send.result
                .fingerprint
                .as_deref()
                .is_none_or(|fingerprint| !filter.skips(fingerprint, &send.result.device))
        }) {
            return None;
        }
        if self.empty_roster {
            return Some("empty_roster".into());
        }
        let statuses = self
            .results
            .iter()
            .map(|result| result.apns_status.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        Some(if statuses.is_empty() {
            "no_admitted_targets (accepted_receipt_or_device_filter)".into()
        } else {
            statuses.into_iter().collect::<Vec<_>>().join(", ")
        })
    }

    /// Whether the phone roster could not be read, so no phone was tried.
    /// Callers record no receipt for such a push: a receipt would end both
    /// the first-send recovery sweep and the retry queue for its delivery,
    /// although the failure is the transient kind they exist to retry.
    pub fn roster_unavailable(&self) -> bool {
        self.results
            .iter()
            .any(|result| result.device == ROSTER_READ_DEVICE)
    }

    /// The receipt keys this push reaches or reports on.
    pub fn devices(&self) -> impl Iterator<Item = &str> {
        self.results
            .iter()
            .map(|result| result.device.as_str())
            .chain(self.sends.iter().map(|send| send.result.device.as_str()))
    }

    /// The receipt keys this push was restricted to whose phones aren't in the
    /// list, although the list may leave a paired phone out. They got no
    /// receipt, and the push still has to reach them.
    pub fn left_out(&self) -> &[String] {
        &self.left_out
    }

    /// What a resend has to know of every phone: the keys of [`Self::devices`],
    /// and those of [`Self::left_out`] as [`left_out_key`] marks them.
    pub fn reached(&self) -> HashSet<String> {
        self.devices()
            .map(str::to_owned)
            .chain(self.left_out.iter().map(|device| left_out_key(device)))
            .collect()
    }
}

/// The plaintext of one `room_mention` push, before stamping and the machine
/// id are added. It carries only what the phone needs to open the
/// post: which room, the post's sequence, and a one-line excerpt of the text.
/// The excerpt is cleaned and cut exactly like an ask's question text, because
/// both are the same kind of phone banner line.
pub fn room_mention_push_plaintext(mention: &PlannedRoomMentionPush) -> serde_json::Value {
    let mut plaintext = json!({
        "kind": PushKind::RoomMention.as_str(),
        "roomId": mention.room_id,
        "roomTitle": sanitize_notification_text(&mention.room_title),
        "postSeq": mention.post_seq,
        "excerpt": sanitize_notification_text(&mention.post_text),
        "eventAtMs": mention.event_at_ms,
        "agentName": sanitize_agent_name(&mention.author_name),
    });
    if let Some(id) = mention
        .author_agent_id
        .as_deref()
        .filter(|id| id.len() <= 64)
    {
        plaintext["agentId"] = json!(id);
    }
    if let Some(reason) = mention.reason {
        plaintext["reason"] = json!(reason);
    }
    plaintext
}

/// One room post that names the person, ready to become a `room_mention` push.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedRoomMentionPush {
    pub room_id: String,
    pub room_title: String,
    pub post_seq: i64,
    pub post_text: String,
    pub author_agent_id: Option<String>,
    pub author_name: String,
    pub event_at_ms: i64,
    pub reason: Option<&'static str>,
}

impl PlannedRoomMentionPush {
    /// The durable dedupe key for this post's push. One key per post: a retry
    /// after a restart re-reads the same row and finds the same key, so the
    /// phone is never pushed the same mention twice.
    pub fn dedupe_key(&self) -> String {
        format!("room_mention:{}:{}", self.room_id, self.post_seq)
    }

    /// The collapse id for the push. Each post keeps its own notification, so
    /// one mention never replaces another.
    pub fn collapse_id(&self) -> String {
        format!("{}:{}", self.room_id, self.post_seq)
    }
}

// Phone banners stay on one line, and character counting keeps multibyte text intact.
fn sanitize_notification_text(value: &str) -> String {
    let characters = value
        .chars()
        .map(|character| {
            if character.is_control() || matches!(character, '\u{2028}' | '\u{2029}') {
                ' '
            } else {
                character
            }
        })
        .collect::<Vec<_>>();
    if characters.len() > 150 {
        characters[..149].iter().collect::<String>() + "…"
    } else {
        characters.into_iter().collect()
    }
}

/// How many submissions may run at once. Each family of alerts sends one at a
/// time, so the rest stays free for confirmations and replies on reviews while
/// every family waits for a slow answer.
const MAX_SUBMISSIONS: usize = 8;

/// Encrypt pointer-only asks locally; only Callosum may submit them to APNs.
pub struct PushSender<T> {
    transport: T,
    submissions: tokio::sync::Semaphore,
    targets_lookup: Arc<dyn PushTargetsLookup>,
    authority: Arc<dyn PushSealAuthority>,
    skipped_targets: Mutex<BoundedSet<(String, String)>>,
    retired_routes: Mutex<HashSet<String>>,
    retry_after: Mutex<std::collections::HashMap<String, i64>>,
    ambiguous_events: Mutex<BoundedSet<String>>,
    /// Set once the missing machine id has been logged, and cleared when an id
    /// is available again, so each outage logs one line rather than one per push.
    machine_id_missing_logged: std::sync::atomic::AtomicBool,
    /// The newest waiting reply push per review, as a generation from
    /// `review_reply_generation`. See [`Self::begin_review_reply_push`].
    review_reply_pushes: Mutex<std::collections::HashMap<String, u64>>,
    review_reply_generation: std::sync::atomic::AtomicU64,
}

impl<T> PushSender<T> {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("push.skipped_targets", &self.skipped_targets);
        report.collection("push.retired_routes", &self.retired_routes);
        report.collection("push.retry_after", &self.retry_after);
        report.collection("push.ambiguous_events", &self.ambiguous_events);
        report.collection("push.review_replies", &self.review_reply_pushes);
    }
}

impl<T> PushSender<T>
where
    T: PushTransport,
{
    #[cfg(test)]
    pub fn new(transport: T, targets_lookup: Arc<dyn PushTargetsLookup>) -> Self {
        Self::with_authority(
            transport,
            targets_lookup,
            Arc::new(tests::TestSealAuthority::default()),
        )
    }

    pub fn with_authority(
        transport: T,
        targets_lookup: Arc<dyn PushTargetsLookup>,
        authority: Arc<dyn PushSealAuthority>,
    ) -> Self {
        Self {
            transport,
            submissions: tokio::sync::Semaphore::new(MAX_SUBMISSIONS),
            targets_lookup,
            authority,
            skipped_targets: Mutex::new(BoundedSet::default()),
            retired_routes: Mutex::new(HashSet::new()),
            retry_after: Mutex::new(std::collections::HashMap::new()),
            ambiguous_events: Mutex::new(BoundedSet::default()),
            machine_id_missing_logged: std::sync::atomic::AtomicBool::new(false),
            review_reply_pushes: Mutex::new(std::collections::HashMap::new()),
            review_reply_generation: std::sync::atomic::AtomicU64::new(0),
        }
    }

    async fn submit(&self, submission: PushSubmission) -> serde_json::Value {
        let _permit = self
            .submissions
            .acquire()
            .await
            .expect("the submissions semaphore is never closed");
        self.transport.submit(submission).await
    }

    /// Where this sender reads the paired phones.
    pub fn targets_lookup(&self) -> &dyn PushTargetsLookup {
        self.targets_lookup.as_ref()
    }

    /// Record a reply push waiting for `review_id` and return its generation.
    /// A later call for the same review supersedes it, so a burst of replies
    /// sends only the newest push.
    pub fn begin_review_reply_push(&self, review_id: &str) -> u64 {
        let generation = self
            .review_reply_generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        self.review_reply_pushes
            .lock()
            .expect("review reply pushes poisoned")
            .insert(review_id.to_owned(), generation);
        generation
    }

    /// Whether the push begun as `generation` is still the newest for its
    /// review. The newest also clears the entry, so the map holds only reviews
    /// with a push still waiting.
    pub fn finish_review_reply_push(&self, review_id: &str, generation: u64) -> bool {
        let mut pending = self
            .review_reply_pushes
            .lock()
            .expect("review reply pushes poisoned");
        if pending.get(review_id) != Some(&generation) {
            return false;
        }
        pending.remove(review_id);
        true
    }

    pub async fn send_ask(
        &self,
        ask: &AskRequest,
        kind: PushKind,
        event_at_ms: i64,
        now_ms: i64,
    ) -> Vec<PushResult> {
        self.send_ask_attributed(ask, kind, event_at_ms, now_ms, None, None)
            .await
    }

    pub async fn send_ask_attributed(
        &self,
        ask: &AskRequest,
        kind: PushKind,
        event_at_ms: i64,
        now_ms: i64,
        attribution: Option<&PushAgentAttribution>,
        form: Option<&prefrontal_core::ask::form::AskForm>,
    ) -> Vec<PushResult> {
        let prepared = self
            .prepare_ask(
                ask,
                kind,
                event_at_ms,
                now_ms,
                attribution,
                form,
                None,
                DeviceFilter::default(),
            )
            .await;
        self.deliver(prepared, now_ms, &HashSet::new()).await
    }

    /// Seal an ask push for every current target the filter admits. Names
    /// are compared with `PushResult::device`, the receipt key of a target.
    /// A skipped target is neither sealed nor reported, so it produces no new
    /// receipt row.
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_ask(
        &self,
        ask: &AskRequest,
        kind: PushKind,
        event_at_ms: i64,
        now_ms: i64,
        attribution: Option<&PushAgentAttribution>,
        form: Option<&prefrontal_core::ask::form::AskForm>,
        thread_update_text: Option<&str>,
        filter: DeviceFilter<'_>,
    ) -> PreparedPush {
        let mut plaintext = json!({
            "askId": ask.request_id, "kind": kind.as_str(), "eventAtMs": event_at_ms,
        });
        add_agent_attribution(&mut plaintext, attribution);
        if let Some(form) = form {
            plaintext["answerKind"] = json!("form");
            plaintext["title"] = json!(sanitize_notification_text(&form.title));
            if kind == PushKind::Delivery && form.round > 1 {
                plaintext["round"] = json!(form.round);
                plaintext["questionCount"] = json!(form
                    .rounds
                    .iter()
                    .find(|r| r.round == form.round)
                    .map_or(0, |r| r.questions.len()));
            } else {
                plaintext["questionCount"] =
                    json!(form.rounds.iter().map(|r| r.questions.len()).sum::<usize>());
            }
            if let Some(policy) = ask
                .silence_policy
                .as_ref()
                .filter(|p| p.mode == prefrontal_core::ask::SilencePolicyMode::VetoWindow)
            {
                if let Some(deadline) = policy.wait_until {
                    plaintext["deadlineAtMs"] = json!(deadline);
                }
            }
        }
        if kind == PushKind::ThreadUpdate || (kind == PushKind::Delivery && form.is_none()) {
            let question = sanitize_notification_text(&ask.question);
            if !question.trim().is_empty() {
                plaintext["question"] = json!(question);
            }
        }
        if kind == PushKind::ThreadUpdate {
            if let Some(text) = thread_update_text {
                plaintext["excerpt"] = json!(sanitize_notification_text(text));
            }
        }
        self.prepare_pointer(&ask.request_id, kind, now_ms, plaintext, None, filter)
            .await
    }

    /// The settlement push of a question whose record is no longer here.
    pub async fn prepare_ask_withdrawal(
        &self,
        ask_id: &str,
        now_ms: i64,
        filter: DeviceFilter<'_>,
    ) -> PreparedPush {
        let kind = PushKind::AskResolved;
        let plaintext = json!({"askId": ask_id, "kind": kind.as_str(), "eventAtMs": now_ms});
        self.prepare_pointer(ask_id, kind, now_ms, plaintext, None, filter)
            .await
    }

    #[cfg(test)]
    pub async fn send_elicitation_attributed(
        &self,
        id: &str,
        kind: PushKind,
        event_at_ms: i64,
        now_ms: i64,
        urgency: &str,
        attribution: Option<&PushAgentAttribution>,
    ) -> Vec<PushResult> {
        let prepared = self
            .prepare_elicitation(
                id,
                kind,
                0,
                event_at_ms,
                now_ms,
                urgency,
                attribution,
                None,
                DeviceFilter::default(),
                None,
            )
            .await;
        self.deliver(prepared, now_ms, &HashSet::new()).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_elicitation(
        &self,
        id: &str,
        kind: PushKind,
        round: u32,
        event_at_ms: i64,
        now_ms: i64,
        urgency: &str,
        attribution: Option<&PushAgentAttribution>,
        card: Option<ElicitationCard<'_>>,
        filter: DeviceFilter<'_>,
        quiet_phones: Option<&HashSet<String>>,
    ) -> PreparedPush {
        self.prepare_elicitation_with_scope(
            id,
            kind,
            round,
            event_at_ms,
            now_ms,
            urgency,
            attribution,
            card,
            filter,
            SCOPE_ELICITATION_PUSH_NOTIFICATIONS,
            quiet_phones,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_elicitation_with_scope(
        &self,
        id: &str,
        kind: PushKind,
        round: u32,
        event_at_ms: i64,
        now_ms: i64,
        urgency: &str,
        attribution: Option<&PushAgentAttribution>,
        card: Option<ElicitationCard<'_>>,
        filter: DeviceFilter<'_>,
        scope_enabled: bool,
        quiet_phones: Option<&HashSet<String>>,
    ) -> PreparedPush {
        let mut plaintext = elicitation_push_plaintext(id, kind, round, event_at_ms);
        add_agent_attribution(&mut plaintext, attribution);
        if let Some(card) = card.filter(|_| kind == PushKind::Delivery) {
            plaintext["cardKind"] = json!(card.card_kind);
            plaintext["subject"] = json!(card.subject);
            if card.via_worker {
                plaintext["viaWorker"] = json!(true);
            }
        }
        self.prepare_pointer_with_collapse(
            id,
            if scope_enabled {
                CollapseId::PerComputer
            } else {
                CollapseId::Exact(id)
            },
            kind,
            now_ms,
            plaintext,
            (kind == PushKind::Delivery && urgency == "high").then_some("time-sensitive"),
            filter,
            quiet_phones,
        )
        .await
    }

    /// Seal the push that tells the user's apps an agent replied on a
    /// review. One push per review, under the review id as its collapse id,
    /// so a newer one replaces an older one. It names the agent, the file and
    /// how many notes got replies; never the reply text.
    pub async fn prepare_review_reply(
        &self,
        review_id: &str,
        event_at_ms: i64,
        now_ms: i64,
        attribution: Option<&PushAgentAttribution>,
        file_name: &str,
        replied_notes: usize,
    ) -> PreparedPush {
        let mut plaintext =
            review_reply_push_plaintext(review_id, event_at_ms, file_name, replied_notes);
        add_agent_attribution(&mut plaintext, attribution);
        self.prepare_pointer(
            review_id,
            PushKind::Delivery,
            now_ms,
            plaintext,
            None,
            DeviceFilter::default(),
        )
        .await
    }

    /// Seal the push for one room post that names the person. The push is a
    /// banner like a delivery, so it keeps the default interruption level.
    pub async fn prepare_room_mention(
        &self,
        mention: &PlannedRoomMentionPush,
        now_ms: i64,
        filter: DeviceFilter<'_>,
    ) -> PreparedPush {
        let plaintext = room_mention_push_plaintext(mention);
        self.prepare_pointer_with_collapse(
            &mention.dedupe_key(),
            CollapseId::Exact(&mention.collapse_id()),
            PushKind::RoomMention,
            now_ms,
            plaintext,
            None,
            filter,
            None,
        )
        .await
    }

    pub async fn prepare_user_notice(
        &self,
        push: &prefrontal_core_store::user_notice::UserNoticePush,
        plaintext: serde_json::Value,
        now: i64,
        filter: DeviceFilter<'_>,
    ) -> PreparedPush {
        let urgent_system = !push.summary
            && push.notices[0].sender_kind == "system"
            && push.notices[0].delivered_severity == "urgent";
        self.prepare_pointer_with_collapse(
            &push.record_id,
            CollapseId::PerComputer,
            if push.summary {
                PushKind::NoticeSummary
            } else {
                PushKind::Notice
            },
            now,
            plaintext,
            Some(if urgent_system {
                "time-sensitive"
            } else {
                "active"
            }),
            filter,
            None,
        )
        .await
    }

    pub async fn prepare_agent_message(
        &self,
        collapse_id: &str,
        plaintext: serde_json::Value,
        now: i64,
        filter: DeviceFilter<'_>,
    ) -> PreparedPush {
        let (kind, interruption) = if plaintext["kind"] == "retraction" {
            (PushKind::Retraction, "active")
        } else if plaintext["level"] == "urgent" {
            (PushKind::AgentMessage, "time-sensitive")
        } else {
            (PushKind::AgentMessage, "active")
        };
        self.prepare_pointer_with_collapse(
            &format!("agent-message:{collapse_id}"),
            CollapseId::Exact(collapse_id),
            kind,
            now,
            plaintext,
            Some(interruption),
            filter,
            None,
        )
        .await
    }

    async fn prepare_pointer(
        &self,
        id: &str,
        kind: PushKind,
        now_ms: i64,
        plaintext: serde_json::Value,
        interruption_level: Option<&str>,
        filter: DeviceFilter<'_>,
    ) -> PreparedPush {
        self.prepare_pointer_with_collapse(
            id,
            CollapseId::Exact(id),
            kind,
            now_ms,
            plaintext,
            interruption_level,
            filter,
            None,
        )
        .await
    }

    /// The shared sealing and submission plan. `receipt_key` keys the durable
    /// receipts (and the event-stamp ledger), while `collapse_id` is what APNs
    /// collapses on, so a card type can keep its receipts per record and still
    /// let one post's banner stand apart from another's.
    #[allow(clippy::too_many_arguments)]
    async fn prepare_pointer_with_collapse(
        &self,
        receipt_key: &str,
        collapse_id: CollapseId<'_>,
        kind: PushKind,
        now_ms: i64,
        mut plaintext: serde_json::Value,
        interruption_level: Option<&str>,
        filter: DeviceFilter<'_>,
        quiet_phones: Option<&HashSet<String>>,
    ) -> PreparedPush {
        let mut prepared = PreparedPush {
            results: Vec::new(),
            sends: Vec::new(),
            empty_roster: false,
            left_out: Vec::new(),
        };
        let sender = crate::call_keepalive::work_sender();
        let mut pulse = crate::call_keepalive::Checkpoints::new(sender.as_deref());
        let targets = match self.targets_lookup.read_listed().await {
            // Not knowing which versions Connected Devices takes is treated
            // like not reaching it: the alert waits and isn't sealed as an
            // older version on a guess.
            Ok(_) if !self.authority.devices_module_seen().await => {
                Err("Connected Devices wasn't seen running yet".to_owned())
            }
            read => read,
        };
        let (targets, complete) = match targets {
            Ok(listed) => listed,
            Err(error) => {
                eprintln!("[push] push_targets_read unavailable: {error}");
                // Keep a failed discovery distinct from an empty roster so a
                // retraction obligation is not retired after a failed read.
                prepared.results.push(PushResult {
                    device: ROSTER_READ_DEVICE.into(),
                    fingerprint: None,
                    device_name: ROSTER_READ_DEVICE.into(),
                    kind,
                    accounting_kind: kind.as_str().into(),
                    apns_status: "push_targets_read unavailable".into(),
                    retry_policy: PushRetryPolicy::Status,
                });
                return prepared;
            }
        };
        prepared.empty_roster = targets.is_empty();
        if !complete {
            // A route's key is its phone's fingerprint, or starts with it.
            let listed = |device: &str| {
                targets.iter().any(|target| {
                    device
                        .strip_prefix(target.fingerprint.as_str())
                        .is_some_and(|route| route.is_empty() || route.starts_with(':'))
                })
            };
            prepared.left_out = filter
                .only
                .into_iter()
                .flatten()
                .filter(|device| !listed(device))
                .cloned()
                .collect();
        }
        let mut ready_devices = Vec::new();
        for device in targets {
            // A receipt under the bare fingerprint covers the whole phone,
            // including when the phone has since gained a second route;
            // per-route receipts (`fingerprint:environment`) are matched route
            // by route below.
            if filter
                .accepted
                .is_some_and(|accepted| accepted.contains(&device.fingerprint))
            {
                continue;
            }
            match self.with_phone_key(&device.fingerprint, device.push) {
                PushDeviceReadResult::Ready {
                    push_seal_pubkey,
                    routes,
                } if !routes.is_empty() => {
                    let multiple_routes = routes.len() > 1;
                    let mut admitted = Vec::new();
                    for route in routes {
                        let suffix = |base: &str| {
                            if multiple_routes {
                                format!("{base}:{}", route.environment.as_str())
                            } else {
                                base.to_owned()
                            }
                        };
                        let key = suffix(&device.fingerprint);
                        if filter.skips(&device.fingerprint, &key) {
                            continue;
                        }
                        admitted.push((key, suffix(&device.name), route));
                    }
                    if !admitted.is_empty() {
                        ready_devices.push((
                            device.fingerprint,
                            device.target_x25519_pubkey_hex,
                            push_seal_pubkey,
                            admitted,
                        ));
                    }
                }
                state => {
                    if filter.skips(&device.fingerprint, &device.fingerprint) {
                        continue;
                    }
                    let retry_policy = if matches!(&state, PushDeviceReadResult::LookupFailed(_)) {
                        PushRetryPolicy::LookupFailed
                    } else {
                        PushRetryPolicy::Status
                    };
                    let reason = match state {
                        PushDeviceReadResult::NoDevice => "no_device".to_owned(),
                        PushDeviceReadResult::NeedsReenrollment => "needs_reenrollment".to_owned(),
                        PushDeviceReadResult::NoRoute => "no_route".to_owned(),
                        PushDeviceReadResult::Unavailable(error)
                        | PushDeviceReadResult::ReadyWithoutKey { error, .. }
                        | PushDeviceReadResult::LookupFailed(error) => error,
                        PushDeviceReadResult::Ready { .. } => "no_route".to_owned(),
                    };
                    if self
                        .skipped_targets
                        .lock()
                        .expect("skipped push targets poisoned")
                        .insert((device.fingerprint.clone(), reason.clone()))
                    {
                        let phone = crate::push_auth::short_phone(&device.fingerprint);
                        eprintln!("[push] target {phone} skipped: {reason}");
                    }
                    prepared.results.push(PushResult {
                        device: device.fingerprint.clone(),
                        fingerprint: Some(device.fingerprint),
                        device_name: device.name,
                        kind,
                        retry_policy,
                        accounting_kind: if reason == "no_route" {
                            "no_route_wait"
                        } else {
                            kind.as_str()
                        }
                        .into(),
                        apns_status: if reason == "no_route" {
                            "no_route_wait".into()
                        } else {
                            reason
                        },
                    });
                }
            }
        }

        if ready_devices.is_empty() {
            return prepared;
        }
        // The phone opens the card on the Mac named by `machineId`. Without an
        // id the phone cannot tell which Mac raised the card, but the push
        // still goes out: a missing id never blocks delivery.
        let machine_id = self.targets_lookup.machine_id();
        match machine_id.as_deref() {
            Some(machine_id) => {
                plaintext["machineId"] = json!(machine_id);
                self.machine_id_missing_logged
                    .store(false, std::sync::atomic::Ordering::Relaxed);
            }
            None => {
                if !self
                    .machine_id_missing_logged
                    .swap(true, std::sync::atomic::Ordering::Relaxed)
                {
                    eprintln!(
                        "[push] daemon supplied no machine id; sealing pushes without machineId"
                    );
                }
            }
        }
        let notification_id;
        let collapse_id = match collapse_id {
            CollapseId::Exact(id) => id,
            CollapseId::PerComputer => match machine_id.as_deref() {
                Some(machine_id) if receipt_key.len() <= 46 => {
                    let hash = format!("{:x}", Sha256::digest(machine_id.as_bytes()));
                    notification_id = format!("{receipt_key}.{}", &hash[..16]);
                    plaintext["notificationId"] = json!(notification_id);
                    &notification_id
                }
                _ => {
                    log_delivery_issue_once(
                        &format!("elicitation-scope:{receipt_key}"),
                        "notification pushed with its bare id; a per-computer id needs a machine id and a record id of at most 46 bytes",
                        |line| eprintln!("{line}"),
                    );
                    receipt_key
                }
            },
        };
        // Duplicate suppression compares the event as planned, before its
        // stamp is made unique: a resend of the same event is still the same
        // event even though it carries a later stamp.
        let planned_event = plaintext.to_string();
        // A replacing card can be silent on phones that already rang for its
        // chain this hour. It still uses one stamp, one collapse id and one
        // interruption level; only the phone's sealed text gains `quiet: true`.
        let quiet_phones =
            quiet_phones.filter(|phones| !phones.is_empty() && kind == PushKind::Delivery);
        let mut quiet_value = quiet_phones.map(|_| {
            let mut value = plaintext.clone();
            value["quiet"] = json!(true);
            value
        });
        let quiet_planned_event = quiet_value.as_ref().map(|value| value.to_string());
        let proposed = plaintext["eventAtMs"].as_i64().unwrap_or(now_ms);
        let stamp = match self.authority.stamp_event(receipt_key, proposed) {
            Ok(stamp) => stamp,
            Err(error) => {
                eprintln!("[push] event stamp unavailable for {receipt_key}: {error}");
                for (fingerprint, _, _, routes) in ready_devices {
                    for (key, name, _) in routes {
                        prepared.results.push(PushResult {
                            device: key,
                            fingerprint: Some(fingerprint.clone()),
                            device_name: name,
                            kind,
                            accounting_kind: kind.as_str().into(),
                            apns_status: "seal_unavailable:event_stamp_unavailable".into(),
                            retry_policy: PushRetryPolicy::Status,
                        });
                    }
                }
                return prepared;
            }
        };
        plaintext["eventAtMs"] = json!(stamp);
        fit_user_notice_plaintext(&mut plaintext);
        // Banner text is optional: keep the update's excerpt ahead of the original
        // question, but never lose a push because either line exceeds the seal budget.
        for field in ["question", "excerpt"] {
            if kind != PushKind::AgentMessage
                && plaintext.to_string().len() > cortexkit_push_seal::MAX_PLAINTEXT_BYTES
            {
                plaintext.as_object_mut().unwrap().remove(field);
            }
        }
        if let Some(quiet) = quiet_value.as_mut() {
            quiet["eventAtMs"] = plaintext["eventAtMs"].clone();
        }
        let quiet_plaintext = quiet_value.map(|value| value.to_string());
        let plaintext = plaintext.to_string();
        for (fingerprint, target_hex, push_seal_pubkey, routes) in ready_devices {
            if pulse.checked().await.is_err() {
                return prepared;
            }
            let quiet_for_phone = quiet_phones.is_some_and(|phones| phones.contains(&fingerprint));
            let phone_planned_event = if quiet_for_phone {
                quiet_planned_event.as_deref().unwrap_or(&planned_event)
            } else {
                &planned_event
            };
            let phone_plaintext = if quiet_for_phone {
                quiet_plaintext.as_deref().unwrap_or(&plaintext)
            } else {
                &plaintext
            };
            let mut pending = Vec::new();
            for (key, name, route) in routes {
                // A deleted route is retired only for this enrollment/token. A new
                // enrollment or token rotation can make the same device routable again.
                let route_id = format!(
                    "{}:{}:{}:{}",
                    target_hex,
                    route.environment.as_str(),
                    push_seal_pubkey,
                    route.platform_token
                );
                // Remembered as a digest: the planned event holds the whole
                // plaintext, and an ambiguous reply can repeat for many events.
                let event_id = format!(
                    "{:x}",
                    sha2::Sha256::digest(format!("{route_id}:{phone_planned_event}"))
                );
                let result = |accounting_kind: &str, apns_status: &str| PushResult {
                    device: key.clone(),
                    fingerprint: Some(fingerprint.clone()),
                    device_name: name.clone(),
                    kind,
                    accounting_kind: accounting_kind.into(),
                    apns_status: apns_status.into(),
                    retry_policy: PushRetryPolicy::Status,
                };
                if self
                    .ambiguous_events
                    .lock()
                    .expect("ambiguous push events poisoned")
                    .contains(&event_id)
                {
                    prepared.results.push(result(
                        kind.as_str(),
                        "may_have_been_sent:duplicate_event_suppressed",
                    ));
                    continue;
                }
                if self
                    .retired_routes
                    .lock()
                    .expect("retired routes poisoned")
                    .contains(&route_id)
                {
                    prepared
                        .results
                        .push(result("no_route_wait", "no_route_wait"));
                    continue;
                }
                if self
                    .retry_after
                    .lock()
                    .expect("push backoff poisoned")
                    .get(&route_id)
                    .is_some_and(|until| *until > now_ms)
                {
                    prepared
                        .results
                        .push(result(kind.as_str(), "retryable:backoff"));
                    continue;
                }
                pending.push((result(kind.as_str(), ""), route, route_id, event_id));
            }
            if pending.is_empty() {
                continue;
            }
            // One seal per phone, shared by its routes: an Auth seal is a vault
            // call, and both routes reach the same phone key.
            let sealed = self
                .authority
                .seal_for(&fingerprint, &push_seal_pubkey, phone_plaintext.as_bytes())
                .await;
            for (mut result, route, route_id, event_id) in pending {
                let submission = match &sealed {
                    SealOutcome::Sealed(sealed) => {
                        let submission = PushSubmission {
                            target_x25519_pubkey_hex: target_hex.to_ascii_lowercase(),
                            environment: route.environment,
                            kind,
                            collapse_id: collapse_id.to_string(),
                            sealed_payload: sealed.clone(),
                            interruption_level: interruption_level.unwrap_or("active").into(),
                        };
                        submission.request().map(|_| submission)
                    }
                    SealOutcome::Invalid(error) => Err(error.clone()),
                    SealOutcome::Unavailable(reason) => {
                        // PushAuth already warns once per fingerprint while the
                        // phone waits to acknowledge a key, not once per route.
                        if reason != "sender_key_unacknowledged" {
                            eprintln!(
                                "[push] device {}: seal_unavailable:{reason}",
                                short_device(&result.device)
                            );
                        }
                        result.apns_status = format!("seal_unavailable:{reason}");
                        prepared.results.push(result);
                        continue;
                    }
                };
                match submission {
                    Ok(submission) => prepared.sends.push(PreparedSend {
                        result,
                        route_id,
                        event_id,
                        submission,
                    }),
                    Err(error) => {
                        result.apns_status = format!("payload_error:{error}");
                        prepared.results.push(result);
                    }
                }
            }
        }
        prepared
    }

    /// A lookup whose only fault is the service's sealing key counts as ready
    /// for a phone that named its key itself.
    fn with_phone_key(
        &self,
        fingerprint: &str,
        push: PushDeviceReadResult,
    ) -> PushDeviceReadResult {
        match push {
            PushDeviceReadResult::ReadyWithoutKey { routes, .. }
                if self.authority.phone_named_key(fingerprint) =>
            {
                PushDeviceReadResult::Ready {
                    push_seal_pubkey: String::new(),
                    routes,
                }
            }
            push => push,
        }
    }

    /// Prepare one alert for one attested phone. Prefer its production route
    /// over sandbox rather than delivering the same alert on both routes.
    pub async fn prepare_confirmation(
        &self,
        device: &str,
        kind: PushKind,
        collapse_id: &str,
        plaintext: &[u8],
    ) -> Result<PushSubmission, ConfirmationPreparationError> {
        use ConfirmationPreparationError::{DeviceUnknown, NoAcknowledgedKey, NotSent, Retry};

        let target = self
            .targets_lookup
            .read()
            .await
            .map_err(|_| Retry)?
            .into_iter()
            .find(|target| target.fingerprint == device)
            .ok_or(DeviceUnknown)?;
        if !self.authority.devices_module_seen().await {
            return Err(Retry);
        }
        let (push_seal_pubkey, routes) = match self.with_phone_key(device, target.push) {
            PushDeviceReadResult::Ready {
                push_seal_pubkey,
                routes,
            } => (push_seal_pubkey, routes),
            PushDeviceReadResult::NoDevice
            | PushDeviceReadResult::NeedsReenrollment
            | PushDeviceReadResult::NoRoute => return Err(DeviceUnknown),
            PushDeviceReadResult::LookupFailed(_) => return Err(Retry),
            PushDeviceReadResult::Unavailable(_) | PushDeviceReadResult::ReadyWithoutKey { .. } => {
                return Err(NotSent)
            }
        };
        let route = routes
            .iter()
            .find(|route| route.environment == PushRouteEnvironment::Production)
            .or_else(|| routes.first())
            .ok_or(DeviceUnknown)?;
        let sealed_payload = match self
            .authority
            .seal_for(device, &push_seal_pubkey, plaintext)
            .await
        {
            SealOutcome::Sealed(envelope) => envelope,
            SealOutcome::Unavailable(reason)
                if matches!(
                    reason.as_str(),
                    "sender_key_unacknowledged" | "no_acknowledged_sender_key"
                ) =>
            {
                return Err(NoAcknowledgedKey);
            }
            SealOutcome::Unavailable(_) => return Err(Retry),
            SealOutcome::Invalid(_) => return Err(NotSent),
        };
        let submission = PushSubmission {
            target_x25519_pubkey_hex: target.target_x25519_pubkey_hex.to_ascii_lowercase(),
            environment: route.environment.clone(),
            kind,
            collapse_id: collapse_id.to_owned(),
            sealed_payload,
            interruption_level: "active".into(),
        };
        submission.request().map_err(|_| NotSent)?;
        Ok(submission)
    }

    /// Submit a prepared confirmation alert for the phone `device`.
    pub async fn submit_confirmation(
        &self,
        device: &str,
        submission: PushSubmission,
        now: i64,
    ) -> ConfirmationSubmitOutcome {
        use ConfirmationSubmitOutcome::*;

        let version_3 = submission.is_version_3();
        let reply = self.submit(submission).await;
        let code = push_reply_code(&reply);
        if version_3 && refuses_version_3(&reply) {
            self.authority.version_3_answered(device, true);
            return Retry { delay_ms: None };
        }
        // APNs may already have accepted the alert. Never resubmit blindly.
        if matches!(
            code,
            Some("rendezvous_indeterminate" | "upstream_indeterminate")
        ) {
            return Indeterminate;
        }
        match decode_push_reply(&reply) {
            PushOutcome::Sent => {
                if version_3 {
                    self.authority.version_3_answered(device, false);
                }
                Sent
            }
            PushOutcome::RouteGone | PushOutcome::Terminal => NotSent,
            PushOutcome::Indeterminate => Indeterminate,
            PushOutcome::Retryable
                if matches!(
                    code,
                    Some(
                        "rate_limited"
                            | "rendezvous_unavailable"
                            | "upstream_unavailable"
                            | "fed_target_unavailable"
                    )
                ) =>
            {
                Retry {
                    delay_ms: hosted_retry_hint(&reply, now),
                }
            }
            // Treat a new failure code as uncertain until the push service
            // contract states that it rules out acceptance.
            PushOutcome::Retryable => Indeterminate,
        }
    }

    /// Submit a prepared push. Targets that gained an accepted receipt since
    /// the push was sealed are skipped without a new receipt.
    pub async fn deliver(
        &self,
        prepared: PreparedPush,
        now_ms: i64,
        accepted: &HashSet<String>,
    ) -> Vec<PushResult> {
        let filter = DeviceFilter {
            accepted: Some(accepted),
            only: None,
        };
        let admitted = |result: &PushResult| {
            result
                .fingerprint
                .as_deref()
                .is_none_or(|fingerprint| !filter.skips(fingerprint, &result.device))
        };
        let mut results: Vec<PushResult> = prepared
            .results
            .into_iter()
            .filter(|result| admitted(result))
            .collect();
        let sender = crate::call_keepalive::work_sender();
        let mut pulse = crate::call_keepalive::Checkpoints::new(sender.as_deref());
        for send in prepared.sends {
            if !admitted(&send.result) {
                continue;
            }
            let PreparedSend {
                mut result,
                route_id,
                event_id,
                submission,
            } = send;
            let version_3 = submission.is_version_3();
            let Ok(reply) = pulse.supervise(self.submit(submission)).await else {
                break;
            };
            let mut outcome = decode_push_reply(&reply);
            if version_3 {
                let refused = refuses_version_3(&reply);
                if refused {
                    // The ordinary repeat chooses the seal anew, and a refusal
                    // never makes it choose version 2.
                    outcome = PushOutcome::Retryable;
                }
                if refused || outcome == PushOutcome::Sent {
                    if let Some(phone) = &result.fingerprint {
                        self.authority.version_3_answered(phone, refused);
                    }
                }
            }
            let retry_hint = (outcome == PushOutcome::Retryable)
                .then(|| hosted_retry_hint(&reply, now_ms))
                .flatten();
            match outcome {
                PushOutcome::RouteGone => {
                    self.retired_routes
                        .lock()
                        .expect("retired routes poisoned")
                        .insert(route_id);
                }
                PushOutcome::Retryable => {
                    // No retry loop: subsequent explicit sends respect at
                    // least one minute of backoff (or the worker's delay).
                    let delay = retry_hint.unwrap_or(60_000).max(60_000);
                    self.retry_after
                        .lock()
                        .expect("push backoff poisoned")
                        .insert(route_id, now_ms.saturating_add(delay));
                }
                PushOutcome::Indeterminate => {
                    self.ambiguous_events
                        .lock()
                        .expect("ambiguous push events poisoned")
                        .insert(event_id);
                }
                _ => {}
            }
            result.apns_status = delivery_status(&reply, outcome, retry_hint, |prefix, detail| {
                if !matches!(
                    result.kind,
                    PushKind::Notice | PushKind::NoticeSummary | PushKind::AgentMessage
                ) || notice_issue_due(result.kind.as_str(), now_ms)
                {
                    eprintln!(
                        "[push] device {}: {prefix}:{detail}",
                        short_device(&result.device)
                    );
                }
            });
            results.push(result);
        }
        results
    }
}

pub(crate) fn decode_hex(value: &str) -> Result<Vec<u8>, String> {
    if !value.is_ascii() {
        return Err("sealing public key is not ASCII hex".to_owned());
    }
    if !value.len().is_multiple_of(2) {
        return Err("sealing public key has odd hex length".to_owned());
    }
    (0..value.len())
        .step_by(2)
        .map(|index| {
            u8::from_str_radix(&value[index..index + 2], 16)
                .map_err(|_| "sealing public key is not hex".to_owned())
        })
        .collect()
}

#[cfg(test)]
#[path = "push_sender_tests.rs"]
mod tests;

/// The id key identifies the card type; kind distinguishes a new card from a retraction.
pub fn elicitation_push_plaintext(
    id: &str,
    kind: PushKind,
    round: u32,
    event_at_ms: i64,
) -> serde_json::Value {
    let event = if kind == PushKind::Delivery {
        "elicitation"
    } else {
        kind.as_str()
    };
    let mut plaintext = json!({"kind":event, "elicitationId":id, "eventAtMs":event_at_ms});
    if round > 0 {
        plaintext["round"] = json!(round);
    }
    plaintext
}

/// A review-reply push's plaintext, before attribution and stamping: the
/// review, the file's name and how many of its notes have a reply from the
/// agent waiting. The reply text never goes in a push.
pub fn review_reply_push_plaintext(
    review_id: &str,
    event_at_ms: i64,
    file_name: &str,
    replied_notes: usize,
) -> serde_json::Value {
    json!({
        "kind": "review_reply",
        "reviewId": review_id,
        "eventAtMs": event_at_ms,
        "fileName": sanitize_notification_text(file_name),
        "repliedNotes": replied_notes,
    })
}

fn add_agent_attribution(
    plaintext: &mut serde_json::Value,
    attribution: Option<&PushAgentAttribution>,
) {
    let Some(attribution) = attribution else {
        return;
    };
    plaintext["agentName"] = json!(sanitize_agent_name(&attribution.agent_name));
    // Registry identifiers normally fit this wire bound. A malformed oversized
    // identifier is optional metadata, so keep the push and omit only that field.
    if attribution.agent_id.len() <= 64 {
        plaintext["agentId"] = json!(attribution.agent_id);
    }
}

fn sanitize_agent_name(name: &str) -> String {
    let without_controls = name
        .chars()
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect::<String>();
    without_controls
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(64)
        .collect::<String>()
        .trim_end()
        .to_owned()
}

#[cfg(any(test, feature = "test-support"))]
#[path = "push_sender_keys_tests.rs"]
pub mod test_keys;

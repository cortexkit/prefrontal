//! Recognize a Broca run that ended because the provider's quota or account limit ran out.
//!
//! Broca records the error that ended a run in `run.status.error` (and in the WAL terminal)
//! as `{class, status, message, ...}`. A provider quota wall reaches core in two shapes:
//!
//! - typed: class (or provider code) `account_limit_exhausted`, optionally with
//!   `resets_at_ms` or `retry_after_secs` saying when the account refills;
//! - untyped: HTTP status 429 with the provider's body as the message. Google's
//!   `RESOURCE_EXHAUSTED` body reads "Individual quota reached ... Resets in 20m3s." and
//!   carries `quotaResetDelay` / `quotaResetTimeStamp` details.
//!
//! The typed class wins when present. The untyped form only counts when the body talks
//! about a quota or usage limit, so a plain short-lived 429 rate limit is not mistaken for
//! an exhausted account.

use prefrontal_core::manager::rate_limit::ProviderWallClass;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::Value;

/// Broca's error class (also used as a provider code) for an exhausted provider account.
pub const ACCOUNT_LIMIT_EXHAUSTED: &str = "account_limit_exhausted";

/// Broca's provider code for an account that ran out of paid credit (xAI's
/// `spending-limit` 402/403, OpenAI's `insufficient_quota`). It arrives with class
/// permanent and no `resets_at_ms`: nothing refills on its own, so it is a billing wall.
pub const BILLING_EXHAUSTED: &str = "billing_exhausted";

/// The provider code older Broca releases send for OpenAI's out-of-credit refusal,
/// before they fold it into [`BILLING_EXHAUSTED`]. Read with the same meaning.
pub const LEGACY_INSUFFICIENT_QUOTA: &str = "insufficient_quota";

/// Whether a Broca class or provider code names a billing wall (out of credit).
pub fn is_billing_wall_code(code: &str) -> bool {
    matches!(code, BILLING_EXHAUSTED | LEGACY_INSUFFICIENT_QUOTA)
}

/// Keep vendor free text out of the provider-code field in notices.
pub(crate) fn provider_code_for_notice(code: &str) -> &str {
    if (1..=64).contains(&code.len())
        && code
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
    {
        code
    } else {
        "unknown"
    }
}

/// A provider quota or account limit that ended a Broca run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrocaQuotaExhaustion {
    pub class: Option<String>,
    /// Keep the original provider code for notice validation; quota classification trims it.
    pub provider_code: Option<String>,
    pub status: Option<u64>,
    pub account_ref: Option<String>,
    /// When the quota refills, as epoch ms, when Broca or the provider body said.
    pub resets_at_ms: Option<i64>,
    /// A retry delay is a continuation clock, not evidence of an account refill.
    pub retry_after_ms: Option<i64>,
    /// The provider's own sentence, without the JSON envelope around it.
    pub message: Option<String>,
    /// Broca named the one provider account whose window ran out (see
    /// [`super::account_scoped_limit`]). Other accounts may still have room, so
    /// model health stays neutral; reset evidence travels separately for the
    /// decision's consumer and serving identity rather than a route-global wall.
    pub account_scoped: bool,
    /// Quota (refills at a reset) or billing (out of credit, never refills by waiting).
    pub wall: ProviderWallClass,
    /// The full frozen credential id the error names, when Broca sent one.
    pub credential_id: Option<String>,
    /// The credential Broca itself named for the run: `run.status` `auth_selection`
    /// when the caller read one (see [`Self::with_auth_selection`]), else the error's
    /// `credential_id`. Unlike `credential_id`, never core's own pin for the run, so
    /// it is the only name a credential refusal may be reported for.
    pub broca_credential_id: Option<String>,
}

impl BrocaQuotaExhaustion {
    pub(crate) fn normalized_provider_code(&self) -> Option<&str> {
        self.provider_code.as_deref().map(str::trim)
    }

    pub fn provider_outcome(&self) -> Option<crate::routing_wire::ProviderOutcome> {
        if self.is_billing_wall() {
            return None;
        }
        let credential = self
            .broca_credential_id
            .clone()
            .or_else(|| self.credential_id.clone());
        Some(crate::routing_wire::ProviderOutcome {
            account_ref: self.account_ref.clone().or_else(|| credential.clone())?,
            credential_id: credential,
            resets_at_ms: self.resets_at_ms,
            credential_refusal: None,
            ..Default::default()
        })
    }
    /// The account ran out of credit: a billing wall, not a quota window.
    pub fn is_billing_wall(&self) -> bool {
        self.wall == ProviderWallClass::Billing
    }

    /// A permanent billing wall that names its credential, as the evidence that
    /// fences that credential for `provider_id` in routing (see
    /// `super::credential_refusal`). `None` for any other wall.
    pub fn credential_refusal_outcome(
        &self,
        provider_id: &str,
    ) -> Option<crate::routing_wire::ProviderOutcome> {
        if !self.is_billing_wall() {
            return None;
        }
        let error = serde_json::json!({
            "class": self.class,
            "provider_code": self.normalized_provider_code(),
        });
        super::credential_refusal::credential_refusal_outcome(
            &error,
            self.broca_credential_id.as_deref(),
            provider_id,
        )
    }

    /// Prefer the credential `run.status` says Broca froze for the run over the one
    /// the error names, when the caller read the status.
    pub fn with_auth_selection(mut self, auth_selection: Option<&str>) -> Self {
        if let Some(selection) = auth_selection.map(str::trim).filter(|s| !s.is_empty()) {
            self.broca_credential_id = Some(selection.to_string());
            // A typed account limit can omit the account alias. Broca's frozen
            // credential still identifies that account for retries and reporting.
            if self.normalized_provider_code() == Some(ACCOUNT_LIMIT_EXHAUSTED)
                || self.class.as_deref() == Some(ACCOUNT_LIMIT_EXHAUSTED)
            {
                self.account_ref
                    .get_or_insert_with(|| selection.to_string());
                self.account_scoped = true;
            }
        }
        self
    }

    /// A billing wall that names no credential, so it walls the whole provider. One that
    /// names its credential is scoped to that account (see `account_scoped`).
    pub fn is_provider_billing_wall(&self) -> bool {
        self.is_billing_wall() && !self.account_scoped
    }

    /// Seconds until the quota refills, rounded up, when the reset time is known.
    pub fn retry_after_secs(&self, now_ms: i64) -> Option<u64> {
        let resets_at = self.resets_at_ms?;
        let remaining_ms = resets_at.saturating_sub(now_ms).max(0) as u64;
        Some(remaining_ms.div_ceil(1_000).max(1))
    }

    /// "in about 21 minutes (at 2026-10-03T12:00:00Z)", or a sentence saying the reset
    /// time is unknown.
    pub fn reset_phrase(&self, now_ms: i64) -> String {
        let Some(resets_at) = self.resets_at_ms else {
            return "at a time the provider did not report".to_string();
        };
        let remaining_ms = resets_at.saturating_sub(now_ms).max(0);
        let when = if remaining_ms < 60_000 {
            "in under a minute".to_string()
        } else {
            let minutes = (remaining_ms + 59_999) / 60_000;
            if minutes >= 120 {
                format!("in about {} hours", (minutes + 59) / 60)
            } else {
                format!("in about {minutes} minutes")
            }
        };
        match chrono::DateTime::<chrono::Utc>::from_timestamp_millis(resets_at) {
            Some(at) => format!(
                "{when} (at {})",
                at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            ),
            None => when,
        }
    }

    /// The typed facts Broca reported, joined for a notice: class, provider code, HTTP
    /// status, account and the provider's own sentence.
    pub fn describe(&self) -> String {
        let mut parts = Vec::new();
        if let Some(class) = self.class.as_deref() {
            parts.push(format!("Broca error class {class}"));
        }
        if let Some(code) = self
            .provider_code
            .as_deref()
            .filter(|code| Some(*code) != self.class.as_deref())
        {
            parts.push(format!("provider code {}", provider_code_for_notice(code)));
        }
        if let Some(status) = self.status {
            parts.push(format!("HTTP {status}"));
        }
        if let Some(account) = self.account_ref.as_deref() {
            parts.push(format!("account {account}"));
        }
        if let Some(message) = self.message.as_deref() {
            parts.push(format!("the provider said: {message}"));
        }
        parts.join("; ")
    }
}

/// Reason sent with a key-pool wall for a credential that ran out of credit.
pub const POOL_KEY_BILLING_EXHAUSTED: &str = "billing_exhausted";
/// Reason sent with a key-pool cooldown after a 429.
pub const POOL_KEY_RATE_LIMITED: &str = "rate_limited";
/// Cooldown for a 429 that carried no retry-after.
pub const POOL_RATE_LIMIT_DEFAULT_MS: i64 = 60_000;

/// One key of an explicit-only key pool to wall after a run ended on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolKeyWall {
    pub credential_id: String,
    /// [`POOL_KEY_BILLING_EXHAUSTED`] or [`POOL_KEY_RATE_LIMITED`].
    pub kind: &'static str,
    pub until_ms: i64,
}

/// The pool key a Broca run error walls, for a run pinned to a key of an
/// explicit-only key pool. The key is named, in order of preference, by the
/// error's `credential_id` (the full frozen id), its `account_ref` (a full id,
/// or a label completed with the pinned key's `method:provider`), or the key core
/// itself pinned for the run. A pool never walls the whole provider.
///
/// - `billing_exhausted` (and an account limit): walled until the bounded
///   re-probe time, or the account limit's own reset.
/// - a run that ended `transient` with a `retry_after`, or HTTP 429: cooled
///   until the retry-after, or [`POOL_RATE_LIMIT_DEFAULT_MS`] without one.
pub fn pool_key_wall(
    error: &Value,
    pinned_credential: Option<&str>,
    now_ms: i64,
    billing_reprobe_ms: i64,
) -> Option<PoolKeyWall> {
    let text = |key: &str| {
        error
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    let named = text("credential_id").or_else(|| {
        let account = text("account_ref")?;
        if account.contains(':') {
            return Some(account);
        }
        // A bare label: the pinned key's `method:provider` completes it.
        let pinned = pinned_credential?;
        let mut parts = pinned.splitn(3, ':');
        Some(format!("{}:{}:{account}", parts.next()?, parts.next()?))
    });
    let credential_id = named.or_else(|| pinned_credential.map(str::to_string))?;
    if let Some(quota) = broca_quota_exhaustion(error, now_ms) {
        let until_ms = if quota.is_billing_wall() {
            now_ms.saturating_add(billing_reprobe_ms)
        } else {
            quota
                .resets_at_ms
                .unwrap_or_else(|| now_ms.saturating_add(billing_reprobe_ms))
        };
        return Some(PoolKeyWall {
            credential_id,
            kind: POOL_KEY_BILLING_EXHAUSTED,
            until_ms,
        });
    }
    let class = text("class");
    let status = error.get("status").and_then(Value::as_u64);
    // A retry-after of zero (Broca sends 0.0 when the provider gave none) is no
    // hint at all: the key still cools for the short default.
    let retry_ms = ["retry_after_secs", "retry_after"]
        .iter()
        .find_map(|key| error.get(*key).and_then(Value::as_f64))
        .filter(|secs| secs.is_finite() && *secs > 0.0)
        .map(|secs| (secs * 1_000.0).round() as i64)
        .or_else(|| {
            error
                .get("retry_after_ms")
                .and_then(Value::as_i64)
                .filter(|ms| *ms > 0)
        });
    // The typed code is `rate_limited`; Broca 0.3.195 and older send only the raw
    // HTTP 429 (or a transient with a retry hint), which still counts.
    let rate_limited = text("provider_code").as_deref() == Some(POOL_KEY_RATE_LIMITED)
        || status == Some(429)
        || (class.as_deref() == Some("transient") && retry_ms.is_some());
    rate_limited.then(|| PoolKeyWall {
        credential_id,
        kind: POOL_KEY_RATE_LIMITED,
        until_ms: now_ms.saturating_add(retry_ms.unwrap_or(POOL_RATE_LIMIT_DEFAULT_MS)),
    })
}

/// The quota exhaustion described by a Broca error value, or None for any other error.
/// `error` is Broca's `run.status.error` object; a bare string is read as its message.
pub fn broca_quota_exhaustion(error: &Value, now_ms: i64) -> Option<BrocaQuotaExhaustion> {
    let text = |key: &str| {
        error
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    };
    let raw_message = match error {
        Value::String(message) => Some(message.trim().to_string()),
        _ => text("message"),
    };
    let class = text("class").or_else(|| text("name"));
    let raw_code = |key: &str| {
        error
            .get(key)
            .and_then(Value::as_str)
            .filter(|code| !code.trim().is_empty())
    };
    let provider_code = raw_code("provider_code").or_else(|| raw_code("providerCode"));
    let (prefix_status, body) = split_status_prefix(raw_message.as_deref().unwrap_or(""));
    let status = ["status", "status_code", "statusCode", "http_status"]
        .iter()
        .find_map(|key| error.get(*key).and_then(Value::as_u64))
        .or(prefix_status);

    let codes = [class.as_deref(), provider_code.map(str::trim)];
    let billing = codes.into_iter().flatten().any(is_billing_wall_code);
    let typed = billing || codes.into_iter().flatten().any(is_quota_class);
    let untyped = status == Some(429) && body_reports_quota(body);
    if !typed && !untyped {
        return None;
    }

    let body_json = serde_json::from_str::<Value>(body).ok();
    let account_limit = codes
        .into_iter()
        .flatten()
        .any(|code| code == ACCOUNT_LIMIT_EXHAUSTED);
    let mut resets_at_ms = error
        .get("resets_at_ms")
        .or_else(|| error.get("resetsAtMs"))
        .and_then(Value::as_i64)
        .or_else(|| {
            error
                .get("retry_after_secs")
                .or_else(|| error.get("retryAfterSecs"))
                .and_then(Value::as_f64)
                .filter(|secs| !account_limit && secs.is_finite() && *secs >= 0.0)
                .map(|secs| now_ms + (secs * 1_000.0).round() as i64)
        })
        .or_else(|| {
            body_json
                .as_ref()
                .and_then(|json| reset_from_body_json(json, now_ms))
        })
        .or_else(|| reset_from_text(body).map(|secs| now_ms + (secs * 1_000.0).round() as i64));
    // A retry hint alone does not establish an account refill. An explicit
    // provider timestamp or "Resets in" duration does, even on a transient error.
    // Credit does not come back at a reset time, whatever retry hint rode along, so a
    // billing wall carries no reset for anyone to wait for.
    if billing {
        resets_at_ms = None;
    }
    // The full frozen credential id Broca names on credential-scoped errors. It
    // is the most precise name for the walled credential, so it also names the
    // account when Broca sent no `account_ref`.
    let credential_id = text("credential_id").or_else(|| text("credentialId"));
    let message = body_json
        .as_ref()
        .and_then(provider_message_from_json)
        .or_else(|| provider_message_from_text(body))
        .or_else(|| raw_message.clone().filter(|message| !message.is_empty()))
        .map(|message| single_line(&message));
    Some(BrocaQuotaExhaustion {
        class,
        provider_code: provider_code.map(str::to_owned),
        status,
        account_ref: text("account_ref")
            .or_else(|| text("accountRef"))
            .or_else(|| credential_id.clone()),
        resets_at_ms,
        retry_after_ms: crate::routing_wait::runner_retry_after_ms(error),
        message,
        account_scoped: super::account_scoped_limit(error).is_some() || credential_id.is_some(),
        broca_credential_id: credential_id.clone(),
        credential_id,
        wall: if billing {
            ProviderWallClass::Billing
        } else {
            ProviderWallClass::Quota
        },
    })
}

/// Broca's error classes and provider codes that name an exhausted quota or account.
/// Billing codes are recognized separately by [`is_billing_wall_code`].
fn is_quota_class(value: &str) -> bool {
    matches!(
        value,
        ACCOUNT_LIMIT_EXHAUSTED | "quota_exhausted" | "provider_quota_error"
    )
}

/// Whether a 429 body is about a spent quota or usage allowance rather than a momentary
/// request-rate limit.
fn body_reports_quota(body: &str) -> bool {
    let lower = body.to_ascii_lowercase();
    lower.contains("quota") || lower.contains("usage limit") || lower.contains("account limit")
}

/// Broca renders provider HTTP errors as `"<status>: <body>"`. Split that prefix off.
fn split_status_prefix(message: &str) -> (Option<u64>, &str) {
    let trimmed = message.trim_start();
    let digits = trimmed.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 3 && trimmed[digits..].starts_with(':') {
        let status = trimmed[..digits].parse::<u64>().ok();
        return (status, trimmed[digits + 1..].trim_start());
    }
    (None, trimmed)
}

fn reset_from_body_json(json: &Value, now_ms: i64) -> Option<i64> {
    if let Some(stamp) = find_string_field(json, &["quotaResetTimeStamp", "quota_reset_timestamp"])
    {
        if let Ok(at) = chrono::DateTime::parse_from_rfc3339(stamp) {
            return Some(at.timestamp_millis());
        }
    }
    if let Some(delay) = find_string_field(
        json,
        &["quotaResetDelay", "quota_reset_delay", "retryDelay"],
    ) {
        if let Some(secs) = parse_duration_secs(delay) {
            return Some(now_ms + (secs * 1_000.0).round() as i64);
        }
    }
    provider_message_from_json(json)
        .as_deref()
        .and_then(reset_from_text)
        .map(|secs| now_ms + (secs * 1_000.0).round() as i64)
}

fn find_string_field<'a>(value: &'a Value, keys: &[&str]) -> Option<&'a str> {
    match value {
        Value::Object(map) => keys
            .iter()
            .find_map(|key| map.get(*key).and_then(Value::as_str))
            .or_else(|| {
                map.values()
                    .find_map(|child| find_string_field(child, keys))
            }),
        Value::Array(items) => items.iter().find_map(|item| find_string_field(item, keys)),
        _ => None,
    }
}

fn provider_message_from_json(json: &Value) -> Option<String> {
    json.pointer("/error/message")
        .or_else(|| json.get("message"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|message| !message.is_empty())
        .map(str::to_string)
}

/// The provider sentence from a body Broca cut short, so it no longer parses as JSON:
/// the first `"message": "..."` string in it.
fn provider_message_from_text(body: &str) -> Option<String> {
    let start = body.find("\"message\"")?;
    let rest = body[start + "\"message\"".len()..].trim_start();
    let rest = rest.strip_prefix(':')?.trim_start().strip_prefix('"')?;
    let mut message = String::new();
    let mut escaped = false;
    for ch in rest.chars() {
        match (escaped, ch) {
            (true, _) => {
                message.push(ch);
                escaped = false;
            }
            (false, '\\') => escaped = true,
            (false, '"') => {
                let message = message.trim().to_string();
                return (!message.is_empty()).then_some(message);
            }
            (false, _) => message.push(ch),
        }
    }
    None
}

/// Seconds from a "resets in 20m3s" phrase anywhere in the text.
fn reset_from_text(text: &str) -> Option<f64> {
    let lower = text.to_ascii_lowercase();
    let start = lower.find("resets in ")? + "resets in ".len();
    let token: String = lower[start..]
        .chars()
        .take_while(|ch| ch.is_ascii_digit() || matches!(ch, '.' | 'h' | 'm' | 's'))
        .collect();
    parse_duration_secs(token.trim_end_matches('.'))
}

/// A Go-style duration ("20m3s", "20m3.275286477s", "1h2m", "45s", "500ms").
fn parse_duration_secs(text: &str) -> Option<f64> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let mut total = 0.0;
    let mut rest = text;
    while !rest.is_empty() {
        let number_len = rest
            .find(|ch: char| !(ch.is_ascii_digit() || ch == '.'))
            .unwrap_or(rest.len());
        if number_len == 0 {
            return None;
        }
        let value = rest[..number_len].parse::<f64>().ok()?;
        rest = &rest[number_len..];
        let (unit_secs, unit_len) = if rest.starts_with("ms") {
            (0.001, 2)
        } else if rest.starts_with('h') {
            (3_600.0, 1)
        } else if rest.starts_with('m') {
            (60.0, 1)
        } else if rest.starts_with('s') {
            (1.0, 1)
        } else {
            return None;
        };
        total += value * unit_secs;
        rest = &rest[unit_len..];
    }
    Some(total)
}

fn single_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Broca's error object rendered for a notice: class, status, provider codes and message.
/// Used when the stream only said "Broca run finished with reason error".
pub fn describe_broca_run_error(error: &Value) -> Option<String> {
    let text = |key: &str| {
        error
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    let safe_code = |key: &str| {
        error
            .get(key)
            .and_then(Value::as_str)
            .filter(|code| !code.is_empty())
            .map(provider_code_for_notice)
    };
    let mut parts = Vec::new();
    if let Some(class) = text("class").or_else(|| text("name")) {
        parts.push(format!("class {class}"));
    }
    if let Some(code) = safe_code("provider_code").or_else(|| safe_code("providerCode")) {
        parts.push(format!("provider code {code}"));
    }
    if let Some(subcode) = safe_code("provider_subcode") {
        parts.push(format!("provider subcode {subcode}"));
    }
    if let Some(status) = error.get("status").and_then(Value::as_u64) {
        parts.push(format!("HTTP {status}"));
    }
    match error {
        Value::String(message) if !message.trim().is_empty() => {
            parts.push(format!("the runner said: {}", single_line(message)))
        }
        _ => {
            if let Some(message) = text("message") {
                parts.push(format!("the runner said: {}", single_line(message)));
            }
        }
    }
    (!parts.is_empty()).then(|| parts.join("; "))
}

/// Broca's whole `run.status` replies for xAI's out-of-credit refusal, byte for byte, as
/// Broca generates them through its real serve path at
/// crates/broca-wire/tests/golden/run_status.billing_exhausted_xai.json.
///
/// The named-credential capture is that golden at Broca commit e26e6d3f: its error
/// carries `account_ref` and the full `credential_id`, so the wall is scoped to
/// that one credential, and the reply names the run's frozen `auth_selection`.
/// (Re-pinned from the 744ce407 bytes, which had only `account_ref`, when Broca
/// added `credential_id` at 5eb4a84e, and again when e26e6d3f added `auth_selection`.)
#[cfg(any(test, feature = "test-support"))]
const BILLING_EXHAUSTED_XAI_ACCOUNT_RUN_STATUS: &[u8] = include_bytes!(
    "../../../prefrontal-core-module/tests/fixtures/broca/run_status.billing_exhausted_xai.json"
);
#[cfg(any(test, feature = "test-support"))]
const BILLING_EXHAUSTED_XAI_ACCOUNT_RUN_STATUS_SHA256: &str =
    "2c7dde5dd91989a2d95170669ff367ce69d4eccbd86c5ecaf3a0aa6938de7e55";

/// The no-credential capture is the same golden at Broca commit a743f293, before Broca
/// added `account_ref`: it names no credential, so the wall is provider-wide.
#[cfg(any(test, feature = "test-support"))]
const BILLING_EXHAUSTED_XAI_NO_ACCOUNT_RUN_STATUS: &[u8] =
    include_bytes!("../../../prefrontal-core-module/tests/fixtures/broca/run_status.billing_exhausted_xai.no_account.json");
#[cfg(any(test, feature = "test-support"))]
const BILLING_EXHAUSTED_XAI_NO_ACCOUNT_RUN_STATUS_SHA256: &str =
    "448852f8e32d565fc51cec9599d421f1224471f6739713e3d52b5f188a69323a";

/// Core-authored OpenAI out-of-credit example, not a Broca capture. This covers
/// compatibility with the legacy `insufficient_quota` provider code as well as
/// the captured `billing_exhausted` replies above.
#[cfg(any(test, feature = "test-support"))]
pub const LEGACY_INSUFFICIENT_QUOTA_ERROR: &str = r#"{"class":"permanent","status":429,"provider_code":"insufficient_quota","message":"429: {\"error\":{\"message\":\"You exceeded your current quota, please check your plan and billing details.\",\"type\":\"insufficient_quota\",\"code\":\"insufficient_quota\"}}"}"#;

/// The `error` object of a copied Broca golden `run.status` reply. It first checks the
/// bytes against the sha256 Broca published, so a hand edit to the fixture cannot pass
/// as Broca's reply.
#[cfg(any(test, feature = "test-support"))]
fn broca_golden_error(bytes: &[u8], sha256: &str) -> Value {
    use sha2::{Digest, Sha256};
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        sha256,
        "the Broca golden copy changed"
    );
    let reply: Value = serde_json::from_slice(bytes).expect("Broca golden parses");
    assert_eq!(reply["state"], "error");
    reply["error"].clone()
}

/// Broca's xAI billing error that names its credential (`account_ref`).
#[cfg(any(test, feature = "test-support"))]
pub fn billing_exhausted_xai_account_error() -> Value {
    broca_golden_error(
        BILLING_EXHAUSTED_XAI_ACCOUNT_RUN_STATUS,
        BILLING_EXHAUSTED_XAI_ACCOUNT_RUN_STATUS_SHA256,
    )
}

/// Broca's xAI billing error that names no credential.
#[cfg(any(test, feature = "test-support"))]
pub fn billing_exhausted_xai_no_account_error() -> Value {
    broca_golden_error(
        BILLING_EXHAUSTED_XAI_NO_ACCOUNT_RUN_STATUS,
        BILLING_EXHAUSTED_XAI_NO_ACCOUNT_RUN_STATUS_SHA256,
    )
}

#[cfg(any(test, feature = "test-support"))]
pub fn legacy_insufficient_quota_error() -> Value {
    serde_json::from_str(LEGACY_INSUFFICIENT_QUOTA_ERROR).expect("legacy fixture parses")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NOW: i64 = 1_790_997_000_000;

    /// A billing wall is reported as a refusal of a credential only when Broca named
    /// it. Core's own pin for a key-pool run (copied into `credential_id` to scope the
    /// wall to that key) is never reported: that would fence a guessed credential.
    #[test]
    fn a_billing_refusal_names_only_a_credential_broca_named() {
        let unnamed = broca_quota_exhaustion(&billing_exhausted_xai_no_account_error(), NOW)
            .expect("billing wall");
        let pool_scoped = BrocaQuotaExhaustion {
            account_scoped: true,
            account_ref: Some("apikey:xai:pinned".into()),
            credential_id: Some("apikey:xai:pinned".into()),
            ..unnamed.clone()
        };
        assert_eq!(pool_scoped.credential_refusal_outcome("xai"), None);
        let refusal = |quota: BrocaQuotaExhaustion| {
            quota
                .credential_refusal_outcome("xai")
                .and_then(|outcome| outcome.credential_refusal)
                .map(|refusal| refusal.credential_id)
        };
        assert_eq!(
            refusal(pool_scoped.with_auth_selection(Some("apikey:xai:frozen"))).as_deref(),
            Some("apikey:xai:frozen")
        );
        let named = broca_quota_exhaustion(&billing_exhausted_xai_account_error(), NOW).unwrap();
        assert_eq!(refusal(named.clone()).as_deref(), Some("apikey:xai"));
        assert_eq!(
            refusal(named.with_auth_selection(Some("apikey:xai:frozen"))).as_deref(),
            Some("apikey:xai:frozen"),
            "the run's frozen auth_selection wins over the error's credential_id"
        );
    }

    #[test]
    fn broca_xai_billing_goldens_wall_the_named_credential_or_else_the_provider() {
        for (error, named) in [
            (billing_exhausted_xai_account_error(), true),
            (billing_exhausted_xai_no_account_error(), false),
        ] {
            assert_eq!(error["provider_code"], BILLING_EXHAUSTED);
            assert_eq!(error["class"], "permanent");
            assert_eq!(error["status"], 403);
            assert!(error.get("resets_at_ms").is_none());
            assert_eq!(error.get("account_ref").is_some(), named, "{error}");
            let wall = broca_quota_exhaustion(&error, NOW).expect("billing wall");
            assert!(wall.is_billing_wall() && wall.resets_at_ms.is_none());
            assert_eq!(wall.account_scoped, named, "{wall:?}");
            assert_eq!(wall.is_provider_billing_wall(), !named, "{wall:?}");
        }
        assert_eq!(
            billing_exhausted_xai_account_error()["account_ref"],
            "acct-x"
        );
        assert_eq!(
            billing_exhausted_xai_account_error()["credential_id"],
            "apikey:xai"
        );
    }

    /// Broca's credential-scoped goldens wall one credential in the order
    /// `credential_id`, then `account_ref`, then the run's pinned key; never the
    /// whole provider. The xAI and Code Assist goldens carry both names and wall
    /// by `credential_id`.
    #[test]
    fn credential_scoped_goldens_wall_one_credential_in_preference_order() {
        const REPROBE: i64 = 3_600_000;
        let pinned = Some("apikey:anthropic:other");
        // Out of credit on a paid Anthropic key, named only by credential_id.
        let anthropic = billing_exhausted_anthropic_apikey_error();
        assert!(anthropic.get("account_ref").is_none());
        let quota = broca_quota_exhaustion(&anthropic, NOW).expect("billing wall");
        assert!(
            quota.is_billing_wall() && quota.account_scoped && !quota.is_provider_billing_wall()
        );
        assert_eq!(
            quota.credential_id.as_deref(),
            Some("apikey:anthropic:work")
        );
        assert_eq!(
            pool_key_wall(&anthropic, pinned, NOW, REPROBE),
            Some(PoolKeyWall {
                credential_id: "apikey:anthropic:work".into(),
                kind: POOL_KEY_BILLING_EXHAUSTED,
                until_ms: NOW + REPROBE
            })
        );
        // The typed 429: retry_after_secs 0.0 is no hint, so the default cooldown.
        let limited = transient_rate_limited_credential_error();
        assert_eq!(limited["provider_code"], POOL_KEY_RATE_LIMITED);
        assert!(
            broca_quota_exhaustion(&limited, NOW).is_none(),
            "a rate limit is not a quota wall"
        );
        assert_eq!(
            pool_key_wall(&limited, pinned, NOW, REPROBE),
            Some(PoolKeyWall {
                credential_id: "apikey:anthropic:work".into(),
                kind: POOL_KEY_RATE_LIMITED,
                until_ms: NOW + POOL_RATE_LIMIT_DEFAULT_MS
            })
        );
        let mut hinted = limited.clone();
        hinted["retry_after_secs"] = json!(17.0);
        assert_eq!(
            pool_key_wall(&hinted, pinned, NOW, REPROBE)
                .unwrap()
                .until_ms,
            NOW + 17_000
        );
        // credential_id wins over account_ref on the re-pinned xAI and Code Assist goldens.
        for (error, credential) in [
            (billing_exhausted_xai_account_error(), "apikey:xai"),
            (code_assist_account_limit_error(), "antigravity:google"),
        ] {
            let quota = broca_quota_exhaustion(&error, NOW).unwrap();
            assert!(
                quota.account_scoped && !quota.is_provider_billing_wall(),
                "{error}"
            );
            assert_eq!(
                pool_key_wall(&error, None, NOW, REPROBE)
                    .unwrap()
                    .credential_id,
                credential
            );
        }
        // Legacy shapes without credential_id (Broca 0.3.195): account_ref next,
        // a bare label completed from the pinned key, then the pinned key itself.
        let mut legacy = anthropic.clone();
        legacy.as_object_mut().unwrap().remove("credential_id");
        assert_eq!(
            pool_key_wall(&legacy, pinned, NOW, REPROBE)
                .unwrap()
                .credential_id,
            "apikey:anthropic:other"
        );
        legacy["account_ref"] = json!("work");
        assert_eq!(
            pool_key_wall(&legacy, pinned, NOW, REPROBE)
                .unwrap()
                .credential_id,
            "apikey:anthropic:work"
        );
        let mut raw_429 = limited.clone();
        let raw = raw_429.as_object_mut().unwrap();
        raw.remove("credential_id");
        raw.remove("provider_code");
        assert_eq!(
            pool_key_wall(&raw_429, pinned, NOW, REPROBE)
                .unwrap()
                .credential_id,
            "apikey:anthropic:other"
        );
        // With no key named and none pinned, the pool path walls nothing; a
        // subscription run keeps the provider-wide reading elsewhere.
        legacy.as_object_mut().unwrap().remove("account_ref");
        assert_eq!(pool_key_wall(&legacy, None, NOW, REPROBE), None);
        assert!(broca_quota_exhaustion(&legacy, NOW)
            .unwrap()
            .is_provider_billing_wall());
    }

    #[test]
    fn billing_exhausted_and_legacy_insufficient_quota_are_billing_walls_without_a_reset() {
        for error in [
            billing_exhausted_xai_no_account_error(),
            legacy_insufficient_quota_error(),
        ] {
            let wall = broca_quota_exhaustion(&error, NOW).expect("billing wall");
            assert_eq!(wall.wall, ProviderWallClass::Billing, "{error}");
            assert!(wall.is_billing_wall());
            // Credit does not refill at a reset time, so nothing may wait for one.
            assert_eq!(wall.resets_at_ms, None, "{error}");
            assert_eq!(wall.retry_after_secs(NOW), None);
            assert!(!wall.account_scoped);
            assert!(wall.is_provider_billing_wall());
        }
        // A billing wall with an `account_ref` is scoped to that one credential.
        let mut named = legacy_insufficient_quota_error();
        named["account_ref"] = json!("chatgpt-credential-a");
        let named = broca_quota_exhaustion(&named, NOW).unwrap();
        assert!(named.is_billing_wall() && named.account_scoped);
        assert!(!named.is_provider_billing_wall());
        // Even a retry hint riding along does not turn credit into a quota window.
        let mut hinted = legacy_insufficient_quota_error();
        hinted["retry_after_secs"] = json!(3_600);
        assert_eq!(
            broca_quota_exhaustion(&hinted, NOW).unwrap().resets_at_ms,
            None
        );
        // A plain quota code stays a quota wall.
        let quota = json!({"provider_code": "provider_quota_error", "retry_after_secs": 60});
        let quota = broca_quota_exhaustion(&quota, NOW).unwrap();
        assert_eq!(quota.wall, ProviderWallClass::Quota);
        assert_eq!(quota.resets_at_ms, Some(NOW + 60_000));
    }

    /// The run.status error for the Antigravity quota wall, with the provider
    /// body truncated at the wall.
    fn antigravity_specimen() -> Value {
        json!({
            "class": "transient",
            "status": 429,
            "message": "429: {\n  \"error\": {\n    \"code\": 429,\n    \"message\": \"Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 20m3s.\",\n    \"status\": \"RESOURCE_EXHAUSTED\",\n    \"details\": [\n      {\n        \"reason\": \"QUOTA_EXHAUSTED\",\n        \"metadata\": {\n          \"quotaResetDelay\": \"20m3.275286477s\",\n          \"quotaResetTimeStamp\": \"2026-"
        })
    }

    #[test]
    fn a_429_quota_body_is_exhaustion_with_the_reset_from_the_body() {
        let quota = broca_quota_exhaustion(&antigravity_specimen(), NOW).expect("quota");
        assert_eq!(quota.status, Some(429));
        assert_eq!(quota.resets_at_ms, Some(NOW + 1_203_000));
        assert_eq!(quota.retry_after_secs(NOW), Some(1_203));
        assert!(
            quota
                .message
                .as_deref()
                .unwrap()
                .starts_with("Individual quota reached."),
            "{quota:?}"
        );
        assert!(quota
            .reset_phrase(NOW)
            .starts_with("in about 21 minutes (at 2026-"));
    }

    #[test]
    fn the_typed_class_wins_and_carries_its_own_reset() {
        let error = json!({
            "class": "account_limit_exhausted", "status": 429,
            "message": "429: account limit", "resets_at_ms": NOW + 3_600_000,
            "account_ref": "d4bc9dbc"
        });
        let quota = broca_quota_exhaustion(&error, NOW).expect("quota");
        assert_eq!(quota.class.as_deref(), Some("account_limit_exhausted"));
        assert_eq!(quota.resets_at_ms, Some(NOW + 3_600_000));
        assert_eq!(quota.account_ref.as_deref(), Some("d4bc9dbc"));
        // The typed form needs no 429 and no quota wording.
        let bare = json!({ "provider_code": "account_limit_exhausted", "message": "spent" });
        assert!(broca_quota_exhaustion(&bare, NOW).is_some());
    }

    #[test]
    fn a_plain_rate_limit_or_another_error_is_not_quota_exhaustion() {
        for error in [
            json!({ "class": "transient", "status": 429, "message": "429: Too many requests, retry in 2s" }),
            json!({ "class": "transient", "status": 529, "message": "overloaded" }),
            json!({ "class": "permanent", "status": 403, "message": "quota project not set" }),
            json!("Broca run finished with reason error"),
        ] {
            assert!(broca_quota_exhaustion(&error, NOW).is_none(), "{error}");
        }
    }

    #[test]
    fn the_session_error_text_alone_is_read_through_its_status_prefix() {
        let text = antigravity_specimen()["message"].clone();
        let quota = broca_quota_exhaustion(&text, NOW).expect("quota from the bare text");
        assert_eq!(quota.status, Some(429));
        assert_eq!(quota.resets_at_ms, Some(NOW + 1_203_000));
    }

    #[test]
    fn go_durations_parse() {
        assert_eq!(parse_duration_secs("20m3s"), Some(1_203.0));
        assert_eq!(parse_duration_secs("1h2m"), Some(3_720.0));
        assert_eq!(parse_duration_secs("500ms"), Some(0.5));
        assert_eq!(parse_duration_secs("soon"), None);
    }

    #[test]
    fn a_run_error_is_described_with_class_status_and_message() {
        let error =
            json!({ "class": "transient", "status": 500, "message": "upstream\n exploded" });
        assert_eq!(
            describe_broca_run_error(&error).as_deref(),
            Some("class transient; HTTP 500; the runner said: upstream exploded")
        );
        assert_eq!(describe_broca_run_error(&json!({})), None);
    }

    #[test]
    fn quota_and_run_error_notices_keep_only_safe_provider_code_tokens() {
        for (code, expected) in [
            ("ModelDeprecated", "ModelDeprecated"),
            ("vendor text", "unknown"),
            ("vendor<text", "unknown"),
            ("ModelDeprecated ", "unknown"),
        ] {
            let error = json!({"class":"quota_exhausted", "providerCode":code});
            let quota = broca_quota_exhaustion(&error, NOW).unwrap();
            assert_eq!(
                quota.describe(),
                format!("Broca error class quota_exhausted; provider code {expected}")
            );
            assert_eq!(
                describe_broca_run_error(&error).unwrap(),
                format!("class quota_exhausted; provider code {expected}")
            );
        }
        let error = json!({"provider_code":" ModelDeprecated", "provider_subcode":"vendor<text"});
        assert_eq!(
            describe_broca_run_error(&error).as_deref(),
            Some("provider code unknown; provider subcode unknown")
        );
    }
}

/// A billing error with no account_ref applies to the provider's entire account pool.
/// If it names a credential, let Broca choose another account instead of blocking siblings.
pub fn provider_billing_wall_update(
    quota: &BrocaQuotaExhaustion,
    provider: &str,
    route_key: String,
    capacity_key: String,
    now: i64,
) -> Option<crate::routing_cooldown::RouteCooldownUpdate> {
    if !quota.is_provider_billing_wall() {
        return None;
    }
    let until =
        now.saturating_add(prefrontal_core::manager::rate_limit::BILLING_WALL_REPROBE_MS) as f64;
    Some(crate::routing_cooldown::RouteCooldownUpdate {
        route_key,
        capacity_key,
        credential_id: None,
        cooldown_until: Some(until),
        quota_exhausted_until: Some(until),
        wall_class: Some(prefrontal_core::manager::rate_limit::ProviderWallClass::Billing),
        provider_wide: true,
        increment_quota_error: true,
        increment_failure: true,
        last_error: Some(format!(
            "billing wall: {provider} is out of credit ({})",
            quota.describe()
        )),
    })
}

pub async fn record_short_call_terminal_wall(
    recorder: &dyn crate::routing_cooldown::RouteCooldownRecorder,
    provider: &str,
    model: &str,
    error: &Value,
    now: i64,
) {
    if let Some(quota) = broca_quota_exhaustion(error, now) {
        if let Some(update) = provider_billing_wall_update(
            &quota,
            provider,
            format!("{provider}/{model}"),
            format!("{provider}/{model}"),
            now,
        ) {
            if let Err(error) = recorder.record_cooldown(update).await {
                eprintln!("[{PREFRONTAL_MODULE_ID}] short model call billing wall was not recorded: {error}");
            }
        }
    }
}

/// Broca's published golden of its serve-path Code Assist quota refusal, with a synthetic reset.
#[cfg(any(test, feature = "test-support"))]
pub fn code_assist_account_limit_error() -> Value {
    // The synthetic delay is relative to a fixed test clock (1_800_000_000_000 ms).
    broca_golden_error(
        include_bytes!(
            "../../../prefrontal-core-module/tests/fixtures/broca/run_status.account_limit_exhausted_code_assist.json"
        ),
        // The typed reset is read from `resets_at_ms`, not the provider details.
        "c470d60c4e6662f3324b5548ef5f59ba997f1880687d03e7c0fca48157529e33",
    )
}

/// Broca's out-of-credit refusal on a paid Anthropic API key: `billing_exhausted`
/// naming the key by `credential_id` (golden at Broca e26e6d3f; the upstream
/// Anthropic body inside `message` is reconstructed, and Broca labels it so).
#[cfg(test)]
pub fn billing_exhausted_anthropic_apikey_error() -> Value {
    broca_golden_error(
        include_bytes!(
            "../../../prefrontal-core-module/tests/fixtures/broca/run_status.billing_exhausted_anthropic_apikey.json"
        ),
        "c003efaaf2dc4fc88d742c3fbe38da331f8d6912dab22d0ce243f7f478323b97",
    )
}

/// Broca's run-ending 429 on a credential: class `transient`, `provider_code`
/// `rate_limited`, `retry_after_secs` and `credential_id` (golden at Broca e26e6d3f).
#[cfg(test)]
pub fn transient_rate_limited_credential_error() -> Value {
    broca_golden_error(
        include_bytes!(
            "../../../prefrontal-core-module/tests/fixtures/broca/run_status.transient_rate_limited_credential.json"
        ),
        "e31d5d8e7c850ff68c335ea2f7148b5590abaa6e827319549d209be83b87fbe2",
    )
}

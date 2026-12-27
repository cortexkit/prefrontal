//! Runtime declarations physically owned by the worker-liveness behavior family.
//!
//! The item macro expands in `manager_runtime.rs`, where liveness declarations
//! share the runtime module's imports.

use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart, TranscriptOrder};
use serde_json::Value;

pub fn last_user_is_finalizing(messages: &[CanonicalMessage], finalize: &str) -> bool {
    messages
        .iter()
        .rev()
        .find(|message| message.role == "user" && !message.notice)
        .is_some_and(|message| {
            message
                .parts
                .iter()
                .any(|part| matches!(part, CanonicalPart::Text { text } if text.contains(finalize)))
        })
}

#[cfg(test)]
#[test]
fn template_datetime_notice_does_not_hide_finalizing_prompt() {
    let raw: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/template-datetime-v1/session-read-opencode2.json"
    ))
    .unwrap();
    let snapshot = crate::llm_runner_consumer::read_snapshot_from_wire_value(raw).unwrap();
    let notice = snapshot.messages[0].clone();
    assert!(notice.notice);
    let mut prompt = notice.clone();
    prompt.notice = false;
    prompt.parts = vec![CanonicalPart::Text {
        text: "finish your answer".into(),
    }];
    assert!(last_user_is_finalizing(
        &[prompt, notice.clone()],
        "finish your answer"
    ));
    assert!(!last_user_is_finalizing(
        &[notice],
        "Now: Wed 18 Nov 22:52Z"
    ));
}

pub const MODEL_OUTPUT_TRUNCATED: &str = "model_output_truncated";
/// Attempt error recorded when Broca reports a consult run `interrupted`: Broca
/// itself stopped the run (its restart seal ends every in-flight run this way),
/// neither the model nor this module. Like a dropped transport, it says nothing
/// about the model, so the attempt is resent rather than counted as a failure.
pub const RUN_INTERRUPTED: &str = "run_interrupted";
/// Cancel-grace code for an attempt whose run Broca interrupted before its own
/// deadline. It keeps such an expiry from counting toward the terminal-replay
/// allowance. A failed row keeps the error the harvest recorded ([`RUN_INTERRUPTED`]),
/// so this code lands on the row only when the harvest recorded none.
pub const INTERRUPTED_RUN_GRACE_CODE: &str = "cancel_grace_interrupted_run_superseded";
/// Whether an attempt error code says Broca interrupted the run. Retry paths treat
/// such an attempt like a transient transport drop: the same seat gets the same
/// prompt in a fresh run, and a panel seat whose last attempt ended this way has
/// not missed the round.
pub fn is_interrupted_run_code(code: &str) -> bool {
    code == RUN_INTERRUPTED || code == INTERRUPTED_RUN_GRACE_CODE
}

/// Whether an attempt's recorded error says its provider refused the input
/// ([`crate::llm_runner_consumer::PROVIDER_REFUSED`]). Such an attempt is never resent to
/// the same model: a refusal repeats on the same input.
pub fn attempt_error_is_provider_refused(error_json: Option<&str>) -> bool {
    error_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|error| error.get("code").and_then(Value::as_str).map(str::to_owned))
        .is_some_and(|code| code == crate::llm_runner_consumer::PROVIDER_REFUSED)
}
const HOST_QUOTA_PREFIX: &str = "All ";
const HOST_QUOTA_ACCOUNTS: &str = " account(s) rate-limited for ";
const HOST_QUOTA_RESET: &str = ". Quota resets in ";
const HOST_QUOTA_SUFFIX: &str = ". Add more accounts with `opencode auth login` or wait and retry.";

/// Parsed form of the host's terminal account-pool quota banner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderQuotaExhaustion {
    pub provider: String,
    pub reset_window: String,
    pub retry_after_secs: u64,
    pub host_text: String,
}

/// Parse only the complete host-generated account-pool banner. Quota-related prose is not
/// routing evidence, so every fixed phrase and the complete input must match.
pub fn parse_host_rate_limit_text(text: &str) -> Option<ProviderQuotaExhaustion> {
    let body = text.strip_prefix(HOST_QUOTA_PREFIX)?;
    let (account_count, body) = body.split_once(HOST_QUOTA_ACCOUNTS)?;
    if account_count.is_empty() || !account_count.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let accounts = account_count.parse::<u64>().ok()?;
    if accounts == 0 || accounts.to_string() != account_count {
        return None;
    }
    let (provider, body) = body.split_once(HOST_QUOTA_RESET)?;
    if provider.is_empty()
        || !provider
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.' | '/'))
    {
        return None;
    }
    let reset_window = body.strip_suffix(HOST_QUOTA_SUFFIX)?;
    let retry_after_secs = parse_host_reset_window(reset_window)?;
    if retry_after_secs == 0 {
        return None;
    }
    Some(ProviderQuotaExhaustion {
        provider: provider.to_string(),
        reset_window: reset_window.to_string(),
        retry_after_secs,
        host_text: text.to_string(),
    })
}

/// The host prints the reset window with its two largest non-zero units in descending
/// order: `26h 22m`, `28m 26s`, `9m 40s`, and a single unit when the rest is zero.
/// Both minute-only and hour-inclusive forms must parse so a long provider cooldown
/// still schedules recovery. Units may appear once each, in descending order;
/// anything else is not the banner.
fn parse_host_reset_window(reset_window: &str) -> Option<u64> {
    const UNITS: [(char, u64); 3] = [('h', 3_600), ('m', 60), ('s', 1)];
    let mut total = 0u64;
    let mut next_unit = 0usize;
    let mut seen = 0usize;
    for token in reset_window.split(' ') {
        let unit = token.chars().last()?;
        let digits = &token[..token.len() - unit.len_utf8()];
        if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let position = UNITS[next_unit..]
            .iter()
            .position(|(name, _)| *name == unit)?;
        let (_, seconds_per_unit) = UNITS[next_unit + position];
        let value = digits.parse::<u64>().ok()?;
        if unit != 'h' && value >= 60 {
            return None;
        }
        total = total.checked_add(value.checked_mul(seconds_per_unit)?)?;
        next_unit += position + 1;
        seen += 1;
    }
    (seen > 0).then_some(total)
}

/// Inspect text parts from only the newest assistant message. An older banner must not override a
/// newer assistant reply, and joining the parts preserves a host banner split across stream chunks.
pub fn newest_assistant_provider_quota(
    messages: &[CanonicalMessage],
) -> Option<ProviderQuotaExhaustion> {
    let order = TranscriptOrder::new(messages);
    let (_, newest) = messages
        .iter()
        .enumerate()
        .filter(|(_, message)| message.role == "assistant")
        .max_by(|left, right| order.cmp(*left, *right))?;
    let text = newest
        .parts
        .iter()
        .filter_map(|part| match part {
            CanonicalPart::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<String>();
    parse_host_rate_limit_text(&text)
}

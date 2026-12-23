//! Reads provider errors: which kind of wall a refusal means, and until when it holds.
//! A runner names most refusals with a code; this also understands the providers' own
//! texts and HTTP statuses, whichever runner passes them on. The words themselves are in
//! `provider_refusals`.

use super::provider_refusals::{self, Refusal};

/// The cause core observed in a provider error, independent of how routing responds to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderWallClass {
    Transient,
    Quota,
    Billing,
}

impl ProviderWallClass {
    /// Stable spellings used when reporting core's evidence to routing.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Transient => "transient",
            Self::Quota => "quota",
            Self::Billing => "billing",
        }
    }
}

/// Core's retry default for transient runner errors without a provider hint.
pub const TRANSIENT_BACKOFF_MS: i64 = 5_000;

/// Read the opaque credential identity from core's structured runner error.
pub fn credential_in_error(error: &str) -> Option<String> {
    let value = serde_json::from_str::<serde_json::Value>(error).ok()?;
    let provider = value.get("provider").unwrap_or(&value);
    ["credential_id", "auth_selection", "account_ref"]
        .iter()
        .find_map(|key| {
            provider
                .get(key)
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
        })
}

/// Fallback for quota exhaustion without a provider reset or retry hint.
pub const DEFAULT_COOLDOWN_MS: i64 = 30 * 60_000;

/// How long a typed billing wall (a provider code saying the account is out of credit)
/// holds. Credit never refills by waiting, and no quota poll reads a credit balance or
/// clears such a wall, so it ends only when an operator clears it
/// (`route.clear_cooldown`) or this bounded horizon passes and the next selection
/// probes the provider again. A billing wall read only from error prose keeps
/// [`DEFAULT_COOLDOWN_MS`]: prose can quote a user or a document, and a misread
/// six-hour wall is expensive.
pub const BILLING_WALL_REPROBE_MS: i64 = 6 * 60 * 60_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitKind {
    QuotaExhausted,
    RateLimited,
    Overloaded,
}

/// The signals available to classify an error: an HTTP status, a response body, and
/// the error name/message. Any subset may be present.
#[derive(Debug, Clone, Default)]
pub struct RateLimitSignalInput {
    pub status: Option<u16>,
    /// A Retry-After header value when the adapter has one. Numeric seconds are
    /// parsed here; human reset strings are parsed from body/error text.
    pub retry_after: Option<String>,
    /// An absolute provider reset/cooldown horizon, in epoch milliseconds.
    /// Structured provider details take precedence over text-derived horizons.
    pub reset_at: Option<i64>,
    pub body: Option<String>,
    pub error_name: Option<String>,
    pub error_message: Option<String>,
    /// The caller read a typed provider code saying the account is out of credit, not
    /// prose. The signal is then a billing wall for [`BILLING_WALL_REPROBE_MS`], whatever
    /// retry hint came with it.
    pub typed_billing_wall: bool,
}

/// Drop stack-frame lines (`    at ...`) from an error text before any substring or
/// number scan. File offsets and generated filenames can resemble provider
/// status codes or durations even when the error is local.
fn without_stack_frames(text: &str) -> String {
    text.lines()
        .filter(|line| !line.trim_start().starts_with("at "))
        .collect::<Vec<_>>()
        .join("\n")
}

fn signal_text(input: &RateLimitSignalInput) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(n) = &input.error_name {
        if !n.is_empty() {
            parts.push(without_stack_frames(n));
        }
    }
    if let Some(m) = &input.error_message {
        if !m.is_empty() {
            parts.push(without_stack_frames(m));
        }
    }
    if let Some(b) = &input.body {
        if !b.is_empty() {
            parts.push(without_stack_frames(b));
        }
    }
    parts.join("\n")
}

/// Name the wall behind an error. What the text says about an account or a credit
/// balance comes first: a provider answers 429 for a used-up month as well as for a
/// short burst.
pub fn classify_rate_limit_error(input: &RateLimitSignalInput) -> Option<RateLimitKind> {
    Some(
        match (provider_refusals::read(&signal_text(input)), input.status) {
            (Some(Refusal::Billing | Refusal::Quota), _) => RateLimitKind::QuotaExhausted,
            (_, Some(429)) | (Some(Refusal::RateLimit), _) => RateLimitKind::RateLimited,
            (Some(Refusal::Overload), _) | (_, Some(500..=599)) => RateLimitKind::Overloaded,
            (None, _) => return None,
        },
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedRateLimitSignal {
    pub kind: RateLimitKind,
    /// The explicit cause prevents a transient update from inheriting an older
    /// quota label. Billing remains distinct because quota refill cannot heal it.
    pub quota_wall_class: Option<ProviderWallClass>,
    pub cooldown_until: i64,
    pub quota_exhausted_until: Option<i64>,
    pub source: &'static str,
}

pub fn capture_rate_limit_signal(
    input: &RateLimitSignalInput,
    now: i64,
) -> Option<CapturedRateLimitSignal> {
    if input.typed_billing_wall {
        let until = now + BILLING_WALL_REPROBE_MS;
        return Some(CapturedRateLimitSignal {
            kind: RateLimitKind::QuotaExhausted,
            quota_wall_class: Some(ProviderWallClass::Billing),
            cooldown_until: until,
            quota_exhausted_until: Some(until),
            source: if input.status == Some(429) {
                "B_429"
            } else {
                "B_error"
            },
        });
    }
    let kind = classify_rate_limit_error(input)?;
    let text = signal_text(input);
    let quota_wall_class = Some(match provider_refusals::read(&text) {
        Some(Refusal::Billing) => ProviderWallClass::Billing,
        Some(Refusal::Quota) => ProviderWallClass::Quota,
        _ => ProviderWallClass::Transient,
    });
    let cooldown_until = input
        .reset_at
        .filter(|reset_at| *reset_at > now)
        .or_else(|| parse_retry_after_value(input.retry_after.as_deref(), now))
        .filter(|until| kind == RateLimitKind::QuotaExhausted || *until > now)
        .or_else(|| parse_human_reset_time(&text, now))
        .unwrap_or_else(|| {
            now.saturating_add(if kind == RateLimitKind::QuotaExhausted {
                DEFAULT_COOLDOWN_MS
            } else {
                TRANSIENT_BACKOFF_MS
            })
        });
    Some(CapturedRateLimitSignal {
        kind,
        quota_wall_class,
        cooldown_until,
        quota_exhausted_until: (kind == RateLimitKind::QuotaExhausted).then_some(cooldown_until),
        source: if input.status == Some(429) {
            "B_429"
        } else {
            "B_error"
        },
    })
}

pub fn parse_retry_after_value(value: Option<&str>, now: i64) -> Option<i64> {
    let seconds = value?.trim().parse::<f64>().ok()?;
    let milliseconds = seconds * 1000.0;
    // The floating-point representation of i64::MAX rounds up to 2^63. Exclude
    // that boundary so the cast cannot silently saturate an oversized delay.
    if !(0.0..(i64::MAX as f64)).contains(&milliseconds) {
        return None;
    }
    now.checked_add(milliseconds as i64)
}

/// A text-derived horizon beyond this is a misread, not a provider's word: the
/// longest reset any provider states in prose is a weekly window.
pub const MAX_TEXT_RESET_MS: i64 = 8 * 24 * 60 * 60_000;

pub fn parse_human_reset_time(text: &str, now: i64) -> Option<i64> {
    let lower = text.to_lowercase();
    if let Some(horizon) = parse_embedded_reset_fields(&lower, now) {
        return Some(horizon);
    }
    if let Some(seconds) = parse_retry_after_seconds_from_text(&lower) {
        return (seconds <= MAX_TEXT_RESET_MS).then_some(now + seconds);
    }
    // Only the span after an explicit reset marker is a duration. Scanning the whole
    // text summed every digit-letter pair in it, including path components and
    // chunk hashes, into a horizon no provider ever stated.
    let duration_text = reset_duration_text(&lower)?;
    let total = parse_duration_units(duration_text);
    (total > 0 && total <= MAX_TEXT_RESET_MS).then_some(now + total)
}

/// A provider that embeds its error as JSON in the message text states the horizon
/// as a field, not as prose: OpenAI's subscription refusal carries
/// `"resets_at":<epoch seconds>` and `"resets_in_seconds":<n>`. Neither matched a
/// prose marker (the underscore defeats "resets in"), so a five-day usage wall fell
/// through to the 30-minute default and the route was retried every half hour,
/// spending a strike on every campaign that reached it. Read the fields first; the
/// absolute one wins because it does not depend on when the message was minted.
fn parse_embedded_reset_fields(text: &str, now: i64) -> Option<i64> {
    if let Some(epoch_seconds) = json_number_field(text, "resets_at") {
        let horizon = (epoch_seconds * 1000.0) as i64;
        if horizon > now && horizon - now <= MAX_TEXT_RESET_MS {
            return Some(horizon);
        }
    }
    if let Some(seconds) = json_number_field(text, "resets_in_seconds") {
        let delay = (seconds * 1000.0) as i64;
        if delay > 0 && delay <= MAX_TEXT_RESET_MS {
            return Some(now + delay);
        }
    }
    None
}

/// The numeric value of `"<key>":<number>` inside JSON-shaped text, with any
/// backslash escaping the message may carry stripped from around the key. A
/// quoted or absent value is None; this is a field read, not a JSON parser.
fn json_number_field(text: &str, key: &str) -> Option<f64> {
    let mut search = 0;
    while let Some(rel) = text[search..].find(key) {
        let after = search + rel + key.len();
        // Past the key: an optional escaping backslash, the closing quote, then
        // whitespace and the colon. The escaped form reads `resets_at\":1790000000`.
        let rest = text[after..]
            .trim_start_matches('\\')
            .trim_start_matches('"')
            .trim_start_matches(|c: char| c == '\\' || c.is_whitespace());
        if let Some(rest) = rest.strip_prefix(':') {
            let rest = rest.trim_start();
            if let Some((number, _)) = take_number(rest) {
                if number.is_finite() {
                    return Some(number);
                }
            }
        }
        search = after;
    }
    None
}

fn parse_retry_after_seconds_from_text(text: &str) -> Option<i64> {
    for marker in ["retry-after", "retry after"] {
        if let Some(pos) = text.find(marker) {
            let rest = text[pos + marker.len()..]
                .trim_start_matches(|c: char| c.is_whitespace() || c == ':' || c == '=');
            let (number, _) = take_number(rest)?;
            if number.is_finite() && number >= 0.0 {
                return Some((number * 1000.0) as i64);
            }
        }
    }
    None
}

fn reset_duration_text(text: &str) -> Option<&str> {
    for marker in [
        "resets in",
        "reset in",
        "try again in",
        "available again in",
    ] {
        if let Some(pos) = text.find(marker) {
            let rest = &text[pos + marker.len()..];
            return Some(&rest[..duration_span_end(rest)]);
        }
    }
    None
}

/// Where the duration span after a reset marker ends. A period ends the span only
/// when it is sentence punctuation: a period between two digits is a decimal point
/// and belongs to the number. Stopping at the first period of any kind turned
/// "try again in 1.5s." into " 1", which parses to no duration at all, so the
/// provider's stated 1.5 seconds became the 30-minute default cooldown.
fn duration_span_end(rest: &str) -> usize {
    let bytes = rest.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b';' | b',' | b'\n' => return i,
            b'.' => {
                let after_digit = i > 0 && bytes[i - 1].is_ascii_digit();
                let before_digit = i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit();
                if !(after_digit && before_digit) {
                    return i;
                }
            }
            _ => {}
        }
    }
    rest.len()
}

fn parse_duration_units(text: &str) -> i64 {
    let mut total = 0.0;
    let mut i = 0;
    while i < text.len() {
        let rest = &text[i..];
        let Some((value, consumed)) = take_number(rest) else {
            i += rest.chars().next().map(char::len_utf8).unwrap_or(1);
            continue;
        };
        let mut j = i + consumed;
        while j < text.len() {
            let c = text[j..].chars().next().unwrap();
            if !c.is_whitespace() {
                break;
            }
            j += c.len_utf8();
        }
        let unit_start = j;
        while j < text.len() {
            let c = text[j..].chars().next().unwrap();
            if !c.is_ascii_alphabetic() {
                break;
            }
            j += c.len_utf8();
        }
        let unit = &text[unit_start..j];
        if value.is_finite() && value >= 0.0 {
            if unit == "d" || unit.starts_with("day") {
                total += value * 24.0 * 60.0 * 60_000.0;
            } else if unit == "h" || unit.starts_with("hr") || unit.starts_with("hour") {
                total += value * 60.0 * 60_000.0;
            } else if unit == "m" || unit.starts_with("min") || unit.starts_with("minute") {
                total += value * 60_000.0;
            } else if unit == "s" || unit.starts_with("sec") || unit.starts_with("second") {
                total += value * 1000.0;
            }
        }
        i = j.max(i + consumed);
    }
    total as i64
}

fn take_number(text: &str) -> Option<(f64, usize)> {
    let mut end = 0;
    let mut saw_digit = false;
    let mut saw_dot = false;
    for c in text.chars() {
        if c.is_ascii_digit() {
            saw_digit = true;
            end += c.len_utf8();
        } else if c == '.' && !saw_dot {
            saw_dot = true;
            end += c.len_utf8();
        } else {
            break;
        }
    }
    if !saw_digit {
        return None;
    }
    text[..end].parse::<f64>().ok().map(|n| (n, end))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runner_credential_decoder_preserves_identity_precedence_and_opaque_values() {
        for (error, expected) in [
            (
                r#"{"provider":{"credential_id":"  opaque/id  ","auth_selection":"other"}}"#,
                Some("opaque/id"),
            ),
            (
                r#"{"auth_selection":" runner:key ","account_ref":"other"}"#,
                Some("runner:key"),
            ),
            (
                r#"{"provider":{"credential_id":" ","auth_selection":7,"account_ref":" account "}}"#,
                Some("account"),
            ),
            (r#"{"provider":{},"credential_id":"outside"}"#, None),
            (r#"{"provider":{"credential_id":" "}}"#, None),
            ("credential_id=not-structured", None),
        ] {
            assert_eq!(credential_in_error(error).as_deref(), expected, "{error}");
        }
    }

    fn err(message: &str) -> RateLimitSignalInput {
        RateLimitSignalInput {
            error_message: Some(message.to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn quota_exhaustion_beats_a_429_rate_limit() {
        // A 429 whose body says "usage limit reached" is exhaustion, not transient.
        let input = RateLimitSignalInput {
            status: Some(429),
            body: Some("Your monthly usage limit reached".into()),
            ..Default::default()
        };
        let signal = capture_rate_limit_signal(&input, 1_000).unwrap();
        assert_eq!(signal.kind, RateLimitKind::QuotaExhausted);
        assert_eq!(signal.quota_wall_class, Some(ProviderWallClass::Quota));
    }

    /// An account without credit is a wall that doesn't end by waiting. It is still
    /// handled as a spent quota, under its own class.
    #[test]
    fn an_account_without_credit_is_a_quota_wall_of_its_own_class() {
        let specimen = err("personal-team-blocked:spending-limit: You have run out of credits or need a Grok subscription");
        let signal = capture_rate_limit_signal(&specimen, 1_000).unwrap();
        assert_eq!(signal.kind, RateLimitKind::QuotaExhausted);
        assert_eq!(signal.quota_wall_class, Some(ProviderWallClass::Billing));

        let quota =
            capture_rate_limit_signal(&err("you have reached your usage limit"), 1_000).unwrap();
        assert_eq!(quota.kind, RateLimitKind::QuotaExhausted);
        assert_eq!(quota.quota_wall_class, Some(ProviderWallClass::Quota));
        assert_eq!(quota.cooldown_until, 1_000 + DEFAULT_COOLDOWN_MS);
    }

    /// A typed billing code holds the wall for the bounded re-probe horizon, whatever
    /// retry hint rides along. A billing wall read only from prose keeps the thirty-minute
    /// default (prose can quote a user or a document), and a stated reset still wins there.
    #[test]
    fn a_typed_billing_wall_holds_for_the_reprobe_but_prose_keeps_the_default_cooldown() {
        let typed = RateLimitSignalInput {
            typed_billing_wall: true,
            retry_after: Some("60".into()),
            ..err("insufficient credits")
        };
        let signal = capture_rate_limit_signal(&typed, 1_000).unwrap();
        assert_eq!(signal.kind, RateLimitKind::QuotaExhausted);
        assert_eq!(signal.quota_wall_class, Some(ProviderWallClass::Billing));
        assert_eq!(signal.cooldown_until, 1_000 + BILLING_WALL_REPROBE_MS);
        assert_eq!(
            signal.quota_exhausted_until,
            Some(1_000 + BILLING_WALL_REPROBE_MS)
        );

        let prose = capture_rate_limit_signal(&err("insufficient credits"), 1_000).unwrap();
        assert_eq!(prose.quota_wall_class, Some(ProviderWallClass::Billing));
        assert_eq!(prose.cooldown_until, 1_000 + DEFAULT_COOLDOWN_MS);
        let stated = RateLimitSignalInput {
            retry_after: Some("60".into()),
            ..err("insufficient credits")
        };
        assert_eq!(
            capture_rate_limit_signal(&stated, 1_000)
                .unwrap()
                .cooldown_until,
            61_000
        );
    }

    /// Synthetic lock error with both status-like offsets and duration-like filenames.
    const LUNA_FILE_LOCK_STACK: &str = include_str!("fixtures-luna-file-lock-error.txt");

    #[test]
    fn stack_frames_never_classify_or_time_a_rate_limit() {
        assert_eq!(classify_rate_limit_error(&err(LUNA_FILE_LOCK_STACK)), None);
        assert_eq!(parse_human_reset_time(LUNA_FILE_LOCK_STACK, 0), None);
        // The same digits in the message head still count as a whole token.
        assert_eq!(
            classify_rate_limit_error(&err("upstream answered 529 overloaded")),
            Some(RateLimitKind::Overloaded)
        );
        assert_eq!(
            classify_rate_limit_error(&err("request id 90529113 rejected")),
            None
        );
        // A whole-token code inside a frame's path is still a frame, not a status.
        assert_eq!(
            classify_rate_limit_error(&err(
                "TypeError: x is not a function\n    at handler (/srv/api/429/index.js:1:2)"
            )),
            None
        );
    }

    #[test]
    fn text_reset_needs_a_marker_and_stays_under_the_cap() {
        assert_eq!(
            parse_human_reset_time("took 3h 20m, see chunk-43h2hrc0.js", 0),
            None
        );
        assert_eq!(
            parse_human_reset_time("quota resets in 3h 20m", 0),
            Some(200 * 60_000)
        );
        assert_eq!(parse_human_reset_time("quota resets in 40 days", 0), None);
        assert_eq!(parse_human_reset_time("retry after 4000000", 0), None);
    }

    #[test]
    fn bare_429_is_rate_limited_and_overload_phrases_classify() {
        assert_eq!(
            classify_rate_limit_error(&RateLimitSignalInput {
                status: Some(429),
                ..Default::default()
            }),
            Some(RateLimitKind::RateLimited)
        );
        assert_eq!(
            classify_rate_limit_error(&err("Service Unavailable")),
            Some(RateLimitKind::Overloaded)
        );
        assert_eq!(classify_rate_limit_error(&err("just a normal error")), None);
    }

    // A structured overload status with a keyword-free message must install
    // the same cooldown the textual status does, on the provider's horizon.
    #[test]
    fn structured_overload_statuses_classify_without_keywords_in_text() {
        for status in [500_u16, 501, 502, 503, 504, 529, 599] {
            let input = RateLimitSignalInput {
                status: Some(status),
                error_message: Some(
                    "upstream connect error or disconnect/reset before headers".into(),
                ),
                retry_after: Some("60".into()),
                ..Default::default()
            };
            let signal = capture_rate_limit_signal(&input, 1_000)
                .unwrap_or_else(|| panic!("status {status} installs a cooldown"));
            assert_eq!(signal.kind, RateLimitKind::Overloaded, "status {status}");
            assert_eq!(signal.cooldown_until, 61_000, "status {status}");
        }
        // A status the classifier does not know stays unclassified.
        assert_eq!(
            classify_rate_limit_error(&RateLimitSignalInput {
                status: Some(400),
                error_message: Some("upstream connect error".into()),
                ..Default::default()
            }),
            None
        );
    }

    #[test]
    fn usage_limit_string_parses_reset_duration_into_captured_signal() {
        let message = "AI_APICallError: 5-hour usage limit reached. Resets in 3hr 12min. To continue using this model now, enable usage from your available balance";
        let input = RateLimitSignalInput {
            error_name: Some("AI_APICallError".into()),
            error_message: Some(message.into()),
            ..Default::default()
        };
        let signal = capture_rate_limit_signal(&input, 1_000).unwrap();
        assert_eq!(signal.kind, RateLimitKind::QuotaExhausted);
        assert_eq!(signal.source, "B_error");
        assert_eq!(signal.cooldown_until, 1_000 + (3 * 60 + 12) * 60_000);
        assert_eq!(signal.quota_exhausted_until, Some(signal.cooldown_until));
    }

    /// Ollama Cloud's session-usage wall is quota exhaustion, not a transient 429.
    #[test]
    fn ollama_session_usage_limit_is_quota_exhaustion() {
        let sample = r#"429: {"error":{"message":"you (robin-example) have reached your session usage limit, upgrade for higher limits: https://example.com/upgrade or add usage credits: https://example.com/settings (ref: 00000001-0000-4000-8000-000000000001)"}}"#;
        let input = RateLimitSignalInput {
            status: Some(429),
            error_message: Some(sample.into()),
            ..Default::default()
        };
        let signal = capture_rate_limit_signal(&input, 1_000).unwrap();
        assert_eq!(signal.kind, RateLimitKind::QuotaExhausted);
        assert_eq!(signal.quota_exhausted_until, Some(signal.cooldown_until));

        // The same words as a session error at task terminal, no status.
        let terminal = RateLimitSignalInput {
            error_message: Some("you (robin-example) have reached your session usage limit, upgrade for higher limits: https://example.com/upgrade".into()),
            ..Default::default()
        };
        assert_eq!(
            classify_rate_limit_error(&terminal),
            Some(RateLimitKind::QuotaExhausted)
        );
    }

    #[test]
    fn retry_after_seconds_and_fallback_cooldown_are_supported() {
        let input = RateLimitSignalInput {
            status: Some(429),
            retry_after: Some("120".into()),
            body: Some("too many requests".into()),
            ..Default::default()
        };
        assert_eq!(
            capture_rate_limit_signal(&input, 1_000)
                .unwrap()
                .cooldown_until,
            121_000
        );

        let fallback = capture_rate_limit_signal(&err("too many requests"), 1_000).unwrap();
        assert_eq!(fallback.cooldown_until, 6_000);
        assert_eq!(
            fallback.quota_wall_class,
            Some(ProviderWallClass::Transient)
        );
        let quota = capture_rate_limit_signal(&err("quota exhausted"), 1_000).unwrap();
        assert_eq!(quota.cooldown_until, 1_801_000);
        assert_eq!(quota.quota_wall_class, Some(ProviderWallClass::Quota));
    }

    #[test]
    fn numeric_retry_after_rejects_unrepresentable_horizons_without_losing_valid_delays() {
        let now = 1_789_583_000_000;
        for value in ["1e300", "9223372036854776", "NaN", "inf", "-1"] {
            let signal = capture_rate_limit_signal(
                &RateLimitSignalInput {
                    status: Some(429),
                    retry_after: Some(value.into()),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
            assert_eq!(signal.cooldown_until, now + 5_000, "{value}");
        }
        assert_eq!(parse_retry_after_value(Some("1"), i64::MAX - 999), None);
        // A delay of exactly 2^63 ms passes every checked_add from zero once the cast
        // saturates it to i64::MAX, so only the range guard refuses it.
        assert_eq!(
            parse_retry_after_value(Some("9223372036854775.808"), 0),
            None
        );
        assert_eq!(
            parse_retry_after_value(Some("1"), i64::MAX - 1_000),
            Some(i64::MAX)
        );
        assert_eq!(parse_retry_after_value(Some("0"), now), Some(now));
        assert_eq!(
            parse_retry_after_value(Some(" 1.5 "), now),
            Some(now + 1_500)
        );
        // Numeric Retry-After values can exceed the eight-day cap applied to
        // reset times parsed from prose.
        assert_eq!(
            parse_retry_after_value(Some("2592000"), now),
            Some(now + 30 * 24 * 60 * 60_000)
        );
    }

    #[test]
    fn shorter_human_reset_duration_parses() {
        assert_eq!(
            parse_human_reset_time("Resets in 45min", 1_000),
            Some(1_000 + 45 * 60_000)
        );
    }

    #[test]
    fn structured_reset_horizon_takes_precedence_over_retry_text() {
        let signal = capture_rate_limit_signal(
            &RateLimitSignalInput {
                status: Some(429),
                reset_at: Some(900_000),
                body: Some("resets in 3hr".into()),
                ..Default::default()
            },
            1_000,
        )
        .unwrap();
        assert_eq!(signal.cooldown_until, 900_000);
    }

    /// The production session-error capture supplies only the message. A fractional
    /// reset hint must produce the provider's stated delay, not the 30-minute default
    /// that a sentence splitter stopping at the decimal point produced.
    /// The integer case is the control that separates decimal handling from rate
    /// classification.
    #[test]
    fn fractional_reset_hints_produce_the_stated_delay_not_the_default() {
        fn delay_for(message: &str) -> i64 {
            capture_rate_limit_signal(
                &RateLimitSignalInput {
                    error_message: Some(message.into()),
                    ..Default::default()
                },
                1_000_000,
            )
            .unwrap()
            .cooldown_until
                - 1_000_000
        }
        assert_eq!(
            delay_for("Rate limit reached. Please try again in 2s."),
            2_000
        );
        assert_eq!(
            delay_for("Rate limit reached. Please try again in 1.5s."),
            1_500
        );
        assert_eq!(
            delay_for("Rate limit reached. Please try again in 1.5 minutes."),
            90_000
        );
        // A period that is sentence punctuation still ends the span.
        assert_eq!(
            delay_for("Rate limit reached. Please try again in 2s. Thanks."),
            2_000
        );
    }

    /// An OpenAI subscription refusal: a 429 whose message embeds
    /// the provider's JSON, with the horizon in `resets_at` (epoch seconds) and
    /// `resets_in_seconds`. Neither is prose, so the parser fell to the 30-minute
    /// default and a five-day wall was retried every half hour. The absolute field
    /// wins; the relative one stands in when only it is present; a horizon past the
    /// eight-day ceiling is a misread and falls through.
    #[test]
    fn embedded_json_reset_fields_set_the_wall_to_the_provider_horizon() {
        let now = 1_789_583_000_000;
        fn wall(message: &str, now: i64) -> CapturedRateLimitSignal {
            capture_rate_limit_signal(
                &RateLimitSignalInput {
                    status: Some(429),
                    error_message: Some(message.into()),
                    ..Default::default()
                },
                now,
            )
            .unwrap()
        }
        let live = r#"429: {"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"example","resets_at":1790000000,"eligible_promo":null,"resets_in_seconds":417000}}"#;
        let signal = wall(live, now);
        assert_eq!(signal.cooldown_until, 1_790_000_000_000);
        assert_eq!(signal.kind, RateLimitKind::QuotaExhausted);

        // Escaped form, as the message reads once the payload has been JSON-encoded
        // into an error envelope.
        let escaped = r#"429: {\"error\":{\"type\":\"usage_limit_reached\",\"resets_at\":1790000000,\"resets_in_seconds\":417000}}"#;
        assert_eq!(wall(escaped, now).cooldown_until, 1_790_000_000_000);

        let relative = r#"429: {"error":{"type":"usage_limit_reached","resets_in_seconds":600}}"#;
        assert_eq!(wall(relative, now).cooldown_until, now + 600_000);

        let absurd = r#"429: {"error":{"type":"usage_limit_reached","resets_at":1900000000}}"#;
        assert_eq!(wall(absurd, now).cooldown_until, now + DEFAULT_COOLDOWN_MS);
    }
}

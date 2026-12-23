//! Model/session error classification: the transient-vs-terminal call that gates
//! the manager's auto-retry. The host adapter reads its own event payload and passes
//! a `(name, message)` pair, so this module doesn't depend on the harness.

/// Error names the host emits for transient connection failures (case-insensitive).
const TRANSIENT_CONNECTION_ERROR_NAMES: &[&str] = &[
    "providerconnectionerror",
    "apiconnectionerror",
    "networkerror",
    "fetcherror",
];

/// Substrings that mark a transient connection failure in the message body.
const TRANSIENT_CONNECTION_MESSAGE_PATTERNS: &[&str] = &[
    "network connection lost",
    "connection lost",
    "connection reset",
    "connection closed",
    "socket hang up",
    "fetch failed",
    "certificate verification error",
    "certificate verify failed",
    "unable to verify certificate",
    "econnreset",
    "etimedout",
    "eai_again",
    "relay_upstream_error",
    "stream error",
];

/// Messages that are transient ONLY as an exact (trimmed) match. "terminated" alone
/// is a bare connection drop the manager retries; as a substring of a larger message
/// it would over-match, so it is gated to the exact-message set.
const TRANSIENT_CONNECTION_EXACT_MESSAGES: &[&str] = &["terminated"];

/// Whether an error is a transient connection failure the manager may auto-retry
/// (vs a terminal error it must surface). `name` and `message` are the host-extracted
/// error fields (either may be empty).
pub fn is_transient_connection_error(name: &str, message: &str) -> bool {
    let name_lc = name.to_lowercase();
    if !name_lc.is_empty() && TRANSIENT_CONNECTION_ERROR_NAMES.contains(&name_lc.as_str()) {
        return true;
    }
    let message_lc = message.to_lowercase();
    if TRANSIENT_CONNECTION_EXACT_MESSAGES.contains(&message_lc.trim()) {
        return true;
    }
    TRANSIENT_CONNECTION_MESSAGE_PATTERNS
        .iter()
        .any(|p| message_lc.contains(p))
}

/// Whether a session's error only reports that someone stopped the run: a cancel, or a
/// runner shutting down. Runners name it `AbortError` or `MessageAbortedError`, or say
/// "aborted" in the message.
pub fn is_deliberate_stop(name: &str, message: &str) -> bool {
    let name = name.to_ascii_lowercase();
    ["aborterror", "abortederror"]
        .iter()
        .any(|kind| name.ends_with(kind))
        || [name.as_str(), message].iter().any(|text| {
            text.split(|c: char| !c.is_alphanumeric())
                .any(|word| word.eq_ignore_ascii_case("aborted"))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_transient_error_names_classify_regardless_of_case() {
        assert!(is_transient_connection_error("ProviderConnectionError", ""));
        assert!(is_transient_connection_error("FETCHERROR", ""));
        assert!(!is_transient_connection_error("ValidationError", ""));
    }

    #[test]
    fn transient_message_patterns_match_as_substrings() {
        assert!(is_transient_connection_error(
            "",
            "upstream: ECONNRESET while reading"
        ));
        assert!(is_transient_connection_error(
            "",
            "certificate verify failed (self-signed)"
        ));
        assert!(!is_transient_connection_error(
            "",
            "model produced invalid JSON"
        ));
    }

    #[test]
    fn terminated_is_transient_only_as_an_exact_message() {
        assert!(is_transient_connection_error("", "terminated"));
        assert!(is_transient_connection_error("", "  terminated  "));
        // As a substring of a larger message it must NOT over-match.
        assert!(!is_transient_connection_error(
            "",
            "the run was terminated by the user for policy reasons"
        ));
    }

    #[test]
    fn a_deliberate_stop_is_told_apart_from_a_failure() {
        for (name, message) in [
            ("MessageAbortedError", "The operation was aborted."),
            ("AbortError", "This operation was stopped"),
            ("Aborted", ""),
            ("", "Error: request Aborted"),
        ] {
            assert!(is_deliberate_stop(name, message), "{name}: {message}");
        }
        for (name, message) in [
            ("", "completed cleanly"),
            ("ModelNotFoundError", "no such model"),
            ("", "the unaborted transaction failed"),
        ] {
            assert!(!is_deliberate_stop(name, message), "{name}: {message}");
        }
    }
}

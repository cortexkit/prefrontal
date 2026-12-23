//! The size check every reply passes at the wire boundary.

use crate::{error_outcome, HandlerOutcome, MAX_REPLY_BODY_BYTES, OVERSIZED_REPLY_WARN_BYTES};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::fmt;

pub(crate) fn guard_response_size(
    outcome: HandlerOutcome,
    method: &str,
    channel: impl fmt::Display,
    corr: impl fmt::Display,
    session: Option<&str>,
    mut warn: impl FnMut(&str),
) -> HandlerOutcome {
    let HandlerOutcome::Response(body) = outcome else {
        return outcome;
    };
    let bytes = body.len();
    if bytes > OVERSIZED_REPLY_WARN_BYTES {
        let session = session
            .map(|session| format!(" session={session}"))
            .unwrap_or_default();
        warn(&format!(
            "[{PREFRONTAL_MODULE_ID}] WARN oversized reply: method={method} bytes={bytes} channel={channel} corr={corr}{session}"
        ));
    }
    if bytes > MAX_REPLY_BODY_BYTES {
        return error_outcome(
            "reply_too_large",
            format!(
                "{method} ran, but its reply was {bytes} bytes, above the 4 MiB transport limit, so the result was not sent; check its effect before retrying, and narrow the request (fewer paths, a smaller page or a lower max_bytes)"
            ),
        );
    }
    HandlerOutcome::Response(body)
}

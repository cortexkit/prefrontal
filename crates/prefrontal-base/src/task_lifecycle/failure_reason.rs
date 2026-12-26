//! Why a worker failed, in words: the detail in the notice to its head, and the
//! text the apps show for it.

use crate::routing_cooldown::{routing_refusal_summary, ROUTING_LAUNCH_REFUSED};
use crate::task_lifecycle::work_recovery_items::notice_failure_detail;
use crate::worker_liveness::{parse_host_rate_limit_text, PROVIDER_QUOTA_EXHAUSTED};

/// The most characters of [`app_failure`].
pub const APP_FAILURE_MAX_CHARS: usize = 600;

/// What a person reads first about a failed worker, by the code its task ended
/// with. Every other code reads as [`OTHER_FAILURE`].
const FAILURE_SENTENCES: &[(&str, &str)] = &[
    (
        "provider_policy_refusal",
        "The model's provider refused the request under its usage rules.",
    ),
    ("provider_quota_exhausted", "Its account ran out of quota."),
    (
        "quota_model_move",
        "Its account ran out of quota, so the work went on with another model.",
    ),
    ("routing_launch_refused", NO_MODEL),
    ("account_selection_final", NO_MODEL),
    ("no_route", NO_MODEL),
    (
        "routing_launch_changed",
        "The launch was changed while its model was being chosen.",
    ),
    ("session_error", "Its model run ended with an error."),
    ("initial_prompt_failed", NEVER_STARTED),
    ("initial_prompt_undeliverable", NEVER_STARTED),
    ("initial_prompt_undelivered", NEVER_STARTED),
    ("plan_baseline_unconfirmed", NEVER_STARTED),
    (
        "follow_up_prompt_undelivered",
        "It didn't go on, because its next instructions didn't arrive.",
    ),
    ("zombie_start", "It started but never answered."),
    ("runner_unavailable", RUNNER_UNREACHABLE),
    ("runner_capability_missing", RUNNER_UNREACHABLE),
    (RUN_PAUSED, "Its run was paused and didn't go on."),
    (
        PROMPT_DELIVERY_REFUSED,
        "The program that runs it refused the run.",
    ),
    ("worktree_prepare_failed", CHECKOUT_FAILED),
    ("worktree_create_failed", CHECKOUT_FAILED),
    (
        "internal_doc_input_refused",
        "The files it needs couldn't be copied.",
    ),
    ("host_interrupted", "Its run was stopped from outside."),
    (
        "work_execution_reconciled_error_without_delivery",
        "It ended with an error and delivered nothing.",
    ),
];
const OTHER_FAILURE: &str = "It ended with an error.";
const NO_MODEL: &str = "No model was available for it.";
const NEVER_STARTED: &str = "It never started, because its first instructions didn't arrive.";
const RUNNER_UNREACHABLE: &str = "The program that runs it couldn't be reached.";
const CHECKOUT_FAILED: &str = "Its copy of the project couldn't be prepared.";
const RUN_PAUSED: &str = "run_paused";
const PROMPT_DELIVERY_REFUSED: &str = "prompt_delivery_refused";

/// The reason of a failure notice without the code in front of it.
pub(super) struct NoticeReason {
    /// `None` when the code alone says all that is stored.
    pub detail: Option<String>,
    /// The models a routing refusal names, one per line, or empty.
    pub routing_blockers: String,
}

pub(super) fn notice_reason(
    terminal_reason: &str,
    last_error: Option<&str>,
    route_key: Option<&str>,
) -> NoticeReason {
    if let Some(raw) = last_error.filter(|_| terminal_reason == ROUTING_LAUNCH_REFUSED) {
        let summary = routing_refusal_summary(raw);
        let (cause, blockers) = summary.split_once('\n').unwrap_or((&summary, ""));
        return NoticeReason {
            detail: Some(cause.to_owned()),
            routing_blockers: blockers.to_owned(),
        };
    }
    // OpenCode reports a used-up quota in one fixed sentence, which is reworded
    // here. Other runners' stored error already names the reset time.
    let quota = last_error
        .filter(|_| terminal_reason == PROVIDER_QUOTA_EXHAUSTED)
        .and_then(parse_host_rate_limit_text)
        .map(|quota| {
            format!(
                "provider {} was rate-limited; quota resets in {}",
                quota.provider, quota.reset_window
            )
        });
    NoticeReason {
        detail: quota.or_else(|| {
            last_error
                .map(|raw| notice_failure_detail(raw, route_key))
                .filter(|error| !error.is_empty() && error != terminal_reason)
        }),
        routing_blockers: String::new(),
    }
}

/// What the apps show for a failed worker: a plain sentence, then the detail its
/// head's notice has, when there is one that says more than a code or an id.
pub fn app_failure(terminal_reason: Option<&str>, last_error: Option<&str>) -> String {
    let code = terminal_reason.unwrap_or_default();
    let sentence = failure_sentence(code);
    // These two store only a run id or the runner's code.
    let says_more = !matches!(code, RUN_PAUSED | PROMPT_DELIVERY_REFUSED);
    let detail = notice_reason(code, last_error, None)
        .detail
        .filter(|_| says_more);
    let detail = detail
        .as_deref()
        .map(without_leading_codes)
        .filter(|detail| detail.contains(char::is_whitespace));
    clip_at_word(
        match detail {
            Some(detail) => format!("{sentence} {detail}"),
            None => sentence.to_owned(),
        },
        APP_FAILURE_MAX_CHARS,
    )
}

fn failure_sentence(code: &str) -> &'static str {
    FAILURE_SENTENCES
        .iter()
        .find(|(known, _)| *known == code)
        .map_or(OTHER_FAILURE, |(_, sentence)| sentence)
}

/// `no_route: No model …` and `APIError: …` start with a code name.
fn without_leading_codes(detail: &str) -> &str {
    let is_code = |head: &str| {
        let word = !head.is_empty() && head.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        word && (head.contains('_') || head.ends_with("Error"))
    };
    let mut rest = detail.trim();
    while let Some((_, tail)) = rest.split_once(": ").filter(|(head, _)| is_code(head)) {
        rest = tail.trim_start();
    }
    rest
}

fn clip_at_word(text: String, max: usize) -> String {
    if text.chars().count() <= max {
        return text;
    }
    let kept: String = text.chars().take(max - 1).collect();
    let end = kept.rfind(char::is_whitespace).unwrap_or(kept.len());
    format!("{}…", kept[..end].trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_sentence_is_plain() {
        for sentence in FAILURE_SENTENCES
            .iter()
            .map(|(_, sentence)| *sentence)
            .chain([OTHER_FAILURE])
        {
            assert!(sentence.ends_with('.'), "{sentence}");
            assert!(!sentence.contains('_'), "{sentence}");
        }
    }

    #[test]
    fn an_apps_text_starts_with_the_sentence_and_keeps_a_detail_that_says_more() {
        for (code, error, expected) in [
            (
                Some("provider_policy_refusal"),
                Some("provider openai: cyber_policy in run run-sid-1"),
                "The model's provider refused the request under its usage rules. provider openai: cyber_policy in run run-sid-1",
            ),
            (
                Some("session_error"),
                Some("APIError: provider_error: the stream was cut"),
                "Its model run ended with an error. the stream was cut",
            ),
            (
                Some("session_error"),
                Some("Note: the stream was cut"),
                "Its model run ended with an error. Note: the stream was cut",
            ),
            // Only a code, or a code and an id, is left out.
            (
                Some("session_error"),
                Some("UnknownError: overloaded_error"),
                "Its model run ended with an error.",
            ),
            (
                Some("run_paused"),
                Some("run_paused: run run-sid-1 is paused (budget)"),
                "Its run was paused and didn't go on.",
            ),
            (
                Some("prompt_delivery_refused"),
                Some("host refusal: writer_too_old"),
                "The program that runs it refused the run.",
            ),
            (
                Some("work_execution_reconciled_error_without_delivery"),
                None,
                "It ended with an error and delivered nothing.",
            ),
            (Some("a_new_code"), Some("a_new_code"), OTHER_FAILURE),
            (None, None, OTHER_FAILURE),
        ] {
            assert_eq!(app_failure(code, error), expected);
        }
    }

    #[test]
    fn a_long_text_is_cut_at_a_word() {
        // The worktree reason is the one that a notice keeps at its full length.
        let command = format!("worktree_prepare_failed: command `{}`", "word ".repeat(300));
        let text = app_failure(Some("worktree_prepare_failed"), Some(&command));
        assert!(text.chars().count() <= APP_FAILURE_MAX_CHARS);
        assert!(text.ends_with(" word…"), "{text}");
    }
}

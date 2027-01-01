//! Why a worker failed, in words: the detail in the notice to its head, and the
//! text the apps show for it.

use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use prefrontal_core::causes::{task, Cause, Causes};
use prefrontal_core::manager::provider_policy::{ProviderPolicyRefusal, PROVIDER_POLICY_REFUSAL};
use prefrontal_core::manager::runner_causes::RunnerCauses;
use prefrontal_core::manager::SPEND_CONTINUATION_MODEL_UNAVAILABLE;
use prefrontal_ground::cause_answer;
use prefrontal_ground::routing_target::ROUTING_MODULE_ID;

use crate::llm_runner_consumer::refusal_rule::SPENDING_PLACEMENT_CHANGED;
use crate::llm_runner_consumer::spend_limit::SPEND_LIMIT_DECLINED;
use crate::routing_cooldown::{
    no_route_cause, routing_refusal_summary, v1_select_refusal, ROUTING_LAUNCH_REFUSED,
};
use crate::task_lifecycle::work_recovery_items::notice_failure_detail;
use crate::worker_liveness::{parse_host_rate_limit_text, PROVIDER_QUOTA_EXHAUSTED};

/// What a person reads first about a failed worker, by the code its task ended
/// with. Every other code reads as [`OTHER_FAILURE`].
const FAILURE_SENTENCES: &[(&str, &str)] = &[
    (
        PROVIDER_POLICY_REFUSAL,
        "The model's provider refused the request under its usage rules.",
    ),
    (PROVIDER_QUOTA_EXHAUSTED, "Its account ran out of quota."),
    (
        "quota_model_move",
        "Its account ran out of quota, so the work went on with another model.",
    ),
    (ROUTING_LAUNCH_REFUSED, NO_MODEL),
    ("account_selection_final", NO_MODEL),
    (
        SPEND_CONTINUATION_MODEL_UNAVAILABLE,
        "It stopped at a spending limit, and its model can't be used any more. Its work so far is saved.",
    ),
    (
        SPEND_LIMIT_DECLINED,
        "You didn't allow what its next step costs, so it stopped.",
    ),
    (
        SPENDING_PLACEMENT_CHANGED,
        "Its spending approval no longer fits. Start it again to check the current cost.",
    ),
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
    (
        "runner_unavailable",
        "The program that runs it couldn't be reached.",
    ),
    (
        "runner_capability_missing",
        "The program that runs it can't do what it needs. Update CortexKit, then start it again.",
    ),
    ("run_paused", "Its run was paused and didn't go on."),
    (
        "prompt_delivery_refused",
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
const CHECKOUT_FAILED: &str = "Its copy of the project couldn't be prepared.";

pub(super) fn spending_placement_notice(id: &str) -> String {
    format!(
        r#"Its earlier spending approval no longer covers this work, so it stopped before the next step, and nothing more was spent. work(action="run", id="{id}") starts it again and checks the current cost."#
    )
}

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
        .map(|quota| rate_limited(&quota.provider, &quota.reset_window));
    NoticeReason {
        detail: quota.or_else(|| {
            last_error
                .map(|raw| notice_failure_detail(raw, route_key))
                .filter(|error| !error.is_empty() && error != terminal_reason)
        }),
        routing_blockers: String::new(),
    }
}

/// What the apps show for a failed worker: a plain sentence, then what is known
/// about the cause. The stored error text itself never gets there: it can name a
/// run, a session or an account anywhere in it, and it is written for the head.
pub fn app_failure(
    terminal_reason: Option<&str>,
    last_error: Option<&str>,
    progress_json: Option<&str>,
) -> String {
    let code = terminal_reason.unwrap_or_default();
    let sentence = failure_sentence(code);
    match known_cause(code, last_error, progress_json) {
        Some(cause) => format!("{sentence} {cause}"),
        None => sentence.to_owned(),
    }
}

pub fn app_failure_state(
    terminal_reason: Option<&str>,
    last_error: Option<&str>,
    progress_json: Option<&str>,
) -> (String, Option<Causes>) {
    let code = terminal_reason.unwrap_or_default();
    let own = cause_answer::for_answer([failure_cause(code, last_error, progress_json)]);
    let causes = own.map(|own| {
        let first = own.first().clone();
        if is_no_model_reason(code) {
            let routings = no_model_refusal(code, last_error)
                .and_then(|refusal| Causes::from_object(&refusal.detail.into()));
            Causes::pass_on(first, routings.as_ref(), ROUTING_MODULE_ID)
        } else if let Some(runner) = RunnerCauses::from_progress(progress_json) {
            Causes::pass_on(first, Some(&runner.causes), &runner.module)
        } else {
            own
        }
    });
    (
        app_failure(terminal_reason, last_error, progress_json),
        causes,
    )
}

fn no_model_refusal(code: &str, last_error: Option<&str>) -> Option<Refusal> {
    is_no_model_reason(code)
        .then(|| last_error.and_then(v1_select_refusal))
        .flatten()
}

fn is_no_model_reason(code: &str) -> bool {
    matches!(
        code,
        ROUTING_LAUNCH_REFUSED | "account_selection_final" | "no_route"
    )
}

fn failure_cause(code: &str, last_error: Option<&str>, progress_json: Option<&str>) -> Cause {
    match code {
        PROVIDER_POLICY_REFUSAL => {
            let refusal = ProviderPolicyRefusal::from_progress(progress_json);
            task::task_refused_by_provider(refusal.as_ref().and_then(|r| name(&r.provider)))
        }
        PROVIDER_QUOTA_EXHAUSTED => task::task_account_used_up(),
        "quota_model_move" => task::task_went_on_elsewhere(),
        ROUTING_LAUNCH_REFUSED | "account_selection_final" | "no_route" => {
            let refusal = no_model_refusal(code, last_error)
                .filter(|refusal| refusal.code == RefusalCode::NoRoute);
            match refusal
                .as_ref()
                .and_then(|r| r.detail.get("reason")?.as_str())
            {
                Some("all_inadequate" | "missing_capability" | "context_too_small") => {
                    task::no_model_fits()
                }
                Some("quota_or_cooldown" | "concurrency_full") => task::no_model_free(),
                Some("accounts_blocked") => task::no_account_usable(),
                Some("harness_unavailable") => task::no_program_fits(),
                _ => task::no_model_available(),
            }
        }
        SPENDING_PLACEMENT_CHANGED => task::task_cost_changed(),
        SPEND_LIMIT_DECLINED => task::task_cost_declined(),
        SPEND_CONTINUATION_MODEL_UNAVAILABLE => task::no_model_available(),
        "routing_launch_changed" => task::task_changed_at_start(),
        "session_error" => task::task_run_failed(),
        "initial_prompt_failed"
        | "initial_prompt_undeliverable"
        | "initial_prompt_undelivered"
        | "plan_baseline_unconfirmed" => task::task_never_started(),
        "follow_up_prompt_undelivered" => task::task_next_message_lost(),
        "zombie_start" => task::task_never_answered(),
        "runner_unavailable" => task::task_program_unreachable(),
        "runner_capability_missing" => task::task_program_too_old(),
        "run_paused" => task::task_stayed_paused(),
        "prompt_delivery_refused" => task::task_refused_by_program(),
        "worktree_prepare_failed" | "worktree_create_failed" => task::task_folder_failed(),
        "internal_doc_input_refused" => task::task_files_not_copied(),
        "host_interrupted" => task::task_stopped_from_outside(),
        "work_execution_reconciled_error_without_delivery" => task::task_ended_without_result(),
        _ => task::task_failed(),
    }
}

fn known_cause(
    code: &str,
    last_error: Option<&str>,
    progress_json: Option<&str>,
) -> Option<String> {
    match code {
        PROVIDER_POLICY_REFUSAL => {
            let refusal = ProviderPolicyRefusal::from_progress(progress_json)?;
            Some(format!(
                "provider {}: {}",
                name(&refusal.provider)?,
                name(&refusal.provider_code)?
            ))
        }
        PROVIDER_QUOTA_EXHAUSTED => {
            let quota = parse_host_rate_limit_text(last_error?)?;
            Some(rate_limited(name(&quota.provider)?, &quota.reset_window))
        }
        ROUTING_LAUNCH_REFUSED => no_route_cause(last_error?).map(str::to_owned),
        "session_error" => run_error_fields(last_error?),
        _ => None,
    }
}

/// The provider's code and the HTTP status that `describe_broca_run_error` put
/// in the error text, read from in front of the provider's own message.
fn run_error_fields(error: &str) -> Option<String> {
    let fields = error
        .split_once("the runner said: ")
        .map_or(error, |(fields, _)| fields);
    let value = |label: &str| {
        let (_, rest) = fields.split_once(label)?;
        name(rest.split([';', ')']).next()?.trim())
    };
    let code = value("provider code ").map(|code| format!("provider code {code}"));
    let status = value("HTTP ")
        .filter(|status| status.len() == 3 && status.bytes().all(|b| b.is_ascii_digit()))
        .map(|status| format!("HTTP {status}"));
    let known: Vec<_> = code.into_iter().chain(status).collect();
    (!known.is_empty()).then(|| known.join("; "))
}

/// A short name or code; anything longer or with other characters is no name.
fn name(text: &str) -> Option<&str> {
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '/');
    (!text.is_empty() && text.len() <= 64 && text.chars().all(plain)).then_some(text)
}

fn rate_limited(provider: &str, reset_window: &str) -> String {
    format!("provider {provider} was rate-limited; quota resets in {reset_window}")
}

fn failure_sentence(code: &str) -> &'static str {
    FAILURE_SENTENCES
        .iter()
        .find(|(known, _)| *known == code)
        .map_or(OTHER_FAILURE, |(_, sentence)| sentence)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn causes_baseline_task_failure_sentences() {
        let expected = [
            (
                "provider_policy_refusal",
                "The model's provider refused the request under its usage rules.",
            ),
            ("provider_quota_exhausted", "Its account ran out of quota."),
            (
                "quota_model_move",
                "Its account ran out of quota, so the work went on with another model.",
            ),
            ("routing_launch_refused", "No model was available for it."),
            ("account_selection_final", "No model was available for it."),
            (
                "spend_limit_declined",
                "You didn't allow what its next step costs, so it stopped.",
            ),
            (
                "spending_placement_changed",
                "Its spending approval no longer fits. Start it again to check the current cost.",
            ),
            ("spend_continuation_model_unavailable", "It stopped at a spending limit, and its model can't be used any more. Its work so far is saved."),
            ("no_route", "No model was available for it."),
            (
                "routing_launch_changed",
                "The launch was changed while its model was being chosen.",
            ),
            ("session_error", "Its model run ended with an error."),
            (
                "initial_prompt_failed",
                "It never started, because its first instructions didn't arrive.",
            ),
            (
                "initial_prompt_undeliverable",
                "It never started, because its first instructions didn't arrive.",
            ),
            (
                "initial_prompt_undelivered",
                "It never started, because its first instructions didn't arrive.",
            ),
            (
                "plan_baseline_unconfirmed",
                "It never started, because its first instructions didn't arrive.",
            ),
            (
                "follow_up_prompt_undelivered",
                "It didn't go on, because its next instructions didn't arrive.",
            ),
            ("zombie_start", "It started but never answered."),
            (
                "runner_unavailable",
                "The program that runs it couldn't be reached.",
            ),
            (
                "runner_capability_missing",
                "The program that runs it can't do what it needs. Update CortexKit, then start it again.",
            ),
            ("run_paused", "Its run was paused and didn't go on."),
            (
                "prompt_delivery_refused",
                "The program that runs it refused the run.",
            ),
            (
                "worktree_prepare_failed",
                "Its copy of the project couldn't be prepared.",
            ),
            (
                "worktree_create_failed",
                "Its copy of the project couldn't be prepared.",
            ),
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
        assert_eq!(FAILURE_SENTENCES.len(), expected.len());
        for (code, text) in expected {
            assert_eq!(app_failure(Some(code), None, None), text, "{code}");
        }
        assert_eq!(
            app_failure(Some("future_code"), None, None),
            "It ended with an error."
        );
    }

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
    fn causes_cover_every_task_failure_sentence_and_unknown_reason() {
        let expected = [
            ("provider_policy_refusal", "task_refused_by_provider"),
            ("provider_quota_exhausted", "task_account_used_up"),
            ("quota_model_move", "task_went_on_elsewhere"),
            ("routing_launch_refused", "no_model_available"),
            ("account_selection_final", "no_model_available"),
            ("spend_continuation_model_unavailable", "no_model_available"),
            ("spend_limit_declined", "task_cost_declined"),
            ("spending_placement_changed", "task_cost_changed"),
            ("no_route", "no_model_available"),
            ("routing_launch_changed", "task_changed_at_start"),
            ("session_error", "task_run_failed"),
            ("initial_prompt_failed", "task_never_started"),
            ("initial_prompt_undeliverable", "task_never_started"),
            ("initial_prompt_undelivered", "task_never_started"),
            ("plan_baseline_unconfirmed", "task_never_started"),
            ("follow_up_prompt_undelivered", "task_next_message_lost"),
            ("zombie_start", "task_never_answered"),
            ("runner_unavailable", "task_program_unreachable"),
            ("runner_capability_missing", "task_program_too_old"),
            ("run_paused", "task_stayed_paused"),
            ("prompt_delivery_refused", "task_refused_by_program"),
            ("worktree_prepare_failed", "task_folder_failed"),
            ("worktree_create_failed", "task_folder_failed"),
            ("internal_doc_input_refused", "task_files_not_copied"),
            ("host_interrupted", "task_stopped_from_outside"),
            (
                "work_execution_reconciled_error_without_delivery",
                "task_ended_without_result",
            ),
        ];
        assert_eq!(expected.len(), FAILURE_SENTENCES.len());
        for (code, cause) in expected.into_iter().chain([("future_code", "task_failed")]) {
            let (_, causes) = app_failure_state(Some(code), None, None);
            assert_eq!(causes.unwrap().first().code, cause, "{code}");
        }
    }

    #[test]
    fn causes_use_routing_refusal_reasons_not_messages() {
        for (reason, cause) in [
            ("all_inadequate", "no_model_fits"),
            ("missing_capability", "no_model_fits"),
            ("context_too_small", "no_model_fits"),
            ("quota_or_cooldown", "no_model_free"),
            ("concurrency_full", "no_model_free"),
            ("accounts_blocked", "no_account_usable"),
            ("harness_unavailable", "no_program_fits"),
            ("no_available_model", "no_model_available"),
            ("future_reason", "no_model_available"),
        ] {
            let refusal = serde_json::from_value(serde_json::json!({
                "code":"no_route", "message":"The words can change.", "detail":{"reason":reason},
            }))
            .unwrap();
            let stored = crate::routing_cooldown::v1_select_refusal_error(&refusal);
            let (_, causes) = app_failure_state(Some(ROUTING_LAUNCH_REFUSED), Some(&stored), None);
            assert_eq!(causes.unwrap().first().code, cause, "{reason}");
        }
    }

    /// Recorded from Routing's own handler, with Settings simulated.
    #[test]
    fn a_projects_provider_list_is_named_as_the_cause() {
        for (recorded, sentence, code) in [
            (
                include_str!("../../../../test-vectors/route-project-providers-v1/select-blocked.json"),
                "No model was available for it. This project's settings don't allow the model providers that could do this work.",
                "project_provider_not_allowed",
            ),
            (
                include_str!("../../../../test-vectors/route-project-providers-v1/select-unusable.json"),
                "No model was available for it. This project's list of allowed model providers can't be used as it is written, so no model can be chosen for its work.",
                "project_provider_rule_unusable",
            ),
        ] {
            let pair: serde_json::Value = serde_json::from_str(recorded).unwrap();
            let refusal = serde_json::from_value(pair["refusal"].clone()).unwrap();
            let stored = crate::routing_cooldown::v1_select_refusal_error(&refusal);
            let (text, causes) =
                app_failure_state(Some(ROUTING_LAUNCH_REFUSED), Some(&stored), None);
            assert_eq!(text, sentence);
            let causes = causes.unwrap().into_vec();
            assert_eq!(causes[0].code, "no_model_available");
            assert_eq!(causes[0].module, None);
            assert_eq!(causes[1].code, code);
            assert_eq!(causes[1].module.as_deref(), Some("striatum"));
            assert_eq!(causes.len(), 2);
        }
    }

    #[test]
    fn an_apps_text_names_the_known_cause_and_never_an_id() {
        let policy = r#"{"providerPolicyRefusal":{"provider":"openai","providerCode":"cyber_policy","refusedAt":1}}"#;
        for (code, error, progress, expected) in [
            (
                "provider_policy_refusal",
                "provider_policy_refusal: provider openai: cyber_policy in run run-sid-secret (HTTP 400); refused",
                Some(policy),
                "The model's provider refused the request under its usage rules. provider openai: cyber_policy",
            ),
            (
                "provider_policy_refusal",
                "provider_policy_refusal: provider openai: cyber_policy in run run-sid-secret",
                None,
                "The model's provider refused the request under its usage rules.",
            ),
            (
                "session_error",
                "broca run run-sid-secret ended in error: class transient; provider code server_error; HTTP 500; the runner said: ask for help with request req_secret, HTTP 429",
                None,
                "Its model run ended with an error. provider code server_error; HTTP 500",
            ),
            (
                "session_error",
                "session ses_secret disappeared before auto-resume",
                None,
                "Its model run ended with an error.",
            ),
            (
                "provider_quota_exhausted",
                "the pinned model openai/large ran out of quota (account acct_secret)",
                None,
                "Its account ran out of quota.",
            ),
            (
                "run_paused",
                "run_paused: run run-sid-secret is paused (budget)",
                None,
                "Its run was paused and didn't go on.",
            ),
            ("a_new_code", "worker bg_secret broke", None, OTHER_FAILURE),
        ] {
            let shown = app_failure(Some(code), Some(error), progress);
            assert_eq!(shown, expected);
            assert!(!shown.contains("secret"), "{shown}");
            // The head's own text keeps the evidence.
            assert_eq!(
                notice_reason(code, Some(error), None)
                    .detail
                    .is_some_and(|detail| detail.contains("secret")),
                error.contains("secret")
            );
        }
        assert_eq!(app_failure(None, None, None), OTHER_FAILURE);
    }
}

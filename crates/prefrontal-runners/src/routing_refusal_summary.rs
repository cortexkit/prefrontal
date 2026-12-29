use std::collections::{HashMap, HashSet};

use cortexkit_role_routing::errors::{Refusal, RefusalCode};
use prefrontal_core::manager::provider_policy::ProviderPolicyRefusal;
use serde_json::Value;

use super::v1_select_refusal;

pub const ROUTING_LAUNCH_REFUSED: &str = "routing_launch_refused";
pub const PROVIDER_POLICY_REFUSAL_NO_ROUTE: &str = "provider_policy_refusal_no_route";
pub const ROUTING_REFUSAL_STORAGE_NOTICE: &str =
    "Routing's full answer is kept on this work item's failed run.";
const POLICY_REMEDY: &str =
    "Lower iq, reword the brief, or rerun with retry_refused_provider=true and a replacement prompt.";

pub fn stored_routing_refusal_summary(evidence: &str) -> String {
    format!(
        "{}\n{ROUTING_REFUSAL_STORAGE_NOTICE}",
        routing_refusal_summary(evidence)
    )
}

pub fn routing_refusal_summary(evidence: &str) -> String {
    let Some(refusal) = v1_select_refusal(evidence) else {
        return field(evidence, 240);
    };
    let cause = if refusal.code != RefusalCode::NoRoute {
        field(&refusal.message, 180)
    } else if let Some(reason) = refusal.detail.get("reason").and_then(Value::as_str) {
        match (project_providers_sentence(&refusal), no_route_sentence(reason)) {
            (Some(rule), _) => format!(
                "{rule} The list is delegated_providers in .cortexkit/striatum.jsonc; the person can change it in the project's settings."
            ),
            (None, Some(sentence)) => sentence.to_owned(),
            (None, None) => format!("Routing found no model ({}).", field(reason, 48)),
        }
    } else {
        "Routing found no model.".to_owned()
    };
    let undecided = undecided_paid_plans(&refusal);
    format!(
        "{}: {cause}{}{}{}",
        field(refusal.code.as_str(), 48),
        paid_choice_line(&undecided),
        render_blockers(
            blocking_routes(&refusal).filter(|blocker| !waits_for_paid_choice(
                blocker.reason,
                blocker.provider,
                &undecided
            ))
        ),
        retry_advice(&refusal)
    )
}

/// The project's own list of allowed providers left no model. This doesn't end by itself.
fn project_providers_sentence(refusal: &Refusal) -> Option<&'static str> {
    if refusal.detail.get("reason").and_then(Value::as_str)
        != Some(crate::routing_wait::PROJECT_SETTINGS)
    {
        return None;
    }
    let unusable = array(refusal.detail.get("causes"))
        .iter()
        .any(|cause| cause["code"] == "project_provider_rule_unusable");
    project_provider_cause_sentence(if unusable {
        "project_provider_rule_unusable"
    } else {
        "project_provider_not_allowed"
    })
}

pub(super) fn project_provider_cause_sentence(code: &str) -> Option<&'static str> {
    Some(match code {
        "project_provider_rule_unusable" => "This project's list of allowed model providers can't be used as it is written, so no model can be chosen for its work.",
        "project_provider_not_allowed" => "This project's settings don't allow the model providers that could do this work.",
        _ => return None,
    })
}

/// Why Routing found no model, when it gave one of the known reasons.
pub fn no_route_cause(evidence: &str) -> Option<&'static str> {
    let refusal =
        v1_select_refusal(evidence).filter(|refusal| refusal.code == RefusalCode::NoRoute)?;
    project_providers_sentence(&refusal)
        .or_else(|| no_route_sentence(refusal.detail.get("reason")?.as_str()?))
}

fn no_route_sentence(reason: &str) -> Option<&'static str> {
    Some(match reason {
        "all_inadequate" => "No model meets the requested iq and eq.",
        "no_available_model" => "No model is available for this work.",
        "harness_unavailable" => "No runner and harness can host this kind of work.",
        "missing_capability" => "No model has the capabilities this work needs.",
        "context_too_small" => "No model has a large enough context window for this work.",
        "quota_or_cooldown" => {
            "Every model that meets the request is out of quota or cooling down."
        }
        "concurrency_full" => "Every model that meets the request is at its concurrency limit.",
        "accounts_blocked" => "Every account for a model that meets the request is blocked.",
        _ => return None,
    })
}

pub fn launch_wait_sentence(reason: &str, plans: &[&str]) -> String {
    use crate::routing_wait::{
        CATALOG_WITHDRAWN, PAID_CHOICE, PROJECT_SETTINGS, ROUTING_NOT_READY, ROUTING_OUTAGE,
    };

    if let Some(sentence) = no_route_sentence(reason) {
        return sentence.into();
    }
    if reason == PAID_CHOICE {
        if let Some(sentence) = paid_choice_sentence(plans) {
            return sentence;
        }
    }
    match reason {
        PAID_CHOICE => "Only a pay-per-use key could do this job, but the person hasn't decided about it yet. They can allow it in the AI Model Routing settings.",
        CATALOG_WITHDRAWN => "The list of models was withdrawn, so no model can be chosen until a new list arrives.",
        ROUTING_NOT_READY => "AI Model Routing is still starting.",
        PROJECT_SETTINGS => "The project's routing settings can't be used, so no model can be chosen.",
        ROUTING_OUTAGE => "AI Model Routing doesn't answer.",
        "account_pool_reserve_limited" => "What is left on every account is kept for the person's own chats.",
        "account_pool_exhausted" => "Every account of the model is used up or blocked.",
        "account_selection_unavailable" => "AI Model Routing couldn't choose an account.",
        "selection_unavailable" => "AI Model Routing couldn't choose a model.",
        "account_limit_exhausted" => "The model's account reached its usage limit.",
        "account_selection_refused" => "No account of the model may be used right now.",
        _ => return format!("No model can be used right now ({}).", field(reason, 48)),
    }
    .into()
}

pub fn launch_wait_paid_plans(evidence: &str) -> Vec<String> {
    v1_select_refusal(evidence).map_or_else(Vec::new, |refusal| {
        undecided_paid_plans(&refusal)
            .into_iter()
            .map(str::to_owned)
            .collect()
    })
}

/// The pay-per-use plans that could do the job, while the person hasn't said yet
/// whether they may be used without naming a model.
pub(super) fn undecided_paid_plans(refusal: &Refusal) -> Vec<&str> {
    array(
        refusal
            .detail
            .get("paid_choice")
            .and_then(|choice| choice.get("plans")),
    )
    .iter()
    .filter_map(Value::as_str)
    .collect()
}

/// Routing lists the models of an undecided plan as left out by a setting. The
/// sentence about the plan says why, and what changes it.
pub(super) fn waits_for_paid_choice(reason: &str, provider: &str, undecided: &[&str]) -> bool {
    reason == "excluded_by_operator" && undecided.contains(&provider)
}

pub(super) fn paid_choice_sentence(undecided: &[&str]) -> Option<String> {
    (!undecided.is_empty()).then(|| {
        format!(
            "A pay-per-use key could do this job ({}), but the person hasn't decided about it yet. They can allow it in the AI Model Routing settings.",
            field(&undecided.join(", "), 80)
        )
    })
}

fn paid_choice_line(undecided: &[&str]) -> String {
    paid_choice_sentence(undecided).map_or_else(String::new, |sentence| format!("\n{sentence}"))
}

/// What the caller can do when a suitable model is only out of quota or busy.
/// A reserved model isn't offered as a pin: its quota is kept for the person.
fn retry_advice(refusal: &Refusal) -> String {
    if refusal.code != RefusalCode::NoRoute {
        return String::new();
    }
    let mut waiting = blocking_routes(refusal)
        .filter(|blocker| blocker_rank(blocker.reason) == 0)
        .peekable();
    if waiting.peek().is_none() {
        return String::new();
    }
    // The refusal's own `reset_at_ms` only says when to ask again. A blocked
    // route's time is the one at which its account really has room.
    let again = waiting
        .filter_map(|blocker| blocker.reset_at_ms)
        .min()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map_or_else(
            || "later, when quota is back".to_owned(),
            |at| {
                format!(
                    "after {}",
                    at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
                )
            },
        );
    format!("\nLaunch it again {again}, or lower iq now.")
}

pub fn policy_routing_refusal_summary(
    evidence: &str,
    refusals: &[ProviderPolicyRefusal],
    demand: &str,
) -> String {
    let refusal = v1_select_refusal(evidence);
    let blockers = refusal.as_ref().into_iter().flat_map(blocking_routes);
    let mut cause = match refusals {
        [refusal] => {
            let provider = if refusal.provider == "openai" {
                "OpenAI".into()
            } else {
                field(&refusal.provider, 32)
            };
            let excluded = blockers.clone().find(|blocker| {
                blocker.reason == "excluded" && blocker.provider == refusal.provider
            });
            match excluded {
                Some(blocker) => format!("{provider} refused this brief before, so {} is left out, and no other model meets {demand}.", field(blocker.route, 80)),
                None => format!("{provider} refused this brief before, so its models are left out, and no other model meets {demand}."),
            }
        }
        _ => {
            let providers = refusals
                .iter()
                .map(|refusal| refusal.provider.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            format!("Providers that refused this brief before are left out ({}), and no other model meets {demand}.", field(&providers, 80))
        }
    };
    let other_blockers = blockers.filter(|blocker| {
        blocker.reason != "excluded"
            || !refusals
                .iter()
                .any(|refusal| blocker.provider == refusal.provider)
    });
    cause.push_str(&render_blockers(other_blockers));
    cause.push('\n');
    cause.push_str(POLICY_REMEDY);
    cause
}

fn array(value: Option<&Value>) -> &[Value] {
    value.and_then(Value::as_array).map_or(&[], Vec::as_slice)
}

fn route_key(entry: &Value) -> Option<&str> {
    entry["route"]
        .as_str()
        .or_else(|| entry["routeKey"].as_str())
}

struct Blocker<'a> {
    reason: &'a str,
    route: &'a str,
    provider: &'a str,
    model: &'a str,
    display_name: Option<&'a str>,
    reset_at_ms: Option<i64>,
}

fn blocking_routes(refusal: &Refusal) -> impl Iterator<Item = Blocker<'_>> + Clone {
    array(refusal.detail.get("blockingCauses"))
        .iter()
        .filter_map(|cause| {
            let reason = cause["reason"].as_str().unwrap_or("unknown");
            (!matches!(
                reason,
                "decommissioned"
                    | "unscored_awaiting_placement"
                    | "deprecated_upstream"
                    | "not_chat_model"
            ) && !reason.starts_with("not_chat_model:"))
            .then_some((cause, reason))
        })
        .flat_map(|(cause, reason)| {
            // Only blockingCauses attests that a route would meet the demand.
            // The rejected list and a group's routes can include weaker models.
            std::iter::once(cause)
                .chain(array(cause.get("adequateRoutes")))
                .filter_map(move |entry| {
                    let route = route_key(entry)?;
                    let (provider, model) = route.split_once('/')?;
                    Some(Blocker {
                        reason,
                        route,
                        provider,
                        model,
                        display_name: entry["displayName"]
                            .as_str()
                            .filter(|name| !name.trim().is_empty()),
                        reset_at_ms: crate::routing_wait::routing_timestamp_ms(&entry["resetAtMs"]),
                    })
                })
        })
}

fn reason_label(reason: &str) -> &str {
    match reason {
        // Built-in rules leave models out as well, so nobody need have
        // switched anything off.
        "excluded_by_operator" => "Meet it, but are used only when named (routing settings)",
        "subscription_reserve" => "Held for the subscription reserve",
        "excluded" => "Left out for this request",
        "quota_exhausted" => "Out of quota",
        "cooldown_active" => "Cooling down after errors",
        "backoff_active" => "Waiting before another attempt",
        "concurrency_full" => "At their concurrency limit",
        "credential_unentitled" => "No sign-in with access",
        "credential_billing_exhausted" => "Out of credit",
        "no_eligible_account" => "No account may use them",
        "not_available" => "Not available right now",
        other => other,
    }
}

/// Which blocked models to name first when not all fit. One that only waits for
/// quota or a free slot tells the reader that the same request works later. One
/// that a setting leaves out changes nothing for them.
fn blocker_rank(reason: &str) -> u8 {
    match reason {
        "subscription_reserve"
        | "quota_exhausted"
        | "cooldown_active"
        | "backoff_active"
        | "concurrency_full" => 0,
        "excluded_by_operator" => 2,
        _ => 1,
    }
}

fn render_blockers<'a>(blockers: impl Iterator<Item = Blocker<'a>>) -> String {
    const MAX_MODELS: usize = 4;
    const MAX_BLOCKER_BYTES: usize = 320;
    let mut blockers: Vec<_> = blockers.collect();
    blockers.sort_by_key(|blocker| blocker_rank(blocker.reason));
    // One model per reason comes first, so that every cause is named before a
    // second model of any cause takes a place.
    let mut seen = HashSet::new();
    let (first, rest): (Vec<_>, Vec<_>) = blockers
        .into_iter()
        .partition(|blocker| seen.insert(blocker.reason));
    let blockers = first.into_iter().chain(rest);
    let mut names = HashMap::new();
    let mut reasons = Vec::<(&str, Vec<(&str, HashSet<&str>)>)>::new();
    for blocker in blockers {
        if names.len() >= MAX_MODELS && !names.contains_key(blocker.model) {
            continue;
        }
        let name = names.entry(blocker.model).or_insert(None);
        *name = name.or(blocker.display_name);
        let reason = find_or_append(&mut reasons, blocker.reason);
        find_or_append(reason, blocker.model).insert(blocker.route);
    }
    let mut text = String::new();
    for (reason, models) in reasons {
        let mut line = format!("\n{}: ", field(reason_label(reason), 64));
        let mut counted = false;
        for (index, (model, routes)) in models.into_iter().enumerate() {
            if index != 0 {
                line.push_str(", ");
            }
            line.push_str(&field(names[model].unwrap_or(model), 40));
            if routes.len() > 1 {
                let unit = if counted { "" } else { " routes" };
                line.push_str(&format!(" ({}{unit})", routes.len()));
                counted = true;
            }
        }
        if text.len() + line.len() + 1 <= MAX_BLOCKER_BYTES {
            text.push_str(&line);
            text.push('.');
        }
    }
    text
}

fn find_or_append<'a, 'key, T: Default>(
    entries: &'a mut Vec<(&'key str, T)>,
    key: &'key str,
) -> &'a mut T {
    let index = entries
        .iter()
        .position(|(existing, _)| *existing == key)
        .unwrap_or_else(|| {
            entries.push((key, T::default()));
            entries.len() - 1
        });
    &mut entries[index].1
}

fn field(text: &str, max_bytes: usize) -> String {
    let clipped = text.len() > max_bytes;
    let text = if clipped {
        &text[..text.floor_char_boundary(max_bytes - '…'.len_utf8())]
    } else {
        text
    };
    let mut single_line: String = text
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    if clipped {
        single_line.push('…');
    }
    single_line
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing_cooldown::v1_select_refusal_error;
    use cortexkit_role_routing::errors::NoRouteReason;
    use serde_json::json;

    #[test]
    fn a_model_that_only_lacks_quota_is_named_before_switched_off_ones() {
        let mut refusal = Refusal::no_route(NoRouteReason::AllInadequate, None);
        refusal.detail.insert(
            "blockingCauses".into(),
            json!([
                {"reason":"excluded_by_operator", "adequateRoutes":[
                    {"routeKey":"test/off-1"}, {"routeKey":"test/off-2"},
                    {"routeKey":"test/off-3"}, {"routeKey":"test/off-4"},
                ]},
                {"reason":"subscription_reserve", "adequateRoutes":[{"routeKey":"test/waiting"}]},
            ]),
        );
        let text = routing_refusal_summary(&v1_select_refusal_error(&refusal));
        assert_eq!(
            text,
            "no_route: No model meets the requested iq and eq.\n\
             Held for the subscription reserve: waiting.\n\
             Meet it, but are used only when named (routing settings): off-1, off-2, off-3.\n\
             Launch it again later, when quota is back, or lower iq now."
        );
    }

    #[test]
    fn striatums_recorded_refusal_names_the_undecided_key() {
        let refusal: Refusal = serde_json::from_str(include_str!(
            "../../../test-vectors/route-paid-choice-v1/refused-job.json"
        ))
        .unwrap();
        let summary = routing_refusal_summary(&v1_select_refusal_error(&refusal));
        assert!(
            summary.contains("\nA pay-per-use key could do this job (example-ai), but the person hasn't decided about it yet."),
            "{summary}"
        );
        assert!(!summary.contains("nova"), "{summary}");
    }

    #[test]
    fn an_undecided_pay_per_use_key_is_named_instead_of_its_left_out_models() {
        let mut refusal = Refusal::no_route(NoRouteReason::AllInadequate, None);
        refusal
            .detail
            .insert("paid_choice".into(), json!({"plans": ["example-ai"]}));
        refusal.detail.insert(
            "blockingCauses".into(),
            json!([{"reason":"excluded_by_operator", "count":2, "adequateRoutes":[
                {"routeKey":"example-ai/large"}, {"routeKey":"other/free-model"},
            ]}]),
        );
        let error = v1_select_refusal_error(&refusal);
        assert_eq!(
            routing_refusal_summary(&error),
            "no_route: No model meets the requested iq and eq.\n\
             A pay-per-use key could do this job (example-ai), but the person hasn't decided about it yet. They can allow it in the AI Model Routing settings.\n\
             Meet it, but are used only when named (routing settings): free-model."
        );
        assert_eq!(
            crate::routing_cooldown::readable_select_error(&error),
            "no model route was available (A pay-per-use key could do this job (example-ai), but the person hasn't decided about it yet. They can allow it in the AI Model Routing settings; other/free-model: used only when named (routing settings))"
        );
    }

    #[test]
    fn every_cause_is_named_before_a_second_model_of_one() {
        let mut refusal = Refusal::no_route(NoRouteReason::AllInadequate, Some(1_799_000_000_000));
        refusal.detail.insert(
            "blockingCauses".into(),
            json!([
                {"reason":"excluded_by_operator", "adequateRoutes":[
                    {"routeKey":"test/off-1"}, {"routeKey":"test/off-2"}, {"routeKey":"test/off-3"},
                ]},
                {"reason":"quota_exhausted", "adequateRoutes":[
                    {"routeKey":"test/empty-1", "resetAtMs":1_800_100_000_000_i64},
                    {"routeKey":"test/empty-2", "resetAtMs":1_800_000_000_000_i64},
                    {"routeKey":"test/empty-3"},
                ]},
                {"reason":"credential_unentitled", "adequateRoutes":[{"routeKey":"test/no-access"}]},
            ]),
        );
        let text = routing_refusal_summary(&v1_select_refusal_error(&refusal));
        assert_eq!(
            text,
            "no_route: No model meets the requested iq and eq.\n\
             Out of quota: empty-1, empty-2.\n\
             No sign-in with access: no-access.\n\
             Meet it, but are used only when named (routing settings): off-1.\n\
             Launch it again after 2027-01-15T08:00:00Z, or lower iq now."
        );
    }

    /// Recorded from Routing's own handler, times with a decimal point included.
    #[test]
    fn recorded_refusals_say_when_the_model_has_room_again() {
        const RESERVED: &str = "\nHeld for the subscription reserve: model-c.";
        for (recorded, expected) in [
            (
                include_str!("../../../test-vectors/route-refusal-reset-v1/reserve-known-reset.json"),
                &[RESERVED, "\nLaunch it again after 2027-01-15T08:30:00Z, or lower iq now."][..],
            ),
            (
                include_str!("../../../test-vectors/route-refusal-reset-v1/earliest-account-cannot-serve.json"),
                &[RESERVED, "\nLaunch it again after 2027-01-15T08:40:00Z, or lower iq now."][..],
            ),
            (
                include_str!("../../../test-vectors/route-refusal-reset-v1/reserve-unknown-reset.json"),
                &[RESERVED, "\nLaunch it again later, when quota is back, or lower iq now."][..],
            ),
            (
                include_str!("../../../test-vectors/route-refusal-reset-v1/short-pause-all-inadequate.json"),
                &["\nNot available right now: model-c."][..],
            ),
            (
                include_str!("../../../test-vectors/route-refusal-reset-v1/short-pause-only.json"),
                &[][..],
            ),
            (
                include_str!("../../../test-vectors/route-refusal-reset-v1/switched-off-no-time.json"),
                &[
                    "\nNot available right now: model-a",
                    "\nMeet it, but are used only when named (routing settings): model-c.",
                ][..],
            ),
        ] {
            let refusal: Refusal = serde_json::from_str(recorded).unwrap();
            let text = routing_refusal_summary(&v1_select_refusal_error(&refusal));
            for part in expected {
                assert!(text.contains(part), "missing {part:?} in {text}");
            }
            assert_eq!(
                text.contains("Launch it again"),
                expected.iter().any(|part| part.contains("Launch it again")),
                "{text}"
            );
        }
    }

    /// Recorded from Routing's own handler, with Settings simulated.
    #[test]
    fn a_projects_provider_list_holds_work_only_while_it_cannot_be_read() {
        use crate::routing_wait::{mason_selection_wait, RoutingWait, PROJECT_SETTINGS};
        const NOW: i64 = 1_800_000_000_000;
        let refused = |recorded: &str| {
            let pair: Value = serde_json::from_str(recorded).unwrap();
            let refusal: Refusal = serde_json::from_value(pair["refusal"].clone()).unwrap();
            v1_select_refusal_error(&refusal)
        };
        for recorded in [
            include_str!("../../../test-vectors/route-project-providers-v1/select-waiting.json"),
            include_str!("../../../test-vectors/route-project-providers-v1/panel-waiting.json"),
        ] {
            let error = refused(recorded);
            for wait in [
                mason_selection_wait(&error, NOW, 0),
                RoutingWait::select_after(&error, NOW, NOW + 1_800_000, 0),
                RoutingWait::select_for_review(&error, NOW, None),
            ] {
                assert_eq!(wait.unwrap().reason, PROJECT_SETTINGS, "{recorded}");
            }
        }
        for (recorded, words) in [
            (
                include_str!(
                    "../../../test-vectors/route-project-providers-v1/select-blocked.json"
                ),
                "no_route: This project's settings don't allow the model providers",
            ),
            (
                include_str!(
                    "../../../test-vectors/route-project-providers-v1/select-unusable.json"
                ),
                "no_route: This project's list of allowed model providers can't be used",
            ),
            (
                include_str!(
                    "../../../test-vectors/route-project-providers-v1/chair-pin-blocked.json"
                ),
                "pin_unavailable: The project's delegated_providers",
            ),
        ] {
            let error = refused(recorded);
            assert!(mason_selection_wait(&error, NOW, 0).is_none(), "{recorded}");
            assert!(RoutingWait::select_after(&error, NOW, NOW + 1_800_000, 0).is_none());
            assert!(RoutingWait::select_for_review(&error, NOW, None).is_none());
            let text = routing_refusal_summary(&error);
            assert!(text.starts_with(words), "{text}");
        }
    }

    #[test]
    fn a_policy_refusal_names_the_reserve_and_offers_no_pin() {
        let mut refusal = Refusal::no_route(NoRouteReason::AllInadequate, None);
        refusal.detail.insert(
            "blockingCauses".into(),
            json!([
                {"reason":"subscription_reserve", "adequateRoutes":[
                    {"routeKey":"anthropic/claude-opus-5-5"}, {"routeKey":"openai/gpt-6.2-sol"}
                ]},
                {"reason":"excluded_by_operator", "route":"anthropic/claude-opus-5-5"}
            ]),
        );
        let message = policy_routing_refusal_summary(
            &v1_select_refusal_error(&refusal),
            &[ProviderPolicyRefusal {
                provider: "openai".into(),
                provider_code: "content_filter".into(),
                refused_at: 1,
            }],
            "iq 85",
        );
        assert!(
            message.contains("Held for the subscription reserve:"),
            "{message}"
        );
        assert_eq!(message.lines().last(), Some(POLICY_REMEDY));
    }
}

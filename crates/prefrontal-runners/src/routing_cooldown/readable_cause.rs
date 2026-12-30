//! Routing's refusals as the short causes an agent reads in a sidekick answer.

use super::refusal_summary::{paid_choice_sentence, undecided_paid_plans, waits_for_paid_choice};
use super::*;

/// A selection error as one short line for a result an agent reads. Routing's
/// own message for `no_route` names every route it set aside, which can run to
/// tens of thousands of tokens; this keeps the routes that would have met the
/// demand, with why each was blocked and until when, and counts the rest by
/// reason. Other errors keep their code and the start of their message.
pub fn readable_select_error(error: &str) -> String {
    const MESSAGE_CHARS: usize = 300;
    match v1_select_refusal(error) {
        Some(refusal) if refusal.code == RefusalCode::NoRoute => {
            let lines = no_route_lines(&refusal);
            if lines.is_empty() {
                "no model route was available".to_owned()
            } else {
                format!("no model route was available ({})", lines.join("; "))
            }
        }
        Some(refusal) => {
            let message: String = refusal.message.chars().take(MESSAGE_CHARS).collect();
            let cut = if message.len() < refusal.message.len() {
                "…"
            } else {
                ""
            };
            format!(
                "routing refused ({}): {message}{cut}",
                refusal.code.as_str()
            )
        }
        None => {
            let message: String = error.chars().take(MESSAGE_CHARS).collect();
            let cut = if message.len() < error.len() {
                "…"
            } else {
                ""
            };
            format!("{message}{cut}")
        }
    }
}

/// The blocked routes that would have met the demand, one line each, then a
/// count of the other blocked routes by reason.
fn no_route_lines(refusal: &Refusal) -> Vec<String> {
    // Here Routing's message is one sentence that names the setting, not a list of routes.
    if refusal.detail.get("reason").and_then(Value::as_str) == Some("project_settings") {
        return vec![format!(
            "{} This doesn't clear by waiting",
            refusal.message.chars().take(300).collect::<String>()
        )];
    }
    if refusal
        .detail_as::<NoRouteDetail>()
        .is_some_and(|detail| detail.reason == NoRouteReason::HarnessUnavailable)
    {
        // Routing lists, per runner and harness, the needs it doesn't declare.
        let missing = refusal
            .detail
            .get("missing")
            .and_then(Value::as_object)
            .map(|missing| {
                missing
                    .iter()
                    .map(|(host, needs)| {
                        let needs = needs
                            .as_array()
                            .map(|needs| {
                                needs
                                    .iter()
                                    .filter_map(Value::as_str)
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            })
                            .unwrap_or_default();
                        format!("{host} lacks {needs}")
                    })
                    .collect::<Vec<_>>()
                    .join("; ")
            })
            .filter(|missing| !missing.is_empty());
        return vec![match missing {
            Some(missing) => format!(
                "No runner and harness can host this kind of work: {missing}. This doesn't clear by waiting."
            ),
            None => "No runner and harness can host this kind of work. This doesn't clear by waiting.".into(),
        }];
    }
    let undecided = undecided_paid_plans(refusal);
    let mut lines: Vec<String> = paid_choice_sentence(&undecided)
        .map(|sentence| sentence.trim_end_matches('.').to_owned())
        .into_iter()
        .collect();
    let mut others = std::collections::BTreeMap::<String, usize>::new();
    // Routes that would meet the demand, with the time each may clear. Only a
    // few are named; when routing settings switch off hundreds, naming each
    // buries the one line that says when a retry can work.
    let mut adequate_routes = Vec::<(Option<i64>, String, String)>::new();
    if let Some(groups) = refusal
        .detail
        .get("blockingCauses")
        .and_then(Value::as_array)
    {
        for group in groups {
            let reason = group
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let adequate = group.get("adequateRoutes").and_then(Value::as_array);
            for route in adequate.into_iter().flatten() {
                let Some(key) = route.get("routeKey").and_then(Value::as_str) else {
                    continue;
                };
                let provider = key.split_once('/').map_or(key, |(provider, _)| provider);
                if waits_for_paid_choice(reason, provider, &undecided) {
                    continue;
                }
                let reset = route
                    .get("resetAtMs")
                    .and_then(Value::as_f64)
                    .map(|ms| ms as i64);
                adequate_routes.push((reset, key.to_owned(), blocking_cause_label(reason)));
            }
            let count = group.get("count").and_then(Value::as_u64).unwrap_or(0) as usize;
            let rest = count.saturating_sub(adequate.map_or(0, Vec::len));
            if rest > 0 {
                *others.entry(blocking_cause_label(reason)).or_default() += rest;
            }
        }
    } else if let Some(rejected) = refusal.detail.get("rejected").and_then(Value::as_array) {
        // Older routers do not identify adequate blocked routes. Count their
        // rejections rather than guessing which models would meet the demand.
        for route in rejected {
            let reason = route
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            *others.entry(blocking_cause_label(reason)).or_default() += 1;
        }
    }
    // Routes that clear by waiting come first, soonest first.
    adequate_routes.sort_by(|a, b| (a.0.is_none(), a.0, &a.1).cmp(&(b.0.is_none(), b.0, &b.1)));
    let mut unnamed = std::collections::BTreeMap::<String, usize>::new();
    for (index, (reset, key, label)) in adequate_routes.into_iter().enumerate() {
        if index >= NAMED_ADEQUATE_ROUTES {
            *unnamed.entry(label).or_default() += 1;
            continue;
        }
        let mut line = format!("{key}: {label}");
        if let Some(until) = reset.and_then(chrono::DateTime::from_timestamp_millis) {
            line.push_str(&format!(
                ", next check {}",
                until.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
            ));
        }
        lines.push(line);
    }
    if let Some(line) = counted_line("more that meet the request", unnamed) {
        lines.push(line);
    }
    if let Some(line) = counted_line("others", others) {
        lines.push(line);
    }
    lines
}

/// At most this many routes that meet the demand are named in a sidekick's
/// refusal; the rest are counted by reason.
const NAMED_ADEQUATE_ROUTES: usize = 5;

/// `"<total> <what>: <count> <reason>, ..."`, largest group first.
fn counted_line(what: &str, counts: std::collections::BTreeMap<String, usize>) -> Option<String> {
    if counts.is_empty() {
        return None;
    }
    let total: usize = counts.values().sum();
    let mut groups = counts.into_iter().collect::<Vec<_>>();
    groups.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    Some(format!(
        "{total} {what}: {}",
        groups
            .into_iter()
            .map(|(reason, count)| format!("{count} {reason}"))
            .collect::<Vec<_>>()
            .join(", ")
    ))
}

fn blocking_cause_label(reason: &str) -> String {
    match reason {
        "quota_exhausted" => "quota wall".into(),
        "unscored_awaiting_placement" => "unscored".into(),
        "credential_unentitled" => "credential not entitled".into(),
        // The person can change this setting. A request that names the model can use it.
        "excluded_by_operator" => "used only when named (routing settings)".into(),
        other => other.replace('_', " "),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Recorded from Routing's own handler, with Settings simulated.
    #[test]
    fn a_projects_provider_rule_is_named() {
        for recorded in [
            include_str!("../../../../test-vectors/route-project-providers-v1/select-blocked.json"),
            include_str!(
                "../../../../test-vectors/route-project-providers-v1/select-unusable.json"
            ),
        ] {
            let pair: Value = serde_json::from_str(recorded).unwrap();
            let refusal: Refusal = serde_json::from_value(pair["refusal"].clone()).unwrap();
            let readable = readable_select_error(&v1_select_refusal_error(&refusal));
            assert!(
                readable.contains("delegated_providers in .cortexkit/striatum.jsonc"),
                "{readable}"
            );
            assert!(
                readable.ends_with("This doesn't clear by waiting)"),
                "{readable}"
            );
        }
    }
}

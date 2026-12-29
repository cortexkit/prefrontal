//! Durable explanations of panel execution, separate from routing's admission.
use std::collections::{BTreeMap, BTreeSet};

use prefrontal_core::consult::{
    LlmAttemptRecord, LlmAttemptState, PanelRoundInput, PanelRoundRecord,
};
use serde::Serialize;
use serde_json::{json, Map, Value};

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum DeathReason {
    MemberDied,
    ProviderRefused,
}

/// Separates a specification package refusal's readable cause from its JSON
/// facts. The failure report splits on it to give the facts their own section.
pub const SPEC_PACKAGE_FACTS_MARKER: &str = "\n\nPackage facts: ";

struct RoutingCause<'a> {
    raw: &'a Value,
    reason: &'a str,
    retry_at: Option<i64>,
    size: bool,
    capacity: bool,
}

impl RoutingCause<'_> {
    fn budget(&self) -> Option<u64> {
        let detail = &self.raw["detail"];
        [
            "budget_tokens",
            "package_budget_tokens",
            "packageBudgetTokens",
        ]
        .iter()
        .find_map(|field| detail[field].as_u64())
    }

    fn window(&self) -> Option<u64> {
        let detail = &self.raw["detail"];
        detail["context_window"]
            .as_u64()
            .or(detail["contextWindow"].as_u64())
    }

    fn facts(&self) -> Value {
        let mut facts = json!({"reason":self.reason});
        for field in ["slot", "model", "route"] {
            if let Some(value) = self.raw.get(field) {
                facts[field] = value.clone();
            }
        }
        if let Some(tokens) = self.budget().filter(|_| self.size) {
            facts["packageBudgetTokens"] = json!(tokens);
        }
        if let Some(tokens) = self.window().filter(|_| self.size) {
            facts["contextWindow"] = json!(tokens);
        }
        if let Some(at) = self.retry_at.filter(|_| self.capacity) {
            facts["retryAtMs"] = json!(at);
        }
        facts
    }
}

pub(crate) struct SpecRoutingShortfall<'a> {
    raw: Option<&'a Value>,
    shown: Vec<RoutingCause<'a>>,
    other_counts: BTreeMap<&'a str, usize>,
}

impl<'a> SpecRoutingShortfall<'a> {
    pub(crate) fn new(
        raw: Option<&'a Value>,
        missing: usize,
        without_package_short: bool,
        now: i64,
    ) -> Self {
        use crate::consult::runtime::{panel_capacity_retry_at, panel_shortfall_causes};

        let mut seen = BTreeSet::new();
        let mut slots = BTreeSet::new();
        let mut shown = Vec::new();
        let mut candidates = Vec::new();
        // Routing's shortfall list also repeats a panel-wide code once per slot.
        // Those copies aren't diagnoses and can contain the whole candidate list again.
        let (slotted, catalog): (Vec<_>, Vec<_>) = panel_shortfall_causes(raw)
            .filter(|cause| cause["source"] != "routing_shortfall")
            .partition(|cause| cause["slot"].is_string() || cause["slot"].is_u64());
        for cause in slotted.into_iter().chain(catalog) {
            let reason = cause["reason"].as_str().unwrap_or("unknown");
            let model = cause["model"].as_str().or(cause["route"].as_str());
            let slot = (cause["slot"].as_str(), cause["slot"].as_u64());
            let has_slot = slot != (None, None);
            if model.is_some() && !seen.insert((model, reason)) {
                continue;
            }
            let size = matches!(reason, "package_too_large" | "package_exceeds_ceiling");
            let retry_at = panel_capacity_retry_at(Some(cause), now);
            let capacity = !size
                && (retry_at.is_some()
                    || matches!(
                        reason,
                        "quota_exhausted"
                            | "quota"
                            | "concurrency_full"
                            | "backoff_active"
                            | "cooldown"
                            | "cooldown_active"
                    )
                    || (reason == "unavailable" && (has_slot || without_package_short)));
            let cause = RoutingCause {
                raw: cause,
                reason,
                retry_at,
                size,
                capacity,
            };
            if has_slot && slots.insert(slot) && shown.len() < missing {
                shown.push(cause);
            } else {
                candidates.push(cause);
            }
        }

        // Routing supplies rejected candidates, not an assignment of those models
        // to the empty slots. Show at most one candidate per unexplained vacancy.
        candidates.sort_by_key(|cause| {
            (
                std::cmp::Reverse(cause.budget().filter(|_| cause.size)),
                cause.retry_at.unwrap_or(i64::MAX),
            )
        });
        let mut other_counts = BTreeMap::<&str, usize>::new();
        for predicate in [
            (|cause: &RoutingCause<'_>| cause.size) as fn(&RoutingCause<'_>) -> bool,
            |cause| cause.capacity,
        ] {
            if shown.len() < missing && !shown.iter().any(predicate) {
                if let Some(index) = candidates.iter().position(predicate) {
                    shown.push(candidates.remove(index));
                }
            }
        }
        for cause in candidates {
            if shown.len() < missing && (cause.size || cause.capacity) {
                shown.push(cause);
            } else {
                *other_counts.entry(cause.reason).or_default() += 1;
            }
        }
        if let Some(omitted) = raw.and_then(crate::consult::runtime::omitted_candidate_causes) {
            for (reason, count) in omitted {
                if let Some(count) = count.as_u64().and_then(|count| usize::try_from(count).ok()) {
                    let entry = other_counts.entry(reason.as_str()).or_default();
                    *entry = entry.saturating_add(count);
                }
            }
        }
        Self {
            raw,
            shown,
            other_counts,
        }
    }

    pub(crate) fn facts(&self) -> Value {
        let mut facts = json!({
            "causes":self.shown.iter().map(RoutingCause::facts).collect::<Vec<_>>(),
            "otherModelCounts":self.other_counts,
        });
        if let Some(code) = self.raw.and_then(|raw| raw.get("code")) {
            facts["code"] = code.clone();
        }
        facts
    }

    pub(crate) fn has_size(&self) -> bool {
        self.shown.iter().any(|cause| cause.size)
    }

    pub(crate) fn has_capacity(&self) -> bool {
        self.shown.iter().any(|cause| cause.capacity)
    }

    pub(crate) fn retry_at(&self) -> Option<i64> {
        self.shown
            .iter()
            .filter(|cause| cause.capacity)
            .filter_map(|cause| cause.retry_at)
            .min()
    }

    pub(crate) fn size_headline(
        &self,
        package: Option<u64>,
        ceiling: Option<&prefrontal_core::consult::PackageCeiling>,
    ) -> String {
        let largest = self
            .shown
            .iter()
            .filter(|cause| cause.size)
            .filter_map(|cause| cause.budget().map(|budget| (budget, cause.window())))
            .max()
            .or_else(|| {
                ceiling.map(|ceiling| (ceiling.tokens as u64, Some(ceiling.context_window)))
            });
        let window = self
            .shown
            .iter()
            .filter(|cause| cause.size)
            .filter_map(RoutingCause::window)
            .max()
            .or_else(|| largest.and_then(|(_, window)| window));
        let mut headline = match package {
            Some(tokens) => format!(
                "The evidence package is {tokens} tokens, too large for the reviewers routing can seat."
            ),
            None => "The evidence package is too large for the reviewers routing can seat.".to_string(),
        };
        if let Some(window) = window {
            headline.push_str(&format!(
                " The largest of their context windows is {window} tokens."
            ));
        }
        if let Some((budget, _)) = largest {
            headline.push_str(&format!(
                " The largest evidence budget among them is {budget} tokens."
            ));
            if let Some(cut) = package
                .and_then(|tokens| tokens.checked_sub(budget))
                .filter(|cut| *cut > 0)
            {
                headline.push_str(&format!(" Cut at least {cut} tokens to fit that reviewer."));
            }
        }
        headline.push_str(
            " Narrow the evidence with line ranges or fewer includes, then refire. \
             A refire's `evidence` list adds to the inherited list, so removing files takes \
             `evidence: { replace: true, include: [...] }`.",
        );
        headline
    }
}

/// The capacity part of a seating refusal. `mixed` means the same refusal also
/// reports an evidence-size shortfall, so it must not say size isn't the cause.
pub(crate) fn spec_capacity_headline(mixed: bool) -> &'static str {
    if mixed {
        "Separately, some reviewers lack model capacity or quota now. Refire after the retry time in the facts below, or in a few minutes if none is given."
    } else {
        "No spec panel can be seated now: routing has no model capacity or quota for this review class. The evidence size isn't the cause, so don't trim it. Refire after the retry time in the facts below, or in a few minutes if none is given."
    }
}

pub(crate) fn spec_round_routing_facts(
    shortfall: &Value,
    summary: &SpecRoutingShortfall<'_>,
) -> Value {
    let mut facts = summary.facts();
    for field in ["requested", "seated", "funnel", "packageDiagnostics"] {
        if let Some(value) = shortfall.get(field) {
            facts[field] = value.clone();
        }
    }
    if let Some(at) = summary.retry_at() {
        facts["retryAtMs"] = json!(at);
    }
    facts
}

/// The terminal reason when a specification round can't seat enough reviewers
/// for its evidence package. It names the cause in words, then appends the
/// shortfall as compact JSON after SPEC_PACKAGE_FACTS_MARKER.
pub fn spec_package_refusal_text(shortfall: &Value) -> String {
    let number = |value: &Value| {
        value
            .as_u64()
            .map_or_else(|| "?".to_string(), |n| n.to_string())
    };
    if shortfall["code"] == "frozen_panel_package_exceeded" {
        let budget = &shortfall["limitingFrozenBudget"];
        let lead = format!(
            "After gathering, the evidence package is about {} tokens, more than the {}-token package budget of {}, a reviewer already seated for this campaign. Prefrontal doesn't cut evidence, so the round stopped before any model ran. The facts below break the package down by part.",
            number(&shortfall["packageDiagnostics"]["routingPackageTokens"]),
            number(&budget["tokens"]),
            budget["routeKey"].as_str().unwrap_or("one seated reviewer"),
        );
        return format!("{lead}{SPEC_PACKAGE_FACTS_MARKER}{shortfall}");
    }
    let seated = shortfall["seated"].as_u64();
    let requested = shortfall["requested"].as_u64();
    let mut lead = match (seated, requested) {
        (Some(seated), Some(requested)) => format!(
                "Routing seated {seated} of {requested} reviewers; a specification round needs at least {}.",
                requested.min(2)
        ),
        _ => "Routing seated fewer reviewers than a specification round needs.".to_string(),
    };
    let summary = SpecRoutingShortfall::new(
        Some(shortfall),
        requested.unwrap_or(2).saturating_sub(seated.unwrap_or(0)) as usize,
        false,
        prefrontal_base::clock::now_ms(),
    );
    if summary.has_size() {
        let package = shortfall["packageDiagnostics"]["routingPackageTokens"]
            .as_u64()
            .or(shortfall["detail"]["package_tokens"].as_u64());
        lead.push(' ');
        lead.push_str(&summary.size_headline(package, None));
    }
    if summary.has_capacity() {
        lead.push(' ');
        lead.push_str(spec_capacity_headline(summary.has_size()));
    }
    lead.push_str(" The panel shortfalls follow. Nothing was sent to a model.");
    let facts = spec_round_routing_facts(shortfall, &summary);
    format!("{lead}{SPEC_PACKAGE_FACTS_MARKER}{facts}")
}

pub fn typed_output_ceiling(attempt: &LlmAttemptRecord) -> bool {
    attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .is_some_and(|error| {
            error["provider"]["provider_code"] == "output_ceiling"
                || error["provider_code"] == "output_ceiling"
        })
}

pub fn output_exhausted(attempt: &LlmAttemptRecord) -> bool {
    typed_output_ceiling(attempt)
        || attempt
            .error_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .is_some_and(|error| error["code"] == "output_exhausted_without_answer")
}

pub fn permanent_member_failure(attempt: &LlmAttemptRecord) -> bool {
    if host_refused(attempt) {
        return true;
    }
    // A ceiling is permanent for this request's budget, not for the seat: one
    // lower-effort request may still deliver a verdict on the same route.
    if typed_output_ceiling(attempt) {
        return false;
    }
    let error = attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    error.is_some_and(|error| {
        error["code"] == "provider_refused"
            || error["class"] == "permanent"
            || error["provider"]["class"] == "permanent"
            || error["provider"]["provider_code"] == "access_terminated_error"
            || error["provider_code"] == "access_terminated_error"
    })
}

pub fn host_refused(attempt: &LlmAttemptRecord) -> bool {
    attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .is_some_and(|error| {
            error["code"] == "host_refused"
                || error["code"] == "runner_capability_missing"
                || error["class"] == "host_refused"
                || error["provider"]["class"] == "host_refused"
        })
}

pub fn input(consult_id: &str, panel: &PanelRoundRecord) -> PanelRoundInput {
    PanelRoundInput {
        consult_id: consult_id.to_string(),
        round: panel.round,
        panel_json: panel.panel_json.clone(),
        runner_up_json: panel.runner_up_json.clone(),
        admission_snapshot_ref: panel.admission_snapshot_ref.clone(),
        shortfall_json: panel.shortfall_json.clone(),
        selection_meta_json: panel.selection_meta_json.clone(),
    }
}

fn parse_shortfall(raw: &str) -> Result<Map<String, Value>, serde_json::Error> {
    serde_json::from_str(raw)
}

pub fn causes(panel: &PanelRoundInput) -> Vec<Value> {
    panel
        .shortfall_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value["causes"].as_array().cloned())
        .unwrap_or_default()
}

/// Attribute missing slots to routing's recorded shortfall, not to an inferred
/// model failure. Older routing replies name only a panel-wide cause.
pub fn record_routing_shortfall(
    panel: &mut PanelRoundInput,
    requested: usize,
    occupied: &[bool],
) -> Result<(), serde_json::Error> {
    let Some(raw) = panel.shortfall_json.as_deref() else {
        return Ok(());
    };
    let mut shortfall = parse_shortfall(raw)?;
    let seated = occupied.iter().filter(|occupied| **occupied).count();
    shortfall.insert("requested".into(), json!(requested));
    shortfall.insert("seated".into(), json!(seated));
    let code = shortfall
        .get("code")
        .cloned()
        .unwrap_or(json!("size_reduced"));
    let detail = shortfall.get("detail").cloned();
    // The public routing contract permits structured detail. Preserve it whole
    // and expose its causes to the same ledger used by older flat replies.
    if let Some(routing_causes) = detail.as_ref().and_then(|value| value["causes"].as_array()) {
        let causes = shortfall.entry("causes").or_insert_with(|| json!([]));
        if let Some(causes) = causes.as_array_mut() {
            for cause in routing_causes {
                if !causes.contains(cause) {
                    causes.push(cause.clone());
                }
            }
        }
    }
    panel.shortfall_json = Some(Value::Object(shortfall).to_string());
    for slot in 0..requested {
        if occupied.get(slot).copied().unwrap_or(false) {
            continue;
        }
        let slot = format!("slot{slot}");
        if causes(panel).iter().any(|cause| cause["slot"] == slot) {
            continue;
        }
        let mut cause = json!({"slot":slot,"reason":code,"source":"routing_shortfall"});
        if let Some(detail) = detail.as_ref() {
            cause["detail"] = detail.clone();
        }
        add_cause(panel, cause)?;
    }
    let mut histogram = std::collections::BTreeMap::<String, usize>::new();
    for cause in causes(panel) {
        if let Some(reason) = cause["reason"].as_str() {
            *histogram.entry(reason.into()).or_default() += 1;
        }
    }
    let mut shortfall =
        parse_shortfall(panel.shortfall_json.as_deref().expect("shortfall retained"))?;
    shortfall.insert("causeHistogram".into(), json!(histogram));
    panel.shortfall_json = Some(Value::Object(shortfall).to_string());
    Ok(())
}

pub fn add_cause(panel: &mut PanelRoundInput, cause: Value) -> Result<(), serde_json::Error> {
    let mut shortfall = match panel.shortfall_json.as_deref() {
        Some(raw) => parse_shortfall(raw)?,
        None => Map::from_iter([("code".to_owned(), json!("size_reduced"))]),
    };
    let mut causes = shortfall
        .get("causes")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if !causes.contains(&cause) {
        causes.push(cause);
    }
    shortfall.insert("causes".to_owned(), Value::Array(causes));
    panel.shortfall_json = Some(Value::Object(shortfall).to_string());
    Ok(())
}

pub(crate) fn panelist_recomposition_failure(attempt: &LlmAttemptRecord) -> Option<Value> {
    (attempt.state == LlmAttemptState::Superseded)
        .then(|| serde_json::from_str::<Value>(attempt.error_json.as_deref()?).ok())
        .flatten()
        .filter(|error| error["panelist_recomposition_refused"] == true)
}

pub fn record_death(
    panel: &mut PanelRoundInput,
    attempt: &LlmAttemptRecord,
) -> Result<(), serde_json::Error> {
    let panelist_failure = panelist_recomposition_failure(attempt);
    if !matches!(
        attempt.state,
        LlmAttemptState::Failed | LlmAttemptState::Dead | LlmAttemptState::Canceled
    ) && panelist_failure.is_none()
    {
        return Ok(());
    }
    let Some((slot, model)) = attempt
        .subject_key
        .split_once(':')
        .filter(|(slot, _)| slot.starts_with("slot"))
    else {
        return Ok(());
    };
    let error = attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or(Value::Null);
    let outer_code = error["code"].as_str();
    let provider_code = error["provider"]["provider_code"]
        .as_str()
        .or_else(|| error["provider_code"].as_str());
    let detail = provider_code
        .or(outer_code)
        .unwrap_or(attempt.state.token());
    let reason = if detail == "provider_refused" || outer_code == Some("provider_refused") {
        DeathReason::ProviderRefused
    } else {
        DeathReason::MemberDied
    };
    let mut cause = json!({
        "model": model,
        "slot": slot,
        "reason": reason,
        "detail": detail,
        "attemptId": attempt.attempt_id,
        "round": attempt.round,
    });
    if let Some(failure) = panelist_failure {
        for key in ["tag", "role"] {
            if let Some(value) = failure.get(key) {
                cause[key] = value.clone();
            }
        }
    }
    if let Some(outer) = outer_code {
        if provider_code.is_some() && outer != detail {
            cause["outerCode"] = json!(outer);
        }
    }
    add_cause(panel, cause)
}

/// Count admitted seats minus the slots frozen as unsent in this round. Deaths
/// remain seated: they were sent, but the cause ledger explains their loss.
pub fn count_seated(panel: &mut PanelRoundInput, members: usize) -> Result<(), serde_json::Error> {
    let skipped = causes(panel)
        .iter()
        .filter(|cause| cause["round"] == panel.round && cause["notSeated"] == true)
        .filter_map(|cause| cause["slot"].as_str().map(str::to_string))
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    if let Some(raw) = panel.shortfall_json.as_deref() {
        let mut shortfall = parse_shortfall(raw)?;
        shortfall.insert("seated".to_owned(), json!(members.saturating_sub(skipped)));
        panel.shortfall_json = Some(Value::Object(shortfall).to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::consult::ConsultPhase;

    fn test_attempt(
        state: LlmAttemptState,
        subject: &str,
        error_json: Option<Value>,
    ) -> LlmAttemptRecord {
        LlmAttemptRecord {
            attempt_id: "test-att-1".into(),
            consult_id: "test-c-1".into(),
            phase: ConsultPhase::Fanout,
            round: 0,
            subject_key: subject.into(),
            attempt_n: 1,
            phase_epoch: 0,
            input_evidence_watermark: 0,
            send_payload_json: String::new(),
            payload_digest: String::new(),
            registry_context_json: None,
            usage_json: None,
            session_id: "test-s-1".into(),
            send_id: "test-send-1".into(),
            state,
            next_action_at: 0,
            probe_attempts: 0,
            cancel_requested_at: None,
            cancel_grace_at: None,
            result_ref: None,
            rejected_text: None,
            error_json: error_json.map(|v| v.to_string()),
            late_recovery_status: None,
            created_at: 0,
            sent_at: None,
            settled_at: None,
        }
    }

    #[test]
    fn run_provider_code_consult_seat_replacement_decisions_match() {
        use prefrontal_base::broca_run_provider_code_samples::{Case, PAIRS};

        for pair in PAIRS {
            let mut decisions = Vec::new();
            for (sample, after) in [(&pair.before, false), (&pair.after, true)] {
                let result = sample.result();
                let attempt = test_attempt(
                    LlmAttemptState::Failed,
                    "slot0:stub/m",
                    Some(json!({"code":"confirmed_terminal_no_output", "provider":result.error})),
                );
                let permanent = permanent_member_failure(&attempt);
                assert_eq!(permanent, pair.case == Case::Permanent, "{}", pair.name);
                assert!(!typed_output_ceiling(&attempt), "{}", pair.name);
                assert!(!output_exhausted(&attempt), "{}", pair.name);
                let mut panel = PanelRoundInput {
                    consult_id: "test-c-1".into(),
                    round: 0,
                    panel_json: json!([{"routeKey":"stub/m"}]).to_string(),
                    runner_up_json: "[]".into(),
                    admission_snapshot_ref: "admission".into(),
                    shortfall_json: None,
                    selection_meta_json: None,
                };
                record_death(&mut panel, &attempt).unwrap();
                let causes = causes(&panel);
                assert_eq!(causes.len(), 1);
                assert_eq!(causes[0]["reason"], "member_died", "{}", pair.name);
                assert_eq!(
                    causes[0]["detail"],
                    if after {
                        match pair.case {
                            Case::Permanent => "provider_error",
                            Case::Transient => "transient",
                            Case::Auth => "auth_required",
                        }
                    } else {
                        "confirmed_terminal_no_output"
                    },
                    "{}",
                    pair.name
                );
                count_seated(&mut panel, 1).unwrap();
                let shortfall: Value =
                    serde_json::from_str(panel.shortfall_json.as_deref().unwrap()).unwrap();
                decisions.push((
                    permanent,
                    shortfall["seated"].clone(),
                    causes[0]["reason"].clone(),
                ));
            }
            assert_eq!(decisions[0], decisions[1], "{}", pair.name);
        }
    }

    fn panel_with_shortfall(raw: &str) -> PanelRoundInput {
        PanelRoundInput {
            consult_id: "test-c".into(),
            round: 0,
            panel_json: "[]".into(),
            runner_up_json: "[]".into(),
            admission_snapshot_ref: "adm".into(),
            shortfall_json: Some(raw.into()),
            selection_meta_json: None,
        }
    }

    #[test]
    fn permanent_failure_identifies_provider_refusals_and_access_terminated_errors() {
        let specimen = test_attempt(
            LlmAttemptState::Failed,
            "slot1:kimi-for-coding/k3",
            Some(json!({
                "code": "confirmed_terminal_no_output",
                "provider": {
                    "class": "permanent",
                    "status": 403,
                    "provider_code": "access_terminated_error"
                }
            })),
        );
        assert!(permanent_member_failure(&specimen));

        let bare_access_terminated = test_attempt(
            LlmAttemptState::Failed,
            "slot1:kimi-for-coding/k3",
            Some(json!({
                "status": 403,
                "provider_code": "access_terminated_error"
            })),
        );
        assert!(permanent_member_failure(&bare_access_terminated));

        let refusal = test_attempt(
            LlmAttemptState::Failed,
            "slot0:openai/gpt-6",
            Some(json!({"code": "provider_refused"})),
        );
        assert!(permanent_member_failure(&refusal));

        let transient = test_attempt(
            LlmAttemptState::Failed,
            "slot0:openai/gpt-6",
            Some(json!({"code": "transport", "message": "connection reset"})),
        );
        assert!(!permanent_member_failure(&transient));
    }

    #[test]
    fn record_death_and_count_seated_track_failure_causes() {
        let mut panel = PanelRoundInput {
            consult_id: "test-c".into(),
            round: 0,
            panel_json: json!([
                {"routeKey": "survivor/model"},
                {"routeKey": "dead/model"}
            ])
            .to_string(),
            runner_up_json: "[]".into(),
            admission_snapshot_ref: "adm".into(),
            shortfall_json: None,
            selection_meta_json: None,
        };

        let death_attempt = test_attempt(
            LlmAttemptState::Failed,
            "slot1:dead/model",
            Some(json!({
                "code": "confirmed_terminal_no_output",
                "provider": {"class": "permanent", "status": 403, "provider_code": "access_terminated_error"}
            })),
        );
        record_death(&mut panel, &death_attempt).unwrap();

        let registered_causes = causes(&panel);
        assert_eq!(registered_causes.len(), 1);
        assert_eq!(registered_causes[0]["model"], "dead/model");
        assert_eq!(registered_causes[0]["slot"], "slot1");
        assert_eq!(registered_causes[0]["reason"], "member_died");
        assert_eq!(registered_causes[0]["detail"], "access_terminated_error");
        assert_eq!(
            registered_causes[0]["outerCode"],
            "confirmed_terminal_no_output"
        );

        // Counting seated when not marked notSeated leaves seated count intact (deaths remain seated in that round)
        count_seated(&mut panel, 2).unwrap();
        let shortfall: Value =
            serde_json::from_str(panel.shortfall_json.as_deref().unwrap()).unwrap();
        assert_eq!(shortfall["seated"], 2);

        // When a slot is skipped (notSeated: true) for the round
        add_cause(
            &mut panel,
            json!({
                "model": "dead/model",
                "slot": "slot1",
                "reason": "no_replacement_available",
                "round": 0,
                "notSeated": true
            }),
        )
        .unwrap();
        count_seated(&mut panel, 2).unwrap();
        let shortfall: Value =
            serde_json::from_str(panel.shortfall_json.as_deref().unwrap()).unwrap();
        assert_eq!(shortfall["seated"], 1);
    }

    #[test]
    fn malformed_shortfall_json_is_reported_without_overwriting() {
        let raw = "{not json";
        let mut panel = panel_with_shortfall(raw);

        assert!(add_cause(&mut panel, json!({"reason": "member_died"})).is_err());
        assert_eq!(panel.shortfall_json.as_deref(), Some(raw));
        assert!(count_seated(&mut panel, 0).is_err());
        assert_eq!(panel.shortfall_json.as_deref(), Some(raw));
    }

    #[test]
    fn non_object_shortfall_json_is_reported_without_overwriting() {
        for raw in ["[]", "\"valid scalar\""] {
            let mut panel = panel_with_shortfall(raw);

            assert!(add_cause(&mut panel, json!({"reason": "member_died"})).is_err());
            assert_eq!(panel.shortfall_json.as_deref(), Some(raw));
            assert!(count_seated(&mut panel, 0).is_err());
            assert_eq!(panel.shortfall_json.as_deref(), Some(raw));
        }
    }

    #[test]
    fn panel_retention_preserves_report_counts_and_retry_facts() {
        let cause = json!({"model":"lab/walled", "reason":"quota_exhausted", "reset_at_ms":100});
        let before = json!({"code":"size_reduced", "detail":{"causes":[cause,
                {"model":"lab/excluded", "reason":"excluded_by_operator"}]}});
        let after = json!({"code":"size_reduced", "detail":{"causes":[cause],
                "candidateSummary":{"total":2,"omittedByReason":{"excluded_by_operator":1}}}});
        let render =
            |shortfall| crate::consult::runtime::panel_shortfall_text(Some(2), Some(1), shortfall);
        assert_eq!(render(&before), render(&after));
        let facts = |shortfall| SpecRoutingShortfall::new(Some(shortfall), 1, false, 1).facts();
        assert_eq!(facts(&before), facts(&after));
        assert_eq!(facts(&after)["causes"][0]["retryAtMs"], 100);
    }
}

//! Model spend is an observation, never a campaign admission condition.

use prefrontal_base::llm_runner_consumer::BrocaUsage;
use prefrontal_base::routing_cooldown::RouteCooldownRecorder;
use prefrontal_core::campaign::spend::{CampaignSpend, KeptSpend, SpendGroup};
use prefrontal_core::consult::types::{ConsultSnapshot, LlmAttemptRecord, LlmAttemptState};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub async fn priced_attempt_usage(
    routing: &dyn RouteCooldownRecorder,
    attempt: &LlmAttemptRecord,
    usage: &BrocaUsage,
) -> Value {
    let context: Value = attempt
        .registry_context_json
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or(Value::Null);
    let payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap_or(Value::Null);
    let route = context["routeKey"].as_str().map(str::to_owned).or_else(|| {
        Some(format!(
            "{}/{}",
            payload["model"]["providerID"].as_str()?,
            payload["model"]["modelID"].as_str()?
        ))
    });
    let mut result = usage.as_json_value();
    let price = match route.as_deref() {
        Some(route) => {
            routing
                .call_price(
                    route,
                    payload["model"]["variant"].as_str(),
                    context["decisionId"].as_str().unwrap_or(""),
                )
                .await
        }
        None => None,
    };
    let (list, weighted) = price
        .as_ref()
        .map(|p| {
            p.price_reported(
                usage.input_tokens,
                usage.cached_input_tokens,
                usage.cache_write_tokens,
                usage.output_tokens,
                usage.reasoning_tokens,
            )
        })
        .unwrap_or((None, None));
    result["billed_microunits"] = json!(list);
    result["price_weighted_microunits"] = json!(weighted);
    result
}

/// A reply proves the attempt reached the runner even if no send acknowledgement
/// was recorded. Other terminal states can be reached without sending at all.
fn settled_call(attempt: &LlmAttemptRecord) -> bool {
    match attempt.state {
        LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling => false,
        LlmAttemptState::Replied => true,
        LlmAttemptState::Superseded
        | LlmAttemptState::Failed
        | LlmAttemptState::Dead
        | LlmAttemptState::Canceled => attempt.sent_at.is_some(),
    }
}

/// What the store can still say about a campaign's spend, as `work show` returns
/// it: the calls per role, the sums that outlive deleted calls, or an empty list
/// when there were no calls.
pub fn campaign_spend(
    store: &AlfonsoCoreStore,
    snapshot: &ConsultSnapshot,
) -> Result<Value, String> {
    let kept = store
        .kept_consult_usage(&snapshot.consult.consult_id)
        .map_err(|error| error.to_string())?;
    let spend = match kept {
        Some(kept) => CampaignSpend::Kept(KeptSpend {
            details_expired: true,
            calls: kept.calls,
            input_tokens: kept.input_tokens,
            output_tokens: kept.output_tokens,
        }),
        None => CampaignSpend::ByRole(breakdown(&snapshot.attempts)),
    };
    serde_json::to_value(spend).map_err(|error| error.to_string())
}

/// Spend grouped by phase and role. Reported usage always counts. A settled call
/// that reached the runner without reporting usage counts in `usage_unknown_calls`,
/// so the totals say they leave its usage out.
pub fn breakdown(attempts: &[LlmAttemptRecord]) -> Vec<SpendGroup> {
    let mut groups = BTreeMap::<(String, String), SpendGroup>::new();
    for attempt in attempts {
        let usage = attempt
            .usage_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        if usage.is_none() && !settled_call(attempt) {
            continue;
        }
        let phase = attempt.phase.token().to_string();
        let role = if attempt.subject_key.is_empty() {
            phase.clone()
        } else {
            attempt.subject_key.clone()
        };
        let group = groups
            .entry((phase.clone(), role.clone()))
            .or_insert(SpendGroup {
                phase,
                role,
                calls: 0,
                input_tokens: 0,
                cache_read_tokens: 0,
                cache_write_tokens: 0,
                output_tokens: 0,
                thinking_tokens: 0,
                billed_microunits: Some(0),
                price_weighted_microunits: Some(0),
                usage_unknown_calls: 0,
            });
        group.calls += 1;
        let Some(usage) = usage else {
            group.usage_unknown_calls += 1;
            continue;
        };
        let number = |name: &str| usage[name].as_u64().unwrap_or(0);
        group.input_tokens = group.input_tokens.saturating_add(number("input_tokens"));
        group.cache_read_tokens = group
            .cache_read_tokens
            .saturating_add(number("cached_input_tokens"));
        group.cache_write_tokens = group
            .cache_write_tokens
            .saturating_add(number("cache_write_tokens"));
        group.output_tokens = group.output_tokens.saturating_add(number("output_tokens"));
        group.thinking_tokens = group
            .thinking_tokens
            .saturating_add(number("reasoning_tokens"));
        group.billed_microunits = group
            .billed_microunits
            .zip(usage["billed_microunits"].as_u64())
            .and_then(|(a, b)| a.checked_add(b));
        group.price_weighted_microunits = group
            .price_weighted_microunits
            .zip(usage["price_weighted_microunits"].as_u64())
            .and_then(|(a, b)| a.checked_add(b));
    }
    groups.into_values().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_base::routing_cooldown::RouteCooldownUpdate;
    use prefrontal_core::campaign::spend::{spend_text, CallPrice};
    use prefrontal_core::consult::types::{ConsultPhase, LlmAttemptState};
    use std::{future::Future, pin::Pin};

    fn attempt() -> LlmAttemptRecord {
        LlmAttemptRecord {
            attempt_id: "v1-call".into(),
            consult_id: "ct_spec".into(),
            phase: ConsultPhase::Fanout,
            round: 1,
            subject_key: "reviewer".into(),
            attempt_n: 1,
            phase_epoch: 1,
            input_evidence_watermark: 0,
            send_payload_json: json!({"model":{"providerID":"sub","modelID":"model"}}).to_string(),
            payload_digest: String::new(),
            registry_context_json: Some(
                json!({"routeKey":"sub/model","decisionId":"selected"}).to_string(),
            ),
            usage_json: None,
            session_id: String::new(),
            send_id: String::new(),
            state: LlmAttemptState::Replied,
            next_action_at: 0,
            probe_attempts: 0,
            cancel_requested_at: None,
            cancel_grace_at: None,
            result_ref: None,
            rejected_text: None,
            error_json: None,
            late_recovery_status: None,
            created_at: 0,
            sent_at: None,
            settled_at: None,
        }
    }
    struct Pricing;
    impl RouteCooldownRecorder for Pricing {
        fn select_route<'a>(
            &'a self,
            _: prefrontal_base::routing_cooldown::RouteSelectInput,
        ) -> Pin<
            Box<
                dyn Future<
                        Output = Result<
                            prefrontal_base::routing_cooldown::RouteSelectResult,
                            String,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            Box::pin(async { Err("pricing must never select a route".into()) })
        }
        fn record_cooldown<'a>(
            &'a self,
            _: RouteCooldownUpdate,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
            Box::pin(async { Ok(()) })
        }
        fn call_price<'a>(
            &'a self,
            route: &'a str,
            _: Option<&'a str>,
            decision: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<CallPrice>> + Send + 'a>> {
            assert_eq!((route, decision), ("sub/model", "selected"));
            Box::pin(async {
                Some(CallPrice {
                    input: Some(2.0),
                    cache_read: Some(0.5),
                    cache_write: Some(2.0),
                    output: Some(8.0),
                    reasoning: Some(8.0),
                    quota_multiplier: Some(4.0),
                })
            })
        }
    }
    #[tokio::test]
    async fn v1_usage_records_token_types_and_subscription_adjusted_price() {
        let mut attempt = attempt();
        let usage = BrocaUsage {
            input_tokens: 100,
            cached_input_tokens: 20,
            cache_write_tokens: 10,
            output_tokens: 40,
            reasoning_tokens: Some(10),
            retries_used: 0,
            service_tier_applied: None,
            service_tier_served: None,
        };
        let priced = priced_attempt_usage(&Pricing, &attempt, &usage).await;
        assert_eq!(priced["billed_microunits"], 550);
        assert_eq!(priced["price_weighted_microunits"], 138);
        attempt.usage_json = Some(priced.to_string());
        let groups = breakdown(&[attempt.clone()]);
        let text = spend_text(&groups);
        assert!(text.starts_with("Spend by phase and role"), "{text}");
        assert!(text.contains("tokens 100 input, 20 cache read, 10 cache write, 40 output (10 thinking); list $0."), "{text}");
        assert!(!text.contains("unknown"), "{text}");
        assert_eq!(
            (
                groups[0].input_tokens,
                groups[0].cache_read_tokens,
                groups[0].cache_write_tokens,
                groups[0].output_tokens,
                groups[0].thinking_tokens
            ),
            (100, 20, 10, 40, 10)
        );
        assert_eq!(groups[0].price_weighted_microunits, Some(138));
        attempt.usage_json = Some(usage.as_json_value().to_string());
        assert!(spend_text(&breakdown(&[attempt])).contains("plan-adjusted unknown"));
    }

    /// `SpendGroup::usage_unknown_calls` counts the settled calls that reported no
    /// usage, and the spend text says the totals leave them out. Such calls used to be
    /// dropped, so the call count was too low and the caveat never printed. A call
    /// still running is not counted yet, and neither is a superseded attempt that was
    /// never sent.
    #[test]
    fn a_settled_call_without_usage_is_counted_as_usage_unknown() {
        let mut priced = attempt();
        priced.usage_json = Some(
            json!({"input_tokens": 100, "output_tokens": 40, "billed_microunits": 550, "price_weighted_microunits": 138})
                .to_string(),
        );
        let mut failed = attempt();
        failed.attempt_id = "v1-call-failed".into();
        failed.state = LlmAttemptState::Failed;
        failed.sent_at = Some(1);
        let mut running = attempt();
        running.attempt_id = "v1-call-running".into();
        running.state = LlmAttemptState::Sent;
        running.sent_at = Some(1);
        let mut unsent = attempt();
        unsent.attempt_id = "v1-call-unsent".into();
        unsent.state = LlmAttemptState::Superseded;
        let groups = breakdown(&[priced, failed, running, unsent]);
        let text = spend_text(&groups);
        assert_eq!(groups.len(), 1);
        assert_eq!(
            (groups[0].calls, groups[0].usage_unknown_calls),
            (2, 1),
            "two settled calls, one without usage: {text}"
        );
        assert_eq!(
            (groups[0].input_tokens, groups[0].billed_microunits),
            (100, Some(550))
        );
        assert!(
            text.contains("1 of these calls ended without reporting usage"),
            "{text}"
        );
    }

    #[test]
    fn terminal_attempt_without_a_reply_or_usage_counts_only_if_sent() {
        for state in [
            LlmAttemptState::Failed,
            LlmAttemptState::Canceled,
            LlmAttemptState::Dead,
            LlmAttemptState::Superseded,
        ] {
            let mut attempt = attempt();
            attempt.state = state;
            let groups = breakdown(std::slice::from_ref(&attempt));
            assert!(groups.is_empty(), "unsent {state:?} attempt counted");

            attempt.sent_at = Some(1);
            let groups = breakdown(&[attempt]);
            assert_eq!(groups.len(), 1, "sent {state:?} attempt missing");
            assert_eq!((groups[0].calls, groups[0].usage_unknown_calls), (1, 1));
        }
    }

    #[test]
    fn reply_without_usage_or_send_acknowledgement_still_counts() {
        let groups = breakdown(&[attempt()]);
        assert_eq!(groups.len(), 1);
        assert_eq!((groups[0].calls, groups[0].usage_unknown_calls), (1, 1));
    }

    #[test]
    fn v1_large_token_usage_does_not_exhaust_the_three_gather_count_cap() {
        let mut prior = attempt();
        prior.subject_key = crate::spec::regather::SPEC_EVIDENCE_REGATHER_SUBJECT.into();
        prior.usage_json =
            Some(json!({"input_tokens":15_400_000,"output_tokens":200_000}).to_string());
        assert!(!crate::spec::regather::SpecRegatherSpend::of([&prior]).exhausted());
        let mut second = prior.clone();
        second.round = 2;
        assert!(!crate::spec::regather::SpecRegatherSpend::of([&prior, &second]).exhausted());
        let mut third = prior.clone();
        third.round = 3;
        assert!(
            crate::spec::regather::SpecRegatherSpend::of([&prior, &second, &third]).exhausted()
        );
    }
}

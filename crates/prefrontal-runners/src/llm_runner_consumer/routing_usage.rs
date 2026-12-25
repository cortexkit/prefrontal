//! Timing-only samples for finished Broca runs.
//!
//! Token totals are delivered by the durable route.report outbox. The remaining
//! route.record_usage relay is exclusively speed_sample telemetry; it never
//! contributes tokens to routing's usage ledger.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::sync::Arc;

use crate::routing_wire::{BrocaUsageFacts, NativeUsageFacts};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::Value;

#[cfg(test)]
use super::BrocaUsage;
use crate::routing_cooldown::RouteCooldownRecorder;

/// Prefix of the usage row id a Broca run reports under. Routing keys usage rows by this id
/// and ignores a second delivery of the same id, so a run's usage is counted once however
/// many times its terminal unit is redelivered (stream replay after a reconnect or a core
/// restart). Broca run ids are minted per project, session and send, so the id is unique.
#[cfg(test)]
const BROCA_RUN_USAGE_ID_PREFIX: &str = "broca-run:";

/// Attempts per delivery. The second attempt runs on a freshly opened routing connection,
/// which covers a routing module restart; anything longer-lived is logged and dropped.
const ROUTING_USAGE_ATTEMPTS: usize = 2;

/// The routing usage row id for one Broca run.
#[cfg(test)]
pub fn broca_run_usage_id(run_id: &str) -> String {
    format!("{BROCA_RUN_USAGE_ID_PREFIX}{run_id}")
}

/// The `route.record_usage` params for one finished Broca run of `task`, or `None` when
/// the run or the task's model cannot be named (routing would refuse an unnamed row).
///
/// - Model: the task's `model_json` (`providerID`/`modelID`/`variant`), the model the run
///   was sent to. Routing derives the route and capacity keys from it exactly as it does
///   for an OpenCode message.
/// - Workload class: carried as the task's `agent`, which routing maps the same way it
///   maps an OpenCode message's agent (`mason` is `ephemeral`, sidekicks are `gather`).
/// - Account: none. Broca picks the account inside the run and routing chose none, so
///   there is no routing account key to attribute the usage to.
/// - Tokens: Broca's run total through [`NativeUsageFacts::apply_broca_usage`], the one
///   place that converts Broca's output (which includes reasoning) to routing's visible
///   output with reasoning beside it.
/// - Duration: deliberately unmeasured. A run's wall clock includes tools and is not
///   model time. Generation entries are delivered separately as timing-only samples;
///   the reversed interval keeps the accounting row untimed even on older routing builds.
#[cfg(test)]
pub fn broca_run_usage_facts(
    task: &ManagerTaskRecord,
    run_id: &str,
    usage: &BrocaUsage,
    observed_at_ms: i64,
) -> Option<NativeUsageFacts> {
    let run_id = run_id.trim();
    if run_id.is_empty() {
        return None;
    }
    let model = task
        .model_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())?;
    let field = |names: &[&str]| {
        names
            .iter()
            .find_map(|name| model.get(*name).and_then(Value::as_str))
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(str::to_string)
    };
    let provider_id = field(&["providerID", "providerId", "provider_id"])?;
    let model_id = field(&["modelID", "modelId", "model_id"])?;
    let completed_ms = observed_at_ms as f64;
    let mut facts = NativeUsageFacts {
        message_id: broca_run_usage_id(run_id),
        provider_id,
        model_id,
        variant: field(&["variant"]),
        agent: task
            .agent
            .as_deref()
            .map(str::trim)
            .filter(|agent| !agent.is_empty())
            .map(str::to_string),
        workload_class: None,
        account_key: None,
        // Reversed on purpose: see "Duration" above.
        created_ms: completed_ms + 1.0,
        completed_ms,
        tool_elapsed_ms: None,
        ..Default::default()
    };
    facts.apply_broca_usage(Some(&BrocaUsageFacts {
        input_tokens: usage.input_tokens,
        cached_input_tokens: usage.cached_input_tokens,
        cache_write_tokens: usage.cache_write_tokens,
        output_tokens: usage.output_tokens,
        reasoning_tokens: usage.reasoning_tokens,
        retries_used: usage.retries_used,
    }));
    Some(facts)
}

/// Resolve served identity without guessing between providers. The generation
/// model is normally bare; qualified provider/model entries are also accepted.
/// A bare name can hold a slash itself (`hf:zai-org/GLM-5.3` of `synthetic`), so
/// it is split only when neither the run nor the task knows it as a whole.
fn generation_model(
    task: &ManagerTaskRecord,
    usage: &Value,
    model: &str,
) -> Option<(String, String, Option<String>)> {
    let configured: Value = task
        .model_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or(Value::Null);
    let field = |names: &[&str]| {
        names
            .iter()
            .find_map(|name| configured.get(*name).and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };
    let requested_provider = field(&["providerID", "providerId", "provider_id"]);
    let requested_model = field(&["modelID", "modelId", "model_id"]);
    let bare = requested_model == Some(model)
        || usage["by_model"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["model"] == model));
    let (explicit_provider, model) = match model.split_once('/') {
        Some((provider, model)) if !bare => (Some(provider.trim()), model.trim()),
        _ => (None, model),
    };
    let rows: Vec<_> = usage
        .get("by_model")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|entry| {
            entry.get("model").and_then(Value::as_str) == Some(model)
                && explicit_provider.is_none_or(|provider| {
                    entry.get("provider").and_then(Value::as_str) == Some(provider)
                })
        })
        .collect();
    let providers: std::collections::BTreeSet<_> = rows
        .iter()
        .filter_map(|row| row.get("provider").and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if providers.len() > 1 {
        return None;
    }
    let provider = explicit_provider
        .or_else(|| providers.first().copied())
        .or(requested_provider)?;
    if provider.is_empty() || model.is_empty() {
        return None;
    }
    let variants: std::collections::BTreeSet<_> = rows
        .iter()
        .filter_map(|row| row.get("variant").and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    let variant = if variants.len() == 1 {
        variants.first().map(|s| (*s).to_owned())
    } else if variants.is_empty()
        && Some(provider) == requested_provider
        && Some(model) == requested_model
    {
        field(&["variant"]).map(str::to_owned)
    } else {
        None
    };
    Some((provider.to_owned(), model.to_owned(), variant))
}

/// Broca output includes reasoning. Reuse the accounting conversion so speed
/// samples count generated tokens once, including reasoning.
pub fn broca_run_generation_facts(
    task: &ManagerTaskRecord,
    run_id: &str,
    usage: &Value,
    observed_at_ms: i64,
) -> Vec<NativeUsageFacts> {
    let run_id = run_id.trim();
    if run_id.is_empty() {
        return Vec::new();
    }
    let Some(entries) = usage.get("generation").and_then(Value::as_array) else {
        return Vec::new();
    };
    entries
        .iter()
        .enumerate()
        .filter_map(|(index, entry)| {
            let duration = entry.get("sent_to_last_content_ms")?.as_f64()?;
            let output = entry.get("output_tokens")?.as_u64()?;
            if !duration.is_finite() || duration <= 0.0 || output == 0 {
                return None;
            }
            let model = entry.get("model")?.as_str()?.trim();
            let (provider_id, model_id, variant) = generation_model(task, usage, model)?;
            let mut facts = NativeUsageFacts {
                message_id: format!("{run_id}:gen:{index}"),
                provider_id,
                model_id,
                variant,
                speed_sample: true,
                // Use core's requested tier with measured speed: ChatGPT can report served "default" even for fast.
                service_tier: Some(
                    usage
                        .get("service_tier_applied")
                        .and_then(Value::as_str)
                        .unwrap_or("standard")
                        .to_owned(),
                ),
                speed: entry
                    .get("speed")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                created_ms: observed_at_ms as f64 - duration,
                completed_ms: observed_at_ms as f64,
                ..Default::default()
            };
            facts.apply_broca_usage(Some(&BrocaUsageFacts {
                output_tokens: output,
                reasoning_tokens: entry.get("reasoning_tokens").and_then(Value::as_u64),
                input_tokens: 0,
                cached_input_tokens: 0,
                cache_write_tokens: 0,
                retries_used: 0,
            }));
            // Prompt counts in a generation entry are not another usage measurement.
            facts.input_tokens = None;
            facts.cached_read_tokens = None;
            facts.cache_write_tokens = None;
            Some(facts)
        })
        .collect()
}

/// Only final counters are immutable enough for an idempotent timing sample.
/// Active or paused status reads must not freeze a partial generation under its final id.
pub fn spawn_broca_run_generation(
    recorder: Arc<dyn RouteCooldownRecorder>,
    task: &ManagerTaskRecord,
    run_id: &str,
    state: super::LlmRunnerLineageRunState,
    usage: &Value,
    observed_at_ms: i64,
) {
    use super::LlmRunnerLineageRunState as State;
    if !matches!(
        state,
        State::Completed
            | State::MaxSteps
            | State::BudgetExhausted
            | State::ContextCeiling
            | State::Cancelled
            | State::Error
            | State::Interrupted
    ) {
        return;
    }
    let samples = broca_run_generation_facts(task, run_id, usage, observed_at_ms);
    if samples.is_empty() {
        return;
    }
    tokio::spawn(async move {
        for sample in samples {
            report_broca_generation_sample(Arc::clone(&recorder), sample).await;
        }
    });
}

/// Delivers `facts` to routing, retrying once, and logs a delivery that still fails.
/// Never returns an error: a routing outage must not reach the worker's run.
pub async fn report_broca_generation_sample(
    recorder: Arc<dyn RouteCooldownRecorder>,
    facts: NativeUsageFacts,
) {
    if !facts.speed_sample {
        return;
    }
    let mut last_error = String::new();
    for _ in 0..ROUTING_USAGE_ATTEMPTS {
        match recorder.record_usage(facts.clone()).await {
            Ok(()) => return,
            Err(error) => last_error = error,
        }
    }
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] WARN: Broca run usage {} for {}/{} not recorded in routing after {ROUTING_USAGE_ATTEMPTS} attempts: {last_error}",
        facts.message_id, facts.provider_id, facts.model_id
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(agent: Option<&str>, model_json: Option<&str>) -> ManagerTaskRecord {
        ManagerTaskRecord {
            background_task_id: "bg_usage".into(),
            agent: agent.map(str::to_string),
            model_json: model_json.map(str::to_string),
            ..Default::default()
        }
    }

    #[test]
    fn cache_write_split_by_model_route_reader_preserves_identity() {
        use crate::broca_cache_write_split_samples::{Sample, PAIRS};
        let task = task(Some("sidekick"), None);
        for pair in PAIRS {
            for (surface, before, after) in pair.bodies() {
                let before = Sample::body(before);
                let after = Sample::body(after);
                let old = generation_model(&task, &before["usage"], "claude-sonnet");
                let new = generation_model(&task, &after["usage"], "claude-sonnet");
                assert_eq!(new, old, "{} {surface}", pair.name);
                assert_eq!(new, Some(("stub".into(), "claude-sonnet".into(), None)));
                pair.assert_raw_usage(before.get("usage"), after.get("usage"));
                assert!(
                    broca_run_generation_facts(&task, "cache-run", &after["usage"], 0).is_empty()
                );
            }
        }
    }

    fn usage() -> BrocaUsage {
        BrocaUsage {
            input_tokens: 300,
            cached_input_tokens: 40,
            cache_write_tokens: 20,
            output_tokens: 100,
            reasoning_tokens: Some(80),
            retries_used: 2,
            service_tier_applied: None,
            service_tier_served: None,
        }
    }

    #[test]
    fn broca_generation_samples_keep_partial_coverage_and_skip_invalid_entries() {
        let task = task(
            Some("mason"),
            Some(r#"{"providerID":"fake","modelID":"fake"}"#),
        );
        for &(name, bytes) in crate::broca_generation_samples::SAMPLES {
            let reply: Value = super::super::parse_envelope("run.result", bytes).unwrap();
            let raw = &reply["usage"];
            let facts = broca_run_generation_facts(&task, "sample", raw, 5_000);
            if name == "no-generation.json" {
                assert!(facts.is_empty());
                continue;
            }
            assert_eq!(facts.len(), 1, "{name}");
            assert_eq!(facts[0].message_id, "sample:gen:0");
            assert!(facts[0].speed_sample);
            assert_eq!(facts[0].output_tokens, 20.0);
            assert_eq!(facts[0].reasoning_tokens, Some(10.0));
            assert_eq!(facts[0].completed_ms - facts[0].created_ms, 100.0);
            assert_eq!(facts[0].service_tier.as_deref(), Some("standard"));
            assert_eq!(facts[0].speed.as_deref(), Some("fast"));
            for invalid in [Value::Null, serde_json::json!(0), serde_json::json!(-1)] {
                let mut missing = raw.clone();
                missing["generation"][0]["sent_to_last_content_ms"] = invalid;
                assert!(broca_run_generation_facts(&task, "sample", &missing, 5_000).is_empty());
            }
            let mut missing = raw.clone();
            missing["generation"][0]
                .as_object_mut()
                .unwrap()
                .remove("sent_to_last_content_ms");
            assert!(broca_run_generation_facts(&task, "sample", &missing, 5_000).is_empty());
            missing = raw.clone();
            missing["generation"][0]["output_tokens"] = serde_json::json!(0);
            assert!(broca_run_generation_facts(&task, "sample", &missing, 5_000).is_empty());
        }
    }

    #[test]
    fn broca_generation_model_spellings_resolve_the_served_route() {
        let task = task(
            Some("mason"),
            Some(r#"{"providerID":"openai","modelID":"sol","variant":"xhigh"}"#),
        );
        let usage = serde_json::json!({"by_model":[{"provider":"other","model":"fallback"}]});
        assert_eq!(
            generation_model(&task, &usage, "sol"),
            Some(("openai".into(), "sol".into(), Some("xhigh".into())))
        );
        assert_eq!(
            generation_model(&task, &usage, "fallback"),
            Some(("other".into(), "fallback".into(), None))
        );
        assert_eq!(
            generation_model(&task, &usage, "unknown"),
            Some(("openai".into(), "unknown".into(), None))
        );
        assert_eq!(
            generation_model(&task, &usage, "other/fallback"),
            Some(("other".into(), "fallback".into(), None))
        );
        assert_eq!(
            generation_model(&task, &usage, "openai/sol"),
            Some(("openai".into(), "sol".into(), Some("xhigh".into())))
        );
        let ambiguous = serde_json::json!({"by_model":[
            {"provider":"openai","model":"sol"}, {"provider":"other","model":"sol"}
        ]});
        assert_eq!(generation_model(&task, &ambiguous, "sol"), None);
        assert_eq!(
            generation_model(&task, &ambiguous, "openai/sol"),
            Some(("openai".into(), "sol".into(), Some("xhigh".into())))
        );
    }

    #[test]
    fn broca_generation_live_openai_entry_without_applied_tier_is_standard() {
        let task = task(
            Some("mason"),
            Some(r#"{"providerID":"openai","modelID":"gpt-6.1-sol","variant":"xhigh"}"#),
        );
        let usage = serde_json::json!({
            "generation":[{"model":"gpt-6.1-sol","service_tier":"default","model_calls":24,
                "output_tokens":16835,"reasoning_tokens":11131,
                "sent_to_last_content_ms":580853,"first_to_last_content_ms":321821}],
            "by_model":[{"provider":"openai","model":"gpt-6.1-sol","variant":"xhigh"}]
        });
        let samples = broca_run_generation_facts(&task, "live", &usage, 1_000_000);
        assert_eq!(samples.len(), 1);
        let sample = &samples[0];
        assert_eq!(
            (
                sample.provider_id.as_str(),
                sample.model_id.as_str(),
                sample.variant.as_deref()
            ),
            ("openai", "gpt-6.1-sol", Some("xhigh"))
        );
        assert_eq!(sample.output_tokens, 5704.0);
        assert_eq!(sample.reasoning_tokens, Some(11131.0));
        assert_eq!(sample.completed_ms - sample.created_ms, 580853.0);
        assert_eq!(sample.service_tier.as_deref(), Some("standard"));
        assert_eq!(sample.speed, None);
        crate::routing_fixture_bodies::assert_native("speed_observation", sample);
    }

    #[test]
    fn broca_generation_routing_usage_does_not_turn_partial_timing_into_speed() {
        use crate::{
            broca_generation_samples as samples, llm_runner_consumer::broca_usage_from_value,
        };
        for &(name, bytes) in samples::SAMPLES {
            let reply: Value = super::super::parse_envelope("run.status", bytes).unwrap();
            samples::assert_usage(name, &reply["usage"]);
            assert!(
                broca_usage_from_value(reply.get("usage")).is_none(),
                "{name}"
            );

            // Exercise routing too when a provider reports the required prompt-token total.
            let mut raw = reply["usage"].clone();
            raw["input_tokens"] = serde_json::json!(100);
            let usage = broca_usage_from_value(Some(&raw)).unwrap();
            let facts = broca_run_usage_facts(
                &task(
                    Some("mason"),
                    Some(r#"{"providerID":"fake","modelID":"fake"}"#),
                ),
                "sample",
                &usage,
                5_000,
            )
            .unwrap();
            let expected_output = if name == "missing-last-content.json" {
                60.0
            } else {
                30.0
            };
            assert_eq!(facts.input_tokens, Some(100.0), "{name}");
            assert_eq!(facts.output_tokens, expected_output * 2.0 / 3.0, "{name}");
            assert_eq!(
                facts.reasoning_tokens,
                Some(expected_output / 3.0),
                "{name}"
            );
            assert_eq!(facts.message_id, "broca-run:sample");
            crate::routing_fixture_bodies::assert_native("usage_observation", &facts);
            crate::routing_fixture_bodies::assert_native("model_speed_observation", &facts);
            raw.as_object_mut().unwrap().remove("generation");
            assert_eq!(broca_usage_from_value(Some(&raw)), Some(usage), "{name}");
        }
    }

    #[test]
    fn broca_contract_0748_usage_and_speed_do_not_invent_samples() {
        use crate::{
            broca_contract_0748_fixtures as samples, llm_runner_consumer::broca_usage_from_value,
        };
        for &(_, result_bytes, status_bytes) in samples::FINISH {
            for bytes in [result_bytes, status_bytes] {
                let reply = samples::result(bytes);
                assert_eq!(reply["usage"]["steps"], 1);
                assert_eq!(reply["usage"]["unreported_steps"], 1);
                assert!(broca_usage_from_value(reply.get("usage")).is_none());
                assert!(broca_run_generation_facts(
                    &task(
                        Some("mason"),
                        Some(r#"{"providerID":"fake","modelID":"fake"}"#)
                    ),
                    &samples::run_id(result_bytes),
                    &reply["usage"],
                    5000
                )
                .is_empty());
            }
        }
    }

    #[test]
    fn provider_fallback_routing_usage_keeps_unknown_reasoning() {
        for (_, answer) in crate::broca_provider_fallback_samples::captures() {
            let Some(usage) = crate::llm_runner_consumer::broca_usage_from_value(
                answer["lineage_state"].get("usage"),
            ) else {
                continue;
            };
            let facts = broca_run_usage_facts(
                &task(
                    Some("mason"),
                    Some(r#"{"providerID":"anthropic","modelID":"claude-opus-4-8"}"#),
                ),
                "fallback",
                &usage,
                5_000,
            )
            .unwrap();
            assert_eq!(facts.input_tokens, Some(6.0));
            assert_eq!(facts.cached_read_tokens, Some(40136.0));
            assert_eq!(facts.cache_write_tokens, Some(4.0));
            assert_eq!(facts.output_tokens, 31411.0);
            assert_eq!(facts.reasoning_tokens, None);
            crate::routing_fixture_bodies::assert_native("usage_observation", &facts);
        }
    }

    #[test]
    fn a_run_usage_names_the_tasks_model_agent_and_run() {
        let facts = broca_run_usage_facts(
            &task(
                Some("mason"),
                Some(r#"{"providerID":"anthropic","modelID":"claude-opus-5","variant":"max"}"#),
            ),
            " run-7 ",
            &usage(),
            5_000,
        )
        .unwrap();
        assert_eq!(facts.message_id, "broca-run:run-7");
        assert_eq!(facts.provider_id, "anthropic");
        assert_eq!(facts.model_id, "claude-opus-5");
        assert_eq!(facts.variant.as_deref(), Some("max"));
        assert_eq!(facts.agent.as_deref(), Some("mason"));
        assert_eq!(facts.account_key, None);
        assert_eq!(facts.completed_ms, 5_000.0);
        // Broca output 100 includes the 80 reasoning tokens: 20 visible beside 80 reasoning.
        assert_eq!(facts.output_tokens, 20.0);
        assert_eq!(facts.reasoning_tokens, Some(80.0));
        assert_eq!(facts.input_tokens, Some(300.0));
        assert_eq!(facts.cached_read_tokens, Some(40.0));
        assert_eq!(facts.cache_write_tokens, Some(20.0));

        crate::routing_fixture_bodies::assert_native("usage_observation", &facts);
        crate::routing_fixture_bodies::assert_native("model_speed_observation", &facts);
    }

    #[test]
    fn workload_classes_follow_routings_agent_mapping() {
        for (agent, expected_agent) in [
            (Some("mason"), Some("mason")),
            (Some("sidekick-research"), Some("sidekick-research")),
            (Some("hire_ops"), Some("hire_ops")),
            (Some("athena"), Some("athena")),
            (Some("  "), None),
            (None, None),
        ] {
            let facts = broca_run_usage_facts(
                &task(
                    agent,
                    Some(r#"{"provider_id":"openai","model_id":"gpt-6"}"#),
                ),
                "run",
                &usage(),
                1,
            )
            .unwrap();
            assert_eq!(facts.agent.as_deref(), expected_agent);
            crate::routing_fixture_bodies::assert_native("usage_observation", &facts);
        }
    }

    #[test]
    fn replay_core_usage_attribution() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../prefrontal-core-module/fixtures/routing-wire/replay/usage.golden.json");
        let recorded: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        for row in recorded["rows"].as_array().unwrap() {
            let agent = row["launch_kind"].as_str().unwrap();
            let task = task(
                Some(agent),
                Some(r#"{"providerID":"openai","modelID":"gpt-6","variant":"high"}"#),
            );
            let facts = broca_run_usage_facts(
                &task,
                &format!("replay-{agent}"),
                &usage(),
                1_800_000_000_000,
            )
            .unwrap();
            assert_eq!(
                serde_json::to_vec(&serde_json::to_value(facts).unwrap()).unwrap(),
                serde_json::to_vec(&row["wire_params"]).unwrap(),
                "{agent}"
            );
        }
    }

    #[test]
    fn a_run_without_an_id_or_a_task_without_a_model_reports_nothing() {
        let model = Some(r#"{"providerID":"openai","modelID":"gpt-6"}"#);
        assert_eq!(
            broca_run_usage_facts(&task(Some("mason"), model), "  ", &usage(), 1),
            None
        );
        assert_eq!(
            broca_run_usage_facts(&task(Some("mason"), None), "run", &usage(), 1),
            None
        );
        assert_eq!(
            broca_run_usage_facts(
                &task(Some("mason"), Some(r#"{"modelID":"gpt-6"}"#)),
                "run",
                &usage(),
                1
            ),
            None
        );
        assert_eq!(
            broca_run_usage_facts(&task(Some("mason"), Some("not json")), "run", &usage(), 1),
            None
        );
    }

    #[test]
    fn a_slash_in_a_models_own_name_is_not_its_provider() {
        let named = |task_model: &str, served: &str, by_model: serde_json::Value| {
            let task = task(Some("mason"), Some(task_model));
            let usage = serde_json::json!({
                "by_model": by_model,
                "generation": [{"model": served, "output_tokens": 9, "sent_to_last_content_ms": 30}]
            });
            let facts = broca_run_generation_facts(&task, "run", &usage, 100);
            (facts[0].provider_id.clone(), facts[0].model_id.clone())
        };
        let glm = "hf:zai-org/GLM-5.3";
        let asked = r#"{"providerID":"synthetic","modelID":"hf:zai-org/GLM-5.3"}"#;
        let expected = ("synthetic".to_owned(), glm.to_owned());
        assert_eq!(named(asked, glm, serde_json::json!([])), expected);
        // Another model answered than the one that was asked for.
        let row = serde_json::json!([{"provider": "synthetic", "model": glm}]);
        let other = r#"{"providerID":"openai","modelID":"gpt-6"}"#;
        assert_eq!(named(other, glm, row), expected);
        assert_eq!(
            named(other, "openai/gpt-6.1", serde_json::json!([])),
            ("openai".to_owned(), "gpt-6.1".to_owned())
        );
    }

    #[test]
    fn a_terminal_unit_names_the_run_its_usage_belongs_to() {
        let event = |unit: serde_json::Value| {
            super::super::parse_subscription_event(
                "session",
                &serde_json::to_vec(&serde_json::json!({ "kind": "control", "unit": unit }))
                    .unwrap(),
                false,
            )
            .unwrap()
        };
        let usage_block = serde_json::json!({
            "input_tokens": 1, "cached_input_tokens": 0, "cache_write_tokens": 0,
            "output_tokens": 2, "reasoning_tokens": 0
        });
        let finished = event(serde_json::json!({
            "type": "run_finished", "run_id": "run-9", "reason": "completed", "usage": usage_block
        }));
        assert_eq!(finished.run_id.as_deref(), Some("run-9"));
        assert!(finished.run_usage.is_some());
        let legacy = event(serde_json::json!({
            "type": "run_finished", "reason": "completed", "usage": usage_block
        }));
        assert_eq!(legacy.run_id, None);
        assert!(legacy.run_usage.is_some());
        let empty = event(serde_json::json!({
            "type": "run_finished", "run_id": "", "reason": "completed", "usage": usage_block
        }));
        assert_eq!(empty.run_id, None);
    }
}

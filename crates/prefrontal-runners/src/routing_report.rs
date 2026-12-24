//! Routing report conversion and task-retention-independent delivery.
//!
//! Decisions admitted with a delivery registration are reported durably. Records
//! without that registration keep their existing outcome-reporting calls and do
//! not relay token usage.

use crate::routing_wire::{ProviderOutcome, RouteOutcome};
use cortexkit_role_routing::report::{Outcome, ReportRequest, Usage};
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

use crate::llm_runner_consumer::{BrocaUsage, LlmRunnerRunState};
use crate::routing_cooldown::{ReportDeliveryError, RouteCooldownRecorder};

#[cfg(test)]
#[path = "routing_report_quarantine_tests.rs"]
mod quarantine_tests;

pub const USAGE_WAIT_MS: i64 = 10 * 60 * 1000;

/// When the runner chose the account and reports its back-offs, core must not
/// relay blocking route or provider outcomes. Completion and usage stay core's.
pub fn caller_outcome(
    runner_reports: bool,
    outcome: RouteOutcome,
    provider: Option<ProviderOutcome>,
) -> (RouteOutcome, Option<ProviderOutcome>) {
    if !runner_reports {
        return (outcome, provider);
    }
    let outcome = match outcome {
        RouteOutcome::QuotaExhausted { .. } => RouteOutcome::Interrupted,
        other => other,
    };
    let provider = if outcome == RouteOutcome::LaunchFailed {
        provider.map(|provider| ProviderOutcome {
            provider_code: provider.provider_code,
            ..Default::default()
        })
    } else {
        None
    };
    (outcome, provider)
}

pub fn frozen_model_matches(frozen: &Value, chosen: &Value) -> bool {
    if let Some(route) = frozen.as_str() {
        return route.split_once('/').is_some_and(|(provider, model)| {
            chosen["providerID"] == provider && chosen["modelID"] == model
        });
    }
    let native = chosen.get("runner").unwrap_or(chosen);
    let provider = frozen.get("provider").or_else(|| frozen.get("provider_id"));
    let model = frozen.get("model").or_else(|| frozen.get("model_id"));
    provider.is_none_or(|expected| {
        native.get("provider").or_else(|| chosen.get("providerID")) == Some(expected)
    }) && model.is_none_or(|expected| {
        native.get("model").or_else(|| chosen.get("modelID")) == Some(expected)
    }) && frozen
        .get("module")
        .is_none_or(|expected| native.get("module") == Some(expected))
        && [
            "providerID",
            "modelID",
            "variant",
            "runner",
            "service_tier_chosen",
        ]
        .iter()
        .all(|key| {
            frozen.get(*key).is_none_or(|expected| {
                let Some(actual) = chosen.get(*key) else {
                    return false;
                };
                if *key == "runner" {
                    // Admission may choose another credential for the same runner.
                    // Its module, native model and other execution settings stay fixed.
                    let comparable_runner = |value: &Value, model: &Value| {
                        let mut value = value.clone();
                        if let Some(object) = value.as_object_mut() {
                            object.remove("auth");
                            if let Some(placement) =
                                prefrontal_core::manager::substrate::WorkerPlacement::from_model(
                                    model,
                                )
                                .filter(|_| object.get("harness").is_some_and(Value::is_string))
                            {
                                object.insert("harness".into(), Value::String(placement.harness));
                            }
                            for key in ["module", "harness"] {
                                if expected.get(key).is_none() {
                                    object.remove(key);
                                }
                            }
                        }
                        value
                    };
                    comparable_runner(expected, frozen) == comparable_runner(actual, chosen)
                } else {
                    expected == actual
                }
            })
        })
}

/// Whether routing refused an outcome report for good: the body is malformed or
/// names an outcome routing doesn't accept (`invalid_request`), routing has no such
/// decision (`unknown_decision`), or it already holds a different outcome
/// (`report_conflict`). Sending the same report again can't succeed.
pub fn terminal_report_code(code: &str) -> bool {
    matches!(
        code,
        "report_conflict" | "unknown_decision" | "invalid_request"
    )
}

/// The terminal report code in an error from an outcome report sent with the older
/// `route.set_decision_outcome` call, which names routing's error frame as
/// `{method} handler error {code}: {message}`. `None` for any other failure (an
/// outage, a transport error, a retryable code), which a later retry may get past.
pub fn terminal_report_refusal(error: &str) -> Option<&str> {
    let (_, rest) = error.split_once(" handler error ")?;
    let code = rest.split_once(':').map_or(rest, |(code, _)| code).trim();
    terminal_report_code(code).then_some(code)
}

pub fn legacy_evidence_required(outcome: RouteOutcome, provider: Option<&ProviderOutcome>) -> bool {
    matches!(outcome, RouteOutcome::QuotaExhausted { .. })
        || provider.is_some_and(|provider| {
            provider.credential_refusal.is_some()
                || provider.resets_at_ms.is_some()
                || (outcome == RouteOutcome::Interrupted && !provider.account_ref.is_empty())
        })
}

/// A runner-named run expects usage even if no counters arrived yet. Only local
/// no-run or summary identities may opt out; separately tracked real runs still
/// protect the decision from retention until their usage is frozen and finished.
pub fn enqueue_outcome(
    store: &AlfonsoCoreStore,
    decision: &str,
    run: &str,
    local_id: &str,
    outcome: RouteOutcome,
    provider: Option<&ProviderOutcome>,
    counters: Option<&BrocaUsage>,
    now: i64,
    usage_expected: bool,
) -> Result<bool, String> {
    if !store
        .routing_report_is_registered(decision)
        .map_err(|error| error.to_string())?
    {
        return Ok(false);
    }
    let body = serde_json::to_string(&end_report(decision, outcome, provider))
        .map_err(|error| error.to_string())?;
    store
        .routing_report_end(
            decision,
            run,
            local_id,
            &body,
            now,
            if usage_expected { USAGE_WAIT_MS } else { 0 },
            usage_expected,
        )
        .map_err(|error| error.to_string())?;
    if let Some(counters) = counters {
        let body =
            serde_json::to_string(&usage(run, counters)?).map_err(|error| error.to_string())?;
        store
            .routing_report_usage(decision, run, local_id, &body, now)
            .map_err(|error| error.to_string())?;
    }
    Ok(true)
}

pub fn attempt_decision(attempt: &prefrontal_core::consult::LlmAttemptRecord) -> Option<String> {
    let context: Value = serde_json::from_str(attempt.registry_context_json.as_deref()?).ok()?;
    context["decisionId"]
        .as_str()
        .or_else(|| context["decisionID"].as_str())
        .map(str::to_owned)
}

pub fn record_attempt_usage(
    store: &AlfonsoCoreStore,
    attempt: &prefrontal_core::consult::LlmAttemptRecord,
    run: &str,
    counters: &BrocaUsage,
    now: i64,
) -> Result<(), String> {
    let Some(decision) = attempt_decision(attempt) else {
        return Ok(());
    };
    let body = serde_json::to_string(&usage(run, counters)?).map_err(|error| error.to_string())?;
    store
        .routing_report_usage(&decision, run, &attempt.attempt_id, &body, now)
        .map_err(|error| error.to_string())?;
    Ok(())
}

pub fn record_attempt_end(
    store: &AlfonsoCoreStore,
    attempt: &prefrontal_core::consult::LlmAttemptRecord,
    run: &str,
    outcome: RouteOutcome,
    now: i64,
) -> Result<(), String> {
    let Some(decision) = attempt_decision(attempt) else {
        return Ok(());
    };
    enqueue_outcome(
        store,
        &decision,
        run,
        &attempt.attempt_id,
        outcome,
        None,
        None,
        now,
        !run.is_empty(),
    )?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndReport {
    pub report: ReportRequest,
    pub retry_after_secs: Option<u64>,
}

/// Legacy diagnostic text and seatRoute have no report member. The admission's
/// decision owns its route; provider codes and credential evidence remain typed.
pub fn end_report(
    decision: &str,
    outcome: RouteOutcome,
    provider: Option<&ProviderOutcome>,
) -> EndReport {
    // The legacy outcome RPC changes audit labels, not model availability or
    // affinity. The nonfailure outcomes below preserve those properties. Evidence
    // that temporarily or permanently blocks an account travels separately through
    // the existing evidence operations, rather than penalizing the model.
    let wire_outcome = match outcome {
        RouteOutcome::Completed => Outcome::Completed,
        RouteOutcome::ContractError => Outcome::ContractError,
        RouteOutcome::Error => Outcome::Interrupted,
        RouteOutcome::QuotaExhausted { .. } => Outcome::Interrupted,
        RouteOutcome::SessionError => Outcome::SessionError,
        RouteOutcome::Cancelled => Outcome::Cancelled,
        RouteOutcome::Interrupted => Outcome::Interrupted,
        RouteOutcome::LaunchFailed => Outcome::LaunchFailed,
    };
    let mut report = ReportRequest::new(decision, wire_outcome);
    if let Some(provider) = provider {
        report.credential_id = provider.credential_id.clone();
        report.runner_code = provider.provider_code.clone();
    }
    EndReport {
        report,
        retry_after_secs: None,
    }
}

pub fn usage(run: &str, counters: &BrocaUsage) -> Result<Usage, String> {
    if run.chars().any(char::is_control) {
        return Err("Broca supplied a run id outside report_usage_run_id's 1–128 non-control-character contract".into());
    }
    let run = run.trim();
    if run.is_empty() || run.chars().count() > 128 {
        return Err("Broca supplied a run id outside report_usage_run_id's 1–128 non-control-character contract".into());
    }
    let mut usage = Usage::new()
        .with_run_id(run)
        .with_input_tokens(counters.input_tokens)
        .with_cached_input_tokens(counters.cached_input_tokens)
        .with_cache_write_tokens(counters.cache_write_tokens)
        .with_output_tokens(counters.output_tokens);
    usage.reasoning_tokens = counters.reasoning_tokens;
    usage.service_tier_applied = counters.service_tier_applied.clone();
    usage.service_tier_served = counters.service_tier_served.clone();
    Ok(usage)
}

pub fn track_runs(
    store: &AlfonsoCoreStore,
    task: &str,
    state: &LlmRunnerRunState,
) -> Result<(), String> {
    let pairs = state
        .run_sends
        .iter()
        .filter_map(|(run, send)| send_decision(send).map(|decision| (decision, run.as_str())))
        .collect::<Vec<_>>();
    store
        .routing_report_track_runs(task, &pairs)
        .map_err(|error| error.to_string())
}

pub fn track_run(
    store: &AlfonsoCoreStore,
    task: &str,
    state: &LlmRunnerRunState,
    run: &str,
) -> Result<(), String> {
    let Some(decision) = state.run_sends.get(run).and_then(send_decision) else {
        return Ok(());
    };
    store
        .routing_report_track_runs(task, &[(decision, run)])
        .map_err(|error| error.to_string())
}

fn send_decision(send: &crate::llm_runner_consumer::RecordedSend) -> Option<&str> {
    send.request
        .get("route_decision_id")
        .and_then(Value::as_str)
}

pub fn run_decision(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    state: &LlmRunnerRunState,
    run: &str,
) -> Result<Option<String>, String> {
    if let Some(decision) = store
        .routing_report_run_decision(&task.background_task_id, run)
        .map_err(|error| error.to_string())?
    {
        return Ok(Some(decision));
    }
    Ok(state
        .run_sends
        .get(run)
        .and_then(send_decision)
        .map(str::to_owned))
}

pub fn record_end(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    state: &LlmRunnerRunState,
    run: &str,
    outcome: RouteOutcome,
    provider: Option<&ProviderOutcome>,
    now: i64,
) -> Result<bool, String> {
    let Some(decision) = run_decision(store, task, state, run)? else {
        return Ok(false);
    };
    let end = serde_json::to_string(&end_report(&decision, outcome, provider))
        .map_err(|error| error.to_string())?;
    store
        .routing_report_end(
            &decision,
            run,
            &task.background_task_id,
            &end,
            now,
            USAGE_WAIT_MS,
            true,
        )
        .map_err(|error| error.to_string())
}

pub fn record_usage(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    state: &LlmRunnerRunState,
    run: &str,
    counters: &BrocaUsage,
    now: i64,
) -> Result<(), String> {
    // The old relay skipped tasks without a model. Do not invent attribution for
    // a terminal frame whose runner did not identify its run either.
    if task.model_json.is_none() {
        return Ok(());
    }
    let Some(decision) = run_decision(store, task, state, run)? else {
        return Ok(());
    };
    let value = serde_json::to_string(&usage(run, counters)?).map_err(|error| error.to_string())?;
    store
        .routing_report_usage(&decision, run, &task.background_task_id, &value, now)
        .map_err(|error| error.to_string())?;
    Ok(())
}

pub async fn sweep(
    store: &AlfonsoCoreStore,
    recorder: &Arc<dyn RouteCooldownRecorder>,
    now: i64,
) -> Result<(), String> {
    for run in store
        .routing_report_freezable(now, 128)
        .map_err(|error| error.to_string())?
    {
        macro_rules! decode_or_quarantine {
            ($value:expr, $ty:ty) => {
                match serde_json::from_str::<$ty>($value) {
                    Ok(value) => value,
                    Err(error) => {
                        if store.routing_report_quarantine(&run).map_err(|error| error.to_string())? {
                            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: route.report run {} quarantined after decode error: {error}", run.run_id);
                        }
                        continue;
                    }
                }
            };
        }
        let Some(end) = &run.end_json else { continue };
        let mut end = decode_or_quarantine!(end, EndReport);
        let previous = store
            .routing_report_frozen_outcome(&run.decision_id, &run.run_id)
            .map_err(|error| error.to_string())?;
        let mut report = match previous {
            Some(body) => {
                decode_or_quarantine!(&body, ReportRequest)
            }
            None => {
                if end.report.reset_at_ms.is_none() {
                    end.report.reset_at_ms = end.retry_after_secs.map(|seconds| {
                        (now.max(0) as u64).saturating_add(seconds.saturating_mul(1000))
                    });
                }
                end.report
            }
        };
        let kind = if let Some(usage) = &run.usage_json {
            report.usage = Some(decode_or_quarantine!(usage, Usage));
            "usage"
        } else {
            "outcome"
        };
        // Persist the same object encoding used by the wire envelope. Serializing
        // the request struct directly would freeze a different member order.
        let body = serde_json::to_value(&report)
            .map_err(|error| error.to_string())?
            .to_string();
        store
            .routing_report_freeze(&run, kind, &body, now)
            .map_err(|error| error.to_string())?;
    }
    for row in store
        .routing_report_due(now, 128)
        .map_err(|error| error.to_string())?
    {
        if !store
            .routing_report_begin_attempt(&row, now)
            .map_err(|error| error.to_string())?
        {
            continue;
        }
        let body = match serde_json::from_str(&row.body_json) {
            Ok(body) => body,
            Err(error) => {
                store
                    .routing_report_finish(&row, Some("undecodable_report"), now)
                    .map_err(|error| error.to_string())?;
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: route.report run {} terminal decode error: {error}", row.run_id);
                continue;
            }
        };
        recorder.restore_decision_project(&row.decision_id, row.project_id.as_deref());
        match recorder.report(&body).await {
            Ok(()) => store
                .routing_report_finish(&row, None, now)
                .map_err(|error| error.to_string())?,
            Err(ReportDeliveryError::Terminal(code)) => {
                store
                    .routing_report_finish(&row, Some(&code), now)
                    .map_err(|error| error.to_string())?;
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: route.report decision {} terminal refusal {code}",
                    row.decision_id
                );
            }
            Err(ReportDeliveryError::Retryable(error)) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: route.report decision {} remains pending: {error}",
                    row.decision_id
                );
            }
        }
    }
    Ok(())
}

/// A slow routing connection must not postpone the next minute's recovery pass.
/// Claims are durable before dispatch, so cancelling this pass leaves the exact
/// body pending for its next attempt rather than losing an in-flight report.
pub async fn recovery_sweep(
    store: &AlfonsoCoreStore,
    recorder: &Arc<dyn RouteCooldownRecorder>,
    now: i64,
) -> Result<(), String> {
    store
        .routing_report_prune(now)
        .map_err(|error| error.to_string())?;
    tokio::time::timeout(
        std::time::Duration::from_secs(55),
        sweep(store, recorder, now),
    )
    .await
    .map_err(|_| {
        "routing report recovery budget expired; unacknowledged bodies remain pending".to_owned()
    })?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer_presence::BoxFuture;
    use crate::routing_cooldown::{RouteCooldownUpdate, RouteSelectInput, RouteSelectResult};
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
    use serde_json::json;
    use std::collections::VecDeque;

    #[test]
    fn only_a_terminal_code_in_a_handler_error_is_a_terminal_refusal() {
        assert_eq!(
            terminal_report_refusal(
                "route.set_decision_outcome handler error invalid_request: unknown outcome 'quota_exhausted'"
            ),
            Some("invalid_request")
        );
        assert_eq!(
            terminal_report_refusal(
                "route.set_decision_outcome handler error unknown_decision: gone"
            ),
            Some("unknown_decision")
        );
        for retryable in [
            "route.set_decision_outcome handler error store_error: database is locked",
            "route.set_decision_outcome: connection reset",
            "routing module unavailable",
            "invalid_request: not a handler error frame",
        ] {
            assert_eq!(terminal_report_refusal(retryable), None, "{retryable}");
        }
    }
    use std::sync::Mutex;

    #[derive(Default)]
    pub(super) struct Recorder {
        pub(super) sent: Mutex<Vec<Value>>,
        pub(super) replies: Mutex<VecDeque<Result<(), ReportDeliveryError>>>,
        pub(super) stall: std::sync::atomic::AtomicBool,
    }
    impl RouteCooldownRecorder for Recorder {
        fn report<'a>(&'a self, body: &'a Value) -> BoxFuture<'a, Result<(), ReportDeliveryError>> {
            Box::pin(async move {
                self.sent.lock().unwrap().push(body.clone());
                if self.stall.load(std::sync::atomic::Ordering::Relaxed) {
                    std::future::pending::<()>().await;
                }
                self.replies.lock().unwrap().pop_front().unwrap_or(Ok(()))
            })
        }
        fn record_cooldown<'a>(
            &'a self,
            _: RouteCooldownUpdate,
        ) -> BoxFuture<'a, Result<(), String>> {
            Box::pin(async { panic!("unexpected legacy wall") })
        }
        fn select_route<'a>(
            &'a self,
            _: RouteSelectInput,
        ) -> BoxFuture<'a, Result<RouteSelectResult, String>> {
            Box::pin(async { panic!("delivery reselected a model") })
        }
    }
    pub(super) fn open(scratch: &ScratchDir) -> AlfonsoCoreStore {
        open_migrated_for_tests(&dev_descriptor(
            "routing-report",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap()
    }

    #[test]
    fn routing_run_tracking_replays_on_a_reader_and_recovers_missing_bindings() {
        use crate::llm_runner_consumer::RecordedSend;

        let scratch = ScratchDir::new("route-tracking-delta");
        let store = open(&scratch);
        let mut state = LlmRunnerRunState::default();
        for (run, decision) in [("named", "D1"), ("other", "D2"), ("legacy", "unknown")] {
            state.run_sends.insert(
                run.into(),
                RecordedSend {
                    send_id: run.into(),
                    request: json!({"route_decision_id":decision}).into(),
                    project_root: None,
                    scope: None,
                },
            );
        }
        for decision in ["D1", "D2"] {
            store
                .routing_report_register_decision(decision, None, 1)
                .unwrap();
        }

        track_run(&store, "task", &state, "named").unwrap();
        assert_eq!(
            store
                .routing_report_run_decision("task", "named")
                .unwrap()
                .as_deref(),
            Some("D1")
        );
        assert_eq!(
            store.routing_report_run_decision("task", "other").unwrap(),
            None
        );

        // The durable state can already name a run whose binding was never saved.
        // Reconcile it without retrying the named run's insert or an unknown decision.
        let writers_before = store.writer_access_call_count();
        track_runs(&store, "task", &state).unwrap();
        assert_eq!(store.writer_access_call_count() - writers_before, 1);
        assert_eq!(
            store
                .routing_report_run_decision("task", "other")
                .unwrap()
                .as_deref(),
            Some("D2")
        );
        assert_eq!(
            store.routing_report_run_decision("task", "legacy").unwrap(),
            None
        );

        let readers_before = store.connection_access_call_count();
        let writers_before = store.writer_access_call_count();
        track_runs(&store, "task", &state).unwrap();
        assert_eq!(store.connection_access_call_count() - readers_before, 1);
        assert_eq!(
            store.writer_access_call_count(),
            writers_before,
            "replaying the same routed run state must not enter the writer"
        );
    }

    fn counters() -> BrocaUsage {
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
    pub(super) fn ended(
        store: &AlfonsoCoreStore,
        decision: &str,
        run: &str,
        outcome: RouteOutcome,
        now: i64,
    ) {
        store
            .routing_report_register_decision(decision, Some("project"), 0)
            .unwrap();
        let end = serde_json::to_string(&end_report(decision, outcome, None)).unwrap();
        store
            .routing_report_end(decision, run, "task", &end, now, USAGE_WAIT_MS, true)
            .unwrap();
    }
    pub(super) fn used(store: &AlfonsoCoreStore, decision: &str, run: &str, now: i64) {
        let usage = serde_json::to_string(&usage(run, &counters()).unwrap()).unwrap();
        store
            .routing_report_usage(decision, run, "task", &usage, now)
            .unwrap();
    }
    pub(super) async fn flush(store: &AlfonsoCoreStore, recorder: &Arc<Recorder>, now: i64) {
        let recorder: Arc<dyn RouteCooldownRecorder> = recorder.clone();
        sweep(store, &recorder, now).await.unwrap();
    }

    #[tokio::test]
    async fn route_fact_stream_defers_fresh_report_then_falls_back_at_sixty_seconds() {
        let scratch = ScratchDir::new("route-fact-drain");
        let store = open(&scratch);
        let recorder = Arc::new(Recorder::default());
        store.set_routing_reads_route_facts_from_stream(true);
        ended(&store, "D", "R", RouteOutcome::Completed, 1_000);
        flush(&store, &recorder, 601_000).await;
        flush(&store, &recorder, 660_999).await;
        assert!(recorder.sent.lock().unwrap().is_empty());
        flush(&store, &recorder, 661_000).await;
        assert_eq!(
            recorder.sent.lock().unwrap().as_slice(),
            &[json!({"decision_id":"D","outcome":"completed"})]
        );
    }

    #[tokio::test]
    async fn route_fact_publish_ack_keeps_direct_call_until_capability_is_seen() {
        for enabled in [false, true] {
            let scratch = ScratchDir::new("route-fact-ack-drain");
            let store = open(&scratch);
            let recorder = Arc::new(Recorder::default());
            ended(&store, "D", "R", RouteOutcome::Completed, 1_000);
            let run = store
                .routing_report_freezable(601_000, 1)
                .unwrap()
                .remove(0);
            store
                .routing_report_freeze(
                    &run,
                    "outcome",
                    r#"{"decision_id":"D","outcome":"completed"}"#,
                    601_000,
                )
                .unwrap();
            let bus_row = store
                .bus_pending_excluding(&[
                    "room",
                    "wake",
                    "peer",
                    "event",
                    "board",
                    "agent",
                    "flow_install",
                    "late_result",
                    "attribution",
                ])
                .unwrap()
                .unwrap();
            store.set_routing_reads_route_facts_from_stream(enabled);
            store
                .bus_address(
                    bus_row.outbox_seq,
                    "ck.box_test.event.prefrontal-core.route_fact.v1",
                )
                .unwrap();
            store.bus_stamp(bus_row.outbox_seq, 1, 601_001).unwrap();
            flush(&store, &recorder, 601_001).await;
            assert_eq!(recorder.sent.lock().unwrap().len(), usize::from(!enabled));
        }
    }

    #[tokio::test]
    async fn route_fact_oversize_report_is_called_directly_with_and_without_capability() {
        for enabled in [false, true] {
            let scratch = ScratchDir::new("route-fact-large-drain");
            let store = open(&scratch);
            let recorder = Arc::new(Recorder::default());
            ended(&store, "D", "R", RouteOutcome::Completed, 1_000);
            let run = store
                .routing_report_freezable(601_000, 1)
                .unwrap()
                .remove(0);
            let body = json!({"decision_id":"D","outcome":"completed","padding":"x".repeat(4096)});
            store
                .routing_report_freeze(&run, "outcome", &body.to_string(), 601_000)
                .unwrap();
            store.set_routing_reads_route_facts_from_stream(enabled);
            flush(&store, &recorder, 601_000).await;
            assert_eq!(recorder.sent.lock().unwrap().as_slice(), &[body]);
        }
    }

    #[test]
    fn outcome_mapping_exact_bodies_preserves_neutral_rows() {
        for (outcome, expected) in [
            (RouteOutcome::Completed, "completed"),
            (RouteOutcome::ContractError, "contract_error"),
            (RouteOutcome::Error, "interrupted"),
            (RouteOutcome::SessionError, "session_error"),
            (RouteOutcome::Cancelled, "cancelled"),
            (RouteOutcome::Interrupted, "interrupted"),
            (RouteOutcome::LaunchFailed, "launch_failed"),
            (
                RouteOutcome::QuotaExhausted {
                    retry_after_secs: 600,
                },
                "interrupted",
            ),
        ] {
            assert_eq!(
                serde_json::to_value(end_report("D", outcome, None).report).unwrap(),
                json!({"decision_id":"D","outcome":expected})
            );
        }
        let provider = ProviderOutcome {
            credential_id: Some("credential".into()),
            provider_code: Some("ENTITLEMENT_ERROR".into()),
            resets_at_ms: Some(9_000),
            credential_refusal: Some(crate::routing_wire::CredentialRefusal {
                provider_id: "provider".into(),
                credential_id: "credential".into(),
                code: "ENTITLEMENT_ERROR".into(),
            }),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_value(
                end_report("D", RouteOutcome::Interrupted, Some(&provider)).report
            )
            .unwrap(),
            json!({"decision_id":"D","outcome":"interrupted","credential_id":"credential","runner_code":"ENTITLEMENT_ERROR"})
        );
        assert_eq!(
            serde_json::to_value(end_report("D", RouteOutcome::Error, Some(&provider)).report)
                .unwrap(),
            json!({"decision_id":"D","outcome":"interrupted","credential_id":"credential","runner_code":"ENTITLEMENT_ERROR"})
        );
    }

    #[tokio::test]
    async fn permanent_open_report_freezes_once_without_usage_or_account_evidence() {
        for runner_reports in [false, true] {
            let scratch = ScratchDir::new("report-permanent-open");
            let store = open(&scratch);
            let recorder = Arc::new(Recorder::default());
            store
                .routing_report_register_decision("D", None, 0)
                .unwrap();
            let (outcome, provider) = caller_outcome(
                runner_reports,
                RouteOutcome::LaunchFailed,
                Some(ProviderOutcome {
                    provider_code: Some("open_failed".into()),
                    ..Default::default()
                }),
            );
            for _ in 0..2 {
                enqueue_outcome(
                    &store,
                    "D",
                    "unstarted",
                    "task",
                    outcome,
                    provider.as_ref(),
                    None,
                    1_000,
                    false,
                )
                .unwrap();
                flush(&store, &recorder, 1_000).await;
            }
            flush(&store, &recorder, 1_000 + USAGE_WAIT_MS).await;
            assert_eq!(
                recorder.sent.lock().unwrap().as_slice(),
                &[
                    json!({"decision_id":"D", "outcome":"launch_failed", "runner_code":"open_failed"})
                ]
            );
        }
    }

    /// The runner's code alone names a route-open launch refusal: `open_failed` and
    /// `variant_unsupported` are final whatever `detail.class` says.
    #[test]
    fn open_failed_and_variant_unsupported_are_launch_refusals_by_code_alone() {
        for (code, class, expected) in [
            ("open_failed", Some("permanent"), Some("open_failed")),
            ("open_failed", Some("transient"), Some("open_failed")),
            ("open_failed", Some("sideways"), Some("open_failed")),
            ("open_failed", None, Some("open_failed")),
            // Broca's catalog has no row for the model or that variant.
            (
                "variant_unsupported",
                Some("permanent"),
                Some("variant_unsupported"),
            ),
            (
                "variant_unsupported",
                Some("transient"),
                Some("variant_unsupported"),
            ),
            ("variant_unsupported", None, Some("variant_unsupported")),
            ("transient", Some("permanent"), None),
            ("account_selection_refused", Some("permanent"), None),
            ("budget_denied", Some("permanent"), None),
            ("invalid_params", Some("permanent"), None),
        ] {
            let error = crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
                method: "session.send".into(),
                code: code.into(),
                message: "Sample refusal diagnostic".into(),
                detail: class.map(|class| json!({"class":class})),
            };
            assert_eq!(
                crate::llm_runner_consumer::permanent_open_refusal_code(&error),
                expected
            );
        }
    }

    #[tokio::test]
    async fn interrupted_named_run_still_waits_for_usage() {
        let scratch = ScratchDir::new("report-started-interrupted");
        let store = open(&scratch);
        let recorder = Arc::new(Recorder::default());
        store
            .routing_report_register_decision("D", None, 0)
            .unwrap();
        enqueue_outcome(
            &store,
            "D",
            "runner-run",
            "task",
            RouteOutcome::Interrupted,
            None,
            None,
            1_000,
            true,
        )
        .unwrap();
        flush(&store, &recorder, 1_000).await;
        assert!(recorder.sent.lock().unwrap().is_empty());
        flush(&store, &recorder, 1_000 + USAGE_WAIT_MS).await;
        assert_eq!(
            recorder.sent.lock().unwrap().as_slice(),
            &[json!({"decision_id":"D", "outcome":"interrupted"})]
        );
    }

    #[test]
    fn admission_reports_removes_only_stored_runner_holder_blocking_evidence() {
        use crate::routing_wire::CredentialRefusal;
        for (outcome, provider) in [
            (
                RouteOutcome::QuotaExhausted {
                    retry_after_secs: 18,
                },
                None,
            ),
            (
                RouteOutcome::Interrupted,
                Some(ProviderOutcome {
                    account_ref: "key".into(),
                    credential_id: Some("apikey:openai:key".into()),
                    resets_at_ms: Some(9_000_000),
                    ..Default::default()
                }),
            ),
            (
                RouteOutcome::Error,
                Some(ProviderOutcome {
                    account_ref: "key".into(),
                    credential_id: Some("apikey:openai:key".into()),
                    credential_refusal: Some(CredentialRefusal {
                        provider_id: "openai".into(),
                        credential_id: "apikey:openai:key".into(),
                        code: "ENTITLEMENT_ERROR".into(),
                    }),
                    ..Default::default()
                }),
            ),
        ] {
            for state in [
                crate::llm_runner_consumer::admission_reports_tests::run_state(false, true, "run"),
                crate::llm_runner_consumer::admission_reports_tests::run_state(true, false, "run"),
                crate::llm_runner_consumer::LlmRunnerRunState::default(),
            ] {
                let (legacy_outcome, legacy_provider) = caller_outcome(
                    crate::llm_runner_consumer::run_reports_admissions(&state, Some("run")),
                    outcome,
                    provider.clone(),
                );
                assert_eq!(legacy_outcome, outcome);
                assert_eq!(
                    serde_json::to_value(&legacy_provider).unwrap(),
                    serde_json::to_value(&provider).unwrap()
                );
                assert!(legacy_evidence_required(
                    legacy_outcome,
                    legacy_provider.as_ref()
                ));
            }
            let state =
                crate::llm_runner_consumer::admission_reports_tests::run_state(true, true, "run");
            let (owned_outcome, owned_provider) = caller_outcome(
                crate::llm_runner_consumer::run_reports_admissions(&state, Some("run")),
                outcome,
                provider,
            );
            assert!(!matches!(
                owned_outcome,
                RouteOutcome::QuotaExhausted { .. }
            ));
            assert!(owned_provider.is_none());
            assert!(!legacy_evidence_required(
                owned_outcome,
                owned_provider.as_ref()
            ));
            let body = serde_json::to_value(end_report(
                "decision",
                owned_outcome,
                owned_provider.as_ref(),
            ))
            .unwrap();
            assert_eq!(
                body["report"],
                serde_json::json!({"decision_id":"decision", "outcome":"interrupted"})
            );
        }
        for outcome in [
            RouteOutcome::Completed,
            RouteOutcome::Cancelled,
            RouteOutcome::SessionError,
        ] {
            assert_eq!(caller_outcome(true, outcome, None).0, outcome);
        }
    }

    #[test]
    fn launch_kind_usage_bodies_keep_the_old_relay_run_identity_and_parse_serving() {
        for (agent, run) in [
            ("mason", "mason-run"),
            ("explore", "sidekick-run"),
            ("librarian", "gather-run"),
            ("athena", "consult-run"),
            ("spec", "spec-run"),
            ("core", "oneshot-run"),
        ] {
            let task = ManagerTaskRecord {
                agent: Some(agent.into()),
                model_json: Some(r#"{"providerID":"provider","modelID":"model"}"#.into()),
                ..Default::default()
            };
            let old =
                crate::llm_runner_consumer::broca_run_usage_facts(&task, run, &counters(), 1_000)
                    .unwrap();
            let mut report = end_report("D", RouteOutcome::Completed, None).report;
            report.usage = Some(usage(run, &counters()).unwrap());
            let body = serde_json::to_value(&report).unwrap();
            assert_eq!(
                body,
                json!({"decision_id":"D","outcome":"completed","usage":{"run_id":run,"input_tokens":300,"cached_input_tokens":40,"cache_write_tokens":20,"output_tokens":100,"reasoning_tokens":80}})
            );
            assert_eq!(
                old.message_id.strip_prefix("broca-run:"),
                body["usage"]["run_id"].as_str()
            );
            let groups = vec![
                "report_usage_run_id".to_owned(),
                "report_outcomes".to_owned(),
                "observe_backoff".to_owned(),
            ];
            cortexkit_role_routing::report::parse_report_request_serving(&body, &groups).unwrap();
        }
        for run in [
            "".to_owned(),
            "a".repeat(129),
            "bad\nrun".to_owned(),
            "bad\u{0}run".to_owned(),
        ] {
            assert!(usage(&run, &counters()).is_err());
        }
        assert!(usage(&"a".repeat(128), &counters()).is_ok());
    }

    #[tokio::test]
    async fn two_usage_runs_and_reverse_late_usage_survive_lost_reply_restart() {
        let scratch = ScratchDir::new("report-reverse-late-usage");
        let store = open(&scratch);
        let recorder = Arc::new(Recorder::default());
        recorder
            .replies
            .lock()
            .unwrap()
            .push_back(Err(ReportDeliveryError::Retryable("lost reply".into())));
        ended(&store, "D", "R1", RouteOutcome::Error, 1_000);
        ended(&store, "D", "R2", RouteOutcome::Completed, 2_000);
        flush(&store, &recorder, 601_000).await;
        assert_eq!(
            recorder.sent.lock().unwrap().as_slice(),
            &[json!({"decision_id":"D","outcome":"interrupted"})]
        );
        let frozen = recorder.sent.lock().unwrap()[0].to_string();
        drop(store);
        let store = open(&scratch);
        used(&store, "D", "R2", 602_000);
        flush(&store, &recorder, 602_000).await;
        used(&store, "D", "R1", 603_000);
        flush(&store, &recorder, 603_000).await;
        flush(&store, &recorder, 661_000).await;
        let bodies = recorder.sent.lock().unwrap();
        assert_eq!(bodies.len(), 4);
        assert_eq!(bodies[0].to_string(), frozen);
        assert_eq!(bodies[3].to_string(), frozen);
        assert_eq!(bodies[1]["usage"]["run_id"], "R2");
        assert_eq!(bodies[1]["outcome"], "completed");
        assert_eq!(bodies[2]["usage"]["run_id"], "R1");
        assert_eq!(bodies[2]["outcome"], "interrupted");
    }

    #[tokio::test]
    async fn usage_never_arriving_and_two_usageless_runs_freeze_only_first_end() {
        for second in [RouteOutcome::Completed, RouteOutcome::Error] {
            let scratch = ScratchDir::new("report-no-usage");
            let store = open(&scratch);
            let recorder = Arc::new(Recorder::default());
            ended(&store, "D", "R1", RouteOutcome::Completed, 1_000);
            ended(&store, "D", "R2", second, 2_000);
            flush(&store, &recorder, 600_999).await;
            assert!(recorder.sent.lock().unwrap().is_empty());
            flush(&store, &recorder, 601_000).await;
            drop(store);
            let store = open(&scratch);
            flush(&store, &recorder, 1_000_000).await;
            assert_eq!(
                recorder.sent.lock().unwrap().as_slice(),
                &[json!({"decision_id":"D","outcome":"completed"})]
            );
        }
    }
}

#[cfg(test)]
mod delivery_fault_tests {
    use super::tests::{ended, flush, open, used, Recorder};
    use super::*;
    use prefrontal_core_store::ScratchDir;
    use serde_json::json;

    #[tokio::test]
    async fn only_the_periodic_recovery_pass_prunes_finished_reports() {
        let scratch = ScratchDir::new("report-periodic-retention");
        let store = open(&scratch);
        let recorder = Arc::new(Recorder::default());
        ended(&store, "finished", "R1", RouteOutcome::Completed, 1_000);
        used(&store, "finished", "R1", 1_000);
        ended(&store, "late", "R2", RouteOutcome::Completed, 1_000);
        flush(&store, &recorder, 1_000).await;
        let now = 1_000 + prefrontal_core_store::routing_report::REPORT_RETENTION_MS + 1;
        flush(&store, &recorder, now).await;
        assert!(
            store.routing_report_is_registered("finished").unwrap(),
            "request-path sweeps must not prune"
        );
        let route: Arc<dyn RouteCooldownRecorder> = recorder;
        recovery_sweep(&store, &route, now).await.unwrap();
        assert!(!store.routing_report_is_registered("finished").unwrap());
        assert!(
            store.routing_report_is_registered("late").unwrap(),
            "late usage remains protected regardless of age"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_delivery_does_not_skip_the_next_minutes_recovery_pass() {
        let scratch = ScratchDir::new("report-recovery-budget");
        let store = open(&scratch);
        let recorder = Arc::new(Recorder::default());
        recorder
            .stall
            .store(true, std::sync::atomic::Ordering::Relaxed);
        ended(&store, "D", "R", RouteOutcome::Completed, 1_000);
        used(&store, "D", "R", 1_000);
        let route: Arc<dyn RouteCooldownRecorder> = recorder.clone();
        assert!(recovery_sweep(&store, &route, 1_000)
            .await
            .unwrap_err()
            .contains("budget expired"));
        assert_eq!(store.routing_report_due(60_999, 128).unwrap().len(), 0);
        recorder
            .stall
            .store(false, std::sync::atomic::Ordering::Relaxed);
        recovery_sweep(&store, &route, 61_000).await.unwrap();
        let bodies = recorder.sent.lock().unwrap();
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0].to_string(), bodies[1].to_string());
        assert!(store.routing_report_due(i64::MAX, 128).unwrap().is_empty());
    }

    #[tokio::test]
    async fn terminal_refusals_are_not_retried_after_restart() {
        for code in ["report_conflict", "unknown_decision", "invalid_request"] {
            let scratch = ScratchDir::new("report-terminal-once");
            let store = open(&scratch);
            let recorder = Arc::new(Recorder::default());
            recorder
                .replies
                .lock()
                .unwrap()
                .push_back(Err(ReportDeliveryError::Terminal(code.into())));
            ended(&store, "D", "R", RouteOutcome::Error, 1_000);
            used(&store, "D", "R", 1_001);
            flush(&store, &recorder, 1_001).await;
            drop(store);
            let store = open(&scratch);
            flush(&store, &recorder, i64::MAX).await;
            assert_eq!(recorder.sent.lock().unwrap().len(), 1, "{code}");
            assert!(store.routing_report_due(i64::MAX, 128).unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn crash_after_dispatch_and_lost_request_retry_the_same_frozen_bytes() {
        let scratch = ScratchDir::new("report-crash-dispatch");
        let store = open(&scratch);
        let recorder = Arc::new(Recorder::default());
        recorder
            .replies
            .lock()
            .unwrap()
            .push_back(Err(ReportDeliveryError::Retryable("lost request".into())));
        ended(&store, "D", "R", RouteOutcome::Error, 1_000);
        used(&store, "D", "R", 1_001);
        flush(&store, &recorder, 1_001).await;
        let frozen = recorder.sent.lock().unwrap()[0].to_string();
        let row = store.routing_report_due(61_001, 128).unwrap().remove(0);
        assert_eq!(
            row.body_json, frozen,
            "the persisted body must be the exact bytes dispatched"
        );
        assert!(store.routing_report_begin_attempt(&row, 61_001).unwrap());
        // Routing applied these exact bytes, but core crashed before writing its receipt.
        recorder
            .sent
            .lock()
            .unwrap()
            .push(serde_json::from_str(&row.body_json).unwrap());
        drop(store);
        let store = open(&scratch);
        flush(&store, &recorder, 121_000).await;
        assert_eq!(recorder.sent.lock().unwrap().len(), 2);
        flush(&store, &recorder, 121_001).await;
        flush(&store, &recorder, 181_001).await;
        let bodies = recorder.sent.lock().unwrap();
        assert_eq!(bodies.len(), 3);
        assert!(bodies.iter().all(|body| body.to_string() == frozen));
    }

    #[test]
    fn frozen_model_checks_use_broca_placement_not_the_routing_harness_label() {
        for (module, matches) in [("broca", true), ("thalamus-harness", false)] {
            let frozen = json!({"runner":{"module":module,"harness":"broca-uncapped","provider":"p","model":"m"}});
            let mut chosen = frozen.clone();
            chosen["runner"]["harness"] = json!("broca");
            assert_eq!(frozen_model_matches(&frozen, &chosen), matches);
        }
    }

    #[test]
    fn frozen_model_checks_do_not_substitute_route_variant_runner_or_tier() {
        let frozen = json!({"providerID":"p","modelID":"m","variant":"high","runner":{"module":"runner-a","provider":"native","model":"m","auth":{"account":"account-A","credential_id":"credential-A"}},"service_tier_chosen":"fast"});
        assert!(frozen_model_matches(&frozen, &frozen));
        let mut refreshed = frozen.clone();
        refreshed["runner"]["auth"] = json!({"account":"account-B","credential_id":"credential-B"});
        assert!(frozen_model_matches(&frozen, &refreshed));
        refreshed["runner"]["module"] = json!("runner-b");
        assert!(!frozen_model_matches(&frozen, &refreshed));
        assert!(frozen_model_matches(
            &json!({"provider":"native","model":"m","module":"runner-a"}),
            &frozen
        ));
        assert!(!frozen_model_matches(
            &json!({"provider":"native","model":"m","module":"runner-b"}),
            &frozen
        ));
        for (field, bad) in [
            ("providerID", json!("other")),
            ("modelID", json!("other")),
            ("variant", json!("low")),
            (
                "runner",
                json!({"module":"runner-a","provider":"native","model":"other"}),
            ),
            ("service_tier_chosen", json!("standard")),
        ] {
            let mut chosen = frozen.clone();
            chosen[field] = bad;
            assert!(!frozen_model_matches(&frozen, &chosen), "{field}");
        }
        assert!(frozen_model_matches(
            &json!({"provider":"native","model":"m","variant":"high"}),
            &frozen
        ));
        assert!(!frozen_model_matches(
            &json!({"provider":"native","model":"different"}),
            &frozen
        ));
    }
}

#[cfg(test)]
mod routing_state_tests {
    use super::*;
    use serde_json::json;

    // The extend-only merge of a duplicate quota fence belongs to routing's store
    // and is tested there; core checks only who reports and what it carries.
    #[test]
    fn kimi_limit_reports_obey_send_holder_and_carry_no_invented_reset() {
        use crate::llm_runner_consumer::{
            admission_reports_tests, kimi_limit_tests, run_reports_admissions,
        };
        for (_, after) in kimi_limit_tests::PAIRS {
            let quota = crate::llm_runner_consumer::broca_quota_exhaustion(
                &kimi_limit_tests::error(after),
                1_000,
            )
            .unwrap();
            let provider = quota.provider_outcome().unwrap();
            for runner_chose in [false, true] {
                let state = admission_reports_tests::run_state(runner_chose, true, "run");
                let (outcome, report) = caller_outcome(
                    run_reports_admissions(&state, Some("run")),
                    RouteOutcome::Interrupted,
                    Some(provider.clone()),
                );
                assert_eq!(outcome, RouteOutcome::Interrupted);
                assert_eq!(report.is_none(), runner_chose);
                if let Some(report) = report {
                    assert_eq!(
                        report.credential_id.as_deref(),
                        Some(kimi_limit_tests::CREDENTIAL)
                    );
                    assert_eq!(report.resets_at_ms, None);
                    assert!(legacy_evidence_required(outcome, Some(&report)));
                }
            }
        }
    }

    #[test]
    fn every_core_outcome_keeps_the_recorded_cooldown_penalty_affinity_and_fences() {
        for outcome in [
            RouteOutcome::Completed,
            RouteOutcome::ContractError,
            RouteOutcome::Error,
            RouteOutcome::SessionError,
            RouteOutcome::Cancelled,
            RouteOutcome::Interrupted,
            RouteOutcome::LaunchFailed,
            RouteOutcome::QuotaExhausted {
                retry_after_secs: 600,
            },
        ] {
            let body = serde_json::to_value(end_report("D", outcome, None).report).unwrap();
            cortexkit_role_routing::report::parse_report_request_serving(
                &body,
                cortexkit_role_routing::capabilities::KNOWN,
            )
            .unwrap();
            crate::routing_fixture_bodies::assert_request(
                "report_outcome",
                json!({"outcome":outcome.as_str(),"body":body}),
            );
        }
    }
}

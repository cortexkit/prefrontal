use std::time::Duration;

use async_trait::async_trait;
use cortexkit_role_llm_runner::{
    ops::{RUN_TOOL_CALLS, SESSION_SEND_STATUS},
    send::delivered_as,
    tool_calls::{outcomes, ToolCallsPage},
};
use prefrontal_base::inbox::runner_head::awaiting_delivery_receipt;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core_store::runner_head::RunnerHeadSubscriptionBinding;
use tokio::time::Instant;

use super::{json, ErrorBody, ManagerRuntime, Value, Work};

pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const PROBE_INTERVAL: Duration = Duration::from_millis(100);

enum OrderingProof {
    BrocaOpenCall,
    ProviderOpenCall,
}

fn ordering_proof(binding: &RunnerHeadSubscriptionBinding) -> Option<OrderingProof> {
    match (binding.runner_module.as_str(), binding.harness.as_str()) {
        ("broca", "broca") => Some(OrderingProof::BrocaOpenCall),
        ("thalamus-harness", "opencode2" | "pi" | "claude-code") => {
            Some(OrderingProof::ProviderOpenCall)
        }
        _ => None,
    }
}

#[async_trait]
pub(crate) trait DeliveryReader: Sync {
    async fn read(
        &self,
        binding: &RunnerHeadSubscriptionBinding,
        method: &str,
        request: Value,
    ) -> Result<Option<Value>, ErrorBody>;
}

#[async_trait]
impl DeliveryReader for ManagerRuntime {
    async fn read(
        &self,
        binding: &RunnerHeadSubscriptionBinding,
        method: &str,
        request: Value,
    ) -> Result<Option<Value>, ErrorBody> {
        self.runner_head_ask_read(binding, method, request).await
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ProbeCall<'a> {
    Direct(&'a str),
    ProgramOuter(&'a str),
}

impl<'a> ProbeCall<'a> {
    fn key(self) -> &'a str {
        match self {
            Self::Direct(key) | Self::ProgramOuter(key) => key,
        }
    }
}

pub(crate) struct Probe<'a> {
    pub binding: &'a RunnerHeadSubscriptionBinding,
    pub reader: &'a dyn DeliveryReader,
    pub call: ProbeCall<'a>,
    pub deadline: Instant,
    pub still_waiting: &'a (dyn Fn() -> bool + Sync),
}

/// A runner receipt confirming that the wake delivered this revision of the
/// question before the tool call. It is never accepted from tool arguments.
pub(crate) struct ObservedAskWake {
    ask_id: String,
    revision: i64,
}

impl ObservedAskWake {
    pub(crate) fn matches(&self, ask_id: &str, revision: i64) -> bool {
        self.ask_id == ask_id && self.revision == revision
    }
}

pub(super) async fn observe_campaign_ask(work: &Work<'_>, target: &str) -> Option<ObservedAskWake> {
    use prefrontal_core_module::manager_runtime::work_delivery_items::campaign_prompt_target;

    work.ask_wake_probe.as_ref()?;
    let text = work.arg_str("prompt")?.trim();
    if text.is_empty() || work.arg("answers").is_some() {
        return None;
    }
    let store = work.state.store.as_ref();
    // This lookup cannot store an addendum or answer. Dispatch selects the ask
    // again and uses the proof only if the request and its revision still match.
    let candidate = campaign_prompt_target(store, target).ok()??;
    if candidate["code"] != "awaiting_campaign_answer" {
        return None;
    }
    let id = candidate["ask_id"].as_str()?;
    let ask = store.get(id).ok()??;
    if ask.parent_session_id.as_deref() != Some(work.session()) {
        return None;
    }
    let wire = store.ask_wire_projection(&ask).ok()?;
    crate::dispatch::campaign_ask_unseen_refusal(store, &ask, &wire, target, text, work.now)
        .ok()??;
    observed_during_run(work, &wire)
        .await
        .then(|| ObservedAskWake {
            ask_id: id.to_owned(),
            revision: wire["revision"].as_i64().unwrap_or(1),
        })
}

/// Whether a notice with this revision's full question went out to the calling
/// chat and only its receipt is missing. A runner can report the receipt many
/// seconds after the head read the notice. An answer that names the question's
/// own id then proves that the head read it, because the id is in that notice.
/// Words sent to the worker or its item don't, so they need `observed_during_run`.
pub(super) fn notice_on_its_way(work: &Work<'_>, ask: &Value) -> bool {
    let (Some(probe), Some(id)) = (&work.ask_wake_probe, ask["requestID"].as_str()) else {
        return false;
    };
    let revision = ask["revision"].as_i64().unwrap_or(1);
    probe.binding.native_session == work.session()
        && work
            .state
            .store
            .inbox_runner_head_ask_sends(probe.binding, id, revision, work.now)
            .is_ok_and(|sends| !sends.is_empty())
}

pub(super) async fn observed_during_run(work: &Work<'_>, ask: &Value) -> bool {
    let Some(probe) = &work.ask_wake_probe else {
        return false;
    };
    let Some(proof) = ordering_proof(probe.binding) else {
        return false;
    };
    if !(probe.still_waiting)() || probe.binding.native_session != work.session() {
        return false;
    }
    let Some(id) = ask["requestID"].as_str() else {
        return false;
    };
    let revision = ask["revision"].as_i64().unwrap_or(1);
    let Ok(sends) =
        work.state
            .store
            .inbox_runner_head_ask_sends(probe.binding, id, revision, work.now)
    else {
        return false;
    };
    tokio::time::timeout_at(probe.deadline, async {
        let mut sends = sends;
        while !sends.is_empty() {
            let mut pending = Vec::new();
            for send in sends {
                if !(probe.still_waiting)() {
                    return false;
                }
                let Ok(Some(status)) = probe
                    .reader
                    .read(probe.binding, SESSION_SEND_STATUS, json!({"send_id":send}))
                    .await
                else {
                    continue;
                };
                if awaiting_delivery_receipt(&status) {
                    pending.push(send);
                    continue;
                }
                let delivered = &status["delivered"];
                let Some(reference) = delivered["ref"].as_str().filter(|id| !id.is_empty()) else {
                    continue;
                };
                // A tool result or turn note can carry a notice for this call.
                // The call cannot use its own undelivered result as evidence.
                if !delivered["call_key"].is_null()
                    || !delivered["call_carrier"].is_null()
                    || !delivered["carrier"].is_null()
                {
                    continue;
                }
                let ordered = match (delivered["as"].as_str(), &proof) {
                    // A step receipt need not name its run. A program's inner
                    // call is invisible to the runner, so only a turn receipt
                    // lets us check the recorded outer call in the right run.
                    (Some(delivered_as::STEP), _)
                        if matches!(probe.call, ProbeCall::ProgramOuter(_)) =>
                    {
                        false
                    }
                    (Some(delivered_as::STEP), OrderingProof::BrocaOpenCall) => {
                        // A step receipt's `ref` names the stored message row,
                        // never a run. The run that carried the step is
                        // `run_id`; without it there is no run to check the
                        // open call against, so the receipt proves no order.
                        match status["run_id"].as_str().filter(|run| !run.is_empty()) {
                            Some(run) if status["state"] == "active" => {
                                call_still_open(probe, run).await
                            }
                            _ => false,
                        }
                    }
                    (Some(delivered_as::STEP), OrderingProof::ProviderOpenCall) => {
                        // Agent Runner injects the wake as a host message only
                        // after outstanding calls resolve. The receipt names
                        // that message, not the run.
                        matches!(
                            status["state"].as_str(),
                            Some("active" | "paused" | "finished")
                        )
                    }
                    (Some(delivered_as::TURN), proof)
                        if matches!(status["state"].as_str(), Some("active" | "finished"))
                            && status["run_id"] == reference =>
                    {
                        // A turn receipt names the run started by the wake, and
                        // stays the same after that run finishes. Agent Runner
                        // cannot start it while an earlier call is open; Broca
                        // needs the open-call check against that exact run.
                        match (proof, probe.call) {
                            (OrderingProof::BrocaOpenCall, _) | (_, ProbeCall::ProgramOuter(_)) => {
                                call_still_open(probe, reference).await
                            }
                            (OrderingProof::ProviderOpenCall, ProbeCall::Direct(_)) => true,
                        }
                    }
                    _ => false,
                };
                if ordered {
                    return (probe.still_waiting)() && Instant::now() < probe.deadline;
                }
            }
            sends = pending;
            if !sends.is_empty() {
                tokio::time::sleep(PROBE_INTERVAL).await;
            }
        }
        false
    })
    .await
    .unwrap_or(false)
}

async fn call_still_open(probe: &Probe<'_>, run: &str) -> bool {
    // Read calls after status, not before. Broca can seal a call before core
    // replies (timeout, yield or scope end), then start a step with the steer.
    let mut after = None;
    loop {
        let request = match &after {
            Some(cursor) => json!({"run_id":run,"after":cursor}),
            None => json!({"run_id":run}),
        };
        let Ok(Some(page)) = probe
            .reader
            .read(probe.binding, RUN_TOOL_CALLS, request)
            .await
        else {
            return false;
        };
        let Ok(page) = serde_json::from_value::<ToolCallsPage>(page) else {
            return false;
        };
        if page.run_id != run {
            return false;
        }
        if let Some(call) = page
            .calls
            .iter()
            .find(|c| c.call_key.as_deref() == Some(probe.call.key()))
        {
            return call.outcome == outcomes::INDETERMINATE
                && call.result_ordinal.is_none()
                && call.result_bytes.is_none();
        }
        if page.next.is_none() || page.next == after {
            return false;
        }
        after = page.next;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_base::thalamus_output_limit_samples::{answer, RUN_ID, TOOL_CALLS};

    struct CapturedPage(Value);

    #[async_trait]
    impl DeliveryReader for CapturedPage {
        async fn read(
            &self,
            _: &RunnerHeadSubscriptionBinding,
            method: &str,
            request: Value,
        ) -> Result<Option<Value>, ErrorBody> {
            assert_eq!(method, RUN_TOOL_CALLS);
            assert_eq!(request, json!({"run_id": self.0["run_id"]}));
            Ok(Some(self.0.clone()))
        }
    }

    #[tokio::test]
    async fn thalamus_tool_result_errors_run_tool_calls_are_terminal() {
        use prefrontal_base::thalamus_tool_result_errors_samples::samples;

        for (name, sample) in samples() {
            let (harness, _) = name.split_once('-').unwrap();
            let failed = name.ends_with("-true");
            let page = CapturedPage(sample["run_tool_calls"].clone());
            let decoded: ToolCallsPage = serde_json::from_value(page.0.clone())
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            let [call] = decoded.calls.as_slice() else {
                panic!("{name}: expected one call");
            };
            assert_eq!(
                call.outcome,
                if failed { "failed" } else { "succeeded" },
                "{name}"
            );
            assert_eq!(call.name, "probe_no_properties", "{name}");
            assert_eq!(call.args, json!({}), "{name}");
            assert_eq!(call.dispatched_to.as_deref(), Some("aft"), "{name}");
            assert_eq!(
                call.result_ordinal,
                page.0["calls"][0]["result_ordinal"].as_u64(),
                "{name}"
            );
            assert_eq!(
                call.result_bytes,
                Some(if harness == "opencode2" && failed {
                    95
                } else {
                    91
                }),
                "{name}"
            );

            let binding = RunnerHeadSubscriptionBinding {
                agent_id: "head".into(),
                runner_module: "thalamus-harness".into(),
                harness: harness.into(),
                native_session: "session".into(),
                project_root: "/synthetic".into(),
                plan_identity: "test".into(),
                adopted_at_ms: None,
            };
            let key = call.call_key.as_deref().unwrap();
            let probe = Probe {
                binding: &binding,
                reader: &page,
                call: ProbeCall::Direct(key),
                deadline: Instant::now() + PROBE_TIMEOUT,
                still_waiting: &|| true,
            };
            assert!(
                !call_still_open(&probe, &decoded.run_id).await,
                "{name}: {key}"
            );
        }
    }

    #[tokio::test]
    async fn broca_tool_routes_1128_calls_with_recorded_outcomes_are_not_open() {
        use cortexkit_role_llm_runner::wire::read_reply;

        let binding = RunnerHeadSubscriptionBinding {
            agent_id: "head".into(),
            runner_module: "broca".into(),
            harness: "broca".into(),
            native_session: "session".into(),
            project_root: "/synthetic".into(),
            plan_identity: "test".into(),
            adopted_at_ms: None,
        };
        for (bytes, run, call_id, expected_outcome, dispatched) in [
            (
                include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../test-vectors/broca-tool-routes-1128/run_tool_calls.reply.json"
                ))
                .as_slice(),
                "run-sid-Example000000000000002",
                "model-call-1",
                outcomes::SUCCEEDED,
                true,
            ),
            (
                include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../test-vectors/broca-tool-routes-1128/interrupted_run_tool_calls.reply.json"
                ))
                .as_slice(),
                "run-sid-Example000000000000001",
                "unsent-successor",
                "not_executed",
                false,
            ),
            (
                include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../test-vectors/broca-tool-routes-1128/run_tool_calls_answered_error.reply.json"
                ))
                .as_slice(),
                "run-sid-Example000000000000003",
                "answered-error",
                "failed",
                true,
            ),
        ] {
            let decoded: ToolCallsPage = read_reply(bytes).unwrap();
            assert_eq!(decoded.run_id, run);
            let call = decoded.calls.iter().find(|c| c.tool_call_id == call_id).unwrap();
            assert_eq!(call.name, "read");
            assert_eq!(call.args, json!({"path":"notes.txt"}));
            assert_eq!(call.outcome, expected_outcome);
            assert_eq!(call.result_ordinal, Some(3));
            assert_eq!(
                call.dispatched_to.as_deref(),
                dispatched.then_some("fed:0123456789abcdef0123456789abcdef:aft")
            );
            assert_eq!(
                call.tool_route,
                dispatched.then(|| cortexkit_role_llm_runner::tool_routes::ToolRoute::new("machine", "laptop"))
            );
            let page = CapturedPage(read_reply(bytes).unwrap());
            let probe = Probe {
                binding: &binding,
                reader: &page,
                call: ProbeCall::Direct(call.call_key.as_deref().unwrap()),
                deadline: Instant::now() + PROBE_TIMEOUT,
                still_waiting: &|| true,
            };
            assert!(!call_still_open(&probe, run).await, "{call_id}");
        }
    }

    #[tokio::test]
    async fn thalamus_run_tool_calls_decodes_incomplete_and_retains_dispatch_receipt() {
        let page = CapturedPage(answer(TOOL_CALLS));
        let decoded: ToolCallsPage = serde_json::from_value(page.0.clone()).unwrap();
        assert_eq!(decoded.run_id, RUN_ID);
        assert_eq!(decoded.calls.len(), 6);
        assert_eq!(
            decoded
                .calls
                .iter()
                .filter(|call| call.outcome == "succeeded")
                .count(),
            1
        );
        let binding = RunnerHeadSubscriptionBinding {
            agent_id: "head".into(),
            runner_module: "thalamus-harness".into(),
            harness: "opencode2".into(),
            native_session: "session".into(),
            project_root: "/synthetic".into(),
            plan_identity: "test".into(),
            adopted_at_ms: None,
        };
        let raw_calls = page.0["calls"].as_array().unwrap();
        for call in &decoded.calls {
            let call_key = call.call_key.as_deref().unwrap();
            let raw = raw_calls
                .iter()
                .find(|raw| raw["call_key"] == call_key)
                .unwrap();
            if call_key == "m0902/call-2" {
                assert_eq!(call.outcome, "succeeded");
                assert_eq!(raw["dispatched_to"], "aft");
                assert_eq!(call.result_ordinal, Some(4));
            } else {
                assert_eq!(call.outcome, "not_executed");
                let reason = (call_key != "m0905/call-5").then_some("arguments_incomplete");
                assert_eq!(raw["reason"].as_str(), reason, "{call_key}");
                assert!(raw.get("dispatched_to").is_none());
            }
            let probe = Probe {
                binding: &binding,
                reader: &page,
                call: ProbeCall::Direct(call_key),
                deadline: Instant::now() + PROBE_TIMEOUT,
                still_waiting: &|| true,
            };
            assert!(!call_still_open(&probe, RUN_ID).await, "{call_key}");
        }
    }
}

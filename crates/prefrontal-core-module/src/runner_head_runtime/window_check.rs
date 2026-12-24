use super::{RunnerHeadObservationPort, ScopedRunnerHeadObservationPort};
use crate::{inbox::runner_head::RunnerHeadSender, manager_runtime::ManagerRuntime};
use cortexkit_role_llm_runner::{
    errors::{SEND_RETRACTED, UNKNOWN_SEND},
    live::LiveEvent,
    run::RunState,
    send::states::TEMPLATE_PART_GONE,
};
use prefrontal_base::window_check::{Canaries, CanaryResult, LiveAgents, Reply, Request, Stage};
use prefrontal_core_store::owned_execution_stall::TERMINAL_RUN_STATES;
use prefrontal_core_store::runner_head::{RunnerHeadBinding, RunnerHeadSubscriptionBinding};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::ErrorBody;
use tokio::{sync::Mutex, time::Instant};

mod plan;
mod runner;
use runner::{CanaryRunner, ScopedCanaryRunner};

#[cfg(any(test, feature = "test-support"))]
pub use runner::CanaryRunner as TestCanaryRunner;

const BROCA: (&str, &str) = ("broca", "broca");
const AGENT_RUNNER: (&str, &str) = ("thalamus-harness", "opencode2");
const RECEIPT_POLL_INTERVAL: Duration = Duration::from_secs(1);
type Failure = (Stage, &'static str);
const DEADLINE: Failure = (
    Stage::Deadline,
    "the check's deadline passed before the canary turn finished",
);
const BUSY: Failure = (Stage::Send, "busy");
const SEND: Failure = (
    Stage::Send,
    "prefrontal couldn't deliver the canary message to its head",
);
const START: Failure = (
    Stage::TurnStart,
    "the runner accepted the message but started no turn for it",
);
const TOOL: Failure = (
    Stage::ToolCall,
    "the canary turn made no successful AFT read call",
);
const ANSWER: Failure = (
    Stage::Answer,
    "the canary's final answer didn't contain this check's nonce",
);

#[derive(Clone, Default)]
pub(crate) struct CanarySlots {
    broca: Arc<Mutex<Option<PendingSend>>>,
    agent_runner: Arc<Mutex<Option<PendingSend>>>,
    #[cfg(any(test, feature = "test-support"))]
    port: Arc<std::sync::Mutex<Option<Arc<dyn CanaryRunner>>>>,
}

struct PendingSend {
    session: String,
    send_id: String,
}

pub(super) fn store_error(_: prefrontal_core_store::CoreStoreError) -> ErrorBody {
    ErrorBody::new(
        "window_check_store",
        "window.check couldn't read prefrontal's store, so it checked nothing. Try again; prefrontal's log names the store error.",
    )
}

fn elapsed(started: Instant) -> u64 {
    started.elapsed().as_millis().try_into().unwrap_or(u64::MAX)
}

fn result(outcome: Result<(), Failure>, started: Instant) -> CanaryResult {
    let elapsed_ms = elapsed(started);
    match outcome {
        Ok(()) => CanaryResult::Pass { elapsed_ms },
        Err((stage, detail)) => CanaryResult::Fail {
            stage,
            detail,
            elapsed_ms,
        },
    }
}

impl ManagerRuntime {
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_test_window_canary_runner(&self, runner: Arc<dyn TestCanaryRunner>) {
        *self.window_canaries.port.lock().unwrap() = Some(runner);
    }

    pub(crate) fn register_window_canary(
        &self,
        agent: &str,
        runner: &str,
        harness: &str,
    ) -> Result<(), ErrorBody> {
        if ![BROCA, AGENT_RUNNER].contains(&(runner, harness)) {
            return Err(ErrorBody::new(
                "invalid_params",
                "A window canary runs on Broca, or on Agent Runner with OpenCode 2. Nothing was marked.",
            ));
        }
        if !self
            .store
            .mark_new_runner_head_canary(agent, runner)
            .map_err(store_error)?
        {
            return Err(ErrorBody::new(
                "canary_binding_conflict",
                "This agent already has a head plan, so it can't become a window canary. Create a new agent for the canary.",
            ));
        }
        Ok(())
    }

    pub(super) async fn confine_window_canary_plan<
        P: crate::fetch_plan::preflight::PreflightPort,
    >(
        &self,
        agent: &str,
        spec: &mut crate::fetch_plan::plan::PlanSpec,
        preflighter: &crate::fetch_plan::preflight::Preflighter<P>,
        root: &std::path::Path,
    ) -> Result<bool, ErrorBody> {
        if !self
            .store
            .runner_head_is_canary(agent)
            .map_err(store_error)?
        {
            return Ok(false);
        }
        let outcome = plan::confine_plan(spec, preflighter, root).await;
        self.store
            .record_canary_read_plan_refused(agent, outcome.is_err())
            .map_err(store_error)?;
        outcome.map(|()| true)
    }

    pub async fn window_check(self: &Arc<Self>, params: Value) -> Result<Value, ErrorBody> {
        let request = Request::decode(params)?;
        let deadline = Instant::now() + Duration::from_millis(request.deadline_ms);
        let residences_held_here = self
            .store
            .live_residences_held_here()
            .map_err(store_error)?
            .ok_or_else(|| {
                ErrorBody::new(
                    "machine_id_unavailable",
                    "window.check can't count agents held here yet: the daemon hasn't told prefrontal this computer's machine id. Try again after prefrontal finishes starting.",
                )
            })?;
        let bindings = self
            .store
            .live_runner_head_subscription_bindings()
            .map_err(store_error)?;
        let emitter = self.session_liveness_emitter();
        let tracked = tokio::time::timeout_at(deadline, emitter.snapshot_sessions())
            .await
            .map_err(|_| {
                ErrorBody::new(
                    "window_check_deadline",
                    "window.check couldn't read prefrontal's live sessions before its deadline. Try again with a longer deadline.",
                )
            })?;
        let tracked: HashSet<_> = tracked
            .iter()
            .map(|entry| (entry.harness.as_str(), entry.session_id.as_str()))
            .collect();
        let live_head_sessions = bindings
            .iter()
            .filter(|head| tracked.contains(&(head.harness.as_str(), head.native_session.as_str())))
            .count();
        let canary = if request.canary {
            let nonce = crate::scenario::nonce()?;
            let (broca, agent_runner) = tokio::join!(
                self.check_runner(
                    &bindings,
                    BROCA,
                    &self.window_canaries.broca,
                    &nonce,
                    deadline
                ),
                self.check_runner(
                    &bindings,
                    AGENT_RUNNER,
                    &self.window_canaries.agent_runner,
                    &nonce,
                    deadline
                ),
            );
            Some(Canaries {
                broca,
                agent_runner,
            })
        } else {
            None
        };
        Ok(serde_json::to_value(Reply {
            live_agents: LiveAgents {
                residences_held_here,
                live_head_sessions,
            },
            canary,
        })
        .expect("window check reply serializes"))
    }

    async fn check_runner(
        self: &Arc<Self>,
        bindings: &[RunnerHeadSubscriptionBinding],
        (module, harness): (&str, &str),
        slot: &Arc<Mutex<Option<PendingSend>>>,
        nonce: &str,
        deadline: Instant,
    ) -> CanaryResult {
        let started = Instant::now();
        let binding = match self.select_canary(bindings, module, harness) {
            Ok(Selected::Canary(binding)) => *binding,
            Ok(Selected::Nothing(detail)) => {
                return CanaryResult::Skipped {
                    detail,
                    elapsed_ms: elapsed(started),
                }
            }
            Err(error) => return result(Err(error), started),
        };
        let Ok(mut permit) = slot.try_lock() else {
            return result(Err(BUSY), started);
        };
        #[cfg(any(test, feature = "test-support"))]
        let test_runner = self.window_canaries.port.lock().unwrap().clone();
        let runner: Arc<dyn CanaryRunner> =
            Arc::new(ScopedCanaryRunner::new(self.clone(), binding.clone()));
        #[cfg(any(test, feature = "test-support"))]
        let runner = test_runner.unwrap_or(runner);
        if let Some(earlier) = permit.as_ref() {
            if earlier.session == binding.native_session {
                // A deadline or closed stream may leave a send in flight. Do not
                // send another canary until the runner confirms it settled.
                let settled = tokio::time::timeout_at(
                    deadline,
                    pending_send_settled(runner.as_ref(), &binding, earlier),
                )
                .await
                .is_ok_and(|settled| settled);
                if !settled {
                    return result(Err(BUSY), started);
                }
            }
            *permit = None;
        }
        // The deadline drops the canary future, not the marker for its send.
        // The marker lets the next check reconcile after the slot is released.
        result(
            tokio::time::timeout_at(
                deadline,
                run_canary(runner.as_ref(), &binding, nonce, deadline, &mut permit),
            )
            .await
            .unwrap_or(Err(DEADLINE)),
            started,
        )
    }

    fn select_canary(
        &self,
        bindings: &[RunnerHeadSubscriptionBinding],
        module: &str,
        harness: &str,
    ) -> Result<Selected, Failure> {
        let mut needed = false;
        let mut eligible = Vec::new();
        for head in bindings.iter().filter(|head| head.runner_module == module) {
            match self
                .store
                .runner_head_is_canary(&head.agent_id)
                .map_err(|_| SEND)?
            {
                true if head.harness == harness => eligible.push(head),
                true => {}
                false => needed = true,
            }
        }
        if !needed {
            return Ok(Selected::Nothing(
                "this runner holds no live heads besides the canary, so there was nothing to check",
            ));
        }
        let [canary] = eligible.as_slice() else {
            // The person may have deleted it, or never made one.
            if eligible.is_empty() && !self.store.runner_has_canary(module).map_err(|_| SEND)? {
                return Ok(Selected::Nothing(
                    "this runner has no canary, so nothing was checked",
                ));
            }
            if eligible.is_empty()
                && self
                    .store
                    .canary_read_plan_refused(module)
                    .map_err(|_| SEND)?
            {
                return Err((Stage::Send, plan::READ_PLAN_REFUSAL));
            }
            return Err((
                Stage::Send,
                "this runner has live heads but not exactly one adopted canary head",
            ));
        };
        let binding = self
            .store
            .runner_head_binding(&canary.agent_id)
            .map_err(|_| SEND)?
            .ok_or(SEND)?;
        if RunnerHeadSubscriptionBinding::from(&binding) != **canary
            || !self
                .store
                .runner_head_is_probe(&canary.agent_id)
                .map_err(|_| SEND)?
        {
            return Err(SEND);
        }
        Ok(Selected::Canary(Box::new(binding)))
    }
}

/// Whom one runner's check talks to, or why it asks nobody.
enum Selected {
    Canary(Box<RunnerHeadBinding>),
    Nothing(&'static str),
}

/// A terminal refusal proves it is safe to send another canary, even if the
/// original send call never returned. Other errors leave delivery uncertain.
fn send_will_not_be_delivered(status: &Result<Option<Value>, ErrorBody>) -> bool {
    match status {
        Ok(Some(receipt)) => matches!(
            receipt["state"].as_str(),
            Some("not_delivered" | "retracted" | "superseded" | "expired" | TEMPLATE_PART_GONE)
        ),
        Err(error) => matches!(error.code.as_str(), UNKNOWN_SEND | SEND_RETRACTED),
        Ok(None) => false,
    }
}

async fn pending_send_settled(
    runner: &dyn CanaryRunner,
    binding: &RunnerHeadBinding,
    earlier: &PendingSend,
) -> bool {
    let status = runner.send_status(binding, &earlier.send_id).await;
    if send_will_not_be_delivered(&status) {
        return true;
    }
    let Ok(Some(receipt)) = status else {
        return false;
    };
    let Some(run_id) = receipt["run_id"].as_str() else {
        return false;
    };
    runner.head(binding).await.is_ok_and(|head| {
        head.last_run_state.is_some_and(|run| {
            run.run_id == run_id && TERMINAL_RUN_STATES.contains(&run.state.as_str())
        })
    })
}

async fn wait_for_refused_send(
    runner: &dyn CanaryRunner,
    binding: &RunnerHeadBinding,
    send_id: &str,
) {
    loop {
        tokio::time::sleep(RECEIPT_POLL_INTERVAL).await;
        if send_will_not_be_delivered(&runner.send_status(binding, send_id).await) {
            return;
        }
    }
}

async fn run_canary(
    runner: &dyn CanaryRunner,
    binding: &RunnerHeadBinding,
    nonce: &str,
    deadline: Instant,
    pending: &mut Option<PendingSend>,
) -> Result<(), Failure> {
    let mut stream = runner.subscribe(binding).await.map_err(|_| SEND)?;
    let head = runner.head(binding).await.map_err(|_| SEND)?;
    if let Some(run) = head.last_run_state {
        match RunState::parse(&run.state) {
            RunState::Active | RunState::Paused => return Err(BUSY),
            _ if !TERMINAL_RUN_STATES.contains(&run.state.as_str()) => return Err(SEND),
            _ => {}
        }
    }
    if Instant::now() >= deadline {
        return Err(DEADLINE);
    }
    let send_id = format!("window-check:{nonce}");
    let params = crate::scenario::Deliver::decode(json!({
        "agent_id": binding.agent_id, "kind": "person",
        "fields": {"text": format!(
            "This is an automatic restart check. Read the first line of README.md with your read tool, then reply with exactly: canary {nonce} <that line>"
        )},
    }))
    .map_err(|_| SEND)?;
    let item = crate::scenario::item(&params, &send_id).map_err(|_| SEND)?;
    let mut request = crate::scenario::send(
        &params,
        &item,
        &send_id,
        &binding.harness,
        crate::inbox::runner_head::send_model(&binding),
    )
    .map_err(|_| SEND)?;
    request["_core_scenario_session"] = json!(binding.native_session);
    *pending = Some(PendingSend {
        session: binding.native_session.clone(),
        send_id: send_id.clone(),
    });
    let reply = runner.send(binding, request).await;
    use crate::inbox::runner_head::{verdict, Verdict};
    let admission = verdict(&reply);
    if matches!(admission, Verdict::Refused(_)) {
        *pending = None;
        return Err(SEND);
    }
    let run_id = reply
        .as_ref()
        .ok()
        .and_then(|reply| reply["run_id"].as_str())
        .map(str::to_owned);
    let needs_receipt = matches!(admission, Verdict::Unknown(_))
        || reply
            .as_ref()
            .is_ok_and(|value| value["state"] == "pending");
    // A refused queued send can leave the live stream open with no turn to observe.
    let refusal = wait_for_refused_send(runner, binding, &send_id);
    tokio::pin!(refusal);
    let mut observation = Observation::new(send_id.clone(), run_id);
    loop {
        let frame = tokio::select! {
            frame = stream.events().recv() => frame,
            () = &mut refusal, if needs_receipt => {
                *pending = None;
                return Err(SEND);
            }
        };
        let Some(frame) = frame else { break };
        let Ok(frame) =
            serde_json::from_slice::<cortexkit_role_llm_runner::subscribe::SubscribeEvent>(&frame)
        else {
            continue;
        };
        if let Some(run) = observation.ingest(frame) {
            // An asynchronous send may get its run id only from session.send_status.
            if needs_receipt || observation.target.is_none() {
                let status = runner.send_status(binding, &observation.send_id).await;
                if send_will_not_be_delivered(&status) {
                    *pending = None;
                    return Err(SEND);
                }
                if observation.target.is_none() {
                    if let Ok(Some(status)) = status {
                        observation.target = status["run_id"].as_str().map(str::to_owned);
                    }
                }
            }
            if observation.target.as_deref() != Some(run.as_str()) {
                observation.runs.remove(&run);
                continue;
            }
            *pending = None;
            let evidence = observation.runs.remove(&run).unwrap_or_default();
            if !evidence.started {
                return Err(START);
            }
            if !evidence.reads.values().any(|ok| *ok) {
                return Err(TOOL);
            }
            let result = runner.result(binding, &run).await.map_err(|_| ANSWER)?;
            return if result.run_id == run
                && result
                    .final_message
                    .is_some_and(|message| message.text.contains(nonce))
            {
                Ok(())
            } else {
                Err(ANSWER)
            };
        }
    }
    if matches!(admission, Verdict::Landed) {
        Err(START)
    } else {
        Err(SEND)
    }
}

#[derive(Default)]
struct RunEvidence {
    started: bool,
    reads: HashMap<String, bool>,
}

#[test]
fn thalamus_antigravity_tool_name_window_live_frames() {
    let frames: Vec<Value> = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/thalamus-antigravity-tool-name-v1/live-tool-frames.json"
    ))
    .unwrap();
    assert_eq!(frames.len(), 4);
    let mut observation = Observation::new("canary-send".into(), Some("run".into()));
    observation.current = Some("run".into());
    observation
        .runs
        .insert("run".into(), RunEvidence::default());
    for frame in frames {
        assert!(observation
            .ingest(serde_json::from_value(frame).unwrap())
            .is_none());
    }
    assert!(observation.runs["run"].reads.is_empty());
}

#[test]
fn broca_reply_method_controls_do_not_supply_window_canary_evidence() {
    let frames = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-reader-checks/reply-method-v1/session.subscribe.live.frames.jsonl"
    ));
    let run = "run-sid-wuYtfOwI5Zqv19sQg1vdH6";
    let mut observation = Observation::new("canary-send".into(), Some(run.into()));
    let mut finished = Vec::new();
    for frame in frames.lines() {
        if let Some(run) = observation.ingest(serde_json::from_str(frame).unwrap()) {
            finished.push(run);
        }
    }
    assert_eq!(finished, [run]);
    assert!(observation.runs[run].started);
    // The sample calls `work`, not the canary's `read` tool.
    assert!(observation.runs[run].reads.is_empty());
}

struct Observation {
    send_id: String,
    target: Option<String>,
    current: Option<String>,
    runs: HashMap<String, RunEvidence>,
}

impl Observation {
    fn new(send_id: String, run_id: Option<String>) -> Self {
        Self {
            send_id,
            target: run_id,
            current: None,
            runs: HashMap::new(),
        }
    }

    fn ingest(
        &mut self,
        frame: cortexkit_role_llm_runner::subscribe::SubscribeEvent,
    ) -> Option<String> {
        if frame.kind != "control" {
            return None;
        }
        let raw = frame.body.get("event")?;
        let event = LiveEvent::decode_strict(raw).ok()?;
        match event {
            LiveEvent::RunStarted(started) => {
                if self.target.is_none() && started.send_id.as_deref() == Some(&self.send_id) {
                    self.target = Some(started.run_id.clone());
                }
                if self.target.is_none() {
                    // Until a run-start event or send status identifies the send,
                    // keep only the current candidate run.
                    self.runs.retain(|run, _| run == &started.run_id);
                }
                if self
                    .target
                    .as_deref()
                    .is_none_or(|run| run == started.run_id)
                {
                    self.runs.entry(started.run_id.clone()).or_default().started = true;
                }
                self.current = Some(started.run_id);
            }
            LiveEvent::ToolStarted(started) if started.name == "read" => {
                if let Some(run) = self.evidence_for(raw) {
                    run.reads.entry(started.tool_call_id).or_insert(false);
                }
            }
            LiveEvent::ToolFinished(finished) => {
                if let Some(success) = self
                    .evidence_for(raw)
                    .and_then(|run| run.reads.get_mut(&finished.tool_call_id))
                {
                    *success = finished.outcome == "ok";
                }
            }
            LiveEvent::RunFinished(finished) => return Some(finished.run_id),
            LiveEvent::RichUiChanged(_) => {} // A display stamp is not canary evidence.
            _ => {}
        }
        None
    }

    fn evidence_for(&mut self, event: &Value) -> Option<&mut RunEvidence> {
        let run = event["run_id"].as_str().or(self.current.as_deref())?;
        if self.target.as_deref().is_some_and(|target| target != run) {
            return None;
        }
        self.runs.get_mut(run)
    }
}

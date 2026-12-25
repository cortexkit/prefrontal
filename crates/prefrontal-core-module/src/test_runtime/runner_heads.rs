//! Heads that Broca runs: a plan, a sender that records, and their queue.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use prefrontal_base::clock::now_ms;
use prefrontal_base::inbox::runner_head::RunnerHeadSender;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::manager_runtime::ManagerRuntime;
use crate::test_runtime::head_notices::register_parent_head;
use crate::test_runtime::runtime::runtime;

pub fn enqueue_operation_runtime(target_session: &str) -> Arc<ManagerRuntime> {
    let runtime = runtime();
    register_parent_head(&runtime, target_session);
    let directory = runtime.core_ctx.project_root.to_string_lossy().into_owned();
    let now = now_ms();
    runtime.observe_inbox_activity_for_tests(target_session, true);
    runtime
        .store
        .upsert_primary_session_evidence_with_project_identity(
            target_session,
            &directory,
            &prefrontal_core_store::ProjectIdentitySnapshot::new(
                &directory,
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            now,
        )
        .unwrap();
    runtime
}

/// Bind the session to a Pi runner and capture its real inbox sends.
pub fn subscribe_runner_head(
    runtime: &Arc<ManagerRuntime>,
    target_session: &str,
) -> tokio::sync::mpsc::UnboundedReceiver<CapturedSend> {
    runtime.observe_inbox_activity_for_tests(target_session, true);
    CapturedSender::register(runtime, target_session, &runtime.core_ctx.project_root)
}

pub fn set_pi_head_idle(rt: &Arc<ManagerRuntime>, head: &str, idle: bool) {
    CapturedSender::observe(rt, head, idle);
}

/// The plan a fixture runner head adopts: the coordination tools the built-in SWE
/// head's frozen plan gives the core provider. Inbox texts that point the head at one
/// of those tools, such as `work` or `room_wait`, check the adopted plan for it and
/// fall back to tool-free wording when it's missing, as for a persona that leaves the
/// tool out. Any built-in head, or a catalog head over persona-base before 1.4.0,
/// has these tools.
pub fn builtin_head_plan() -> Value {
    let frozen: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/agent_configuration/plan/tests/fixtures/protected-head-plans/builtin-swe-head.json"
    )))
    .unwrap();
    let core = frozen["plan"]["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|provider| provider["provider"] == crate::fetch_plan::plan::CORE_PROVIDER)
        .expect("the built-in head plan composes core tools")
        .clone();
    json!({"items": [], "composition": {"providers": [core]}})
}

/// Captures real runner adapter requests with a scripted pending or landed outcome.
/// Shared-behavior tests can also land pending sends through the inbox receipt API.
pub struct CapturedSender {
    pub store: Arc<AlfonsoCoreStore>,
    pub landing: Mutex<std::collections::HashSet<String>>,
    pub status_calls: Mutex<Vec<(String, String)>>,
    pub streams:
        Mutex<std::collections::HashMap<String, tokio::sync::mpsc::UnboundedSender<CapturedSend>>>,
}

#[derive(Clone, Debug)]
pub struct CapturedSend {
    pub attempt_id: String,
    pub session_id: String,
    pub text: String,
    pub request: Value,
}

impl CapturedSender {
    pub fn register(
        rt: &crate::manager_runtime::ManagerRuntime,
        session: &str,
        project_root: &std::path::Path,
    ) -> tokio::sync::mpsc::UnboundedReceiver<CapturedSend> {
        rt.prepare_pi_runner_head_for_tests(session, project_root);
        Self::capture_adopted(rt, session)
    }

    pub fn capture_adopted(
        rt: &crate::manager_runtime::ManagerRuntime,
        session: &str,
    ) -> tokio::sync::mpsc::UnboundedReceiver<CapturedSend> {
        let mut sender = rt.test_head_sender.lock().unwrap();
        let sender = sender.get_or_insert_with(|| {
            Arc::new(Self {
                store: rt.store.clone(),
                landing: Mutex::default(),
                status_calls: Mutex::default(),
                streams: Mutex::default(),
            })
        });
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        sender.streams.lock().unwrap().insert(session.into(), tx);
        Self::observe(rt, session, true);
        rx
    }

    pub fn observe(rt: &crate::manager_runtime::ManagerRuntime, session: &str, idle: bool) {
        rt.observe_inbox_activity_for_tests(session, idle);
        let binding = rt
            .store
            .live_runner_head_bindings()
            .unwrap()
            .into_iter()
            .find(|binding| binding.native_session == session)
            .unwrap();
        let previous = rt
            .store
            .runner_head_observation(&binding.agent_id)
            .unwrap_or_default();
        let at = crate::clock::now_ms().max(previous.observed_at_ms.unwrap_or(0) + 1);
        let finished = if idle {
            previous.current_run.clone().or(previous.last_finished_run)
        } else {
            previous.last_finished_run
        };
        assert!(rt
            .store
            .record_runner_head_observation(
                &binding,
                &prefrontal_core_store::runner_head::RunnerHeadObservation {
                    busy: Some(!idle),
                    current_run: (!idle).then(|| format!("fixture-turn-{at}")),
                    last_finished_run: finished,
                    last_turn_end_ms: idle.then_some(at),
                    observed_at_ms: Some(at),
                    ..Default::default()
                }
            )
            .unwrap());
    }

    pub fn elapse_quiet_window(rt: &crate::manager_runtime::ManagerRuntime) {
        let sessions = rt
            .test_head_sender
            .lock()
            .unwrap()
            .as_ref()
            .map(|sender| {
                sender
                    .streams
                    .lock()
                    .unwrap()
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        for session in sessions {
            rt.elapse_runner_quiet_window_for_tests(&session);
        }
    }

    pub fn register_landing(
        rt: &crate::manager_runtime::ManagerRuntime,
        session: &str,
        root: &std::path::Path,
    ) -> tokio::sync::mpsc::UnboundedReceiver<CapturedSend> {
        let stream = Self::register(rt, session, root);
        rt.test_head_sender
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .landing
            .lock()
            .unwrap()
            .insert(session.into());
        stream
    }

    pub fn queued_checks(rt: &crate::manager_runtime::ManagerRuntime) -> Vec<(String, String)> {
        rt.test_head_sender
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .status_calls
            .lock()
            .unwrap()
            .clone()
    }
}

#[async_trait]
impl RunnerHeadSender for CapturedSender {
    async fn send(&self, agent: &str, request: Value) -> Result<Value, ErrorBody> {
        let binding = self.store.runner_head_binding(agent).unwrap().unwrap();
        let attempt = self
            .store
            .inbox_attempt_by_send_id(request["send_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let sent = CapturedSend {
            attempt_id: attempt.attempt_id,
            session_id: binding.native_session.clone(),
            text: request["prompt"].as_str().unwrap().into(),
            request,
        };
        self.streams
            .lock()
            .unwrap()
            .get(&binding.native_session)
            .unwrap()
            .send(sent)
            .unwrap();
        if self
            .landing
            .lock()
            .unwrap()
            .contains(&binding.native_session)
        {
            Ok(json!({"state":"active", "delivered":{"as":"turn", "ref":"run"}}))
        } else {
            Ok(json!({"state":"pending","submission_id":"captured"}))
        }
    }
    async fn queued_status(&self, agent: &str, send: &str) -> Result<Option<Value>, ErrorBody> {
        self.status_calls
            .lock()
            .unwrap()
            .push((agent.into(), send.into()));
        Ok(Some(json!({"state":"pending","submission_id":"captured"})))
    }
}

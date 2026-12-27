//! A Broca that answers from a script, without a connection.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prefrontal_base::llm_runner_consumer::{
    LlmRunnerConsumer, LlmRunnerLineageRunState, LlmRunnerLineageState, LlmRunnerReadSnapshot,
    LlmRunnerStatusSnapshot, RawCallTransport, RecordedScope, MODULE_ID, OP_RUN_CANCEL,
    OP_RUN_RESULT, OP_RUN_STATUS, OP_SESSION_READ, OP_SESSION_RETRACT, OP_SESSION_SEND,
};
use prefrontal_base::test_support::runner::{refuse_scoped_inline_tools, ScriptedBroca};
use prefrontal_campaign::consult::service_items::ConsultProbeScript;
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

use crate::manager_runtime::ManagerRuntime;

/// One run an [`EventBroca`] session holds: its prompt, its id, and whether it ended.
type EventBrocaRun = (String, String, bool);

/// A Broca that publishes run events the way its bus publisher does: each send
/// starts a run whose `run.started` reaches core's event hub `start_after` later
/// and whose `run.ended` follows `end_after` after that. Every call is counted by
/// method, so a test can state how many reads a caller makes for one run.
pub struct EventBroca {
    pub hub: std::sync::OnceLock<Arc<crate::bus::broca_run_events::BrocaRunEvents>>,
    pub start_after: Duration,
    pub end_after: Duration,
    pub reply: String,
    pub calls: Mutex<Vec<String>>,
    pub sessions: Arc<Mutex<std::collections::BTreeMap<String, Vec<EventBrocaRun>>>>,
    pub send_ids: Mutex<std::collections::BTreeMap<(String, String), String>>,
    retention_policies: Mutex<std::collections::BTreeMap<String, Value>>,
    pub description: Mutex<Value>,
    pub result_structured_output: Mutex<Option<Value>>,
    pub result_finish: Mutex<Option<String>>,
    pub terminal_finish: Mutex<Option<String>>,
    pub terminal_lineage_error: Mutex<Option<Value>>,
    pub terminal_usage: Mutex<Option<Value>>,
    pub unreadable_describe_until: Mutex<Option<tokio::time::Instant>>,
    pub run_id_override: Mutex<Option<String>>,
    pub publish_end: std::sync::atomic::AtomicBool,
    pub subscribe_end: std::sync::atomic::AtomicBool,
    pub pause_runs: std::sync::atomic::AtomicBool,
    pub honor_read_cursor: std::sync::atomic::AtomicBool,
    /// Every request this Broca was asked, in call order.
    pub requests: Mutex<Vec<Value>>,
    pub scoped_requests: Mutex<Vec<(Value, RecordedScope)>>,
    pub bindings: Mutex<Vec<(RouteTarget, BindIdentity, String)>>,
    pub require_send_workdir: Mutex<Option<Arc<prefrontal_core_store::AlfonsoCoreStore>>>,
    pub refuse_plan_readers: std::sync::atomic::AtomicBool,
    pub report_generation_progress_since: Mutex<Option<tokio::time::Instant>>,
}

impl EventBroca {
    pub fn new(start_after: Duration, end_after: Duration, reply: &str) -> Arc<Self> {
        Arc::new(Self {
            hub: std::sync::OnceLock::new(),
            start_after,
            end_after,
            reply: reply.into(),
            calls: Mutex::default(),
            sessions: Arc::default(),
            send_ids: Mutex::default(),
            retention_policies: Mutex::default(),
            description: Mutex::new(json!({})),
            result_structured_output: Mutex::new(None),
            result_finish: Mutex::new(None),
            terminal_finish: Mutex::new(None),
            terminal_lineage_error: Mutex::new(None),
            terminal_usage: Mutex::new(None),
            unreadable_describe_until: Mutex::new(None),
            run_id_override: Mutex::new(None),
            publish_end: std::sync::atomic::AtomicBool::new(true),
            subscribe_end: std::sync::atomic::AtomicBool::new(false),
            pause_runs: std::sync::atomic::AtomicBool::new(false),
            honor_read_cursor: std::sync::atomic::AtomicBool::new(false),
            requests: Mutex::default(),
            scoped_requests: Mutex::default(),
            bindings: Mutex::default(),
            require_send_workdir: Mutex::default(),
            refuse_plan_readers: std::sync::atomic::AtomicBool::new(false),
            report_generation_progress_since: Mutex::default(),
        })
    }

    /// A runtime on this Broca whose event consumer is attached and has already
    /// applied another session's event, as a live core's has.
    pub fn runtime(self: &Arc<Self>) -> Arc<crate::manager_runtime::ManagerRuntime> {
        let runtime =
            crate::test_runtime::broca::consumer::one_shot_runtime_with_transport(self.clone());
        self.serve(&runtime);
        runtime
    }

    pub fn consumer(self: &Arc<Self>) -> Arc<LlmRunnerConsumer> {
        Arc::new(
            prefrontal_base::test_support::runner::consumer_with_raw_call_transport(self.clone()),
        )
    }

    pub fn placed_consumer(
        self: &Arc<Self>,
        placement: prefrontal_core::manager::substrate::WorkerPlacement,
    ) -> Arc<LlmRunnerConsumer> {
        Arc::new(
            prefrontal_base::test_support::runner::consumer_with_raw_call_transport(self.clone())
                .with_worker_placement_for_test(placement),
        )
    }

    /// Publish this Broca's run events into `runtime`'s hub, attached and already
    /// live with another session's event.
    pub fn serve(&self, runtime: &crate::manager_runtime::ManagerRuntime) {
        let hub = Arc::clone(&runtime.core_ctx.broca_run_events);
        hub.attached();
        assert!(hub.apply(&crate::bus::broca_run_events::RunEventNotice {
            kind: crate::bus::broca_run_events::RunEventKind::Progress,
            run_id: "run-of-another-session".into(),
            session_ref: "f".repeat(32),
            epoch: "lineage-1".into(),
            seq: 1,
            event_key: format!("{:064x}", 1),
        }));
        self.hub.set(hub).ok().expect("one runtime per EventBroca");
    }

    /// How many calls of `method` this Broca answered.
    pub fn count(&self, method: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|called| called.as_str() == method)
            .count()
    }

    pub fn finish_session(&self, session: &str) {
        self.sessions
            .lock()
            .unwrap()
            .get_mut(session)
            .unwrap()
            .last_mut()
            .unwrap()
            .2 = true;
    }

    fn publish_run(&self, module: &str, bind: &BindIdentity, session: String, run_id: String) {
        use crate::bus::broca_run_events::{RunEventKind, RunEventNotice};
        let hub = Arc::clone(self.hub.get().expect("EventBroca::runtime was called"));
        let session_ref = crate::session_ref::hosted(module, &bind.harness, &bind.session);
        let sessions = Arc::clone(&self.sessions);
        let (start_after, end_after) = (self.start_after, self.end_after);
        let publish_end = self.publish_end.load(std::sync::atomic::Ordering::SeqCst);
        tokio::spawn(async move {
            let notice = |kind, seq| RunEventNotice {
                kind,
                run_id: run_id.clone(),
                session_ref: session_ref.clone(),
                epoch: "lineage-1".into(),
                seq,
                event_key: format!("{run_id}-{seq}"),
            };
            tokio::time::sleep(start_after).await;
            hub.apply(&notice(RunEventKind::Started, 1));
            tokio::time::sleep(end_after).await;
            if let Some(run) = sessions
                .lock()
                .unwrap()
                .get_mut(&session)
                .and_then(|runs| runs.iter_mut().find(|run| run.1 == run_id))
            {
                run.2 = true;
            }
            if publish_end {
                hub.apply(&notice(RunEventKind::Ended, 2));
            }
        });
    }
}

impl RawCallTransport for EventBroca {
    fn subscribe_for_test(
        &self,
        identity: BindIdentity,
        from: crate::llm_runner_consumer::LlmRunnerSubscribeFrom,
    ) -> Option<crate::llm_runner_consumer::DrainedSubscription> {
        if !self.subscribe_end.load(std::sync::atomic::Ordering::SeqCst) {
            return None;
        }
        assert_eq!(
            from,
            crate::llm_runner_consumer::LlmRunnerSubscribeFrom::Start
        );
        self.calls.lock().unwrap().push("session.subscribe".into());
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let sessions = self.sessions.clone();
        tokio::spawn(async move {
            loop {
                let run = sessions
                    .lock()
                    .unwrap()
                    .get(&identity.session)
                    .and_then(|runs| runs.last())
                    .filter(|(_, _, ended)| *ended)
                    .map(|(_, run, _)| run.clone());
                if let Some(run) = run {
                    let _ = tx.send(
                        serde_json::to_vec(&json!({
                            "kind":"control", "cursor":{"wal_seq":2,"sub_index":0},
                            "event":{"type":"run_finished","run_id":run,"reason":"completed"},
                            "runner_event":"run_ended",
                        }))
                        .unwrap(),
                    );
                    break;
                }
                if tx.is_closed() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        Some(
            crate::llm_runner_consumer::DrainedSubscription::from_test_channel_with_close(
                rx,
                Ok(()),
            ),
        )
    }

    fn call<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = request["method"].as_str().unwrap().to_owned();
            if method == OP_SESSION_SEND {
                if let Some(store) = self.require_send_workdir.lock().unwrap().as_ref() {
                    let scoped = self.scoped_requests.lock().unwrap();
                    let problem = match scoped.iter().rev().find(|(sent, _)| sent == &request) {
                        None => Some("scope_required"),
                        Some((_, scope)) => {
                            match store.session_scope_workdir(&scope.scope_ref).unwrap() {
                                None => Some("workdir_required"),
                                Some(path) if !Path::new(&path).is_dir() => Some("workdir_missing"),
                                Some(_) => None,
                            }
                        }
                    };
                    if let Some(problem) = problem {
                        let mut error = subc_protocol::ErrorBody::new(
                            "invalid_params",
                            "review needs a scope with a workdir",
                        );
                        error.detail = Some(json!({"field":"scope", "problem":problem}));
                        return Err(CallError::Module(error));
                    }
                }
            }
            self.bindings
                .lock()
                .unwrap()
                .push((target.clone(), identity.clone(), method.clone()));
            self.calls.lock().unwrap().push(method.clone());
            self.requests.lock().unwrap().push(request.clone());
            if method == "role.describe"
                && self
                    .unreadable_describe_until
                    .lock()
                    .unwrap()
                    .is_some_and(|until| tokio::time::Instant::now() < until)
            {
                return Ok(b"unreadable role.describe during restart".to_vec());
            }
            let session = identity.session.clone();
            let paused = self.pause_runs.load(std::sync::atomic::Ordering::SeqCst);
            let result = match method.as_str() {
                "role.describe" => self.description.lock().unwrap().clone(),
                "session.head" => {
                    let sessions = self.sessions.lock().unwrap();
                    let runs = sessions.get(&session).cloned().unwrap_or_default();
                    let mut head =
                        json!({"history_version":1,"incarnation":format!("record-{session}")});
                    if let Some(policy) = self.retention_policies.lock().unwrap().get(&session) {
                        head["retention_policy"] = policy.clone();
                    }
                    if let Some((_, run, ended)) = runs.last() {
                        head["first_ordinal"] = json!(1);
                        head["last_ordinal"] = json!(runs
                            .iter()
                            .map(|(_, _, ended)| 1 + usize::from(*ended))
                            .sum::<usize>());
                        head["updated_at"] = json!(1);
                        head["last_run_state"] =
                            json!({"run_id":run,"state":if *ended {"completed"} else {"active"}});
                    }
                    head
                }
                OP_SESSION_SEND => {
                    if self
                        .refuse_plan_readers
                        .load(std::sync::atomic::Ordering::SeqCst)
                        && request["params"]["plan"].get("readers").is_some()
                    {
                        let mut error = subc_protocol::ErrorBody::new(
                            "invalid_params",
                            "the runner refuses readers in the plan",
                        );
                        error.detail = Some(json!({"field": "plan.readers"}));
                        return Err(CallError::Module(error));
                    }
                    let send_key = (
                        session.clone(),
                        request["params"]["send_id"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned(),
                    );
                    let admitted = |run_id: String| {
                        if paused {
                            json!({"state":"paused", "run_id":run_id, "pause_reason":"restart"})
                        } else {
                            json!({"state":"active", "run_id":run_id})
                        }
                    };
                    if let Some(run_id) = self.send_ids.lock().unwrap().get(&send_key).cloned() {
                        return Ok(serde_json::to_vec(&json!({"result":admitted(run_id)})).unwrap());
                    }
                    if let Some(policy) = request["params"].get("retention_policy") {
                        self.retention_policies
                            .lock()
                            .unwrap()
                            .entry(session.clone())
                            .or_insert_with(|| policy.clone());
                    }
                    let run_id = {
                        let mut sessions = self.sessions.lock().unwrap();
                        let runs = sessions.entry(session.clone()).or_default();
                        let run_id = self
                            .run_id_override
                            .lock()
                            .unwrap()
                            .clone()
                            .unwrap_or_else(|| format!("run-{}", runs.len() + 1));
                        let prompt = request["params"]["prompt"].as_str().unwrap_or_default();
                        runs.push((prompt.to_owned(), run_id.clone(), false));
                        run_id
                    };
                    self.send_ids
                        .lock()
                        .unwrap()
                        .insert(send_key, run_id.clone());
                    let module = match &target {
                        RouteTarget::ManagementSurface { module_id } => module_id,
                        _ => MODULE_ID,
                    };
                    if !paused {
                        self.publish_run(module, &identity, session, run_id.clone());
                    }
                    admitted(run_id)
                }
                OP_SESSION_READ => {
                    let sessions = self.sessions.lock().unwrap();
                    let runs = sessions.get(&session).cloned().unwrap_or_default();
                    let mut messages = Vec::new();
                    for (prompt, _, ended) in &runs {
                        messages.push(
                            json!({"role": "user", "content": [{"type": "text", "text": prompt}]}),
                        );
                        if *ended {
                            messages.push(json!({"role": "assistant", "content": [{"type": "text", "text": self.reply}]}));
                        } else if let Some(since) =
                            *self.report_generation_progress_since.lock().unwrap()
                        {
                            // An update of the reasoning in place, well within the silence that is allowed.
                            let chunk = since.elapsed().as_secs() / (2 * 60);
                            messages.push(json!({"role":"assistant", "content":[{"type":"reasoning", "text":format!("reasoning chunk {chunk}")}]}));
                        }
                    }
                    let messages = messages
                        .into_iter()
                        .enumerate()
                        .filter(|(index, _)| {
                            !self.honor_read_cursor.load(std::sync::atomic::Ordering::SeqCst)
                                || request["params"]["from_ordinal"].as_u64()
                                    .is_none_or(|from| (*index as u64 + 1) >= from)
                        })
                        .map(|(ordinal, message)| json!({"ordinal": ordinal + 1,"mid":format!("m{}",ordinal+1), "message": message, "created_at_ms": ordinal + 1}))
                        .collect::<Vec<_>>();
                    let (state, last_run) = match runs.last() {
                        Some((_, run, true)) => ("completed", run.clone()),
                        Some((_, run, false)) if paused => ("paused", run.clone()),
                        Some((_, run, false)) => ("active", run.clone()),
                        None => ("idle", String::new()),
                    };
                    let mut lineage = json!({"state": state, "last_run_id": last_run});
                    if let ("completed", Some(error)) =
                        (state, self.terminal_lineage_error.lock().unwrap().as_ref())
                    {
                        lineage["error"] = error.clone();
                    }
                    json!({"history_version":1,"incarnation":format!("record-{session}"),"messages": messages, "lineage_state": lineage})
                }
                OP_RUN_STATUS => {
                    let sessions = self.sessions.lock().unwrap();
                    let runs = sessions.get(&session).cloned().unwrap_or_default();
                    match request["params"]["run_id"].as_str() {
                        Some(wanted) => {
                            let ended = runs.iter().any(|run| run.1 == wanted && run.2);
                            let mut status = json!({"run_id": wanted, "state": if ended { "completed" } else if paused { "paused" } else { "running" },
                                "final_step_finish_reason": "stop", "undelivered_steers": []});
                            if let (true, Some(finish)) =
                                (ended, self.terminal_finish.lock().unwrap().as_ref())
                            {
                                status["final_step_finish_reason"] = json!(finish);
                            }
                            if paused && !ended {
                                status["pause_reason"] = json!("restart");
                            }
                            if let (true, Some(usage)) =
                                (ended, self.terminal_usage.lock().unwrap().as_ref())
                            {
                                status["usage"] = usage.clone();
                            }
                            if let (true, Some(output)) = (
                                ended,
                                self.result_structured_output.lock().unwrap().as_ref(),
                            ) {
                                status["structured_output"] = output.clone();
                            }
                            status
                        }
                        None => match runs.last() {
                            Some((_, run, false)) => json!({"state": "active", "run_id": run}),
                            _ => json!({"state": "idle"}),
                        },
                    }
                }
                OP_RUN_RESULT => {
                    let run_id = request["params"]["run_id"].as_str().unwrap();
                    let ended = self
                        .sessions
                        .lock()
                        .unwrap()
                        .get(&session)
                        .is_some_and(|runs| runs.iter().any(|run| run.1 == run_id && run.2));
                    json!({
                        "run_id": run_id,
                        "state": if ended { "completed" } else { "running" },
                        "final_message": ended.then(|| json!({"ordinal": 2, "mid": "m2", "text": self.reply})),
                        "finish": if ended { self.result_finish.lock().unwrap().clone() } else { None },
                        "structured_output": if ended { self.result_structured_output.lock().unwrap().clone() } else { None },
                    })
                }
                "session.send_status" => {
                    let key = (
                        session.clone(),
                        request["params"]["send_id"].as_str().unwrap().into(),
                    );
                    let Some(run_id) = self.send_ids.lock().unwrap().get(&key).cloned() else {
                        return Err(CallError::Module(subc_protocol::ErrorBody::new(
                            "unknown_send",
                            "no admission for this send",
                        )));
                    };
                    let ended = self
                        .sessions
                        .lock()
                        .unwrap()
                        .get(&session)
                        .is_some_and(|runs| runs.iter().any(|run| run.1 == run_id && run.2));
                    if ended {
                        json!({"state":"finished", "run_id":run_id, "reason":"completed"})
                    } else {
                        json!({"state":"active", "run_id":run_id})
                    }
                }
                OP_RUN_CANCEL => json!("ack"),
                OP_SESSION_RETRACT => json!("retracted"),
                "session.release" => json!({"state":"deleted"}),
                other => panic!("unexpected EventBroca call {other}"),
            };
            Ok(serde_json::to_vec(&json!({ "result": result })).unwrap())
        })
    }

    fn call_scoped<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        scope: Option<&subc_client_rs::ScopeSelector>,
        body: Vec<u8>,
        options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        if let Err(error) = refuse_scoped_inline_tools(scope, &body) {
            return Box::pin(async move { Err(error) });
        }
        if let Some(scope) = scope {
            self.scoped_requests.lock().unwrap().push((
                serde_json::from_slice(&body).unwrap(),
                RecordedScope::capture(scope),
            ));
        }
        self.call(target, identity, body, options)
    }
}

pub trait ScriptedBrocaRuntime {
    fn runtime(self: &Arc<Self>) -> Arc<crate::manager_runtime::ManagerRuntime>;
}

impl ScriptedBrocaRuntime for ScriptedBroca {
    fn runtime(self: &Arc<Self>) -> Arc<crate::manager_runtime::ManagerRuntime> {
        crate::test_runtime::broca::consumer::one_shot_runtime_with_transport(self.clone())
    }
}

pub fn install_cancel_probe_script(
    runtime: &ManagerRuntime,
    state: Option<LlmRunnerLineageRunState>,
    reply: Option<&str>,
    now: i64,
) {
    let messages = reply
        .map(|text| {
            vec![CanonicalMessage {
                notice: false,
                message_id: None,
                role: "assistant".to_string(),
                parts: vec![CanonicalPart::Text {
                    text: text.to_string(),
                }],
                created_at: now,
                completed_at: Some(now),
                seq: None,
                is_compaction: false,
                error: None,
            }]
        })
        .unwrap_or_default();
    *runtime.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
        send_acknowledged: false,
        status: LlmRunnerStatusSnapshot {
            state,
            reason: state.map(|state| format!("{state:?}")),
            error: None,
            usage: None,
            ..Default::default()
        },
        read: LlmRunnerReadSnapshot {
            messages,
            lineage_state: LlmRunnerLineageState {
                last_run_id: Some("run-cancel-grace-test".to_string()),
                pause_reason: None,
                state,
                reason: state.map(|state| format!("{state:?}")),
                error: None,
                usage: None,
            },
        },
    });
}

pub fn completed_probe_script(read: LlmRunnerReadSnapshot) -> ConsultProbeScript {
    ConsultProbeScript {
        send_acknowledged: true,
        status: LlmRunnerStatusSnapshot {
            state: Some(LlmRunnerLineageRunState::Completed),
            reason: Some("Completed".to_string()),
            error: None,
            usage: None,
            ..Default::default()
        },
        read,
    }
}

pub fn set_probe_run_id(script: &mut ConsultProbeScript, run_id: &str) {
    // The canned transcript and status describe the same turn.
    script.read.lineage_state.last_run_id = Some(run_id.into());
    script.status.run_id = Some(run_id.into());
}

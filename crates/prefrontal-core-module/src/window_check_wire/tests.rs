use crate::desktop_operator_vectors::{bind, exchange};
use crate::{
    adopt_daemon_machine_id, bind_identity_tests, CoreState, RouteBindRequest, RouteHandle,
    RouteTarget,
};
use cortexkit_role_llm_runner::read::HeadMeta;
use prefrontal_core_module::llm_runner_consumer::{DrainedSubscription, LlmRunnerRunResult};
use prefrontal_core_module::projects_consumer::SessionLivenessState;
use prefrontal_core_module::TestCanaryRunner;
use prefrontal_core_store::agent_identity_replica::{IdentityAgent, IdentitySnapshot};
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::{ErrorBody, Principal};
use tokio::sync::{mpsc, Barrier, Semaphore};

const OP: &str = "window.check";
const BROCA: &str = "broca";
const AGENT_RUNNER: &str = "thalamus-harness";

#[derive(Clone, Copy, PartialEq)]
enum Script {
    Pass,
    Send,
    NoStart,
    NoRead,
    ReadError,
    WrongAnswer,
    PendingRefused,
    PendingRefusedWithoutTurn,
}

#[derive(Default)]
struct ScriptedRunners {
    streams: Mutex<HashMap<String, mpsc::UnboundedSender<Vec<u8>>>>,
    sends: Mutex<HashMap<String, String>>,
    scripts: HashMap<&'static str, Script>,
    head: Option<&'static [u8]>,
    handoff: Option<Arc<Barrier>>,
    entered: Option<Arc<Semaphore>>,
    release: Option<Arc<Semaphore>>,
    refused_send: Mutex<Option<String>>,
    status_reply: Mutex<Option<StatusReply>>,
    status_reads: AtomicUsize,
}

struct StatusReply {
    send_id: String,
    reply: Result<Value, ErrorBody>,
}

impl ScriptedRunners {
    fn script(&self, binding: &RunnerHeadBinding) -> Script {
        self.scripts
            .get(binding.runner_module.as_str())
            .copied()
            .unwrap_or(Script::Pass)
    }
}

#[async_trait::async_trait]
impl TestCanaryRunner for ScriptedRunners {
    async fn subscribe(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<DrainedSubscription, ErrorBody> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.streams
            .lock()
            .unwrap()
            .insert(binding.native_session.clone(), tx);
        Ok(DrainedSubscription::from_test_channel_with_close(
            rx,
            Ok(()),
        ))
    }

    async fn head(&self, _: &RunnerHeadBinding) -> Result<HeadMeta, String> {
        if let Some(head) = self.head {
            return serde_json::from_slice(head).map_err(|error| error.to_string());
        }
        let captured: Value = serde_json::from_str(include_str!(
            "../../../../test-vectors/broca-0.7-v1/session.head.completed.json"
        ))
        .unwrap();
        Ok(serde_json::from_value(captured["result"].clone()).unwrap())
    }

    async fn send(&self, binding: &RunnerHeadBinding, request: Value) -> Result<Value, ErrorBody> {
        let script = self.script(binding);
        let send_id = request["send_id"].as_str().unwrap();
        let nonce = send_id.strip_prefix("window-check:").unwrap();
        assert!(request["prompt"].as_str().unwrap().contains(nonce));
        assert_eq!(request["_core_scenario_session"], binding.native_session);
        self.sends
            .lock()
            .unwrap()
            .insert(binding.native_session.clone(), nonce.to_owned());
        if let Some(entered) = &self.entered {
            entered.add_permits(1);
        }
        if let Some(handoff) = &self.handoff {
            handoff.wait().await;
        }
        if let Some(release) = &self.release {
            release.acquire().await.unwrap().forget();
        }
        if script == Script::PendingRefusedWithoutTurn {
            let mut refused = self.refused_send.lock().unwrap();
            if refused.is_none() {
                *refused = Some(send_id.into());
                // A submission refused before starting produces no run events.
                // The live subscription stays connected.
                return Ok(json!({"state":"pending", "submission_id":"sub-refused"}));
            }
        }
        let tx = self
            .streams
            .lock()
            .unwrap()
            .remove(&binding.native_session)
            .unwrap();
        if script == Script::Send {
            return Ok(json!({"state":"not_delivered", "reason":"host_refused"}));
        }
        let run = &binding.native_session;
        let emit = |seq: u64, event: Value| {
            cortexkit_role_llm_runner::live::LiveEvent::decode_strict(&event).unwrap();
            tx.send(serde_json::to_vec(&json!({"kind":"control", "cursor":{"wal_seq":seq, "sub_index":0}, "event":event})).unwrap()).unwrap();
        };
        if !matches!(script, Script::NoStart | Script::PendingRefused) {
            emit(1, json!({"type":"run_started", "run_id":run}));
            if script != Script::NoRead {
                emit(
                    2,
                    json!({"type":"tool_started", "mid":"m", "tool_call_id":"c", "name":"read", "arguments":"{}"}),
                );
                let outcome = if script == Script::ReadError {
                    "error"
                } else {
                    "ok"
                };
                emit(
                    3,
                    json!({"type":"tool_finished", "mid":"m", "tool_call_id":"c", "outcome":outcome, "output_bytes":21}),
                );
            }
        }
        emit(
            4,
            json!({"type":"run_finished", "run_id":run, "reason":"completed"}),
        );
        // Agent Runner may answer before its host hands the send a run id.
        if binding.runner_module == AGENT_RUNNER || script == Script::PendingRefused {
            Ok(json!({"state":"pending", "submission_id":"sub-1"}))
        } else {
            Ok(json!({"state":"active", "run_id":run}))
        }
    }

    async fn send_status(
        &self,
        binding: &RunnerHeadBinding,
        send_id: &str,
    ) -> Result<Option<Value>, ErrorBody> {
        self.status_reads.fetch_add(1, Ordering::Relaxed);
        assert_eq!(
            send_id,
            format!(
                "window-check:{}",
                self.sends.lock().unwrap()[&binding.native_session]
            )
        );
        if let Some(status) = self.status_reply.lock().unwrap().as_ref() {
            if status.send_id == send_id {
                return status.reply.clone().map(Some);
            }
        }
        let receipt = if self.script(binding) == Script::PendingRefused
            || self.refused_send.lock().unwrap().as_deref() == Some(send_id)
        {
            json!({"state":"not_delivered"})
        } else if self
            .streams
            .lock()
            .unwrap()
            .contains_key(&binding.native_session)
        {
            json!({"state":"pending", "submission_id":"sub-1"})
        } else {
            json!({"state":"finished", "run_id":binding.native_session})
        };
        Ok(Some(receipt))
    }

    async fn result(
        &self,
        binding: &RunnerHeadBinding,
        run: &str,
    ) -> Result<LlmRunnerRunResult, ErrorBody> {
        assert_eq!(run, binding.native_session);
        let answer = if self.script(binding) == Script::WrongAnswer {
            "not the matching nonce".to_owned()
        } else {
            format!(
                "canary {} # Scratch project",
                self.sends.lock().unwrap()[run]
            )
        };
        Ok(serde_json::from_value(json!({"run_id":run, "state":"completed", "final_message":{"text":answer, "ordinal":1, "mid":"answer"}})).unwrap())
    }
}

async fn seed(state: &CoreState, root: &Path, runners: &[&str]) -> Vec<IdentityAgent> {
    let store = &state.store;
    let local = "00000000000000000000000000000101";
    adopt_daemon_machine_id(store, Some(local)).unwrap();
    store.ensure_local_machine_binding().unwrap();
    let mut agents = Vec::new();
    let mut fixtures = Vec::new();
    for &runner in runners {
        let harness = if runner == BROCA {
            ResidenceHarness::Broca
        } else {
            ResidenceHarness::OpenCode2
        };
        for suffix in ["ordinary", "marked", "not-adopted"] {
            let name = format!("{}-{suffix}", if runner == BROCA { "Broca" } else { "AR" });
            let project = format!("project-{name}");
            let session = format!("ses_{runner}-{suffix}");
            let agent_id = format!("agent_{:016x}", agents.len() + 1);
            fixtures.push((agent_id.clone(), runner, harness, suffix, session));
            agents.push(IdentityAgent {
                agent_id,
                name: name.clone(),
                name_version: 1,
                name_normalization_version: 1,
                tag: name,
                labels: vec![],
                role: AgentRole::Head,
                project_id: Some(project),
                workspace_id: None,
                avatar: None,
                github_identity: None,
                status: "live".into(),
                merged_into: None,
                supervisor_agent_id: None,
                request_key: None,
                created_at_ms: 1,
                updated_at_ms: 1,
                terminal_at_ms: None,
                agent_generation: 1,
            });
        }
    }
    let epoch = store.begin_agent_identity_sync("tests").unwrap();
    store
        .replace_agent_identity_snapshot(
            &IdentitySnapshot {
                incarnation: "0123456789abcdef".into(),
                generation: 1,
                agents: agents.clone(),
                claims: vec![],
            },
            epoch,
            2,
        )
        .unwrap();
    store.activate_agent_identity_replica(2).unwrap();
    for (agent, runner, harness, suffix, session) in fixtures {
        let residence = AgentResidence {
            machine_id: local.into(),
            harness,
            address_json: json!({"session":session}).to_string(),
            epoch: 1,
            state: ResidenceState::Live,
        };
        assert!(store
            .bind_agent_first_residence(&agent, &residence, None, 2)
            .unwrap());
        if suffix == "marked" {
            assert!(store.mark_new_runner_head_canary(&agent, runner).unwrap());
        }
        let binding = RunnerHeadBinding {
            agent_id: agent.clone(),
            runner_module: runner.into(),
            harness: harness.as_str().into(),
            native_session: session.clone(),
            project_root: root.to_string_lossy().into_owned(),
            model: json!({"provider":"fixture", "model":"fixture"}),
            plan: json!({}),
            plan_identity: "fixture".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        };
        store
            .record_runner_head_plan_mode(&binding, suffix == "marked", 2)
            .unwrap();
        if suffix != "not-adopted" {
            assert!(store
                .mark_runner_head_adopted(&agent, "fixture", 2)
                .unwrap());
        }
        if suffix != "marked" {
            state
                .manager
                .session_liveness_emitter()
                .observe_transition(
                    &session,
                    harness.as_str(),
                    None,
                    root.to_string_lossy().into_owned(),
                    SessionLivenessState::Idle,
                    2,
                )
                .await;
        }
    }
    agents
}

fn params() -> Value {
    json!({"deadline_ms":5_000, "canary":true})
}

#[tokio::test]
async fn window_check_real_handler_passes_both_runners_in_parallel_and_pins_vectors() {
    let (handler, root) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed(&state, &root, &[BROCA, AGENT_RUNNER]).await;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let direct = bind(&mut module, 941, Principal::Direct).await;
    let route = json!({"principal":"direct", "harness":"ck-desktop", "session":"ckdesk-install", "scope":null});
    let mut captured = Vec::new();
    for (file, agent_runner) in [
        ("pass.json", Script::Pass),
        ("tool-call-fail.json", Script::ReadError),
    ] {
        let runners = Arc::new(ScriptedRunners {
            scripts: [(AGENT_RUNNER, agent_runner)].into(),
            // Serial checks cannot get past this barrier before the deadline.
            handoff: Some(Arc::new(Barrier::new(2))),
            ..Default::default()
        });
        state.manager.set_test_window_canary_runner(runners.clone());
        let mut sample = exchange(&mut module, direct, &route, OP, params()).await;
        assert_eq!(sample["frame"], "response", "{sample}");
        let reply = &mut sample["reply"]["result"];
        assert_eq!(
            reply["live_agents"],
            json!({"residences_held_here":6, "live_head_sessions":2})
        );
        assert_eq!(reply["canary"]["broca"]["result"], "pass", "{reply}");
        if agent_runner == Script::Pass {
            assert_eq!(reply["canary"]["agent_runner"]["result"], "pass", "{reply}");
        } else {
            assert_eq!(
                reply["canary"]["agent_runner"]["stage"], "tool_call",
                "{reply}"
            );
        }
        let sent = runners.sends.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(
            sent["ses_broca-marked"],
            sent["ses_thalamus-harness-marked"]
        );
        for name in ["broca", "agent_runner"] {
            assert!(reply["canary"][name]["elapsed_ms"].as_u64().unwrap() < 5_000);
            reply["canary"][name]["elapsed_ms"] = json!(0);
        }
        captured.push((file, sample));
    }
    pin_vectors(captured);
}

fn pin_vectors(samples: Vec<(&str, Value)>) {
    use sha2::{Digest, Sha256};
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/window-check-v1");
    let update = std::env::var_os("UPDATE_WINDOW_CHECK_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let mut sums = String::new();
    for (file, sample) in samples {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        sums.push_str(&format!("{:x}  {file}\n", Sha256::digest(bytes.as_bytes())));
        if update {
            std::fs::write(dir.join(file), bytes).unwrap();
        } else {
            assert_eq!(std::fs::read_to_string(dir.join(file)).unwrap(), bytes);
        }
    }
    if update {
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}

#[tokio::test]
async fn host_retry_waits_keep_the_window_canary_off_a_busy_head() {
    use prefrontal_core_module::llm_runner_consumer::run_awaits_tests::host_retry_waits::CAPTURES;

    let (handler, root) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed(&state, &root, &[AGENT_RUNNER]).await;
    for capture in &CAPTURES {
        let runners = Arc::new(ScriptedRunners {
            head: Some(capture.head),
            ..Default::default()
        });
        state.manager.set_test_window_canary_runner(runners.clone());
        let reply = state.manager.window_check(params()).await.unwrap();
        assert_eq!(
            reply["canary"]["agent_runner"]["detail"], "busy",
            "{}: {reply}",
            capture.host
        );
        assert!(runners.sends.lock().unwrap().is_empty(), "{}", capture.host);
    }
}

#[tokio::test]
async fn window_check_skips_a_runner_whose_canary_was_deleted() {
    let (handler, root) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let mut agents = seed(&state, &root, &[BROCA]).await;
    let store = &state.store;
    for agent in &mut agents {
        if store.runner_head_is_canary(&agent.agent_id).unwrap() {
            agent.status = "retired".into();
            agent.terminal_at_ms = Some(3);
        }
    }
    let epoch = store.begin_agent_identity_sync("tests").unwrap();
    store
        .replace_agent_identity_snapshot(
            &IdentitySnapshot {
                incarnation: "0123456789abcdef".into(),
                generation: 2,
                agents,
                claims: vec![],
            },
            epoch,
            3,
        )
        .unwrap();
    let runners = Arc::new(ScriptedRunners::default());
    state.manager.set_test_window_canary_runner(runners.clone());
    let reply = state.manager.window_check(params()).await.unwrap();
    assert_eq!(reply["canary"]["broca"]["result"], "skipped", "{reply}");
    assert_eq!(
        reply["canary"]["broca"]["detail"],
        "this runner has no canary, so nothing was checked"
    );
    assert!(runners.sends.lock().unwrap().is_empty());
}

#[tokio::test]
async fn window_check_reports_first_failed_stage_and_skips_runner_without_heads() {
    let (handler, root) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed(&state, &root, &[BROCA]).await;
    for (script, stage) in [
        (Script::Send, "send"),
        (Script::PendingRefused, "send"),
        (Script::NoStart, "turn_start"),
        (Script::NoRead, "tool_call"),
        (Script::WrongAnswer, "answer"),
    ] {
        state
            .manager
            .set_test_window_canary_runner(Arc::new(ScriptedRunners {
                scripts: [(BROCA, script)].into(),
                ..Default::default()
            }));
        let reply = state.manager.window_check(params()).await.unwrap();
        assert_eq!(reply["canary"]["broca"]["stage"], stage, "{reply}");
        assert_eq!(reply["canary"]["agent_runner"]["result"], "skipped");
    }
}

#[tokio::test(start_paused = true)]
async fn window_check_deadline_releases_the_slot_but_keeps_an_unsettled_send_busy() {
    let (handler, root) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed(&state, &root, &[BROCA]).await;
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let runners = Arc::new(ScriptedRunners {
        entered: Some(entered.clone()),
        release: Some(release.clone()),
        ..Default::default()
    });
    state.manager.set_test_window_canary_runner(runners.clone());
    let rt = state.manager.clone();
    let first = tokio::spawn(async move { rt.window_check(params()).await.unwrap() });
    tokio::time::timeout(std::time::Duration::from_secs(1), entered.acquire())
        .await
        .expect("the canary sent its inbox item")
        .unwrap()
        .forget();
    let first = first.await.unwrap();
    assert_eq!(first["canary"]["broca"]["stage"], "deadline");
    let first_nonce = runners.sends.lock().unwrap()["ses_broca-marked"].clone();
    let second = state.manager.window_check(params()).await.unwrap();
    assert_eq!(second["canary"]["broca"]["stage"], "send");
    assert_eq!(second["canary"]["broca"]["detail"], "busy");
    assert_eq!(runners.status_reads.load(Ordering::Relaxed), 1);
    assert_eq!(
        runners.sends.lock().unwrap()["ses_broca-marked"],
        first_nonce
    );

    // The runner refused the old send even though its call never returned.
    *runners.refused_send.lock().unwrap() = Some(format!("window-check:{first_nonce}"));
    release.add_permits(1);
    let third = state.manager.window_check(params()).await.unwrap();
    assert_eq!(third["canary"]["broca"]["result"], "pass", "{third}");
    assert_ne!(
        runners.sends.lock().unwrap()["ses_broca-marked"],
        first_nonce
    );
}

#[tokio::test(start_paused = true)]
async fn terminal_send_status_allows_a_fresh_canary_after_deadline() {
    let (handler, root) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed(&state, &root, &[BROCA]).await;
    let release = Arc::new(Semaphore::new(0));
    let runners = Arc::new(ScriptedRunners {
        release: Some(release.clone()),
        ..Default::default()
    });
    state.manager.set_test_window_canary_runner(runners.clone());
    for (terminal, reply) in [
        (
            "unknown_send",
            Err(ErrorBody::new("unknown_send", "no record of the send")),
        ),
        (
            "send_retracted",
            Err(ErrorBody::new("send_retracted", "send was retracted")),
        ),
        ("not_delivered", Ok(json!({"state":"not_delivered"}))),
        ("retracted", Ok(json!({"state":"retracted"}))),
        ("superseded", Ok(json!({"state":"superseded"}))),
        ("expired", Ok(json!({"state":"expired"}))),
        (
            "template_part_gone",
            Ok(json!({"state":"template_part_gone"})),
        ),
    ] {
        // The send call is still waiting when the check's deadline passes.
        let first = state.manager.window_check(params()).await.unwrap();
        assert_eq!(first["canary"]["broca"]["stage"], "deadline", "{first}");
        let first_nonce = runners.sends.lock().unwrap()["ses_broca-marked"].clone();
        *runners.status_reply.lock().unwrap() = Some(StatusReply {
            send_id: format!("window-check:{first_nonce}"),
            reply,
        });
        release.add_permits(1);
        let next = state.manager.window_check(params()).await.unwrap();
        assert_eq!(
            next["canary"]["broca"]["result"], "pass",
            "{terminal}: {next}"
        );
        assert_ne!(
            runners.sends.lock().unwrap()["ses_broca-marked"],
            first_nonce
        );
    }
}

#[tokio::test(start_paused = true)]
async fn canary_head_can_run_again_after_transform_unavailable() {
    const HEAD: &[u8] = br#"{"lineage_id":"c8c23877-e802-48af-866c-5fed9060ab6e","last_ordinal":3,"first_ordinal":0,"history_version":0,"head":{"wal_seq":11,"sub_index":0},"last_run_state":{"run_id":"run-earlier","state":"transform_unavailable","reason":"transform_unavailable"},"updated_at":1793026857963,"input":{"attachments":"no"},"model":{"provider":"fake","model":"fake"},"usage":{"since":"run-earlier","steps":0,"unreported_steps":0,"by_model":[]},"sender":{"modes":["tool_result","steer","idle_start"],"interrupt":true,"owner":true},"incarnation":"c8c23877-e802-48af-866c-5fed9060ab6e"}"#;
    let (handler, root) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed(&state, &root, &[BROCA]).await;
    let release = Arc::new(Semaphore::new(1));
    let runners = Arc::new(ScriptedRunners {
        head: Some(HEAD),
        release: Some(release.clone()),
        ..Default::default()
    });
    state.manager.set_test_window_canary_runner(runners.clone());
    let reply = state.manager.window_check(params()).await.unwrap();
    assert_eq!(reply["canary"]["broca"]["result"], "pass", "{reply}");

    // A send that timed out also settles if its run ended in the same runner-specific state.
    let timed_out = state.manager.window_check(params()).await.unwrap();
    assert_eq!(
        timed_out["canary"]["broca"]["stage"], "deadline",
        "{timed_out}"
    );
    let timed_out_nonce = runners.sends.lock().unwrap()["ses_broca-marked"].clone();
    *runners.status_reply.lock().unwrap() = Some(StatusReply {
        send_id: format!("window-check:{timed_out_nonce}"),
        reply: Ok(json!({"state":"finished", "run_id":"run-earlier"})),
    });
    release.add_permits(1);
    let next = state.manager.window_check(params()).await.unwrap();
    assert_eq!(next["canary"]["broca"]["result"], "pass", "{next}");
}

#[tokio::test(start_paused = true)]
async fn a_pending_canary_refused_without_a_turn_does_not_keep_the_runner_busy() {
    let (handler, root) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed(&state, &root, &[AGENT_RUNNER]).await;
    let runners = Arc::new(ScriptedRunners {
        scripts: [(AGENT_RUNNER, Script::PendingRefusedWithoutTurn)].into(),
        ..Default::default()
    });
    state.manager.set_test_window_canary_runner(runners.clone());
    let first = state.manager.window_check(params()).await.unwrap();
    assert!(runners.refused_send.lock().unwrap().is_some(), "{first}");
    assert_ne!(first["canary"]["agent_runner"]["result"], "pass");

    // Allow a check to reconcile the earlier submission before sending again.
    let mut last = Value::Null;
    for _ in 0..3 {
        last = state.manager.window_check(params()).await.unwrap();
        if last["canary"]["agent_runner"]["result"] == "pass" {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("checks still cannot run after the previous submission was refused: {last}");
}

#[tokio::test(start_paused = true)]
async fn window_check_sends_a_fresh_canary_after_refusal_without_a_turn() {
    let (handler, root) = bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed(&state, &root, &[AGENT_RUNNER]).await;
    let runners = Arc::new(ScriptedRunners {
        scripts: [(AGENT_RUNNER, Script::PendingRefusedWithoutTurn)].into(),
        ..Default::default()
    });
    state.manager.set_test_window_canary_runner(runners.clone());

    let first = state.manager.window_check(params()).await.unwrap();
    assert_eq!(first["canary"]["agent_runner"]["stage"], "send", "{first}");
    assert_eq!(runners.status_reads.load(Ordering::Relaxed), 1);
    let first_nonce = runners.sends.lock().unwrap()["ses_thalamus-harness-marked"].clone();

    let next = state.manager.window_check(params()).await.unwrap();
    assert_eq!(next["canary"]["agent_runner"]["result"], "pass", "{next}");
    assert_ne!(
        runners.sends.lock().unwrap()["ses_thalamus-harness-marked"],
        first_nonce
    );
}

#[tokio::test]
async fn window_check_accepts_a_terminal_route_without_granting_operator_authority() {
    let (handler, root) = bind_identity_tests::initialized_handler_at();
    seed(&handler.state().unwrap(), &root, &[]).await;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let terminal = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(945, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("ck", "restart-window"),
            )
            .with_principal(Principal::Direct),
        )
        .await;
    let checked = exchange(
        &mut module,
        terminal,
        &Value::Null,
        OP,
        json!({"deadline_ms":5_000, "canary":false}),
    )
    .await;
    assert_eq!(checked["frame"], "response", "{checked}");
    assert_eq!(
        checked["reply"]["result"]["live_agents"],
        json!({"residences_held_here":0, "live_head_sessions":0})
    );

    let refused = exchange(
        &mut module,
        terminal,
        &Value::Null,
        "agent.details",
        json!({"agentId":"agent_missing"}),
    )
    .await;
    assert_eq!(
        refused["reply"]["code"], "operator_carrier_required",
        "{refused}"
    );
}

#[tokio::test]
async fn window_check_local_operator_only_and_canary_is_optional() {
    let (handler, root) = bind_identity_tests::initialized_handler_at();
    seed(&handler.state().unwrap(), &root, &[]).await;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let direct = bind(&mut module, 941, Principal::Direct).await;
    let request = json!({"deadline_ms":5_000, "canary":false});
    let success = exchange(&mut module, direct, &Value::Null, OP, request.clone()).await;
    assert_eq!(
        success["reply"]["result"],
        json!({"live_agents":{"residences_held_here":0, "live_head_sessions":0}}),
        "{success}"
    );
    for (n, principal) in [
        Principal::Unverified,
        Principal::Reserved {
            module_id: "callosum".into(),
        },
        Principal::Reserved {
            module_id: "basal".into(),
        },
    ]
    .into_iter()
    .enumerate()
    {
        let route = bind(&mut module, 942 + n as u16, principal).await;
        let mut forged = request.clone();
        forged["callerOperatorAuthenticated"] = json!(true);
        let refused = exchange(&mut module, route, &Value::Null, OP, forged).await;
        assert_eq!(refused["frame"], "error", "{refused}");
        assert_eq!(refused["reply"]["code"], "operator_required", "{refused}");
    }
}

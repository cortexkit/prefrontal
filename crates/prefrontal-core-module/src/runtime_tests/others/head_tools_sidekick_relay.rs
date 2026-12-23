//! Core's `sidekick` relayed to a head through `HeadTools::serve`, with a port
//! that hands the frame to core's real sidekick handler (the default
//! `Port::call_cancellable` ignores the turn-stop control, so this port wires
//! it as the transport does: a stop before the reply cancels the request).

use crate::head_tools::RelayCallControl;
use crate::head_tools::{CallFailure, HeadTools, Port};
use crate::manager_runtime::sidekick_tool::{
    SidekickCall, SidekickCallerKind, SidekickEngine, SidekickToolCaller,
};
use crate::manager_runtime::ManagerRuntime;
use crate::sidekick::lanes::LeadOutcome;
use crate::BoxFuture;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::awaited_work::sidekick::ItemState;
use prefrontal_core_store::relay_record::RelayContext;
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::{oneshot, watch};

const SESSION: &str = "sidekick-relay-head";

/// An engine that reports each call and its cancellation watch, then waits
/// for `finish` (or answers at once when built `immediate`).
struct ScriptedEngine {
    immediate: bool,
    calls: Mutex<Vec<PathBuf>>,
    started: Mutex<Option<oneshot::Sender<watch::Receiver<bool>>>>,
    finish: Mutex<Option<oneshot::Receiver<()>>>,
}

#[async_trait::async_trait]
impl SidekickEngine for ScriptedEngine {
    async fn run(&self, call: SidekickCall) -> LeadOutcome {
        self.calls
            .lock()
            .unwrap()
            .push(call.request.caller_directory.clone());
        if let Some(started) = self.started.lock().unwrap().take() {
            let _ = started.send(call.cancellation.clone());
        }
        if !self.immediate {
            let finish = self.finish.lock().unwrap().take();
            if let Some(finish) = finish {
                let _ = finish.await;
            }
        }
        LeadOutcome::Completed {
            text: "relayed answer".into(),
            report: crate::sidekick::lanes::LaneReport {
                full_map_answer: None,
                lanes: vec![crate::sidekick::lanes::TaskResult::answered(
                    "relayed answer",
                )],
            },
        }
    }
}

struct CorePort {
    runtime: Arc<ManagerRuntime>,
    engine: Arc<ScriptedEngine>,
    wait: Duration,
    /// When set, the port reports the handler's reply and holds it back from
    /// `serve` until released, so a test can stop the turn in between.
    hold_reply: Mutex<Option<(oneshot::Sender<Value>, oneshot::Receiver<()>)>>,
    frames: Mutex<Vec<Value>>,
}

impl CorePort {
    async fn handle(
        &self,
        context: &RelayContext,
        frame: Vec<u8>,
        sent: &AtomicBool,
        control: Option<Arc<RelayCallControl>>,
    ) -> Result<Value, CallFailure> {
        sent.store(true, Ordering::SeqCst);
        let frame: Value = serde_json::from_slice(&frame).unwrap();
        self.frames.lock().unwrap().push(frame.clone());
        // Build the caller the way main.rs's sidekick_tool_caller does for a
        // head route: the route's session and harness, the relayed session
        // directory (else the registration root) and the relay's call key.
        let caller = SidekickToolCaller {
            attribution_project_id: None,
            kind: SidekickCallerKind::Head,
            session: context.session.clone(),
            harness: context.harness.clone(),
            directory: frame["caller_session_directory"]
                .as_str()
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(&context.project_root)),
            checkout: Some(PathBuf::from(&context.project_root)),
            call_key: frame["call_key"].as_str().map(str::to_owned),
            worker_call: None,
        };
        // The transport sends a wire Cancel when the turn stops before the reply.
        let wire_cancel = async move {
            match control {
                Some(control) => control.cancelled().await,
                None => std::future::pending().await,
            }
        };
        let engine: Arc<dyn SidekickEngine> = self.engine.clone();
        let reply = self
            .runtime
            .serve_sidekick_tool_with(
                engine,
                self.wait,
                frame["arguments"].clone(),
                caller,
                wire_cancel,
            )
            .await
            .to_tool_result();
        let hold = self.hold_reply.lock().unwrap().take();
        if let Some((replied, release)) = hold {
            let _ = replied.send(reply.clone());
            let _ = release.await;
        }
        Ok(json!({"outcome":"reply","replyJson":reply.to_string()}))
    }
}

impl Port for CorePort {
    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.catalog(module, root, request)
    }
    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        self.describe(module, root)
    }

    fn ensure_head_route<'a>(
        &'a self,
        _: &'a str,
        _: &'a RelayContext,
    ) -> BoxFuture<'a, Result<crate::head_tools::RouteLease, subc_protocol::ErrorBody>> {
        Box::pin(async { Ok(Box::new(()) as crate::head_tools::RouteLease) })
    }
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async {
            Ok(vec![
                json!({"module_id":prefrontal_core::MODULE_ID,"capabilities":{"provides":["tool-provider/v1"]}}),
            ])
        })
    }
    fn catalog<'a>(
        &'a self,
        _: &'a str,
        _: &'a Path,
        _: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async {
            // Core's real `tool.catalog` entry for its sidekick.
            Ok(json!({"tools":[crate::forwarding_provider::sidekick_catalog_tool()]}))
        })
    }
    fn describe<'a>(&'a self, _: &'a str, _: &'a Path) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async {
            Ok(
                serde_json::to_value(cortexkit_role_tool_provider::describe::RoleDescribe::new(
                    vec![cortexkit_role_tool_provider::describe::Major {
                        version: cortexkit_role_tool_provider::PROVIDES.into(),
                        ops: vec![
                            cortexkit_role_tool_provider::ops::ROLE_DESCRIBE.into(),
                            cortexkit_role_tool_provider::ops::TOOL_CATALOG.into(),
                        ],
                        stability: "alpha".into(),
                    }],
                    "core stand-in",
                ))
                .unwrap(),
            )
        })
    }
    fn call<'a>(
        &'a self,
        _: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        Box::pin(self.handle(context, frame, sent, None))
    }
    fn call_cancellable<'a>(
        &'a self,
        _: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
        _: bool,
        control: Arc<RelayCallControl>,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        Box::pin(self.handle(context, frame, sent, Some(control)))
    }
}

struct Fixture {
    rt: Arc<ManagerRuntime>,
    tools: Arc<HeadTools>,
    port: Arc<CorePort>,
    root: PathBuf,
    session_directory: PathBuf,
    _scratch: prefrontal_test_support::ScratchDir,
}

impl Fixture {
    fn new(engine: Arc<ScriptedEngine>, wait: Duration) -> Self {
        let rt = crate::manager_runtime::tests::runtime();
        let machine = rt.store.ensure_local_machine_binding().unwrap();
        let head = rt
            .store
            .create_agent_row(&CreateAgentRow {
                name: "Sidekick head".into(),
                tag: "sidekick-head".into(),
                role: AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: json!({"server":"local","session":SESSION,"version":1})
                        .to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        rt.store
            .register_head_session_scope(&head.agent_id, 1)
            .unwrap();
        let scratch = prefrontal_test_support::ScratchDir::new("sidekick-relay");
        let root = scratch.path().join("registration-root");
        let session_directory = scratch.path().join("session-checkout");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&session_directory).unwrap();
        let port = Arc::new(CorePort {
            runtime: rt.clone(),
            engine,
            wait,
            hold_reply: Mutex::new(None),
            frames: Mutex::new(Vec::new()),
        });
        let tools = Arc::new(
            HeadTools::with_port(rt.store.clone(), port.clone())
                .with_sidekick_inflight(rt.sidekick_inflight.clone()),
        );
        Self {
            rt,
            tools,
            port,
            root,
            session_directory,
            _scratch: scratch,
        }
    }

    async fn params(&self, session_directory: Option<Value>) -> Value {
        let registered = self
            .tools
            .tools(&self.root, &json!({"provider_sidekick": true}))
            .await
            .unwrap();
        assert_eq!(registered["tools"][0]["name"], "sidekick", "{registered}");
        // Each call gets its own host call key, so none is a retry.
        static NEXT_CALL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let call = NEXT_CALL.fetch_add(1, Ordering::Relaxed);
        let mut params = json!({"name":"sidekick","snapshot":registered["snapshot"],"callerSession":SESSION,"callerDirectory":self.root,"arguments":{"tasks": [{"explore": "Where is retry handled?"}]},"callerOrigin":{"call_key":format!("sidekick-call-{call}")}});
        if let Some(directory) = session_directory {
            params["callerSessionDirectory"] = directory;
        }
        params
    }

    fn serve(
        &self,
        params: Value,
    ) -> tokio::task::JoinHandle<Result<Value, subc_protocol::ErrorBody>> {
        let tools = self.tools.clone();
        let store = self.rt.store.clone();
        tokio::spawn(async move { tools.serve(None, &params, store.as_ref()).await })
    }

    fn rows(&self) -> Vec<prefrontal_core_store::awaited_work::sidekick::SidekickRecovery> {
        self.rt.store.sidekick_items_to_recover().unwrap()
    }
}

fn held_engine() -> (
    Arc<ScriptedEngine>,
    oneshot::Receiver<watch::Receiver<bool>>,
    oneshot::Sender<()>,
) {
    let (started, started_rx) = oneshot::channel();
    let (finish, finish_rx) = oneshot::channel();
    let engine = Arc::new(ScriptedEngine {
        immediate: false,
        calls: Mutex::new(Vec::new()),
        started: Mutex::new(Some(started)),
        finish: Mutex::new(Some(finish_rx)),
    });
    (engine, started_rx, finish)
}

fn reply_text(answer: &Value) -> Value {
    serde_json::from_str(answer["replyJson"].as_str().unwrap()).unwrap()
}

async fn cancelled(watch: &mut watch::Receiver<bool>) {
    tokio::time::timeout(
        Duration::from_secs(5),
        watch.wait_for(|cancelled| *cancelled),
    )
    .await
    .expect("the call's cancellation watch fires")
    .unwrap();
}

#[tokio::test]
async fn sidekick_records_explicit_or_derived_titles() {
    let engine = Arc::new(ScriptedEngine {
        immediate: true,
        calls: Mutex::new(Vec::new()),
        started: Mutex::new(None),
        finish: Mutex::new(None),
    });
    let fixture = Fixture::new(engine, Duration::from_secs(5));
    let agent = crate::entorhinal_sessions::initiating_agent(&fixture.rt.store, SESSION).unwrap();
    fixture
        .rt
        .store
        .record_agent_sidekick_work(
            "old-request",
            &agent,
            "Existing full request. Leave it alone.",
            1,
        )
        .unwrap();
    let mut seen = std::collections::HashSet::from(["old-request".to_owned()]);
    for (task, title, expected) in [
        (
            json!({"explore":"Find retry handling. Explain how it works."}),
            Some("Retry  handling — 日本語"),
            "Retry  handling — 日本語",
        ),
        (
            json!({"explore":"Investigate the provider catalog and the host registration lifecycle before changing any shared tool schemas. Then explain the results."}),
            None,
            "Investigate the provider catalog and the host registration lifecycle before…",
        ),
        (
            json!({"explore":"Where is retry handled?"}),
            None,
            "Where is retry handled?",
        ),
        (
            json!({"map":"  Retry\n entry points  "}),
            None,
            "Retry entry points",
        ),
        (
            json!({"review":"uncommitted"}),
            None,
            "Comment review: uncommitted changes",
        ),
        (
            json!({"review":"base..HEAD", "files":["src/a.rs", "src/b.rs"]}),
            None,
            "Comment review: base..HEAD (2 files)",
        ),
    ] {
        let mut params = fixture.params(None).await;
        params["arguments"] = json!({"tasks": [task], "background": task.get("review").is_some()});
        if let Some(title) = title {
            params["arguments"]["title"] = json!(title);
        }
        let answer = fixture.serve(params).await.unwrap().unwrap();
        assert_eq!(reply_text(&answer)["isError"], false, "{answer}");
        let rows = fixture
            .rt
            .store
            .agent_details_work(&agent, None, 20)
            .unwrap();
        assert!(rows
            .iter()
            .any(|row| row.id == "old-request"
                && row.title == "Existing full request. Leave it alone."));
        let new: Vec<_> = rows
            .into_iter()
            .filter(|row| seen.insert(row.id.clone()))
            .collect();
        assert_eq!(new.len(), 1);
        assert_eq!(new[0].title, expected);
        // The caller's own title and the full request are kept apart from the
        // display title, so later reads can re-derive it under the shared rule.
        assert_eq!(new[0].given_title.as_deref(), title);
        assert_eq!(
            serde_json::from_str::<Value>(new[0].prompt.as_deref().unwrap()).unwrap(),
            json!([task])
        );
        assert_eq!(new[0].source, "sidekick");
    }
}

#[tokio::test]
async fn a_turn_stop_before_the_foreground_wait_returns_turn_stopped_and_stops_the_work() {
    let (engine, started, _finish) = held_engine();
    let fixture = Fixture::new(engine, Duration::from_secs(60));
    let call = fixture.serve(fixture.params(None).await);
    let mut watch = started.await.unwrap();
    fixture.tools.turn_stopped(SESSION);
    let error = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "turn_stopped");
    cancelled(&mut watch).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(fixture.rows().is_empty(), "no background record");
}

#[tokio::test]
async fn a_turn_stop_after_a_pending_reply_but_before_serves_check_deletes_the_row_and_stops_the_work(
) {
    let (engine, started, finish) = held_engine();
    let fixture = Fixture::new(engine, Duration::from_millis(100));
    let (replied, replied_rx) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    *fixture.port.hold_reply.lock().unwrap() = Some((replied, release_rx));
    let call = fixture.serve(fixture.params(None).await);
    let mut watch = started.await.unwrap();
    let reply = replied_rx.await.unwrap();
    let pending = &reply["structuredContent"];
    assert_eq!(pending["status"], "pending");
    let rows = fixture.rows();
    assert_eq!(rows.len(), 1, "the handler wrote the row before replying");
    assert_eq!(rows[0].key, pending["requestId"]);

    fixture.tools.turn_stopped(SESSION);
    let _ = release.send(());
    let error = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "turn_stopped");
    cancelled(&mut watch).await;
    // Finishing now must not resurrect the request or send its notice.
    let _ = finish.send(());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(fixture.rows().is_empty(), "the stop deleted the row");
    assert!(fixture
        .rt
        .store
        .awaited_work_pending_admissions()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_turn_stop_after_serve_returned_pending_changes_nothing_and_the_answer_arrives() {
    let (engine, started, finish) = held_engine();
    let fixture = Fixture::new(engine, Duration::from_millis(100));
    let call = fixture.serve(fixture.params(None).await);
    let watch = started.await.unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let reply = reply_text(&answer);
    let pending = &reply["structuredContent"];
    assert_eq!(pending["status"], "pending");
    let id = pending["requestId"].as_str().unwrap().to_string();
    // The head reads one plain sentence naming the request, never its JSON.
    assert_eq!(
        reply["content"][0]["text"],
        format!("Sidekick is still working on this as {id}. Its answer arrives by itself as a notice; to wait for it now, pass that id to work(action=\"wait\").")
    );
    assert!(pending.get("deadlineAtMs").is_none(), "{reply}");
    fixture.tools.turn_stopped(SESSION);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!*watch.borrow(), "a later stop does not cancel the work");
    let _ = finish.send(());
    for _ in 0..200 {
        let row =
            crate::sidekick_test_fixtures::owned_sidekick_item(&fixture.rt.store, &id, SESSION);
        if row.state != ItemState::Open {
            assert_eq!(row.state, ItemState::Done);
            assert!(row.summary.unwrap().contains("answer"));
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the background answer never settled");
}

#[tokio::test]
async fn a_turn_stop_racing_completion_returns_turn_stopped_and_no_later_notice() {
    let engine = Arc::new(ScriptedEngine {
        immediate: true,
        calls: Mutex::new(Vec::new()),
        started: Mutex::new(None),
        finish: Mutex::new(None),
    });
    let fixture = Fixture::new(engine, Duration::from_secs(60));
    let (replied, replied_rx) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    *fixture.port.hold_reply.lock().unwrap() = Some((replied, release_rx));
    let call = fixture.serve(fixture.params(None).await);
    let reply = replied_rx.await.unwrap();
    let path = reply["content"][0]["text"]
        .as_str()
        .unwrap()
        .strip_prefix("relayed answer\n\nFull answer saved at ")
        .unwrap();
    assert_eq!(
        std::fs::read(fixture.root.join(path)).unwrap(),
        b"relayed answer"
    );
    fixture.tools.turn_stopped(SESSION);
    let _ = release.send(());
    let error = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "turn_stopped");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(fixture.rows().is_empty());
}

#[tokio::test]
async fn a_relayed_session_directory_reaches_the_engine_while_the_snapshot_uses_the_registration_root(
) {
    let engine = Arc::new(ScriptedEngine {
        immediate: true,
        calls: Mutex::new(Vec::new()),
        started: Mutex::new(None),
        finish: Mutex::new(None),
    });
    let fixture = Fixture::new(engine.clone(), Duration::from_secs(60));
    let params = fixture.params(Some(json!(fixture.session_directory))).await;
    let answer = fixture.serve(params).await.unwrap().unwrap();
    let reply = reply_text(&answer);
    let text = reply["content"][0]["text"].as_str().unwrap();
    let path = text
        .strip_prefix("relayed answer\n\nFull answer saved at ")
        .unwrap();
    assert_eq!(
        std::fs::read(fixture.root.join(path)).unwrap(),
        b"relayed answer"
    );
    assert!(!fixture.session_directory.join(path).exists());
    assert_eq!(
        *engine.calls.lock().unwrap(),
        vec![fixture.session_directory.clone()]
    );
    // Without the field the caller directory is the registration root.
    let answer = fixture
        .serve(fixture.params(None).await)
        .await
        .unwrap()
        .unwrap();
    let reply = reply_text(&answer);
    let text = reply["content"][0]["text"].as_str().unwrap();
    let path = text
        .strip_prefix("relayed answer\n\nFull answer saved at ")
        .unwrap();
    assert_eq!(
        std::fs::read(fixture.root.join(path)).unwrap(),
        b"relayed answer"
    );
    assert_eq!(engine.calls.lock().unwrap()[1], fixture.root);

    let error = fixture
        .serve(fixture.params(Some(json!("not/absolute"))).await)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "invalid_caller_session_directory");
    assert_eq!(
        fixture.port.frames.lock().unwrap().len(),
        2,
        "nothing was sent"
    );
    assert_eq!(engine.calls.lock().unwrap().len(), 2);
}

/// A head's listing marks core's sidekick `tool-result/v1`, because the relay's
/// route to core always declares that consumer capability, while core's
/// `tool.catalog` entry, which Broca's undeclared routes read, stays
/// unmarked.
#[tokio::test]
async fn the_head_listing_marks_core_sidekick_tool_result_v1_while_its_catalog_entry_does_not() {
    let engine = Arc::new(ScriptedEngine {
        immediate: true,
        calls: Mutex::new(Vec::new()),
        started: Mutex::new(None),
        finish: Mutex::new(None),
    });
    let fixture = Fixture::new(engine, Duration::from_secs(60));
    let listed = fixture
        .tools
        .tools(&fixture.root, &json!({"provider_sidekick": true}))
        .await
        .unwrap();
    assert_eq!(listed["tools"][0]["name"], "sidekick", "{listed}");
    assert_eq!(listed["tools"][0]["module_id"], prefrontal_core::MODULE_ID);
    assert_eq!(
        listed["tools"][0]["result_format"], "tool-result/v1",
        "{listed}"
    );

    let entry = serde_json::to_value(crate::forwarding_provider::sidekick_catalog_tool()).unwrap();
    assert!(entry.get("result_format").is_none(), "{entry}");
}

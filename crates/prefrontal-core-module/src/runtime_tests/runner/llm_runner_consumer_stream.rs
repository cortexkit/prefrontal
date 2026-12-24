//! The Broca subscription path against a loopback subc daemon that behaves like the real
//! one where it matters here: it buffers at most 64 frames per client connection and
//! closes the whole connection when that buffer overflows, and it can drop a connection
//! mid-stream.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};

use crate::llm_runner_consumer::{
    parse_subscription_event, LlmRunnerConsumer, LlmRunnerSubscribeFrom, ResumableSubscription,
    THALAMUS_MODULE_ID,
};
use prefrontal_core::harness::HarnessRunObservation;
use prefrontal_core::manager::canonical::CanonicalEvent;
use prefrontal_core::manager::session_status::CanonicalStatus;

/// The subc daemon's per-client egress buffer, in frames.
const DAEMON_EGRESS_FRAMES: usize = 64;

#[test]
fn open_transient_1113_worker_subscribe_preserves_refusal_and_can_reopen() {
    use crate::broca_open_transient_samples::{refusal, READ};
    for (index, bytes) in [READ.before, READ.after].into_iter().enumerate() {
        let daemon = FakeSubcDaemon::start(
            &format!("open-transient-subscribe-{index}"),
            vec![
                StreamScript {
                    frames: vec![],
                    frames_per_tick: 1,
                    end: StreamEndStep::ModuleError(bytes.to_vec()),
                },
                StreamScript {
                    frames: vec![control_frame(
                        1,
                        json!({"type":"run_finished", "reason":"stop"}),
                    )],
                    frames_per_tick: 1,
                    end: StreamEndStep::StreamEnd,
                },
            ],
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
                .await
                .unwrap();
            let mut stream = consumer
                .subscribe(
                    project_root(),
                    "open-transient-subscribe",
                    LlmRunnerSubscribeFrom::Live,
                )
                .await
                .unwrap();
            assert!(stream.events().recv().await.is_none());
            let error = stream.closed().await.unwrap_err();
            let subc_client_rs::CallError::Module(body) = error else {
                panic!("{error}")
            };
            assert_eq!(
                serde_json::to_value(body).unwrap(),
                serde_json::to_value(refusal(bytes)).unwrap()
            );
            assert!(consumer
                .session_open_refusal("open-transient-subscribe")
                .is_none());
            let mut reopened = consumer
                .subscribe(
                    project_root(),
                    "open-transient-subscribe",
                    LlmRunnerSubscribeFrom::Live,
                )
                .await
                .unwrap();
            assert!(reopened.events().recv().await.is_some());
            assert!(reopened.events().recv().await.is_none());
            reopened.closed().await.unwrap();
        });
        assert_eq!(daemon.subscribe_froms(), vec![json!("live"), json!("live")]);
    }
}

pub(crate) enum StreamEndStep {
    /// A clean `StreamEnd` for the subscription.
    StreamEnd,
    /// Close the whole client connection, as the daemon does on egress overflow.
    DropConnection,
    ModuleError(Vec<u8>),
}

/// What the fake daemon streams in answer to one `session.subscribe`, in order.
pub(crate) struct StreamScript {
    pub(crate) frames: Vec<Vec<u8>>,
    /// Frames emitted per pacing tick. Broca streams frames as its runs produce them, so
    /// the fake paces its output too instead of dumping everything into the egress
    /// buffer at once, which would overflow it before any client could read.
    pub(crate) frames_per_tick: usize,
    pub(crate) end: StreamEndStep,
}

#[derive(Default)]
pub(crate) struct FakeDaemonState {
    pub(crate) scripts: VecDeque<StreamScript>,
    subscribe_froms: Vec<Value>,
    egress_overflows: usize,
    /// The `modules` of the `discovery.list` reply.
    /// `discovery.list` replies wait until this reads true; `None` answers at once.
    describe_release: Option<watch::Receiver<bool>>,
    describe_requests: usize,
    /// Override the role.describe frame and body, including an older engine's error.
    describe_reply: Option<(FrameType, Value)>,
    /// Per-request role.describe replies for restart/admission tests; after these are
    /// consumed, `describe_reply` supplies the steady-state answer.
    describe_script: VecDeque<(FrameType, Value)>,
    pool_declaration: Option<Value>,
    /// Every `session.send` params object, in arrival order. Each send is answered
    /// `active` with the run `run-<send_id>`.
    sends: Vec<Value>,
    refreshes: Vec<Value>,
    refetch_fixture: Option<(Value, Value)>,
    /// A module that offers these tools as `tool-provider/v1` in every preset.
    tool_provider: Option<(String, Value)>,
    send_replies: Vec<(String, Value)>,
    send_reply: Option<Value>,
    send_error: Option<Value>,
    next_send_error: Option<Value>,
    open_error: Option<Vec<u8>>,
    refuse_unscripted_run_reads: bool,
    /// Script Broca's admission of a send to a session with no episode (see
    /// [`fresh_session_refusal`]): every send is treated as one.
    fresh_session_admission: bool,
    session_status: Option<Value>,
    session_head: Option<Value>,
    pub(crate) head_subscribe_counts: Vec<usize>,
    pub(crate) status_subscribe_counts: Vec<usize>,
    subscribe_gate: Option<SubscribeGate>,
    historical_run_status: Option<Value>,
    transcript: Vec<Value>,
    /// Durable controls used by budget tests, replayed strictly after the requested cursor.
    pub(crate) replay_controls: Option<Vec<Vec<u8>>>,
    subscription_cancelled: Arc<tokio::sync::Notify>,
}

struct SubscribeGate {
    request_number: usize,
    status_seen: watch::Sender<bool>,
    on_status: Box<dyn Fn() + Send + Sync>,
}

#[test]
fn broca_samples_scoped_route_open_preserves_refusal() {
    let daemon = FakeSubcDaemon::for_refused_send_tests("broca-sample-route-open");
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        for sample in crate::broca_refusal_samples::CONVERTING {
            daemon.set_open_error(sample.bytes);
            let consumer = LlmRunnerConsumer::connect(daemon.connection_file())
                .await
                .unwrap()
                .with_test_launch_nonce();
            let error = consumer
                .read(Path::new("/synthetic"), "sample")
                .await
                .unwrap_err();
            let crate::llm_runner_consumer::LlmRunnerConsumerError::Module {
                method,
                code,
                message,
                detail,
                ..
            } = &error
            else {
                panic!("{}: {error}", sample.name);
            };
            let body = sample.body();
            assert_eq!(code, body["code"].as_str().unwrap());
            assert_eq!(message, body["message"].as_str().unwrap());
            assert_eq!(detail.as_ref(), body.get("detail"));
            assert_eq!(method, "route.open");
            assert!(
                !crate::llm_runner_consumer::is_permanent_send_refusal(&error),
                "{}",
                sample.name
            );
        }
    });
}

pub(crate) struct FakeSubcDaemon {
    pub(crate) connection_file: PathBuf,
    pub(crate) state: Arc<Mutex<FakeDaemonState>>,
    // Owns the daemon's own threads, so a consumer that blocks the test's runtime cannot
    // slow the daemon down.
    _runtime: tokio::runtime::Runtime,
    _dir: prefrontal_test_support::ScratchDir,
}

impl FakeSubcDaemon {
    pub(crate) fn for_refused_send_tests(label: &str) -> Self {
        Self::start(label, Vec::new()).with_unavailable_run_reads()
    }

    fn with_unavailable_run_reads(self) -> Self {
        self.state.lock().unwrap().refuse_unscripted_run_reads = true;
        self
    }

    pub(crate) async fn subscription_cancelled(&self) {
        let cancelled = self.state.lock().unwrap().subscription_cancelled.clone();
        cancelled.notified().await;
    }

    pub(crate) fn connection_file(&self) -> &Path {
        &self.connection_file
    }

    pub(crate) fn set_send_error(&self, error: Option<Value>) {
        self.state.lock().unwrap().send_error = error;
    }

    pub(crate) fn refuse_next_send(&self, error: Value) {
        self.state.lock().unwrap().next_send_error = Some(error);
    }

    fn set_open_error(&self, bytes: &[u8]) {
        self.state.lock().unwrap().open_error = Some(bytes.to_vec());
    }

    pub(crate) fn sends(&self) -> Vec<Value> {
        self.state.lock().unwrap().sends.clone()
    }

    pub(crate) fn send_replies(&self) -> Vec<(String, Value)> {
        self.state.lock().unwrap().send_replies.clone()
    }

    pub(crate) fn refreshes(&self) -> Vec<Value> {
        self.state.lock().unwrap().refreshes.clone()
    }

    pub(crate) fn set_refetch_catalog(&self, arguments: Value, catalog: Value) {
        self.state.lock().unwrap().refetch_fixture = Some((arguments, catalog));
    }

    /// Host `module` as a tool provider, which composing a head's plan needs for
    /// its repository tools.
    pub(crate) fn set_tool_provider(&self, module: &str, tools: Value) {
        self.state.lock().unwrap().tool_provider = Some((module.into(), tools));
    }

    pub(crate) fn set_prompt_status(&self, session: Value, historical_run: Value) {
        let mut state = self.state.lock().unwrap();
        state.session_status = Some(session);
        state.historical_run_status = Some(historical_run);
    }

    pub(crate) fn set_session_head(&self, head: Value) {
        self.state.lock().unwrap().session_head = Some(head);
    }

    /// Hold the given subscribe request until the other connection handles `run.status`.
    pub(crate) fn hold_subscribe_until_status(
        &self,
        request_number: usize,
        on_status: impl Fn() + Send + Sync + 'static,
    ) {
        self.state.lock().unwrap().subscribe_gate = Some(SubscribeGate {
            request_number,
            status_seen: watch::Sender::new(false),
            on_status: Box::new(on_status),
        });
    }

    pub(crate) fn set_send_reply(&self, reply: Value) {
        self.state.lock().unwrap().send_reply = Some(reply);
    }

    /// Answer role.describe with `description` from now on.
    pub(crate) fn set_describe_result(&self, description: Value) {
        self.state.lock().unwrap().describe_reply =
            Some((FrameType::Response, json!({ "result": description })));
    }

    pub(crate) fn set_pool_declaration(&self, declaration: Option<Value>) {
        self.state.lock().unwrap().pool_declaration = declaration;
    }

    /// Admit or refuse every later send as Broca does a send to a session that has no
    /// episode yet (see [`fresh_session_refusal`]).
    pub(crate) fn script_fresh_session_admission(&self) {
        self.state.lock().unwrap().fresh_session_admission = true;
    }

    pub(crate) fn role_describe_fixture() -> Value {
        role_describe_fixture()
    }

    pub(crate) fn start(label: &str, scripts: Vec<StreamScript>) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let dir =
            prefrontal_test_support::ScratchDir::new(&format!("prefrontal-broca-stream-{label}"));
        let connection_file = dir.join("subc-connection.json");
        let key = [0x5au8; 32];
        let daemon_id = [0x2cu8; 16];
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind(("127.0.0.1", 0)))
            .unwrap();
        let address = listener.local_addr().unwrap();
        std::fs::write(
            &connection_file,
            serde_json::to_vec(&json!({
                "schema": 1,
                "endpoints": [{ "host": "127.0.0.1", "port": address.port() }],
                "key": key.to_vec(),
                "daemon_id": daemon_id.to_vec(),
                "pid": std::process::id(),
                "daemon_ver": "0.46.0",
            }))
            .unwrap(),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&connection_file, std::fs::Permissions::from_mode(0o600))
                .unwrap();
        }
        let state = Arc::new(Mutex::new(FakeDaemonState {
            scripts: scripts.into(),
            ..FakeDaemonState::default()
        }));
        let accept_state = Arc::clone(&state);
        runtime.spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve_connection(
                    stream,
                    key,
                    daemon_id,
                    Arc::clone(&accept_state),
                ));
            }
        });
        Self {
            connection_file,
            state,
            _runtime: runtime,
            _dir: dir,
        }
    }

    pub(crate) fn subscribe_froms(&self) -> Vec<Value> {
        self.state.lock().unwrap().subscribe_froms.clone()
    }

    pub(crate) fn egress_overflows(&self) -> usize {
        self.state.lock().unwrap().egress_overflows
    }
}

/// Broca's refusal of a send that leaves runner parameters to a session with no episode,
/// byte-for-byte as Broca's wire test `admission_open_failed_preserves_legacy_message` pins it
/// (broca crates/broca-module-serve/tests/it/wire.rs), with its permanent class.
pub(crate) const FRESH_SESSION_INHERIT_REFUSAL: &str = "open failed: run resolution failed: the send left runner parameters to the session's frozen values, but the session has no episode to take them from; name `model`";

/// Broca's admission of `session.send` on a session whose WAL reads as written but that has
/// no episode yet, the state the fresh session of a context-overflow revival was in when
/// Broca refused its first send (broca crates/broca-module-serve/src/serve.rs, the
/// `inherit_frozen` decision, and crates/broca-module/src/actor.rs, its resolution):
/// - a steer, an interrupt or an ordered `delivery` list takes every runner parameter it
///   omits from the session's frozen values; with no episode to take them from, Broca
///   refuses it for good with [`FRESH_SESSION_INHERIT_REFUSAL`];
/// - any other send must name `model`;
/// - a plain queued send naming its model is admitted on defaults.
fn fresh_session_refusal(params: &Value) -> Option<Value> {
    const INHERITABLE: [&str; 9] = [
        "model",
        "tool_choice",
        "generation",
        "stop_when",
        "cache",
        "budget",
        "context_limit",
        "work_class",
        "service_tier",
    ];
    let joins = match params.get("delivery") {
        None | Some(Value::Null) => false,
        Some(Value::String(mode)) => mode != "queue",
        Some(_) => true,
    };
    let omitted = INHERITABLE
        .iter()
        .any(|member| params.get(*member).is_none_or(Value::is_null));
    if joins && omitted {
        return Some(json!({
            "code": "open_failed",
            "message": FRESH_SESSION_INHERIT_REFUSAL,
            "detail": {"class": "permanent"},
        }));
    }
    params.get("model").is_none_or(Value::is_null).then(|| {
        json!({
            "code": "invalid_params",
            "message": "model is required, except on a steer or interrupt into a session that has one",
            "detail": {"field": "model", "class": "permanent"},
        })
    })
}

/// The daemon's outbound side of one client connection: a 64-frame buffer drained by a
/// writer task, where a full buffer closes the connection instead of waiting.
#[derive(Clone)]
struct Egress {
    frames: mpsc::Sender<Frame>,
    close: Arc<watch::Sender<bool>>,
    state: Arc<Mutex<FakeDaemonState>>,
}

impl Egress {
    fn push(&self, frame: Frame) {
        match self.frames.try_send(frame) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.state.lock().unwrap().egress_overflows += 1;
                self.close_connection();
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }

    fn close_connection(&self) {
        let _ = self.close.send(true);
    }
}

async fn serve_connection(
    mut stream: TcpStream,
    key: [u8; 32],
    daemon_id: [u8; 16],
    state: Arc<Mutex<FakeDaemonState>>,
) {
    if authenticate_server(
        &mut stream,
        &key,
        &daemon_id,
        "test",
        Duration::from_secs(5),
    )
    .await
    .is_err()
    {
        return;
    }
    let (mut reader, mut writer) = stream.into_split();
    let (frames_tx, mut frames_rx) = mpsc::channel::<Frame>(DAEMON_EGRESS_FRAMES);
    let (close_tx, mut close_rx) = watch::channel(false);
    let egress = Egress {
        frames: frames_tx,
        close: Arc::new(close_tx),
        state,
    };
    let mut writer_close = close_rx.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                frame = frames_rx.recv() => match frame {
                    Some(frame) => {
                        if write_frame(&mut writer, &frame).await.is_err() {
                            return;
                        }
                    }
                    None => return,
                },
                _ = writer_close.changed() => return,
            }
        }
        // Dropping the write half here sends FIN: the client reads end of stream.
    });
    let mut next_channel: u16 = 1;
    loop {
        let frame = tokio::select! {
            frame = read_frame(&mut reader) => match frame {
                Ok(Some(frame)) => frame,
                _ => return,
            },
            _ = close_rx.changed() => return,
        };
        if let Some(refusal) = crate::flow_relay::test_support::advisory_probe_refusal(&frame) {
            egress.push(refusal);
            continue;
        }
        let header = frame.header;
        match header.ty {
            FrameType::Cancel => {
                egress
                    .state
                    .lock()
                    .unwrap()
                    .subscription_cancelled
                    .notify_one();
            }
            FrameType::Ping if header.channel == 0 => {
                if let Ok(pong) = Frame::build_with_version(
                    header.ver,
                    FrameType::Pong,
                    header.flags,
                    0,
                    0,
                    header.corr,
                    Vec::new(),
                ) {
                    egress.push(pong);
                }
            }
            FrameType::Request if header.channel == 0 => {
                let body: Value = serde_json::from_slice(&frame.body).unwrap_or(Value::Null);
                if body["op"] == "catalog.list" {
                    let (declaration, provider) = {
                        let state = egress.state.lock().unwrap();
                        (state.pool_declaration.clone(), state.tool_provider.clone())
                    };
                    let mut modules: Vec<Value> = declaration.into_iter().map(|flag| {
                        let mut runner = json!({"tool_capabilities":[]});
                        runner.as_object_mut().unwrap().extend(flag.as_object().unwrap().clone());
                        json!({"module_id":"broca","module_version":"0.1.0","ready":true,"roles":[],"control_ops":[],
                            "nonce_verified":true,"capabilities":{"provides":["llm-runner/v1"],"requires":[]},
                            "role_declarations":{"routing/v1":{"runner":runner}}})
                    }).collect();
                    modules.extend(provider.map(|(module, _)| {
                        json!({"module_id":module,"module_version":"0.1.0","ready":true,"roles":[],"control_ops":[],
                            "nonce_verified":true,"capabilities":{"provides":["tool-provider/v1"],"requires":[]},
                            "role_declarations":{}})
                    }));
                    egress.push(Frame::build_with_version(header.ver, FrameType::Response, header.flags, 0, 0, header.corr,
                        serde_json::to_vec(&json!({"op":"catalog.list","generation":1,"subc_ops":["catalog.list"],"modules":modules})).unwrap()).unwrap());
                    continue;
                }
                if body["op"] == "route.close"
                    && egress.state.lock().unwrap().refetch_fixture.is_some()
                {
                    egress.push(
                        Frame::build_with_version(
                            header.ver,
                            FrameType::Response,
                            header.flags,
                            0,
                            0,
                            header.corr,
                            serde_json::to_vec(&json!({"op":"route.close"})).unwrap(),
                        )
                        .unwrap(),
                    );
                    continue;
                }
                if body.get("op").and_then(Value::as_str) != Some("route.open") {
                    continue;
                }
                let refusal = egress.state.lock().unwrap().open_error.clone();
                // This daemon does not host Entorhinal. Refuse registration at route
                // open rather than accepting a route whose requests cannot be answered.
                let refusal = refusal.or_else(|| {
                    (body["target"]["module_id"] == "entorhinal").then(|| {
                        serde_json::to_vec(&json!({
                            "code": "module_not_found", "message": "Entorhinal is not installed"
                        }))
                        .unwrap()
                    })
                });
                if let Some(bytes) = refusal {
                    egress.push(
                        Frame::build_with_version(
                            header.ver,
                            FrameType::Error,
                            Flags::new(false, Priority::Interactive, false),
                            0,
                            0,
                            header.corr,
                            bytes,
                        )
                        .unwrap(),
                    );
                    continue;
                }
                let channel = next_channel;
                next_channel += 1;
                let reply = serde_json::to_vec(&json!({
                    "op": "route.open",
                    "route_channel": channel,
                    "route_epoch": 1,
                }))
                .unwrap();
                egress.push(
                    Frame::build_with_version(
                        header.ver,
                        FrameType::Response,
                        Flags::new(false, Priority::Interactive, false),
                        0,
                        0,
                        header.corr,
                        reply,
                    )
                    .unwrap(),
                );
            }
            FrameType::Request => {
                let body: Value = serde_json::from_slice(&frame.body).unwrap_or(Value::Null);
                // Tool providers are called by `name`; a runner's ops by `method`.
                let provider = egress.state.lock().unwrap().tool_provider.clone();
                if let Some((_, tools)) = provider {
                    let reply = match body["name"].as_str() {
                        Some("role.describe") => Some(json!({
                            "majors":[{"version":"tool-provider/v1", "ops":["role.describe", "tool.catalog"], "stability":"alpha"}],
                            "implementation_version":"test", "capabilities":[],
                        })),
                        Some("tool.catalog") => {
                            let mut catalog = json!({"tools": tools});
                            if body["arguments"]["preset"].is_null() {
                                catalog["presets"] = json!(["head"]);
                            }
                            Some(catalog)
                        }
                        _ => None,
                    };
                    if let Some(reply) = reply {
                        egress.push(
                            Frame::build_with_version(
                                header.ver,
                                FrameType::Response,
                                Flags::new(false, Priority::Interactive, false),
                                header.channel,
                                header.epoch,
                                header.corr,
                                serde_json::to_vec(&reply).unwrap(),
                            )
                            .unwrap(),
                        );
                        continue;
                    }
                }
                if body["name"] == "tool.catalog" || body["method"] == "session.baseline" {
                    let fixture = egress.state.lock().unwrap().refetch_fixture.clone();
                    if let Some((arguments, catalog)) = fixture {
                        let (ty, reply) = if body["method"] == "session.baseline" {
                            (
                                FrameType::Response,
                                json!({"result":{"state":"ready","baseline":{
                                    "applied_generation":0,"accepted_generation":0,"items":[],"tool_names":["work"],
                                    "rungs":{"tools":["immediately"],"system_text":["immediately"]}
                                }}}),
                            )
                        } else if body["arguments"] == arguments {
                            (FrameType::Response, catalog)
                        } else {
                            (
                                FrameType::Error,
                                json!({"code":"unexpected_catalog_arguments","message":body["arguments"].to_string()}),
                            )
                        };
                        egress.push(
                            Frame::build_with_version(
                                header.ver,
                                ty,
                                Flags::new(false, Priority::Interactive, false),
                                header.channel,
                                header.epoch,
                                header.corr,
                                serde_json::to_vec(&reply).unwrap(),
                            )
                            .unwrap(),
                        );
                        continue;
                    }
                }
                if body.get("method").and_then(Value::as_str) == Some("role.describe") {
                    let (release, reply) = {
                        let mut state = egress.state.lock().unwrap();
                        state.describe_requests += 1;
                        (
                            state.describe_release.clone(),
                            state
                                .describe_script
                                .pop_front()
                                .or_else(|| state.describe_reply.clone()),
                        )
                    };
                    let egress = egress.clone();
                    tokio::spawn(async move {
                        if let Some(mut release) = release {
                            let _ = release.wait_for(|released| *released).await;
                        }
                        let golden: Value = serde_json::from_slice(include_bytes!(
                            "../../../../../test-vectors/broca-role-describe-v1/role_describe.json"
                        ))
                        .unwrap();
                        let (reply_type, reply) = reply
                            .unwrap_or_else(|| (FrameType::Response, json!({"result": golden})));
                        egress.push(
                            Frame::build_with_version(
                                header.ver,
                                reply_type,
                                Flags::new(false, Priority::Interactive, false),
                                header.channel,
                                header.epoch,
                                header.corr,
                                serde_json::to_vec(&reply).unwrap(),
                            )
                            .unwrap(),
                        );
                    });
                    continue;
                }
                if body.get("method").and_then(Value::as_str) == Some("session.send") {
                    let params = body["params"].clone();
                    let run_id = format!("run-{}", params["send_id"].as_str().unwrap_or(""));
                    let (result, error) = {
                        let mut state = egress.state.lock().unwrap();
                        state.sends.push(params.clone());
                        let mut result = state
                            .send_reply
                            .clone()
                            .unwrap_or(json!({"state": "active", "run_id": run_id}));
                        if let Some(plan) = params
                            .get("plan")
                            .filter(|_| result.get("baseline").is_none())
                        {
                            let tools: Vec<Value> = plan["composition"]["providers"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .flat_map(|provider| {
                                    provider["tools"].as_array().into_iter().flatten()
                                })
                                .map(|tool| tool["name"].clone())
                                .collect();
                            result["baseline"] = json!({"composition_digest": plan["composition_digest"], "tool_names": tools, "items": []});
                        }
                        let refusal = state
                            .fresh_session_admission
                            .then(|| fresh_session_refusal(&params))
                            .flatten();
                        let error = refusal
                            .or_else(|| state.next_send_error.take())
                            .or_else(|| state.send_error.clone());
                        if error.is_none() {
                            state.send_replies.push((
                                params["send_id"].as_str().unwrap_or_default().to_owned(),
                                json!({"result": result.clone()}),
                            ));
                        }
                        (result, error)
                    };
                    let frame_type = if error.is_some() {
                        FrameType::Error
                    } else {
                        FrameType::Response
                    };
                    let reply =
                        serde_json::to_vec(&error.unwrap_or(json!({ "result": result }))).unwrap();
                    egress.push(
                        Frame::build_with_version(
                            header.ver,
                            frame_type,
                            Flags::new(false, Priority::Interactive, false),
                            header.channel,
                            header.epoch,
                            header.corr,
                            reply,
                        )
                        .unwrap(),
                    );
                    continue;
                }
                if body["method"] == "session.refresh" {
                    let params = &body["params"];
                    egress.state.lock().unwrap().refreshes.push(params.clone());
                    let reply = json!({"result": {
                        "accepted_generation": params["generation"],
                        "pending": {"generation": params["generation"], "policy": params["policy"]},
                        "run_in_progress": true,
                        "applies_from_next_run": true,
                    }});
                    egress.push(
                        Frame::build_with_version(
                            header.ver,
                            FrameType::Response,
                            Flags::new(false, Priority::Interactive, false),
                            header.channel,
                            header.epoch,
                            header.corr,
                            serde_json::to_vec(&reply).unwrap(),
                        )
                        .unwrap(),
                    );
                    continue;
                }
                if body.get("method").and_then(Value::as_str) == Some("session.head") {
                    let reply = {
                        let mut state = egress.state.lock().unwrap();
                        let subscriptions = state.subscribe_froms.len();
                        state.head_subscribe_counts.push(subscriptions);
                        state.session_head.clone().unwrap_or(
                            json!({"history_version":0,"incarnation":"fake","last_run_state":null}),
                        )
                    };
                    egress.push(
                        Frame::build_with_version(
                            header.ver,
                            FrameType::Response,
                            Flags::new(false, Priority::Interactive, false),
                            header.channel,
                            header.epoch,
                            header.corr,
                            serde_json::to_vec(&json!({"result":reply})).unwrap(),
                        )
                        .unwrap(),
                    );
                    continue;
                }
                let status_request = body["method"] == "run.status";
                if status_request || body["method"] == "run.result" {
                    let (reply, refuse_unscripted_run_reads) = {
                        let mut state = egress.state.lock().unwrap();
                        let reply = if status_request {
                            let subscriptions = state.subscribe_froms.len();
                            state.status_subscribe_counts.push(subscriptions);
                            if let Some(gate) = &state.subscribe_gate {
                                (gate.on_status)();
                                gate.status_seen.send_replace(true);
                            }
                            if body["params"].get("run_id").is_some() {
                                state.historical_run_status.clone()
                            } else {
                                state.session_status.clone()
                            }
                        } else {
                            None
                        };
                        (reply, state.refuse_unscripted_run_reads)
                    };
                    let response = match reply {
                        Some(reply) => Some((FrameType::Response, json!({"result": reply}))),
                        // A read with no scripted evidence must still fail. This includes
                        // the run.result read after an error status with no error payload.
                        None if refuse_unscripted_run_reads => Some((
                            FrameType::Error,
                            json!({"code":"transient", "message":"run evidence unavailable"}),
                        )),
                        None => None,
                    };
                    if let Some((frame_type, reply)) = response {
                        egress.push(
                            Frame::build_with_version(
                                header.ver,
                                frame_type,
                                Flags::new(false, Priority::Interactive, false),
                                header.channel,
                                header.epoch,
                                header.corr,
                                serde_json::to_vec(&reply).unwrap(),
                            )
                            .unwrap(),
                        );
                    }
                    continue;
                }
                if body.get("method").and_then(Value::as_str) == Some("session.read") {
                    let messages = egress.state.lock().unwrap().transcript.clone();
                    egress.push(
                        Frame::build_with_version(
                            header.ver,
                            FrameType::Response,
                            Flags::new(false, Priority::Interactive, false),
                            header.channel,
                            header.epoch,
                            header.corr,
                            serde_json::to_vec(&json!({"result": {
                                "history_version":1,"incarnation":"stream-record","messages": messages, "lineage_state": {"state": "active"}
                            }}))
                            .unwrap(),
                        )
                        .unwrap(),
                    );
                    continue;
                }
                if body.get("method").and_then(Value::as_str) != Some("session.subscribe") {
                    continue;
                }
                let status_seen = {
                    let state = egress.state.lock().unwrap();
                    state
                        .subscribe_gate
                        .as_ref()
                        .filter(|gate| gate.request_number == state.subscribe_froms.len() + 1)
                        .map(|gate| gate.status_seen.subscribe())
                };
                if let Some(mut status_seen) = status_seen {
                    status_seen.wait_for(|seen| *seen).await.unwrap();
                }
                let script = {
                    let mut state = egress.state.lock().unwrap();
                    state.subscribe_froms.push(body["params"]["from"].clone());
                    state.scripts.pop_front().or_else(|| {
                        let from = &body["params"]["from"];
                        state.replay_controls.as_ref().map(|controls| StreamScript {
                            frames: controls
                                .iter()
                                .filter(|bytes| {
                                    if from == "live" {
                                        return false;
                                    }
                                    let frame: Value = serde_json::from_slice(bytes).unwrap();
                                    let cursor = &frame["cursor"];
                                    from == "start"
                                        || (
                                            cursor["wal_seq"].as_u64(),
                                            cursor["sub_index"].as_u64(),
                                        ) > (
                                            from["wal_seq"].as_u64(),
                                            from["sub_index"].as_u64(),
                                        )
                                })
                                .cloned()
                                .collect(),
                            frames_per_tick: 1,
                            end: StreamEndStep::StreamEnd,
                        })
                    })
                };
                tokio::spawn(play_script(
                    egress.clone(),
                    header.ver,
                    header.channel,
                    header.epoch,
                    header.corr,
                    script,
                ));
            }
            _ => {}
        }
    }
}

async fn play_script(
    egress: Egress,
    ver: u8,
    channel: u16,
    epoch: u32,
    corr: u64,
    script: Option<StreamScript>,
) {
    // No script left: end the stream at once.
    let script = script.unwrap_or(StreamScript {
        frames: Vec::new(),
        frames_per_tick: 1,
        end: StreamEndStep::StreamEnd,
    });
    for (index, body) in script.frames.into_iter().enumerate() {
        if index > 0 && index % script.frames_per_tick.max(1) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        egress.push(
            Frame::build_with_version(
                ver,
                FrameType::StreamData,
                Flags::new(false, Priority::Interactive, false),
                channel,
                epoch,
                corr,
                body,
            )
            .unwrap(),
        );
    }
    // Let the writer flush what is buffered before ending the stream or the connection.
    tokio::time::sleep(Duration::from_millis(50)).await;
    match script.end {
        StreamEndStep::StreamEnd => egress.push(
            Frame::build_with_version(
                ver,
                FrameType::StreamEnd,
                Flags::new(false, Priority::Interactive, true),
                channel,
                epoch,
                corr,
                Vec::new(),
            )
            .unwrap(),
        ),
        StreamEndStep::DropConnection => egress.close_connection(),
        StreamEndStep::ModuleError(body) => egress.push(
            Frame::build_with_version(
                ver,
                FrameType::Error,
                Flags::new(false, Priority::Interactive, true),
                channel,
                epoch,
                corr,
                body,
            )
            .unwrap(),
        ),
    }
}

pub(crate) fn control_frame(wal_seq: u64, unit: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "kind": "control",
        "cursor": { "wal_seq": wal_seq, "sub_index": 0 },
        "unit": unit,
    }))
    .unwrap()
}

fn frame_wal_seq(bytes: &[u8]) -> u64 {
    let value: Value = serde_json::from_slice(bytes).unwrap();
    value["cursor"]["wal_seq"].as_u64().unwrap()
}

pub(crate) fn frame_is_run_finished(bytes: &[u8]) -> bool {
    let value: Value = serde_json::from_slice(bytes).unwrap();
    value["unit"]["type"] == json!("run_finished")
}

pub(crate) fn project_root() -> &'static Path {
    Path::new("/tmp/prefrontal-broca-stream-test")
}

/// Burst frames: 64 frames are what the daemon buffers for a client, so this sends more
/// than fifteen times that, faster than the consumer below handles them.
const BURST_FRAMES: usize = 1_000;
const BURST_FRAME_BYTES: usize = 4 * 1024;

#[test]
fn a_burst_far_past_the_daemon_egress_buffer_drains_while_the_consumer_blocks() {
    let frames = (0..BURST_FRAMES)
        .map(|index| {
            let mut body = format!("{index:08}").into_bytes();
            body.resize(BURST_FRAME_BYTES, b'.');
            body
        })
        .collect();
    let daemon = FakeSubcDaemon::start(
        "burst",
        vec![StreamScript {
            frames,
            frames_per_tick: 8,
            end: StreamEndStep::StreamEnd,
        }],
    );
    // One thread, like the module runtime a consumer shares with its store writes: while
    // the consumer blocks it, nothing else on this runtime runs.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .expect("connect to the fake daemon");
        let mut subscription = consumer
            .subscribe(project_root(), "burst", LlmRunnerSubscribeFrom::Live)
            .await
            .expect("subscribe");
        let mut received = 0usize;
        while let Some(frame) =
            tokio::time::timeout(Duration::from_secs(30), subscription.events().recv())
                .await
                .expect("the stream stalled")
        {
            assert_eq!(
                &frame[..8],
                format!("{received:08}").as_bytes(),
                "frames arrive once each, in order"
            );
            received += 1;
            // Deliberately slow and blocking: the stand-in for a synchronous store write
            // per frame on the runtime the consumer runs on.
            std::thread::sleep(Duration::from_millis(1));
        }
        let closed = subscription.closed().await;
        assert!(
            closed.is_ok(),
            "the stream must end cleanly, not be dropped for backpressure: {closed:?}"
        );
        assert_eq!(
            received, BURST_FRAMES,
            "every burst frame reaches the consumer"
        );
    });
    assert_eq!(
        daemon.egress_overflows(),
        0,
        "the daemon's 64-frame egress buffer never filled, so it never closed the connection"
    );
}

#[test]
fn a_drained_head_stream_keeps_its_dedicated_connection_alive() {
    let daemon = FakeSubcDaemon::start(
        "head-stream-lifetime",
        vec![StreamScript {
            frames: (1..=128)
                .map(|seq| control_frame(seq, json!({"type":"step_started"})))
                .collect(),
            frames_per_tick: 1,
            end: StreamEndStep::StreamEnd,
        }],
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = crate::catalog_follower::CatalogConsumer::connect(
            &daemon.connection_file,
            Default::default(),
        )
        .await
        .unwrap();
        let subscription = consumer
            .subscribe(
                subc_protocol::RouteTarget::ManagementSurface {
                    module_id: crate::llm_runner_consumer::MODULE_ID.into(),
                },
                crate::llm_runner_consumer::bind_identity(project_root(), "head-lifetime"),
                serde_json::to_vec(
                    &json!({"method":"session.subscribe", "params":{"from":"start"}}),
                )
                .unwrap(),
                Default::default(),
            )
            .await
            .unwrap();
        // The opener transfers its only connection owner to the drained stream before returning.
        let mut stream = crate::llm_runner_consumer::DrainedSubscription::spawn(
            subscription,
            None,
            "head-lifetime".into(),
        )
        .with_consumer(consumer);
        let (count, last_cursor) = tokio::time::timeout(Duration::from_secs(5), async {
            let mut count = 0;
            let mut last_cursor = 0;
            while let Some(bytes) = stream.events().recv().await {
                count += 1;
                last_cursor = frame_wal_seq(&bytes);
            }
            stream.closed().await.unwrap();
            (count, last_cursor)
        })
        .await
        .unwrap();
        assert_eq!(count, 128);
        assert_eq!(last_cursor, 128);
    });
}

/// Drive a resumable stream the way the gather loop does until a `run_finished` unit or
/// a final close. Returns the control cursors seen, and the final close reason if any.
async fn read_until_run_finished(
    consumer: &LlmRunnerConsumer,
    stream: &mut ResumableSubscription,
    session: &str,
) -> (Vec<u64>, Option<String>) {
    let mut seen = Vec::new();
    let mut resumes = 0;
    loop {
        let next = tokio::time::timeout(Duration::from_secs(20), stream.events().recv())
            .await
            .expect("the stream stalled");
        match next {
            Some(bytes) => {
                stream.observe(&bytes);
                seen.push(frame_wal_seq(&bytes));
                if frame_is_run_finished(&bytes) {
                    return (seen, None);
                }
            }
            None => {
                resumes += 1;
                assert!(
                    resumes <= 3,
                    "re-subscribed {resumes} times; resuming must be bounded"
                );
                if let Err(close) = stream
                    .resume_after_close(consumer, project_root(), session)
                    .await
                {
                    return (seen, Some(close.reason));
                }
            }
        }
    }
}

#[test]
fn scoped_broca_status_and_transcript_reads_keep_caller_attribution() {
    use crate::bus::broca_run_events::{read_as, BrocaRunEvents};
    let daemon = FakeSubcDaemon::start("scoped-read-counters", Vec::new());
    let active = json!({"state":"active", "run_id":"run-scoped-counter"});
    daemon.set_prompt_status(active.clone(), active);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap()
            .with_test_launch_nonce();
        let hub = Arc::new(BrocaRunEvents::default());
        hub.attached();
        consumer.set_read_events(&hub);
        let scope = crate::outbound_scope::core_scope_selector(
            "scope-read-counters",
            1,
            &Default::default(),
            crate::llm_runner_consumer::MODULE_ID,
        )
        .unwrap();
        let status = read_as(
            "worker_event",
            consumer.status_snapshot_in(
                project_root(),
                "scoped-counter",
                Some("run-scoped-counter"),
                Some(&scope),
            ),
        )
        .await
        .unwrap();
        assert_eq!(status.run_id.as_deref(), Some("run-scoped-counter"));
        assert_eq!(
            status.state,
            Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Active)
        );
        for ordinal in [0, 1] {
            let page = read_as(
                "watchdog",
                consumer.read_page_in(
                    project_root(),
                    "scoped-counter",
                    Some(ordinal),
                    1,
                    Some(&scope),
                ),
            )
            .await
            .unwrap();
            assert!(page.messages.is_empty());
        }
        let counts = hub.health()["read_calls"].clone();
        assert_eq!(counts["attached/worker_event/run.status"], 1);
        assert_eq!(counts["attached/watchdog/session.read"], 2);
        assert_eq!(counts.as_object().unwrap().len(), 2);
    });
}

#[test]
fn contract_live_run_end_survives_a_later_open_assistant_message() {
    let daemon =
        FakeSubcDaemon::start(
            "contract-terminal",
            vec![StreamScript {
                frames: vec![
                serde_json::to_vec(&json!({
                    "kind":"control", "cursor":{"wal_seq":20,"sub_index":0},
                    "event":{"type":"run_finished","run_id":"run-contract","reason":"completed"},
                    "runner_event":"run_ended",
                })).unwrap(),
                serde_json::to_vec(&json!({
                    "kind":"control", "cursor":{"wal_seq":21,"sub_index":0},
                    "event":{"type":"message_started","mid":"post-terminal"},
                })).unwrap(),
            ],
                frames_per_tick: 8,
                end: StreamEndStep::StreamEnd,
            }],
        );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer =
            LlmRunnerConsumer::connect_runner(&daemon.connection_file, THALAMUS_MODULE_ID)
                .await
                .unwrap();
        let mut subscription = consumer
            .subscribe(project_root(), "bg-contract", LlmRunnerSubscribeFrom::Live)
            .await
            .unwrap();
        let ended = tokio::time::timeout(Duration::from_secs(5), subscription.events().recv())
            .await
            .unwrap()
            .unwrap();
        let ended = parse_subscription_event("bg-contract", &ended, false).unwrap();
        assert_eq!(ended.run_id.as_deref(), Some("run-contract"));
        assert_eq!(
            ended.run_observation,
            Some(HarnessRunObservation::Completed)
        );
        assert!(matches!(
            ended.events.as_slice(),
            [
                CanonicalEvent::TurnEnded {
                    stop_reason: prefrontal_core::manager::canonical::StopReason::Stop,
                    ..
                },
                CanonicalEvent::SessionStatus {
                    status: CanonicalStatus::Idle,
                    ..
                }
            ]
        ));
        let open = tokio::time::timeout(Duration::from_secs(5), subscription.events().recv())
            .await
            .unwrap()
            .unwrap();
        let open = parse_subscription_event("bg-contract", &open, false).unwrap();
        assert_eq!(open.run_observation, None);
        assert!(open.events.is_empty());
        assert_eq!(open.cursor.unwrap().wal_seq, 21);
    });
    assert_eq!(daemon.subscribe_froms(), vec![json!("live")]);
}

#[test]
fn one_dropped_connection_resumes_after_the_last_cursor_and_reaches_the_terminal() {
    let daemon = FakeSubcDaemon::start(
        "resume-once",
        vec![
            StreamScript {
                frames: vec![
                    control_frame(1, json!({ "type": "run_started", "run_id": "run-1" })),
                    control_frame(2, json!({ "type": "step_started" })),
                ],
                frames_per_tick: 8,
                end: StreamEndStep::DropConnection,
            },
            StreamScript {
                frames: vec![control_frame(
                    3,
                    json!({ "type": "run_finished", "reason": "stop" }),
                )],
                frames_per_tick: 8,
                end: StreamEndStep::StreamEnd,
            },
        ],
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        let subscription = consumer
            .subscribe(project_root(), "resume-once", LlmRunnerSubscribeFrom::Live)
            .await
            .unwrap();
        let mut stream = ResumableSubscription::new(subscription);
        let (seen, close) = read_until_run_finished(&consumer, &mut stream, "resume-once").await;
        assert_eq!(
            close, None,
            "one dropped connection must not end the gather"
        );
        assert_eq!(seen, vec![1, 2, 3], "every unit once, none replayed");
    });
    assert_eq!(
        daemon.subscribe_froms(),
        vec![json!("live"), json!({ "wal_seq": 2, "sub_index": 0 })],
        "the resumed subscribe starts after the last control frame processed"
    );
}

#[test]
fn a_second_close_without_progress_is_final() {
    let daemon = FakeSubcDaemon::start(
        "resume-twice",
        vec![
            StreamScript {
                frames: vec![control_frame(
                    1,
                    json!({ "type": "run_started", "run_id": "run-1" }),
                )],
                frames_per_tick: 8,
                end: StreamEndStep::DropConnection,
            },
            StreamScript {
                frames: Vec::new(),
                frames_per_tick: 8,
                end: StreamEndStep::DropConnection,
            },
        ],
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        let subscription = consumer
            .subscribe(project_root(), "resume-twice", LlmRunnerSubscribeFrom::Live)
            .await
            .unwrap();
        let mut stream = ResumableSubscription::new(subscription);
        let (seen, close) = read_until_run_finished(&consumer, &mut stream, "resume-twice").await;
        assert_eq!(seen, vec![1]);
        assert!(
            close.is_some(),
            "two closes in a row with nothing between them return the error"
        );
    });
    assert_eq!(
        daemon.subscribe_froms().len(),
        2,
        "exactly one re-subscribe: {:?}",
        daemon.subscribe_froms()
    );
}

// ---- The send-delivery gate never holds a worker's run-state lock ------------------------

fn worker_prompt(session: &str, text: &str, steer: bool) -> Value {
    let mut payload = json!({
        "target_session_id": session,
        "parts": [{ "type": "text", "text": text }],
        "model": { "providerID": "openai", "modelID": "gpt-5" },
    });
    if steer {
        crate::llm_runner_consumer::request_steer(&mut payload);
    }
    payload
}

async fn send_session_probe(
    consumer: &LlmRunnerConsumer,
    session: &str,
    send_id: &str,
    session_class: &str,
) {
    let payload = json!({
        "prompt": "retention test",
        "model": { "provider": "openai", "model": "gpt-5" },
        "session_class": session_class,
    });
    consumer
        .send_worker_turn(project_root(), session, send_id, payload)
        .await
        .expect("session.send should reach the fake Broca daemon");
}

fn role_describe_fixture() -> Value {
    serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-role-describe-v1/role_describe.json"
    ))
    .expect("checked-in role.describe fixture is valid JSON")
}

#[test]
fn role_describe_golden_labels_every_worker_class_and_keeps_single_use_retention() {
    let daemon = FakeSubcDaemon::start("single-use-retention", Vec::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let worker_sessions = [
        ("mason-retention-test", "mason"),
        ("alfonso:sidekick-retention-test", "sidekick"),
        ("oneshot-retention-test", "oneshot"),
        ("consult-retention-test", "consult"),
        ("spec-retention-test", "spec"),
    ];
    let fixture = role_describe_fixture();
    assert!(fixture["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("session_class")));
    assert_eq!(fixture["session_class"]["backup_classes"], json!(["head"]));
    for (_, class) in worker_sessions {
        assert!(
            crate::llm_runner_consumer::send_delivery::session_class_is_advertised(&fixture, class)
        );
    }
    assert!(fixture["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("retention")));
    assert_eq!(
        fixture["retention"],
        json!({"max_seconds": 2_592_000, "delete_within_ms": 3_600_000})
    );

    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        for (session, class) in worker_sessions {
            send_session_probe(&consumer, session, &format!("send-{session}"), class).await;
        }
        for (session, class) in worker_sessions {
            send_session_probe(
                &consumer,
                session,
                &format!("send-{session}-follow-up"),
                class,
            )
            .await;
        }
    });

    let state = daemon.state.lock().unwrap();
    assert_eq!(state.sends.len(), worker_sessions.len() * 2);
    for (index, (_, expected_class)) in worker_sessions.iter().enumerate() {
        let first = &state.sends[index];
        let follow_up = &state.sends[index + worker_sessions.len()];
        assert_eq!(first["session_class"], json!(expected_class));
        assert_eq!(
            follow_up["session_class"], first["session_class"],
            "a later send keeps the session's first class"
        );
        let expects_retention = matches!(*expected_class, "sidekick" | "oneshot");
        for send in [first, follow_up] {
            if expects_retention {
                assert_eq!(
                    send["retention"],
                    json!(crate::llm_runner_consumer::send_delivery::SINGLE_USE_RETENTION_SECONDS)
                );
            } else {
                assert!(
                    send.get("retention").is_none(),
                    "durable {expected_class} session carried retention: {send}"
                );
            }
        }
    }
    assert_eq!(
        state.describe_requests, 1,
        "all optional features share one role.describe read"
    );
}

#[test]
fn single_use_retention_is_omitted_when_broca_does_not_advertise_it() {
    let daemon = FakeSubcDaemon::start("single-use-retention-unsupported", Vec::new());
    let mut description = role_describe_fixture();
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|group| group != "retention");
    description.as_object_mut().unwrap().remove("retention");
    daemon.state.lock().unwrap().describe_reply =
        Some((FrameType::Response, json!({"result": description})));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        send_session_probe(
            &consumer,
            "sidekick-old-broca",
            "send-sidekick-old",
            "sidekick",
        )
        .await;
        send_session_probe(
            &consumer,
            "oneshot-old-broca",
            "send-oneshot-old",
            "oneshot",
        )
        .await;
    });
    for send in &daemon.state.lock().unwrap().sends {
        assert!(
            send.get("retention").is_none(),
            "unsupported retention reached Broca: {send}"
        );
    }
}

#[test]
fn session_class_is_omitted_when_broca_does_not_advertise_it() {
    let daemon = FakeSubcDaemon::start("session-class-unsupported", Vec::new());
    let mut description = role_describe_fixture();
    description["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|group| group != "session_class");
    description.as_object_mut().unwrap().remove("session_class");
    for class in ["mason", "sidekick", "oneshot", "consult", "spec"] {
        assert!(
            !crate::llm_runner_consumer::send_delivery::session_class_is_advertised(
                &description,
                class
            )
        );
    }
    daemon.state.lock().unwrap().describe_reply =
        Some((FrameType::Response, json!({"result": description})));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        for (session, class) in [
            ("mason-class-unsupported", "mason"),
            ("alfonso:sidekick-class-unsupported", "sidekick"),
            ("oneshot-class-unsupported", "oneshot"),
            ("consult-class-unsupported", "consult"),
            ("spec-class-unsupported", "spec"),
        ] {
            send_session_probe(&consumer, session, &format!("send-{session}"), class).await;
        }
    });
    for send in &daemon.state.lock().unwrap().sends {
        assert!(
            send.get("session_class").is_none(),
            "unsupported session class reached Broca: {send}"
        );
    }
}

#[test]
fn worker_send_journal_and_auth_replay_omit_unadvertised_session_class() {
    assert_worker_send_class_is_frozen(false);
}

#[test]
fn worker_send_journal_and_auth_replay_keep_advertised_session_class() {
    assert_worker_send_class_is_frozen(true);
}

fn assert_worker_send_class_is_frozen(advertised: bool) {
    use crate::effect_dispatch::EffectExecutor;
    use crate::fetch_plan::plan::{build_plan, PlanSpec};
    use prefrontal_core::effects::DispatchOutcome;
    use prefrontal_core::manager::store::ManagerTaskStore;
    let daemon = FakeSubcDaemon::start("worker-class-journal", Vec::new());
    let description = |advertised: bool| {
        let mut value = role_describe_fixture();
        if !advertised {
            value["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|group| group != "session_class");
            value.as_object_mut().unwrap().remove("session_class");
        }
        (FrameType::Response, json!({"result":value}))
    };
    daemon.state.lock().unwrap().describe_reply = Some(description(advertised));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (task_id, session) = ("bg_class_journal", "ses_class_journal");
        let store = seed_broca_workers(&[(task_id, session)]);
        store.set_task_substrate_run_json(task_id, Some("{}"), 1_002).unwrap();
        let plan = build_plan(&PlanSpec::default()).unwrap();
        daemon.state.lock().unwrap().send_reply = Some(json!({"state":"active","run_id":"run-initial","baseline":{"composition_digest":plan.composition_digest,"tool_names":[],"items":[]}}));
        let consumer = Arc::new(LlmRunnerConsumer::connect(&daemon.connection_file).await.unwrap().with_worker_store(store.clone()));
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(consumer, store.clone(), project_root().into(), Default::default());
        let mut payload = worker_prompt(session, "implement", false);
        payload[crate::llm_runner_consumer::SEND_PLAN_KEY] = json!({"plan":plan.value,"identity":plan.identity,"composition_digest":plan.composition_digest});
        let (outcome, _) = executor.execute_effect("initial", "prompt_session", payload, None).await.unwrap();
        assert!(matches!(outcome, DispatchOutcome::Result { .. }), "{outcome:?}");
        let original = daemon.state.lock().unwrap().sends[0].clone();
        assert_eq!(original.get("session_class"), advertised.then_some(&json!("mason")));
        let before = crate::llm_runner_consumer::parse_run_state(&store.get_task(task_id).unwrap().unwrap());
        let recorded = before.run_sends.get("run-initial").unwrap();
        assert_eq!(*recorded.request, original, "the journal must capture the actual wire request");
        // A new consumer observes a changed declaration, as after a Broca restart.
        // Auth recovery must still replay the first admission, not reproject it.
        daemon.state.lock().unwrap().describe_reply = Some(description(!advertised));
        let consumer = Arc::new(LlmRunnerConsumer::connect(&daemon.connection_file).await.unwrap().with_worker_store(store.clone()));
        let restarted = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(consumer, store.clone(), project_root().into(), Default::default());
        restarted.resend_recorded_send(session, recorded).await.unwrap();
        let sends = &daemon.state.lock().unwrap().sends;
        assert_eq!(sends.len(), 2);
        assert_eq!(serde_json::to_vec(&sends[1]).unwrap(), serde_json::to_vec(&original).unwrap());
        let after = crate::llm_runner_consumer::parse_run_state(&store.get_task(task_id).unwrap().unwrap());
        assert_eq!(after.run_sends["run-initial"], *recorded);
        assert_eq!(after.plan, before.plan);
    });
}

#[test]
fn single_use_retention_clamps_to_brocas_advertised_maximum() {
    let daemon = FakeSubcDaemon::start("single-use-retention-clamp", Vec::new());
    let mut description = role_describe_fixture();
    description["retention"]["max_seconds"] = json!(86_400);
    daemon.state.lock().unwrap().describe_reply =
        Some((FrameType::Response, json!({"result": description})));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        send_session_probe(
            &consumer,
            "sidekick-clamped-retention",
            "send-sidekick-clamped",
            "sidekick",
        )
        .await;
    });
    assert_eq!(
        daemon.state.lock().unwrap().sends[0]["retention"],
        json!(86_400)
    );
}

fn seed_broca_workers(workers: &[(&str, &str)]) -> Arc<prefrontal_core_store::AlfonsoCoreStore> {
    seed_broca_workers_with_model(workers, None)
}

fn seed_broca_workers_with_model(
    workers: &[(&str, &str)],
    model: Option<&str>,
) -> Arc<prefrontal_core_store::AlfonsoCoreStore> {
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    // The writer lease is keyed by the database parent and module ID, not by
    // the database filename. Each store therefore needs its own owned directory.
    let scratch = prefrontal_test_support::ScratchDir::new("prefrontal-broca-gate");
    let path = scratch.join("store.sqlite");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            &format!("broca-gate-test-{}", std::process::id()),
            path.to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
    for (task_id, session_id) in workers {
        let record = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: (*task_id).into(),
                    agent: Some("mason".into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    substrate: Some("broca".into()),
                    model_json: model.map(str::to_owned),
                    ..Default::default()
                },
                1_000,
            )
            .unwrap();
        store
            .set_task_session(task_id, session_id, record.row_version, 1_001)
            .unwrap();
        // These continuation fixtures model workers whose planned first send
        // has already been admitted, before a steer or answer arrives.
        store.set_task_substrate_run_json(task_id, Some(&json!({
            "plan": {"identity": "fixture", "composition_digest": "fixture", "send_id": "initial", "baseline": {"state": "loaded"}}
        }).to_string()), 1_001).unwrap();
    }
    Arc::new(store)
}

#[test]
fn seeded_worker_stores_hold_independent_writer_leases() {
    use prefrontal_core::manager::store::ManagerTaskStore;
    let first = seed_broca_workers(&[("first", "session-first")]);
    let second = seed_broca_workers(&[("second", "session-second")]);
    assert!(first.get_task("first").unwrap().is_some());
    assert!(second.get_task("second").unwrap().is_some());
    assert!(first.get_task("second").unwrap().is_none());
    assert!(second.get_task("first").unwrap().is_none());
}

#[test]
fn a_planless_mason_wake_is_refused_at_the_send_boundary() {
    use crate::effect_dispatch::EffectExecutor;
    use prefrontal_core::manager::store::ManagerTaskStore;
    let daemon = FakeSubcDaemon::start("planless-wake", Vec::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = seed_broca_workers_with_model(&[("bg_planless_wire", "ses_planless_wire")],Some(&json!({"providerID":"openai","modelID":"gpt-5"}).to_string()));
        store.set_task_substrate_run_json("bg_planless_wire", Some("{}"), 1_002).unwrap();
        let task = store.get_task("bg_planless_wire").unwrap().unwrap();
        let refusal = crate::llm_runner_consumer::mason_plan_wake_refusal(&task, Some("wi_planless")).unwrap();
        for expected in [
            "retry start fresh", "does NOT carry earlier commits",
            "refs/alfonso/reclaimed/bg_planless_wire",
            "git rev-parse --verify refs/alfonso/reclaimed/bg_planless_wire^{commit}",
            "work(action=\"run\", id=\"wi_planless\", base=\"refs/alfonso/reclaimed/bg_planless_wire\")",
            "earlier commits still need separate review/adoption",
            "If the ref does not resolve, recover the retained checkout/branch",
        ] {
            assert!(refusal.contains(expected), "{expected:?} missing: {refusal}");
        }
        let consumer = Arc::new(LlmRunnerConsumer::connect(&daemon.connection_file).await.unwrap().with_worker_store(store.clone()));
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(consumer, store.clone(), project_root().into(), Default::default());
        let native=executor.inbox_worker_request("bg_planless_wire","ses_planless_wire","native-without-plan","resume");
        assert!(matches!(native,Err(ref error) if error.contains("plan_unavailable")),"{native:?}");
        for (id, steer) in [("follow-up-wire", false), ("ask-answer-wire", true)] {
            let (outcome, _) = executor.execute_effect(id, "prompt_session", worker_prompt("ses_planless_wire", "resume", steer), None).await.unwrap();
            assert!(matches!(outcome, prefrontal_core::effects::DispatchOutcome::Terminal { error_code: Some(code), .. } if code == "plan_unavailable"));
        }
        let mut steer = worker_prompt("ses_planless_wire", "resume", true);
        steer[crate::llm_runner_consumer::SEND_PLAN_KEY] = json!({"plan": {}, "identity": "ignored", "composition_digest": "ignored"});
        let (outcome, _) = executor.execute_effect("planned-join-wire", "prompt_session", steer, None).await.unwrap();
        assert!(matches!(outcome, prefrontal_core::effects::DispatchOutcome::Terminal { error_code: Some(code), .. } if code == "plan_unavailable"), "a joining steer cannot load its attached plan");
        assert!(daemon.state.lock().unwrap().sends.is_empty(), "no planless request reaches Broca");
        store.set_task_substrate_run_json("bg_planless_wire",Some(&json!({
            "plan":{"identity":"fixture","composition_digest":"fixture","send_id":"initial","baseline":{"state":"loaded"}}
        }).to_string()),1_003).unwrap();
        let native=executor.inbox_worker_request("bg_planless_wire","ses_planless_wire","native-with-plan","resume").expect("the same connected fixture admits native request construction once a plan baseline exists");
        assert_eq!(native["send_id"],"native-with-plan");
        assert!(daemon.state.lock().unwrap().sends.is_empty(),"request construction alone never sends");
    });
}

#[test]
fn optional_tool_capability_is_read_from_broca_and_cached() {
    use crate::fetch_plan::plan::OPTIONAL_TOOLS_CAPABILITY;
    let daemon = FakeSubcDaemon::start("optional-tools-advertisement", Vec::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        for advertised in [false, true] {
            let mut capabilities = vec![json!("plans"), json!("future-feature/v1")];
            if advertised { capabilities.push(json!(OPTIONAL_TOOLS_CAPABILITY)); }
            daemon.state.lock().unwrap().describe_reply = Some((FrameType::Response, json!({"result": {
                "majors": [{"version": "llm-runner/v1", "ops": ["session.baseline"]}], "capabilities": capabilities
            }})));
            let consumer = LlmRunnerConsumer::connect(&daemon.connection_file).await.unwrap();
            assert!(consumer.plans_advertised().await);
            assert_eq!(consumer.optional_tools_advertised().await, advertised);
            let reads = daemon.state.lock().unwrap().describe_requests;
            assert_eq!(consumer.optional_tools_advertised().await, advertised);
            assert_eq!(daemon.state.lock().unwrap().describe_requests, reads, "the connection epoch caches the advertisement");
        }
    });
}

#[test]
fn broca_plan_admission_retries_unreadable_describe_until_plans_are_advertised() {
    let daemon = FakeSubcDaemon::start("plan-admission-retry", Vec::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        daemon.state.lock().unwrap().describe_script = VecDeque::from([
            (
                FrameType::Error,
                json!({"code": "target_unavailable", "message": "Broca is restarting"}),
            ),
            (
                FrameType::Error,
                json!({"code": "module_draining", "message": "Broca is draining"}),
            ),
            (
                FrameType::Error,
                serde_json::from_slice(include_bytes!(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../../test-vectors/catalog-state-v1/route-open.warming.error.json"
                )))
                .unwrap(),
            ),
            (
                FrameType::Response,
                json!({"result": {
                    "majors": [{"version": "llm-runner/v1", "ops": ["session.baseline"]}],
                    "capabilities": ["plans"]
                }}),
            ),
        ]);
        let reads_before = daemon.state.lock().unwrap().describe_requests;
        consumer
            .require_plans_admission_with_budget(Duration::from_secs(2), Duration::from_millis(1))
            .await
            .unwrap();
        assert_eq!(
            daemon.state.lock().unwrap().describe_requests - reads_before,
            4
        );
    });
}

#[test]
fn broca_plan_admission_names_a_runner_that_stays_unreadable_past_the_budget() {
    let daemon = FakeSubcDaemon::start("plan-admission-exhausted", Vec::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        daemon.state.lock().unwrap().describe_reply = Some((
            FrameType::Error,
            json!({"code": "target_unavailable", "message": "Broca is down"}),
        ));
        let reads_before = daemon.state.lock().unwrap().describe_requests;
        let error = consumer
            .require_plans_admission_with_budget(
                Duration::from_millis(40),
                Duration::from_millis(1),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), "runner_unavailable");
        assert!(matches!(
            &error,
            crate::llm_runner_consumer::PlansAdmissionError::RunnerUnavailable(_)
        ));
        let detail = format!("{error:?}");
        assert!(detail.contains("Broca is not answering"), "{detail}");
        assert!(detail.contains("retry shortly"), "{detail}");
        assert!(detail.contains("target_unavailable"), "{detail}");
        assert!(detail.contains("Broca is down"), "{detail}");
        assert!(daemon.state.lock().unwrap().describe_requests - reads_before > 1);
    });
}

#[test]
fn broca_plan_admission_refuses_a_clear_missing_plans_group_without_retrying() {
    let daemon = FakeSubcDaemon::start("plan-admission-no-plans", Vec::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        daemon.state.lock().unwrap().describe_reply = Some((
            FrameType::Response,
            json!({"result": {
                "majors": [{"version": "llm-runner/v1", "ops": ["session.baseline"]}],
                "capabilities": []
            }}),
        ));
        let reads_before = daemon.state.lock().unwrap().describe_requests;
        let error = consumer
            .require_plans_admission_with_budget(Duration::from_secs(2), Duration::from_millis(1))
            .await
            .unwrap_err();
        assert_eq!(error.code(), "plans_unadvertised");
        assert!(matches!(
            error,
            crate::llm_runner_consumer::PlansAdmissionError::NotAdvertised
        ));
        assert_eq!(
            daemon.state.lock().unwrap().describe_requests - reads_before,
            1
        );
    });
}

#[test]
fn optional_search_absent_at_admission_launches_with_only_repository_tools() {
    use crate::effect_dispatch::EffectExecutor;
    use crate::fetch_plan::plan::{
        build_plan, ComposedTool, PlanItem, PlanSpec, RunnerCapabilities, ToolItem,
    };
    use prefrontal_core::effects::DispatchOutcome;
    use prefrontal_core::manager::store::ManagerTaskStore;
    let daemon = FakeSubcDaemon::start("optional-search-admission", Vec::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = seed_broca_workers(&[("bg_optional_search", "ses_optional_search")]);
        store.set_task_substrate_run_json("bg_optional_search", Some("{}"), 1_002).unwrap();
        let plan = build_plan(&PlanSpec {
            tool_items: vec![
                ToolItem { item: PlanItem::new("repository", "worker", json!({})), tools: vec![ComposedTool::new("read", &["code.read/v1"])] },
                ToolItem { item: PlanItem::new("search", "worker", json!({})).optional(), tools: vec![ComposedTool::new("web_search", &["web.search/v1"])] },
            ],
            runner_capabilities: RunnerCapabilities { declares_optional_tools: true, ..Default::default() },
            ..PlanSpec::default()
        }).unwrap();
        let admitted = json!({"providers": [{"provider": "repository", "tools": [{"name": "read", "capabilities": ["code.read/v1"]}]}], "step_transform_items": []});
        let digest = crate::fetch_plan::plan::jcs_digest(&admitted).unwrap();
        let baseline = json!({"composition_digest": digest, "tool_names": ["read"], "items": [],
            "absent_items": [{"provider": "search", "kind": "tool", "reason": "refused", "provider_code": "catalog_refused"}]});
        daemon.state.lock().unwrap().send_reply = Some(json!({"state": "active", "run_id": "run-initial", "baseline": baseline}));
        let consumer = Arc::new(LlmRunnerConsumer::connect(&daemon.connection_file).await.unwrap().with_worker_store(store.clone()));
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(consumer, store.clone(), project_root().into(), Default::default());
        let mut payload = worker_prompt("ses_optional_search", "implement", false);
        payload[crate::llm_runner_consumer::SEND_PLAN_KEY] = json!({"plan": plan.value, "identity": plan.identity, "composition_digest": plan.composition_digest});
        let (outcome, _) = executor.execute_effect("initial", "prompt_session", payload, None).await.unwrap();
        assert!(matches!(outcome, DispatchOutcome::Result { .. }), "{outcome:?}");
        let task = store.get_task("bg_optional_search").unwrap().unwrap();
        let state = crate::llm_runner_consumer::parse_run_state(&task);
        let record = state.plan.unwrap();
        assert_eq!(record.identity, plan.identity);
        assert_eq!(record.composition_digest, digest);
        assert_ne!(record.composition_digest, plan.composition_digest);
        assert_eq!(record.baseline, Some(baseline));
        assert!(crate::llm_runner_consumer::mason_plan_wake_refusal(&task, None).is_none());
        assert_eq!(daemon.state.lock().unwrap().sends[0]["plan"], plan.value, "the sent plan stays immutable for replay");
    });
}

#[test]
fn worker_admission_rejects_an_unexplained_digest_before_recording_baseline() {
    use crate::effect_dispatch::EffectExecutor;
    use crate::fetch_plan::plan::{build_plan, PlanSpec};
    use prefrontal_core::effects::DispatchOutcome;
    use prefrontal_core::manager::store::ManagerTaskStore;
    let daemon = FakeSubcDaemon::start("bad-admission-digest", Vec::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = seed_broca_workers(&[("bg_bad_digest", "ses_bad_digest")]);
        store.set_task_substrate_run_json("bg_bad_digest", Some("{}"), 1_002).unwrap();
        let consumer = Arc::new(LlmRunnerConsumer::connect(&daemon.connection_file).await.unwrap().with_worker_store(store.clone()));
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(consumer, store.clone(), project_root().into(), Default::default());
        let plan = build_plan(&PlanSpec::default()).unwrap();
        let mut payload = worker_prompt("ses_bad_digest", "work", false);
        payload[crate::llm_runner_consumer::SEND_PLAN_KEY] = json!({"plan": plan.value, "identity": plan.identity, "composition_digest": plan.composition_digest});
        daemon.state.lock().unwrap().send_reply = Some(json!({"state": "active", "run_id": "r", "baseline": {"composition_digest": "0".repeat(64)}}));
        let (outcome, _) = executor.execute_effect("initial", "prompt_session", payload, None).await.unwrap();
        assert!(matches!(outcome, DispatchOutcome::Terminal { error_code: Some(code), .. } if code == "plan_admission_mismatch"));
        let task = store.get_task("bg_bad_digest").unwrap().unwrap();
        assert!(crate::llm_runner_consumer::mason_plan_wake_refusal(&task, None).is_some());
        let state = crate::llm_runner_consumer::parse_run_state(&task);
        let record = state.plan.unwrap();
        assert!(record.baseline.is_none());
        assert_eq!(record.composition_digest, plan.composition_digest);
    });
}

#[test]
fn broca_worker_send_waits_for_account_retry_survives_restart_and_names_cap() {
    use crate::effect_dispatch::{dispatch_one, EffectDispatchInput, EffectExecutor};
    use crate::routing_wait::{RoutingWait, MAX_ROUTING_WAIT_MS};
    use prefrontal_core::effects::{
        store::EffectStore, types::RecordIntentInput, DispatchOutcome, EpochMirror,
    };
    use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
    let clock = Arc::new(AtomicI64::new(10_000));
    let daemon = FakeSubcDaemon::start("routing-wait", Vec::new());
    // Constructed from the real Outcome::Hold envelope; use a one-second hold
    // so this transport test observes the clock without a two-minute sleep.
    let mut wire = crate::routing_wait::refusal_fixture("account_hold");
    wire["detail"]["retry_after_s"] = json!(1);
    // Broca returns `account_selection_refused` and puts the routing hold code
    // in `detail.routing_code`.
    wire["code"] = json!("account_selection_refused");
    wire["detail"]["routing_code"] = json!("account_hold");
    wire["detail"]["class"] = json!("transient");
    wire["detail"]["retry_after_secs"] = json!(1.0);
    daemon.state.lock().unwrap().send_error = Some(wire.clone());
    let scratch = prefrontal_test_support::ScratchDir::new("routing-worker-wait");
    let descriptor = prefrontal_core_store::dev_descriptor(
        "routing-worker-wait",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        let task = store.record_task(&RecordTaskInput { background_task_id: "bg_wait".into(), task_state: Some("running".into()), status_snapshot: "running".into(), substrate: Some("broca".into()), ..Default::default() }, 1000).unwrap();
        store.set_task_session("bg_wait", "ses_wait", task.row_version, 1001).unwrap();
        let consumer = Arc::new(LlmRunnerConsumer::connect(&daemon.connection_file).await.unwrap().with_worker_store(store.clone()));
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(consumer.clone(), store.clone(), project_root().into(), Default::default())
            .with_account_retry_clock_for_test(clock.clone());
        let payload = worker_prompt("ses_wait", "do the same work", false);
        let input = EffectDispatchInput { effect_id: "held-send".into(), task_id: Some("bg_wait".into()), effect_type: "prompt_session".into(), target_session: Some("ses_wait".into()), owner_provider: prefrontal_core::manager::BROCA_SUBSTRATE_OWNER.into(), transport: None, payload: payload.clone(), reconcile_deadline: None };
        let result = dispatch_one(store.as_ref(), &executor, &Mutex::new(EpochMirror::new()), &input, crate::llm_runner_consumer::now_ms()).await.unwrap();
        assert_eq!(result.outcome, DispatchOutcome::OutcomeUnknown);
        let intent = store.get_intent("held-send").unwrap().unwrap();
        let wait = RoutingWait::from_error_json(intent.error_json.as_deref()).unwrap();
        assert_eq!(intent.next_reconcile_at, Some(wait.retry_at));
        // A runner's account wait is held until an account is free, with routing's hint
        // as its first retry time.
        assert_eq!(wait.reason, "account_hold");
        assert_eq!(wait.deadline, i64::MAX);
        assert_eq!(wait.retry_at, 10_000 + 1000);
        drop(executor); drop(consumer); drop(store);
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        let intent = store.get_intent("held-send").unwrap().unwrap();
        assert_eq!(intent.next_reconcile_at, Some(wait.retry_at));
        let consumer = Arc::new(LlmRunnerConsumer::connect(&daemon.connection_file).await.unwrap().with_worker_store(store.clone()));
        let retry_clock = Arc::new(AtomicI64::new(wait.retry_at - 1));
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(consumer, store.clone(), project_root().into(), Default::default())
            .with_account_retry_clock_for_test(retry_clock.clone());
        let (before_retry, _) = executor.execute_effect("held-send", "prompt_session", payload.clone(), None).await.unwrap();
        assert_eq!(before_retry, DispatchOutcome::OutcomeUnknown, "a restarted executor still waits before the persisted retry time");
        assert_eq!(daemon.state.lock().unwrap().sends.len(), 1, "restart must not resend before retry_at");
        daemon.state.lock().unwrap().send_error = None;
        retry_clock.store(wait.retry_at, Ordering::Relaxed);
        let (outcome,_) = executor.execute_effect("held-send", "prompt_session", payload.clone(), None).await.unwrap();
        assert!(matches!(outcome, DispatchOutcome::Result { .. }));
        let sends = daemon.state.lock().unwrap().sends.clone();
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0], sends[1], "same send id, model, and frozen request; no fallback");
        store.record_intent(&RecordIntentInput { effect_id: "capped-send".into(), task_id: Some("bg_wait".into()), effect_type: "prompt_session".into(), target_session: Some("ses_wait".into()), owner_provider: prefrontal_core::manager::BROCA_SUBSTRATE_OWNER.into(), intent_epoch: 0, transport: None, payload_json: payload.to_string(), reconcile_deadline: None }, 0).unwrap();
        let capped_at = crate::llm_runner_consumer::now_ms();
        retry_clock.store(capped_at, Ordering::Relaxed);
        executor.defer_account_refusal("capped-send", "account_selection_refused", wire.get("detail"), capped_at - MAX_ROUTING_WAIT_MS, "openai").await.unwrap();
        let (outcome,_) = executor.execute_effect("capped-send", "prompt_session", payload, None).await.unwrap();
        assert!(matches!(outcome, DispatchOutcome::Terminal { error_code: Some(code), error_json: Some(detail) } if code == "account_hold" && detail.contains("routing wait cap reached")));
        assert_eq!(daemon.state.lock().unwrap().sends.len(), 2, "cap gives up without sending or rerouting");
    });
}

#[test]
fn fresh_continuation_pool_refusal_retains_worker_send_beyond_old_wait_budget() {
    use crate::effect_dispatch::{dispatch_one, EffectDispatchInput, EffectExecutor};
    use crate::routing_wait::RoutingWait;
    use prefrontal_core::effects::{store::EffectStore, DispatchOutcome, EpochMirror};
    use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
    let daemon = FakeSubcDaemon::start("continuation-pool-cap", Vec::new());
    let mut wire = crate::routing_wait::refusal_fixture("account_pool_exhausted");
    // Broca returns `account_limit_exhausted` and keeps the original pool
    // refusal code in `detail.routing_code`.
    wire["code"] = json!("account_limit_exhausted");
    wire["detail"]["routing_code"] = json!("account_pool_exhausted");
    wire["detail"]["class"] = json!("transient");
    daemon.state.lock().unwrap().send_error = Some(wire);
    let scratch = prefrontal_test_support::ScratchDir::new("continuation-pool-cap");
    let descriptor = prefrontal_core_store::dev_descriptor(
        "continuation-pool-cap",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        let task = store
            .record_task(
                &RecordTaskInput {
                    background_task_id: "bg_pool".into(),
                    agent: Some("mason".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    substrate: Some("broca".into()),
                    ..Default::default()
                },
                1000,
            )
            .unwrap();
        store
            .set_task_session("bg_pool", "ses_pool", task.row_version, 1001)
            .unwrap();
        store.set_task_substrate_run_json("bg_pool", Some(&json!({
            "plan": {"identity": "fixture", "composition_digest": "fixture", "send_id": "initial", "baseline": {"state": "loaded"}}
        }).to_string()), 1001).unwrap();
        let consumer = Arc::new(
            LlmRunnerConsumer::connect(&daemon.connection_file)
                .await
                .unwrap()
                .with_worker_store(store.clone()),
        );
        let now = crate::llm_runner_consumer::now_ms();
        let clock = Arc::new(AtomicI64::new(now));
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(
            consumer,
            store.clone(),
            project_root().into(),
            Default::default(),
        ).with_account_retry_clock_for_test(clock.clone());
        for (id, budget_ms) in [
            ("account-reprobe-distant", 120_000),
            ("account-reprobe-short", 400_000),
        ] {
            let mut payload = worker_prompt(
                "ses_pool",
                "continue completed work, never replay it",
                false,
            );
            payload["routingWaitBudget"] = json!(RoutingWait {
                reason: "account_limit_exhausted".into(),
                refused_probes: 0,
                retry_at: now,
                deadline: now + budget_ms,
                provider_gave_no_reset: false,
                reading_resets_at_ms: None,
                provider_resets_at_ms: Some(now + 7 * 24 * 60 * 60_000),
                pinned_route: None,
                review_hold: None,
            });
            let input = EffectDispatchInput {
                effect_id: id.into(),
                task_id: Some("bg_pool".into()),
                effect_type: "prompt_session".into(),
                target_session: Some("ses_pool".into()),
                owner_provider: prefrontal_core::manager::BROCA_SUBSTRATE_OWNER.into(),
                transport: None,
                payload,
                reconcile_deadline: Some(now + budget_ms),
            };
            let result = dispatch_one(
                store.as_ref(),
                &executor,
                &Mutex::new(EpochMirror::new()),
                &input,
                now,
            )
            .await
            .unwrap();
            assert_eq!(result.outcome, DispatchOutcome::OutcomeUnknown);
            let task = store.get_task("bg_pool").unwrap().unwrap();
            assert_eq!(task.task_state.as_deref(), Some("running"));
            let queue = crate::llm_runner_consumer::refused_send::read_slot_prompt(&task).expect("durable refused send");
            let retained = queue
                .refused_sends
                .iter()
                .find(|send| send.effect_id == id)
                .unwrap();
            assert_eq!(retained.session_id, "ses_pool");
            assert_eq!(
                retained.recorded.request["prompt"],
                "continue completed work, never replay it"
            );
            assert_eq!(retained.refusal["code"], "account_limit_exhausted");
            assert_eq!(retained.refusal["detail"]["routing_code"], "account_pool_exhausted");
            assert_eq!(retained.retry_at, now + 300_000);
            let wait =
                crate::routing_wait::mason_run_wait(&retained.refusal, None, retained.first_refused_at)
                    .unwrap();
            assert_eq!(
                wait.deadline,
                i64::MAX,
                "Mason account outages no longer expire an execution"
            );
            assert_eq!(wait.retry_at, retained.retry_at);
            let hold: (String, i64) = rusqlite::Connection::open(scratch.path().join("store.db"))
                .unwrap().query_row(
                    "SELECT hold_reason,hold_recheck_at FROM effect_intent WHERE effect_id=?1",
                    [id], |r| Ok((r.get(0)?, r.get(1)?)),
                ).unwrap();
            assert_eq!(hold, ("account_wait".into(), retained.retry_at));
            assert_eq!(store.count_unsettled_intents().unwrap().outcome_unknown, 0);
            assert!(store.list_unsettled_critical_intents().unwrap().is_empty());
        }
        assert_eq!(
            daemon.state.lock().unwrap().sends.len(),
            2,
            "each new admission tried once, with no cap sleep"
        );
        drop(executor);
        drop(store);
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        let task = store.get_task("bg_pool").unwrap().unwrap();
        let retained = crate::llm_runner_consumer::refused_send::read_slot_prompt(&task)
            .unwrap()
            .refused_sends;
        assert_eq!(
            retained.len(),
            2,
            "both wait budgets retain their frozen sends across restart"
        );
        assert!(retained.iter().all(|send| send.session_id == "ses_pool"));
        let intent = store.get_intent("account-reprobe-short").unwrap().unwrap();
        let consumer = Arc::new(
            LlmRunnerConsumer::connect(&daemon.connection_file)
                .await
                .unwrap()
                .with_worker_store(store.clone()),
        );
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(
            consumer,
            store.clone(),
            project_root().into(),
            Default::default(),
        ).with_account_retry_clock_for_test(clock.clone());
        executor
            .execute_effect(
                &intent.effect_id,
                "prompt_session",
                serde_json::from_str(&intent.payload_json).unwrap(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            daemon.state.lock().unwrap().sends.len(),
            2,
            "reopen cannot dispatch before routing's retry time"
        );
        assert_eq!(
            store
                .get_intent(&intent.effect_id)
                .unwrap()
                .unwrap()
                .next_reconcile_at,
            intent.next_reconcile_at
        );
        clock.store(now + 120_001, Ordering::Relaxed);
        let distant = store.get_intent("account-reprobe-distant").unwrap().unwrap();
        let payload: Value = serde_json::from_str(&distant.payload_json).unwrap();
        let (outcome, _) = executor.execute_effect(&distant.effect_id, "prompt_session", payload.clone(), None).await.unwrap();
        assert_eq!(outcome, DispatchOutcome::OutcomeUnknown, "the old wait cap must not expire a Mason execution");
        assert_eq!(daemon.state.lock().unwrap().sends.len(), 2);
        daemon.state.lock().unwrap().send_error = None;
        clock.store(now + 300_000, Ordering::Relaxed);
        let (outcome, _) = executor.execute_effect(&distant.effect_id, "prompt_session", payload, None).await.unwrap();
        assert!(matches!(outcome, DispatchOutcome::Result { .. }), "{outcome:?}");
        let sends = daemon.state.lock().unwrap().sends.clone();
        assert_eq!(sends.len(), 3);
        assert_eq!(sends[0], sends[2], "account availability resumes the exact frozen send after the old cap");
        let (hold, dispatched_at): (Option<String>, Option<i64>) = rusqlite::Connection::open(scratch.path().join("store.db"))
            .unwrap().query_row(
                "SELECT hold_reason,reprobe_dispatched_at FROM effect_intent WHERE effect_id=?1",
                [&distant.effect_id], |r| Ok((r.get(0)?, r.get(1)?)),
            ).unwrap();
        assert!(hold.is_none(), "the resumed send no longer inherits the account hold");
        assert_eq!(dispatched_at, Some(now + 300_000));
    });
}

#[test]
fn steering_and_classification_reuse_the_consumer_role_description_cache() {
    use crate::effect_dispatch::EffectExecutor;
    use prefrontal_core::effects::DispatchOutcome;
    use prefrontal_core::manager::store::ManagerTaskStore;

    let daemon = FakeSubcDaemon::start("shared-role-description", Vec::new());
    daemon.set_send_reply(json!({"state":"active","run_id":"run-running"}));
    let describe_requests = || daemon.state.lock().unwrap().describe_requests;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = seed_broca_workers(&[("bg_gate_a", "ses_gate_a"), ("bg_gate_b", "ses_gate_b")]);
        for task_id in ["bg_gate_a", "bg_gate_b"] {
            let task = store.get_task(task_id).unwrap().unwrap();
            let mut state: crate::llm_runner_consumer::LlmRunnerRunState =
                serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
            state.active_run_id = Some("run-running".into());
            state.latest_run_id = Some("run-running".into());
            store
                .set_task_substrate_run_json(
                    task_id,
                    Some(&serde_json::to_string(&state).unwrap()),
                    1_002,
                )
                .unwrap();
        }
        let mut consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap()
            .with_worker_store(Arc::clone(&store));
        // Reset only the steer-specific result. The shared role-description cache remains warm,
        // so a capability-specific refresh cannot issue a second probe.
        consumer.send_delivery_gate =
            crate::llm_runner_consumer::send_delivery::SendDeliveryGateCell::default();
        assert_eq!(
            describe_requests(),
            1,
            "connect warms the shared role description"
        );
        let consumer = Arc::new(consumer);
        let executor = Arc::new(crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(
            consumer,
            store,
            project_root().to_path_buf(),
            Default::default(),
        ));
        let steer = |effect_id: &'static str, session: &'static str| {
            let executor = Arc::clone(&executor);
            tokio::spawn(async move {
                executor
                    .execute_effect(
                        effect_id,
                        "prompt_session",
                        worker_prompt(session, "look at this first", true),
                        None,
                    )
                    .await
            })
        };
        let steer_a = steer("steer-a", "ses_gate_a");
        let steer_b = steer("steer-b", "ses_gate_b");

        // Queued sends and steers both reuse the warm description; neither probes again.
        for (effect_id, session) in [("queued-b", "ses_gate_b"), ("queued-a", "ses_gate_a")] {
            let (outcome, _) = tokio::time::timeout(
                Duration::from_secs(1),
                executor.execute_effect(
                    effect_id,
                    "prompt_session",
                    worker_prompt(session, "continue", false),
                    None,
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("{effect_id} waited on the discovery read"))
            .unwrap();
            assert!(
                matches!(outcome, DispatchOutcome::Result { .. }),
                "{outcome:?}"
            );
        }
        assert_eq!(
            describe_requests(),
            1,
            "both steers reuse the shared reading"
        );

        for handle in [steer_a, steer_b] {
            let (outcome, _) = handle.await.unwrap().unwrap();
            // Discovery admits both steers; their model delivery stays pending until the
            // originating run's terminal status accounts for them.
            assert!(
                matches!(outcome, DispatchOutcome::WaitingOnRun { .. }),
                "{outcome:?}"
            );
        }
    });
    assert_eq!(
        describe_requests(),
        1,
        "the waiting steer reused the one reading"
    );
    let sends = daemon.state.lock().unwrap().sends.clone();
    let delivery = |send_id: &str| {
        sends
            .iter()
            .find(|send| send["send_id"] == send_id)
            .unwrap_or_else(|| panic!("{send_id} was not sent: {sends:?}"))
            .get("delivery")
            .cloned()
    };
    assert_eq!(delivery("steer-a"), Some(json!("steer")));
    assert_eq!(delivery("steer-b"), Some(json!("steer")));
    assert_eq!(delivery("queued-a"), None);
    assert_eq!(delivery("queued-b"), None);
}

#[test]
fn a_parent_answer_falls_back_to_queue_when_role_describe_is_unknown() {
    use crate::effect_dispatch::{dispatch_one, EffectDispatchInput};
    use prefrontal_core::ask::{store::AskStore, RecordAskInput};
    use prefrontal_core::effects::{store::EffectStore, types::EffectStatus, EpochMirror};

    let daemon = FakeSubcDaemon::start("unknown-describe-answer", Vec::new());
    daemon.state.lock().unwrap().describe_reply = Some((
        FrameType::Error,
        json!({"code": "unknown_method", "message": "unknown method 'role.describe'"}),
    ));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = seed_broca_workers(&[("bg_legacy", "bg_legacy")]);
        // An unheld ask (expired call or core restart) still needs message
        // delivery, even if the engine has no optional steering discovery.
        store
            .record(
                &serde_json::from_value::<RecordAskInput>(json!({
                    "requestID": "ask_legacy", "recipientKind": "parent_session",
                    "askerSessionID": "bg_legacy", "taskID": "bg_legacy",
                    "parentSessionID": "ses_parent", "ownerInstanceID": "substrate:broca",
                    "question": "Which route?", "blocking": true
                }))
                .unwrap(),
            )
            .unwrap();
        store
            .persist_answer("ask_legacy", "Use the pinned route.", 1_100)
            .unwrap();
        let consumer = Arc::new(
            LlmRunnerConsumer::connect(&daemon.connection_file)
                .await
                .unwrap()
                .with_worker_store(store.clone()),
        );
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(
            consumer,
            store.clone(),
            project_root().to_path_buf(),
            Default::default(),
        );
        let input = EffectDispatchInput {
            effect_id: "ask-answer-ask_legacy".into(),
            task_id: Some("bg_legacy".into()),
            effect_type: "prompt_session".into(),
            target_session: Some("bg_legacy".into()),
            owner_provider: "substrate:broca".into(),
            transport: Some("in_process".into()),
            payload: worker_prompt(
                "bg_legacy",
                "Answer to ask_legacy: Use the pinned route.",
                true,
            ),
            reconcile_deadline: Some(10_000),
        };
        let mirror = Mutex::new(EpochMirror::new());
        for now in [1_200, 1_300] {
            let result = tokio::time::timeout(
                Duration::from_secs(1),
                dispatch_one(store.as_ref(), &executor, &mirror, &input, now),
            )
            .await
            .expect("unknown role.describe must not strand the answer")
            .unwrap();
            assert!(
                result.settle_applied && !result.executor_errored,
                "{result:?}"
            );
        }
        assert_eq!(
            store.get_intent(&input.effect_id).unwrap().unwrap().status,
            EffectStatus::Completed
        );
        assert!(store
            .get("ask_legacy")
            .unwrap()
            .unwrap()
            .consumed_at
            .is_some());
    });
    let state = daemon.state.lock().unwrap();
    assert!(
        state.describe_requests > 0,
        "the missing method must be exercised"
    );
    assert_eq!(state.sends.len(), 1, "the answer must be sent exactly once");
    assert_eq!(state.sends[0]["send_id"], "ask-answer-ask_legacy");
    assert_eq!(
        state.sends[0]["prompt"],
        "Answer to ask_legacy: Use the pinned route."
    );
    assert!(
        state.sends[0].get("delivery").is_none(),
        "an older engine must receive an ordinary queued send"
    );
    assert!(state.sends[0]
        .get(crate::llm_runner_consumer::send_delivery::SEND_DELIVERY_REQUEST_KEY)
        .is_none());
}

#[test]
fn a_queued_broca_parent_answer_is_unconsumed_until_recovery_sees_the_user_message() {
    use crate::effect_dispatch::{dispatch_one, EffectDispatchInput, EffectExecutor};
    use prefrontal_core::ask::{store::AskStore, RecordAskInput};
    use prefrontal_core::effects::{
        decide_reconcile, store::EffectStore, types::EffectStatus, EpochMirror, ReconcileBackoff,
    };
    use prefrontal_core::manager::store::ManagerTaskStore;
    let daemon = FakeSubcDaemon::start("queued-answer", Vec::new());
    daemon.state.lock().unwrap().send_reply =
        Some(json!({"state":"pending","submission_id":"sub-answer"}));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = seed_broca_workers(&[("bg_parked", "bg_parked")]);
        store
            .record(&serde_json::from_value::<RecordAskInput>(json!({
                "requestID":"ask_parked", "recipientKind":"parent_session",
                "askerSessionID":"bg_parked", "taskID":"bg_parked",
                "parentSessionID":"ses_parent", "ownerInstanceID":"substrate:broca",
                "question":"Which durable store?", "blocking":true
            })).unwrap())
            .unwrap();
        store
            .persist_answer("ask_parked", "Use the sidecar", 1_100)
            .unwrap();
        let consumer = Arc::new(
            LlmRunnerConsumer::connect(&daemon.connection_file)
                .await
                .unwrap()
                .with_worker_store(store.clone()),
        );
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(
            consumer,
            store.clone(),
            project_root().to_path_buf(),
            Default::default(),
        );
        let input = EffectDispatchInput {
            effect_id: "ask-answer-ask_parked".into(),
            task_id: Some("bg_parked".into()),
            effect_type: "prompt_session".into(),
            target_session: Some("bg_parked".into()),
            owner_provider: "substrate:broca".into(),
            transport: Some("in_process".into()),
            payload: worker_prompt("bg_parked", "Answer to ask_parked: Use the sidecar", true),
            reconcile_deadline: Some(10_000),
        };
        let mirror = Mutex::new(EpochMirror::new());
        let result = dispatch_one(store.as_ref(), &executor, &mirror, &input, 1_200)
            .await
            .unwrap();
        assert!(
            !result.settle_applied,
            "a Pending acknowledgment is not a delivery: {result:?}"
        );
        let intent = store.get_intent(&input.effect_id).unwrap().unwrap();
        assert_eq!(intent.status, EffectStatus::SentPending);
        let journal = store.get_task("bg_parked").unwrap().unwrap().substrate_run_json.unwrap();
        assert_eq!(serde_json::from_str::<Value>(&journal).unwrap()["pending_answer_ids"], json!(["ask-answer-ask_parked"]));
        let ask = store.get("ask_parked").unwrap().unwrap();
        assert!(ask.answered_at.is_some() && ask.consumed_at.is_none());
        assert!(store
            .ask_wire_projection(&ask)
            .unwrap()
            .get("resolution")
            .is_none());

        // Restart the executor with only the durable journal. Empty transcript:
        // retry the SAME bytes and send id, retaining a pending intent.
        let consumer = Arc::new(
            LlmRunnerConsumer::connect(&daemon.connection_file)
                .await
                .unwrap()
                .with_worker_store(store.clone()),
        );
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(
            consumer,
            store.clone(),
            project_root().to_path_buf(),
            Default::default(),
        );
        let (outcome, _) = executor
            .execute_effect(
                &input.effect_id,
                "prompt_session",
                input.payload.clone(),
                None,
            )
            .await
            .unwrap();
        assert!(crate::effect_dispatch::answer_delivery_pending(&outcome));
        assert!(matches!(crate::redrive_probe::map_redrive_outcome(outcome), prefrontal_core::effects::ReconcileProbe::Unresolved), "a pending redrive must stay on the recovery schedule");
        let sends = daemon.state.lock().unwrap().sends.clone();
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0], sends[1], "recovery must not mint a new answer");
        // A permanently unconfirmed answer has a named, visible failure, not a
        // delivered stamp. The real bounded recovery policy owns that transition.
        let exhausted = decide_reconcile(
            &intent,
            &prefrontal_core::effects::ReconcileProbe::Unresolved,
            10_001,
            &ReconcileBackoff::default(),
        );
        assert!(matches!(
            exhausted,
            prefrontal_core::effects::ReconcileAction::Terminalize { .. }
        ));

        // The worker's next transcript page contains the exact USER answer.
        // An assistant repeating the text is not delivery evidence.
        let text = input.payload["parts"][0]["text"].clone();
        daemon.state.lock().unwrap().transcript = vec![json!({"ordinal":1,"mid":"m1","message":{"role":"assistant","content":[{"type":"text","text":text}]},"created_at_ms":1_300})];
        let (outcome, _) = executor
            .execute_effect(
                &input.effect_id,
                "prompt_session",
                input.payload.clone(),
                None,
            )
            .await
            .unwrap();
        assert!(crate::effect_dispatch::answer_delivery_pending(&outcome));
        daemon.state.lock().unwrap().transcript.push(json!({"ordinal":2,"mid":"m2","message":{"role":"user","content":[{"type":"text","text":text}]},"created_at_ms":1_400}));
        let (outcome, _) = executor
            .execute_effect(
                &input.effect_id,
                "prompt_session",
                input.payload.clone(),
                None,
            )
            .await
            .unwrap();
        assert!(!crate::effect_dispatch::answer_delivery_pending(&outcome));
        let probe = crate::redrive_probe::map_redrive_outcome(outcome);
        crate::reconcile_driver::apply_action(
            store.as_ref(),
            &intent,
            decide_reconcile(&intent, &probe, 1_400, &ReconcileBackoff::default()),
            1_400,
        )
        .unwrap();
        assert_eq!(
            daemon.state.lock().unwrap().sends.len(),
            3,
            "transcript confirmation does not send again"
        );
        // The actual answer sweep repairs the crash window after effect settlement
        // but before marking the ask consumed and delivered.
        let rt = crate::manager_runtime::ManagerRuntime::new_for_tests(
            store.clone(),
            daemon.connection_file.clone(),
            daemon._dir.join("store.db"),
            daemon._dir.path().to_path_buf(),
        );
        rt.work.deliver_answered_llm_runner_parent_asks(&rt.work_context(), 1_401).await;
        let ask = store.get("ask_parked").unwrap().unwrap();
        assert!(ask.consumed_at.is_some());
        assert_eq!(
            store.ask_wire_projection(&ask).unwrap()["resolution"],
            "answered_delivered"
        );
    });
}

use prefrontal_base::test_support::steer_frame_claude_code;

#[test]
fn steer_frame_claude_code_queued_answer_recovery_matches_person_words() {
    use crate::effect_dispatch::{answer_delivery_pending, EffectExecutor};
    use prefrontal_core::effects::DispatchOutcome;

    let daemon =
        FakeSubcDaemon::start("steer-frame-answer", Vec::new()).with_unavailable_run_reads();
    daemon.state.lock().unwrap().send_reply =
        Some(json!({"state":"pending","submission_id":"steer-frame-answer-submission"}));
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let session = "bg_steer_frame_answer";
            let store = seed_broca_workers(&[(session, session)]);
            let consumer = Arc::new(
                LlmRunnerConsumer::connect(&daemon.connection_file)
                    .await
                    .unwrap()
                    .with_worker_store(store.clone()),
            );
            let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(
                consumer,
                store,
                project_root().to_path_buf(),
                Default::default(),
            );
            for sample in steer_frame_claude_code::steer_frames() {
                let effect_id = format!("ask-answer-steer-{}", sample.number);
                let payload = worker_prompt(session, &sample.words, true);
                let execute =
                    || executor.execute_effect(&effect_id, "prompt_session", payload.clone(), None);
                daemon.state.lock().unwrap().transcript.clear();
                let (outcome, _) = execute().await.unwrap();
                assert!(
                    answer_delivery_pending(&outcome),
                    "steer-{}: {outcome:?}",
                    sample.number
                );

                daemon.state.lock().unwrap().transcript = vec![sample.without_host_frame()];
                let (outcome, _) = execute().await.unwrap();
                assert!(
                    answer_delivery_pending(&outcome),
                    "steer-{}: {outcome:?}",
                    sample.number
                );

                daemon.state.lock().unwrap().transcript = vec![sample.entry];
                let (outcome, _) = execute().await.unwrap();
                let DispatchOutcome::Result { result_json } = outcome else {
                    panic!("steer-{}: {outcome:?}", sample.number);
                };
                assert_eq!(
                    serde_json::from_str::<Value>(&result_json).unwrap()["confirmation"],
                    "transcript"
                );
            }
        });
}

#[test]
fn a_pool_worker_waits_for_runner_description_and_requires_runner_owned_keys() {
    use crate::effect_dispatch::EffectExecutor;
    use crate::llm_runner_consumer::{parse_run_state, runner_owned_run};
    use prefrontal_core::effects::DispatchOutcome;
    use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};

    for supports_apikey in [true, false] {
        let daemon = FakeSubcDaemon::start("pool-admission", Vec::new());
        let mut description = role_describe_fixture();
        let groups = description["capabilities"].as_array_mut().unwrap();
        groups.retain(|group| !matches!(group.as_str(), Some("routed_accounts" | "account_route")));
        groups.extend([json!("routed_accounts"), json!("account_route")]);
        description["routed_accounts"] = if supports_apikey {
            json!(["apikey"])
        } else {
            json!(["oauth"])
        };
        daemon.set_describe_result(description.clone());
        daemon.set_pool_declaration(Some(json!({"follows_account_choice":true})));
        daemon.set_send_reply(json!({"state":"active","run_id":"run-pool"}));
        let scratch = prefrontal_test_support::ScratchDir::new("pool-admission");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "pool-admission",
            scratch.path().join("store.db").to_string_lossy(),
        );
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
            let model = json!({"providerID":"anthropic-platform","modelID":"claude-opus-4-1",
                "runner":{"provider":"anthropic","model":"claude-opus-4-1","pool":"anthropic-platform",
                          "auth":{"method":"apikey"}}});
            let task = store.record_task(&RecordTaskInput {
                background_task_id: "bg_pool".into(),
                task_state: Some("running".into()), status_snapshot: "running".into(),
                substrate: Some("broca".into()), model_json: Some(model.to_string()),
                routing_json: Some(json!({"decisionID":"pool-decision","decisionSurface":"v1"}).to_string()),
                ..Default::default()
            }, 1_000).unwrap();
            store.set_task_session("bg_pool", "ses_pool", task.row_version, 1_001).unwrap();
            let consumer = Arc::new(LlmRunnerConsumer::connect(&daemon.connection_file).await.unwrap()
                .with_worker_store(store.clone()));
            let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(
                consumer.clone(), store.clone(), project_root().into(), Default::default(),
            );
            let run_state = || parse_run_state(&store.get_task("bg_pool").unwrap().unwrap());
            let send = || executor.execute_effect("pool-send", "prompt_session", worker_prompt("ses_pool", "work", false), None);

            if supports_apikey {
                // Cache discovery so the outage happens on the fresh ownership read,
                // not on the general send preflight shared with non-pool workers.
                consumer.role_description_result(consumer.connection_epoch()).await.unwrap();
                daemon.state.lock().unwrap().describe_reply = Some((FrameType::Error,
                    json!({"code":"target_unavailable","message":"runner restarting"})));
                let (outcome, _) = send().await.unwrap();
                assert!(matches!(outcome, DispatchOutcome::Deferred { .. }), "{outcome:?}");
                assert!(daemon.state.lock().unwrap().sends.is_empty());
                let state = run_state();
                assert!(!state.account_ownership.contains_key("pool-send"));
                assert!(state.last_send_refusal.is_none());
                daemon.set_describe_result(description);

                let (outcome, _) = send().await.unwrap();
                assert!(matches!(outcome, DispatchOutcome::Result { .. }), "{outcome:?}");
                let sends = daemon.state.lock().unwrap().sends.clone();
                assert_eq!(sends.len(), 1);
                assert_eq!(sends[0]["send_id"], "pool-send");
                assert_eq!(sends[0]["auth"], json!({"method":"apikey"}));
                assert_eq!(sends[0]["account_route"], json!({"provider":"anthropic-platform","model":"claude-opus-4-1"}));
                assert_eq!(sends[0]["model"]["provider"], "anthropic");
                assert_eq!(sends[0]["cache"]["ttl"], "5m");
                assert_eq!(sends[0]["cache"]["role"], "primary");
                assert!(runner_owned_run(&run_state(), Some("run-pool")));
            } else {
                let (outcome, _) = send().await.unwrap();
                assert!(matches!(outcome, DispatchOutcome::Terminal { error_code: Some(ref code), .. }
                    if code == "runner_does_not_route_apikey"), "{outcome:?}");
                assert!(daemon.state.lock().unwrap().sends.is_empty());
                assert!(run_state().last_send_refusal.is_some());
            }
        });
    }
}

#[test]
fn a_stored_run_with_an_old_pool_lease_still_decodes() {
    let stored = json!({
        "active_run_id":"run-paid",
        "pool_lease":{"provider":"anthropic-platform","session":"bg_paid","lease_id":"old-lease",
                      "credential_id":"apikey:anthropic:fixture"},
    });
    let state: crate::llm_runner_consumer::LlmRunnerRunState =
        serde_json::from_value(stored).unwrap();
    assert_eq!(state.active_run_id.as_deref(), Some("run-paid"));
    assert!(serde_json::to_value(state)
        .unwrap()
        .get("pool_lease")
        .is_none());
}

/// Stands in for the scope sync loop: it only publishes what the daemon holds.
pub(crate) struct SyncedScopeOwner {
    view: watch::Sender<crate::scope_owner::SyncedView>,
    coordinator: Arc<crate::scope_owner::PublicationCoordinator>,
}

impl SyncedScopeOwner {
    pub(crate) fn new(view: crate::scope_owner::SyncedView) -> Self {
        Self {
            view: watch::channel(view).0,
            coordinator: Default::default(),
        }
    }
}

impl crate::scope_owner::upgrade_readiness::ReadinessOwner for SyncedScopeOwner {}

#[subc_client_rs::async_trait]
impl crate::scope_owner::RunScopeOwner for SyncedScopeOwner {
    fn synced_view(&self) -> watch::Receiver<crate::scope_owner::SyncedView> {
        self.view.subscribe()
    }
    fn scope_apply_supported(&self) -> bool {
        false
    }
    fn coordinator(&self) -> Arc<crate::scope_owner::PublicationCoordinator> {
        self.coordinator.clone()
    }
    fn next_generation(&self, _: i64) -> u64 {
        1
    }
    async fn apply_run_scope(
        &self,
        _: u64,
        _: crate::scope_owner::RunScopeChange,
    ) -> Result<crate::scope_owner::AcceptedApply, subc_client_rs::ScopeCallError> {
        Err(subc_client_rs::ScopeCallError::Refused {
            code: "unsupported".into(),
            message: "this test owner applies nothing".into(),
            detail: None,
        })
    }
}

/// Right after core starts, no scope sync runs yet, so a scoped worker's send cannot go out.
/// That refusal is passing: the send is retired as not sent (nothing reached Broca) and the
/// same effect id goes out once the scope is synced. Settled terminal instead, every later
/// dispatch under the id replays the refusal: an interrupt resume never reaches the worker,
/// and a background sidekick answer is lost.
#[test]
fn scoped_sends_refused_during_boot_retry_under_the_same_id_once_scope_sync_runs() {
    use crate::effect_dispatch::{dispatch_one, EffectDispatchInput};
    use prefrontal_core::effects::{
        store::EffectStore, types::EffectStatus, DispatchOutcome, EpochMirror,
    };
    use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
    use prefrontal_core_store::task_run_heartbeat::run_write_parses_on_this_thread;
    let daemon = FakeSubcDaemon::start("scope-boot-window", Vec::new());
    let scratch = prefrontal_test_support::ScratchDir::new("scope-boot-window");
    let descriptor = prefrontal_core_store::dev_descriptor(
        "scope-boot-window",
        scratch.path().join("store.db").to_string_lossy(),
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        let task = store
            .record_task(&RecordTaskInput {
                background_task_id: "bg_boot".into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                substrate: Some("broca".into()),
                ..Default::default()
            }, 1000)
            .unwrap();
        store.set_task_session("bg_boot", "ses_boot", task.row_version, 1001).unwrap();
        // Recording the task registered its worker scope.
        let scope = store.session_scope_for_task("bg_boot").unwrap().expect("the worker's scope");
        store
            .set_task_substrate_run_json(
                "bg_boot",
                Some(&json!({"scoped_sends": true, "latest_run_id": "run-interrupted"}).to_string()),
                1002,
            )
            .unwrap();
        let consumer = Arc::new(
            LlmRunnerConsumer::connect(&daemon.connection_file)
                .await
                .unwrap()
                .with_worker_store(store.clone())
                .with_test_launch_nonce(),
        );
        let executor = crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(consumer, store.clone(), project_root().into(), Default::default());
        let mirror = Mutex::new(EpochMirror::new());
        let sends = [
            ("broca-interrupt-resume-bg_boot-run-interrupted", "Broca interrupted your previous run"),
            ("owner-prompt-worker-boot", "The owner asks you to continue"),
        ];
        let dispatch = |effect_id: &'static str, text: &'static str| {
            let store = store.clone();
            let executor = &executor;
            let mirror = &mirror;
            async move {
                let input = EffectDispatchInput {
                    effect_id: effect_id.into(),
                    task_id: Some("bg_boot".into()),
                    effect_type: "prompt_session".into(),
                    target_session: Some("ses_boot".into()),
                    owner_provider: prefrontal_core::manager::BROCA_SUBSTRATE_OWNER.into(),
                    transport: Some("in_process".into()),
                    payload: worker_prompt("ses_boot", text, false),
                    reconcile_deadline: None,
                };
                dispatch_one(store.as_ref(), executor, mirror, &input, crate::llm_runner_consumer::now_ms()).await.unwrap().outcome
            }
        };

        // Booting: no scope sync runs in this process yet.
        for (effect_id, text) in sends {
            let writes = run_write_parses_on_this_thread();
            for _ in 0..3 {
                assert_eq!(dispatch(effect_id, text).await, DispatchOutcome::NotSent, "{effect_id}");
                let intent = store.get_intent(effect_id).unwrap().unwrap();
                assert!(matches!(intent.status, EffectStatus::NotSent | EffectStatus::Superseded),
                    "{effect_id} must be retired for a clean re-dispatch, not settled terminal: {:?}", intent.status);
            }
            assert_eq!(run_write_parses_on_this_thread() - writes, 1, "one run write per distinct refusal");
        }
        assert!(daemon.state.lock().unwrap().sends.is_empty(), "nothing goes out unscoped");

        // An eager retry re-arms the intent, but must not reset its scope-wait clock.
        let expired_id = "owner-prompt-scope-wait-expired";
        let expired_text = "Try another turn";
        assert_eq!(dispatch(expired_id, expired_text).await, DispatchOutcome::NotSent);
        let task = store.get_task("bg_boot").unwrap().unwrap();
        let mut run: Value = serde_json::from_str(task.substrate_run_json.as_deref().unwrap()).unwrap();
        run["last_send_refusal"]["at"] = json!(crate::llm_runner_consumer::now_ms()
            - crate::task_lifecycle::work_launch_items::INITIAL_PROMPT_RECONCILE_DEADLINE_MS);
        store.set_task_substrate_run_json("bg_boot", Some(&run.to_string()), crate::llm_runner_consumer::now_ms()).unwrap();
        let writes = run_write_parses_on_this_thread();
        assert!(matches!(dispatch(expired_id, expired_text).await,
            DispatchOutcome::Terminal { error_code: Some(code), .. } if code == crate::scope_owner::SEND_SCOPE_NOT_SYNCED));
        let expired = store.get_intent(expired_id).unwrap().unwrap();
        assert_eq!(expired.status, EffectStatus::Terminal);
        assert_eq!(expired.error_code.as_deref(), Some(crate::scope_owner::SEND_SCOPE_NOT_SYNCED));
        assert_eq!(run_write_parses_on_this_thread(), writes);

        // The sync loop starts and the daemon holds the worker's scope.
        let mut view = crate::scope_owner::SyncedView::default();
        view.scopes.insert(scope.scope_ref.clone(), scope.scope_epoch);
        let owner: Arc<dyn crate::scope_owner::RunScopeOwner> = Arc::new(SyncedScopeOwner {
            view: watch::channel(view).0,
            coordinator: Default::default(),
        });
        crate::scope_owner::set_current_scope_owner(owner.clone());
        for (effect_id, text) in sends {
            let outcome = dispatch(effect_id, text).await;
            assert!(matches!(outcome, DispatchOutcome::Result { .. }), "{effect_id}: {outcome:?}");
        }
        crate::scope_owner::clear_current_scope_owner(&owner);
        let sent = daemon.state.lock().unwrap().sends.clone();
        let ids: Vec<_> = sent.iter().map(|send| send["send_id"].as_str().unwrap_or_default().to_string()).collect();
        assert_eq!(ids, sends.map(|(id, _)| id.to_string()), "each send goes out once, under its own id");
        for (send, (_, text)) in sent.iter().zip(sends) {
            assert!(send.to_string().contains(text), "{send}");
        }
    });
}

#[test]
fn finalized_worker_prompt_closes_without_runner_io_or_run_writes_across_passes() {
    use crate::clock::now_ms;
    use prefrontal_core::effects::{
        store::EffectStore,
        types::{EffectStatus, RecordIntentInput},
    };
    use prefrontal_core::manager::{
        store::{FinalizeDisposition, ManagerTaskStore},
        task_record::RecordTaskInput,
        BROCA_SUBSTRATE_OWNER,
    };
    use prefrontal_core_store::task_run_heartbeat::run_write_parses_on_this_thread;

    let daemon = FakeSubcDaemon::start("scope-finalized", Vec::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let rt = crate::manager_runtime::tests::runtime();
        let (task_id, session, effect_id) =
            ("bg_scope_finalized", "ses_scope_finalized", "late-prompt");
        let task = rt
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    task_state: Some("completed".into()),
                    status_snapshot: "completed".into(),
                    substrate: Some("broca".into()),
                    owner_provider_id: Some(BROCA_SUBSTRATE_OWNER.into()),
                    ..Default::default()
                },
                now_ms(),
            )
            .unwrap();
        rt.store
            .set_task_session(task_id, session, task.row_version, now_ms())
            .unwrap();
        rt.store
            .set_task_substrate_run_json(task_id, Some(r#"{"scoped_sends":true}"#), now_ms())
            .unwrap();
        rt.store
            .mark_finalized_if_terminal(task_id, FinalizeDisposition::Accept, now_ms())
            .unwrap();
        let before = rt.store.get_task(task_id).unwrap().unwrap();
        assert!(before.finalized_at.is_some());
        assert!(rt
            .store
            .session_scope_for_task(task_id)
            .unwrap()
            .is_none_or(|scope| scope.removed_at.is_some()));
        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap()
            .with_worker_store(rt.store.clone())
            .with_test_launch_nonce();
        rt.work.set_llm_runner_consumer_for_test(Arc::new(consumer));

        // A caller that decided to send before finalization can record the intent after
        // it. The terminal sweep's grace leaves this fresh row for ordinary reconcile.
        rt.store
            .record_intent(
                &RecordIntentInput {
                    effect_id: effect_id.into(),
                    task_id: Some(task_id.into()),
                    effect_type: "prompt_session".into(),
                    target_session: Some(session.into()),
                    owner_provider: BROCA_SUBSTRATE_OWNER.into(),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    payload_json: worker_prompt(session, "A late prompt", false).to_string(),
                    reconcile_deadline: None,
                },
                now_ms(),
            )
            .unwrap();
        rt.store.reschedule_reconcile(effect_id, now_ms()).unwrap();
        let writes = run_write_parses_on_this_thread();
        let describes = daemon.state.lock().unwrap().describe_requests;
        for pass in 0..3 {
            assert_eq!(rt.run_reconcile_tick().await, if pass == 0 { 1 } else { 0 });
            let intent = rt.store.get_intent(effect_id).unwrap().unwrap();
            assert_eq!(intent.status, EffectStatus::Terminal);
            assert_eq!(
                intent.error_code.as_deref(),
                Some("obsolete_worker_message")
            );
            rt.work
                .eager_dispatch_intent(rt.work_context().ports, effect_id, BROCA_SUBSTRATE_OWNER)
                .await;
        }
        assert!(rt.work.prompt_dispatches.lock().unwrap().is_empty());
        let after = rt.store.get_task(task_id).unwrap().unwrap();
        assert_eq!(after.substrate_run_json, before.substrate_run_json);
        assert_eq!(run_write_parses_on_this_thread(), writes);
        let daemon_state = daemon.state.lock().unwrap();
        assert_eq!(daemon_state.describe_requests, describes);
        assert!(daemon_state.sends.is_empty());
    });
}

/// A scoped `session.send` keeps its plan's tools for the scope owner's
/// rich-UI carrier only once the runner accepted it. A send that never left
/// core (here: the daemon refuses to open the route) records
/// nothing, so no carrier targets come from a plan the runner never received.
#[test]
fn a_scoped_send_keeps_its_plan_tools_only_once_the_runner_accepted_it() {
    use crate::rich_ui_carrier::{sent_plan_tools, SessionTool, VIEW_TAG};
    let daemon = FakeSubcDaemon::start("scoped-plan-tools", Vec::new());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let plan = json!({"composition": {"providers": [
            {"provider": "charts", "tools": [{"name": "plot", "capabilities": [VIEW_TAG]}]}
        ]}});
        let send = |send_id: &str| {
            json!({"session": "plan-tools", "send_id": send_id, "prompt": "hi", "plan": plan})
        };
        let scope = |scope_ref: &str| {
            crate::outbound_scope::core_scope_selector(
                scope_ref,
                1,
                &Default::default(),
                crate::llm_runner_consumer::MODULE_ID,
            )
            .unwrap()
        };

        daemon.set_open_error(br#"{"code":"test_open_refused","message":"refused for this test"}"#);
        let unsent = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap();
        let error = unsent
            .scoped_raw_call(
                project_root(),
                "plan-tools",
                &scope("scope-plan-unsent"),
                crate::llm_runner_consumer::OP_SESSION_SEND,
                send("send-unsent"),
            )
            .await
            .expect_err("a scoped send with no route is not sent");
        assert!(matches!(error, subc_client_rs::CallError::NotSent(_)));
        assert!(daemon.sends().is_empty(), "nothing reached the runner");
        assert_eq!(sent_plan_tools("scope-plan-unsent"), None);
        daemon.state.lock().unwrap().open_error = None;

        let consumer = LlmRunnerConsumer::connect(&daemon.connection_file)
            .await
            .unwrap()
            .with_test_launch_nonce();
        consumer
            .scoped_raw_call(
                project_root(),
                "plan-tools",
                &scope("scope-plan-sent"),
                crate::llm_runner_consumer::OP_SESSION_SEND,
                send("send-accepted"),
            )
            .await
            .expect("the fake runner accepts the send");
        assert_eq!(
            sent_plan_tools("scope-plan-sent"),
            Some(vec![SessionTool::new("charts", "plot", &[VIEW_TAG])])
        );

        // A send the runner refuses is not accepted either: nothing is kept.
        daemon.set_send_error(Some(
            json!({"code": "session_send_refused", "message": "refused for this test"}),
        ));
        consumer
            .scoped_raw_call(
                project_root(),
                "plan-tools",
                &scope("scope-plan-refused"),
                crate::llm_runner_consumer::OP_SESSION_SEND,
                send("send-refused"),
            )
            .await
            .expect_err("the fake runner refuses the send");
        assert_eq!(sent_plan_tools("scope-plan-refused"), None);
    });
}

struct ContinuationRouting {
    pin: &'static str,
    identity: Option<String>,
    explanations: Mutex<Vec<String>>,
    replies: Mutex<
        VecDeque<
            Result<
                crate::routing_cooldown::RouteSelectResult,
                crate::routing_cooldown::PoolCallError,
            >,
        >,
    >,
    credentials: Mutex<Vec<String>>,
}

impl crate::routing_cooldown::RouteCooldownRecorder for ContinuationRouting {
    fn explain_decision<'a>(
        &'a self,
        decision: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>>
    {
        self.explanations.lock().unwrap().push(decision.into());
        Box::pin(async move {
            Ok(json!({"decisionID":decision,"providerIdentity":{"credentialId":self.identity}}))
        })
    }
    fn record_cooldown<'a>(
        &'a self,
        _: crate::routing_cooldown::RouteCooldownUpdate,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
    fn select_route<'a>(
        &'a self,
        _: crate::routing_cooldown::RouteSelectInput,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::routing_cooldown::RouteSelectResult, String>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async { panic!("a continuation must not become free model selection") })
    }
    fn revalidate_worker_account<'a>(
        &'a self,
        _: crate::routing_cooldown::RouteSelectInput,
        pin: &'a str,
        credential: &'a str,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        Option<crate::routing_cooldown::RouteSelectResult>,
                        crate::routing_cooldown::PoolCallError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        assert_eq!(pin, self.pin);
        self.credentials.lock().unwrap().push(credential.into());
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("queued revalidation");
        Box::pin(async move { reply.map(Some) })
    }
}

#[test]
fn automatic_and_explicit_worker_continuations_revalidate_the_pin_before_sending() {
    use crate::effect_dispatch::EffectExecutor;
    use prefrontal_core::effects::DispatchOutcome;
    use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
    for runner_owned in [false, true] {
        let daemon = FakeSubcDaemon::start("continuation-account", Vec::new());
        if runner_owned {
            let mut description: Value = serde_json::from_slice(include_bytes!(
                "../../../../../test-vectors/broca-role-describe-v1/role_describe.json"
            ))
            .unwrap();
            description["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!("routed_accounts"));
            description["routed_accounts"] = json!(["apikey"]);
            daemon.state.lock().unwrap().describe_reply =
                Some((FrameType::Response, json!({"result":description})));
            daemon.set_pool_declaration(Some(json!({"follows_account_choice":true})));
        }
        let scratch = prefrontal_test_support::ScratchDir::new("continuation-account");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "continuation-account",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let selected = |legacy: bool| {
            let mut reply = json!({
                "decisionID":"sibling-decision",
                "selected":{"routeKey":"opencode-go/deepseek-v4.1-flash", "promptParams":{"providerID":"opencode-go","modelID":"deepseek-v4.1-flash"}},
                "runner":{"provider":"opencode-go","model":"deepseek-v4.1-flash","auth":{"method":"apikey","account":"team"}}
            });
            if legacy {
                reply["runner"].as_object_mut().unwrap().remove("auth");
            }
            serde_json::from_value(reply).unwrap()
        };
        let routing = Arc::new(ContinuationRouting {
            pin: "opencode-go/deepseek-v4.1-flash",
            identity: None,
            explanations: Mutex::new(Vec::new()),
            replies: Mutex::new(VecDeque::from([
                Ok(selected(false)),
                Ok(selected(true)),
                Err(crate::routing_cooldown::PoolCallError::Refused {
                    code: "account_pool_exhausted".into(),
                    message: "account_pool_exhausted until 2026-11-22T14:17:08Z".into(),
                    detail: None,
                }),
            ])),
            credentials: Mutex::new(Vec::new()),
        });
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        let model = json!({"providerID":"opencode-go","modelID":"deepseek-v4.1-flash", "runner":{"provider":"opencode-go","model":"deepseek-v4.1-flash","auth":{"method":"apikey","account":"team"}}});
        let task = store.record_task(&RecordTaskInput {
            background_task_id:"bg_continue_account".into(), task_state:Some("running".into()),status_snapshot:"running".into(),
            substrate:Some("broca".into()),model_json:Some(model.to_string()),..Default::default()
        },1000).unwrap();
        store.set_task_session("bg_continue_account","ses_continue_account",task.row_version,1001).unwrap();
        let consumer=Arc::new(LlmRunnerConsumer::connect(&daemon.connection_file).await.unwrap().with_worker_store(store.clone()));
        let executor=crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(consumer,store.clone(),project_root().into(),Default::default()).with_routing_recorder(routing.clone());
        for effect in ["account-reprobe-bg_continue_account-run1","explicit-work-prompt"] {
            let (outcome,_) = executor.execute_effect(effect,"prompt_session",worker_prompt("ses_continue_account","continue",false),None).await.unwrap();
            assert!(matches!(outcome,DispatchOutcome::Result{..}),"{outcome:?}");
        }
        let (outcome,_) = executor.execute_effect("blocked-explicit-followup","prompt_session",worker_prompt("ses_continue_account","continue",false),None).await.unwrap();
        if runner_owned {
            assert!(matches!(outcome,DispatchOutcome::Result{..}),"{outcome:?}");
        } else {
            assert!(matches!(outcome,DispatchOutcome::Terminal{..}),"{outcome:?}");
            assert!(format!("{outcome:?}").contains("2026-11-22T14:17:08Z"));
        }
        let sends=daemon.state.lock().unwrap().sends.clone();
        assert_eq!(sends.len(),if runner_owned {3} else {2},"a refused continuation must not reach Broca");
        for send in sends { assert_eq!(send["auth"],if runner_owned {json!({"method":"apikey"})} else {json!({"method":"apikey","account":"team"})}); }
        assert_eq!(*routing.credentials.lock().unwrap(),if runner_owned {vec![]} else {vec!["apikey:opencode-go:team";3]});
        let stored: Value=serde_json::from_str(store.get_task("bg_continue_account").unwrap().unwrap().model_json.as_deref().unwrap()).unwrap();
        assert_eq!(stored["runner"]["auth"],json!({"method":"apikey","account":"team"}));
    });
    }
}

#[test]
fn unpinned_argon_quota_outcome_does_not_reselect_before_prompt_resume() {
    use crate::effect_dispatch::EffectExecutor;
    use prefrontal_core::effects::DispatchOutcome;
    use prefrontal_core::manager::{
        store::{ManagerTaskStore, TaskStateUpdate},
        task_record::RecordTaskInput,
    };
    for (source, sibling) in [
        ("reported", true),
        ("reported", false),
        ("decision", true),
        ("decision", false),
        ("missing", false),
    ] {
        let daemon = FakeSubcDaemon::start("unpinned-quota-resume", Vec::new());
        let scratch = prefrontal_test_support::ScratchDir::new("unpinned-quota-resume");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "unpinned-quota-resume",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let routing = Arc::new(ContinuationRouting {
            pin: "google/antigravity-gemini-4-argon:high",
            identity: (source == "decision").then(|| "antigravity:google".into()),
            explanations: Mutex::new(Vec::new()),
            replies: Mutex::new(VecDeque::from([if sibling {
                Ok(serde_json::from_value(json!({
                    "decisionID":"sibling-decision",
                    "selected":{"routeKey":"google/antigravity-gemini-4-argon/high", "promptParams":{"providerID":"google","modelID":"antigravity-gemini-4-argon","variant":"high"}},
                    "runner":{"provider":"google","model":"antigravity-gemini-4-argon","variant":"high","auth":{"method":"antigravity","account":"sibling"}}
                })).unwrap())
            } else {
                Err(crate::routing_cooldown::PoolCallError::Refused {
                    code: "account_pool_exhausted".into(),
                    message: "account_pool_exhausted until 2026-11-06T22:00:53Z".into(),
                    detail: Some(json!({"reset_at_ms":1794002453000_i64})),
                })
            }])),
            credentials: Mutex::new(Vec::new()),
        });
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
            let task_id = "bg_unpinned_quota";
            let session = "ses_unpinned_quota";
            let model = json!({"providerID":"google","modelID":"antigravity-gemini-4-argon","variant":"high","runner":{"provider":"google","model":"antigravity-gemini-4-argon","variant":"high"}});
            let task = store.record_task(&RecordTaskInput {
                background_task_id: task_id.into(), task_state:Some("running".into()),status_snapshot:"running".into(),
                substrate:Some("broca".into()),model_json:Some(model.to_string()),
                routing_json:Some(json!({"decisionID":"exhausted-decision","modelPin":"google/antigravity-gemini-4-argon:high"}).to_string()),
                ..Default::default()
            },1000).unwrap();
            store.set_task_session(task_id,session,task.row_version,1001).unwrap();
            let consumer=Arc::new(LlmRunnerConsumer::connect(&daemon.connection_file).await.unwrap().with_worker_store(store.clone()));
            let executor=crate::llm_runner_consumer::LlmRunnerEffectExecutor::new(consumer,store.clone(),project_root().into(),Default::default()).with_routing_recorder(routing.clone());

            // An ordinary decision-owned account has no auth pin to revalidate.
            let (outcome,_) = executor.execute_effect("initial-unpinned","prompt_session",worker_prompt(session,"work",false),None).await.unwrap();
            assert!(matches!(outcome,DispatchOutcome::Result{..}),"{outcome:?}");
            assert!(routing.credentials.lock().unwrap().is_empty());
            assert!(routing.explanations.lock().unwrap().is_empty());
            let task = store.get_task(task_id).unwrap().unwrap();
            let state = crate::llm_runner_consumer::parse_run_state(&task);
            let run = state.status_run_id().unwrap();
            // This is the durable account-scoped outcome written when Broca's
            // failed run reports provider_quota_exhausted with a reset time.
            store.update_task_state(task_id, &TaskStateUpdate {
                progress_json: Some(json!({"brocaQuotaExhausted":{
                    "run":run,"accountScoped":true,"credentialId":(source == "reported").then_some("antigravity:google"),
                    "resetsAtMs":1794002453000_i64
                }}).to_string()), ..Default::default()
            }, task.row_version, 1002).unwrap();

            let (outcome,_) = executor.execute_effect("work-prompt-after-quota","prompt_session",worker_prompt(session,"continue",false),None).await.unwrap();
            // Quota evidence is not an auth pin. Core must not reconstruct an
            // account from reports or explain, nor replace the run's decision.
            assert!(routing.credentials.lock().unwrap().is_empty());
            assert!(routing.explanations.lock().unwrap().is_empty());
            assert_eq!(routing.replies.lock().unwrap().len(), 1);
            let sends = daemon.sends();
            assert!(matches!(outcome,DispatchOutcome::Result{..}),"{outcome:?}");
            assert_eq!(sends.len(),2);
            assert!(sends[1].get("auth").is_none());
            assert_eq!(sends[1]["route_decision_id"],"exhausted-decision");
        });
    }
}

//! A fake daemon on a socket that serves Broca's sessions as a script says.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};

/// The subc daemon's per-client egress buffer, in frames.
const DAEMON_EGRESS_FRAMES: usize = 64;

pub enum StreamEndStep {
    /// A clean `StreamEnd` for the subscription.
    StreamEnd,
    /// Close the whole client connection, as the daemon does on egress overflow.
    DropConnection,
    ModuleError(Vec<u8>),
}

/// What the fake daemon streams in answer to one `session.subscribe`, in order.
pub struct StreamScript {
    pub frames: Vec<Vec<u8>>,
    /// Frames emitted per pacing tick. Broca streams frames as its runs produce them, so
    /// the fake paces its output too instead of dumping everything into the egress
    /// buffer at once, which would overflow it before any client could read.
    pub frames_per_tick: usize,
    pub end: StreamEndStep,
}

#[derive(Default)]
pub struct FakeDaemonState {
    pub scripts: VecDeque<StreamScript>,
    pub subscribe_froms: Vec<Value>,
    pub egress_overflows: usize,
    /// The `modules` of the `discovery.list` reply.
    /// `discovery.list` replies wait until this reads true; `None` answers at once.
    describe_release: Option<watch::Receiver<bool>>,
    pub describe_requests: usize,
    pub describe_params: Vec<Value>,
    /// Override the role.describe frame and body, including an older engine's error.
    pub describe_reply: Option<(FrameType, Value)>,
    /// Per-request role.describe replies for restart/admission tests; after these are
    /// consumed, `describe_reply` supplies the steady-state answer.
    pub describe_script: VecDeque<(FrameType, Value)>,
    pool_declaration: Option<Value>,
    /// Every `session.send` params object, in arrival order. Each send is answered
    /// `active` with the run `run-<send_id>`.
    pub sends: Vec<Value>,
    pub stop_all_calls: Vec<Value>,
    pub stop_all_replies: VecDeque<Option<(FrameType, Value)>>,
    /// Each deletion of a kept part, with the `route.open` request of the route it came over.
    pub kept_part_drops: Vec<(Value, Value)>,
    pub kept_part_replies: VecDeque<Option<(FrameType, Value)>>,
    opened_routes: HashMap<u16, Value>,
    pub refreshes: Vec<Value>,
    refetch_fixture: Option<(Value, Value)>,
    /// A module that offers these tools as `tool-provider/v1` in every preset.
    pub tool_provider: Option<(String, Value)>,
    pub send_replies: Vec<(String, Value)>,
    pub send_reply: Option<Value>,
    pub send_error: Option<Value>,
    next_send_error: Option<Value>,
    pub open_error: Option<Vec<u8>>,
    refuse_unscripted_run_reads: bool,
    /// Script Broca's admission of a send to a session with no episode (see
    /// [`fresh_session_refusal`]): every send is treated as one.
    fresh_session_admission: bool,
    pub session_status: Option<Value>,
    pub session_head: Option<Value>,
    pub head_subscribe_counts: Vec<usize>,
    pub status_subscribe_counts: Vec<usize>,
    subscribe_gate: Option<SubscribeGate>,
    historical_run_status: Option<Value>,
    pub transcript: Vec<Value>,
    /// Durable controls used by budget tests, replayed strictly after the requested cursor.
    pub replay_controls: Option<Vec<Vec<u8>>>,
    pub subscription_cancelled: Arc<tokio::sync::Notify>,
}

struct SubscribeGate {
    request_number: usize,
    status_seen: watch::Sender<bool>,
    on_status: Box<dyn Fn() + Send + Sync>,
}

pub struct FakeSubcDaemon {
    pub connection_file: PathBuf,
    pub state: Arc<Mutex<FakeDaemonState>>,
    // Owns the daemon's own threads, so a consumer that blocks the test's runtime cannot
    // slow the daemon down.
    pub _runtime: tokio::runtime::Runtime,
    pub _dir: prefrontal_test_support::ScratchDir,
}

impl FakeSubcDaemon {
    pub fn for_refused_send_tests(label: &str) -> Self {
        Self::start(label, Vec::new()).with_unavailable_run_reads()
    }

    pub fn with_unavailable_run_reads(self) -> Self {
        self.state.lock().unwrap().refuse_unscripted_run_reads = true;
        self
    }

    pub async fn subscription_cancelled(&self) {
        let cancelled = self.state.lock().unwrap().subscription_cancelled.clone();
        cancelled.notified().await;
    }

    pub fn connection_file(&self) -> &Path {
        &self.connection_file
    }

    pub fn set_send_error(&self, error: Option<Value>) {
        self.state.lock().unwrap().send_error = error;
    }

    pub fn refuse_next_send(&self, error: Value) {
        self.state.lock().unwrap().next_send_error = Some(error);
    }

    pub fn set_open_error(&self, bytes: &[u8]) {
        self.state.lock().unwrap().open_error = Some(bytes.to_vec());
    }

    pub fn sends(&self) -> Vec<Value> {
        self.state.lock().unwrap().sends.clone()
    }

    pub fn send_replies(&self) -> Vec<(String, Value)> {
        self.state.lock().unwrap().send_replies.clone()
    }

    pub fn refreshes(&self) -> Vec<Value> {
        self.state.lock().unwrap().refreshes.clone()
    }

    pub fn set_refetch_catalog(&self, arguments: Value, catalog: Value) {
        self.state.lock().unwrap().refetch_fixture = Some((arguments, catalog));
    }

    /// Host `module` as a tool provider, which composing a head's plan needs for
    /// its repository tools.
    pub fn set_tool_provider(&self, module: &str, tools: Value) {
        self.state.lock().unwrap().tool_provider = Some((module.into(), tools));
    }

    pub fn set_prompt_status(&self, session: Value, historical_run: Value) {
        let mut state = self.state.lock().unwrap();
        state.session_status = Some(session);
        state.historical_run_status = Some(historical_run);
    }

    pub fn set_session_head(&self, head: Value) {
        self.state.lock().unwrap().session_head = Some(head);
    }

    /// Hold the given subscribe request until the other connection handles `run.status`.
    pub fn hold_subscribe_until_status(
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

    pub fn set_send_reply(&self, reply: Value) {
        self.state.lock().unwrap().send_reply = Some(reply);
    }

    /// Answer role.describe with `description` from now on.
    pub fn set_describe_result(&self, description: Value) {
        self.state.lock().unwrap().describe_reply =
            Some((FrameType::Response, json!({ "result": description })));
    }

    pub fn set_pool_declaration(&self, declaration: Option<Value>) {
        self.state.lock().unwrap().pool_declaration = declaration;
    }

    /// Admit or refuse every later send as Broca does a send to a session that has no
    /// episode yet (see [`fresh_session_refusal`]).
    pub fn script_fresh_session_admission(&self) {
        self.state.lock().unwrap().fresh_session_admission = true;
    }

    pub fn role_describe_fixture() -> Value {
        role_describe_fixture()
    }

    pub fn start(label: &str, scripts: Vec<StreamScript>) -> Self {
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

    pub fn subscribe_froms(&self) -> Vec<Value> {
        self.state.lock().unwrap().subscribe_froms.clone()
    }

    pub fn egress_overflows(&self) -> usize {
        self.state.lock().unwrap().egress_overflows
    }
}

/// Broca's refusal of a send that leaves runner parameters to a session with no episode,
/// byte-for-byte as Broca's wire test `admission_open_failed_preserves_legacy_message` pins it
/// (broca crates/broca-module-serve/tests/it/wire.rs), with its permanent class.
pub const FRESH_SESSION_INHERIT_REFUSAL: &str = "open failed: run resolution failed: the send left runner parameters to the session's frozen values, but the session has no episode to take them from; name `model`";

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
    pub frames: mpsc::Sender<Frame>,
    pub close: Arc<watch::Sender<bool>>,
    pub state: Arc<Mutex<FakeDaemonState>>,
}

impl Egress {
    pub fn push(&self, frame: Frame) {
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
                egress
                    .state
                    .lock()
                    .unwrap()
                    .opened_routes
                    .insert(channel, body.clone());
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
                        state.describe_params.push(body["params"].clone());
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
                if body["method"] == "session.stop_all"
                    || body["method"] == "session.kept_part_drop"
                {
                    let reply = {
                        let mut state = egress.state.lock().unwrap();
                        if body["method"] == "session.stop_all" {
                            state.stop_all_calls.push(body["params"].clone());
                            state.stop_all_replies.pop_front()
                        } else {
                            let route = state.opened_routes[&header.channel].clone();
                            state.kept_part_drops.push((route, body["params"].clone()));
                            state.kept_part_replies.pop_front()
                        }
                        .expect("script the runner's answer")
                    };
                    if let Some((ty, reply)) = reply {
                        egress.push(
                            Frame::build_with_version(
                                header.ver,
                                ty,
                                header.flags,
                                header.channel,
                                header.epoch,
                                header.corr,
                                serde_json::to_vec(&reply).unwrap(),
                            )
                            .unwrap(),
                        );
                    } else {
                        egress.close_connection();
                    }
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

pub fn role_describe_fixture() -> Value {
    serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-role-describe-v1/role_describe.json"
    ))
    .expect("checked-in role.describe fixture is valid JSON")
}

/// Stands in for the scope sync loop: it only publishes what the daemon holds.
pub struct SyncedScopeOwner {
    pub view: watch::Sender<crate::scope_owner::SyncedView>,
    pub coordinator: Arc<crate::scope_owner::PublicationCoordinator>,
}

impl SyncedScopeOwner {
    pub fn new(view: crate::scope_owner::SyncedView) -> Self {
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

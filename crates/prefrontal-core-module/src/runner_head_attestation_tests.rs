use super::*;
use std::sync::Mutex;
use std::time::Duration;
use subc_protocol::{Flags, Frame, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};

#[path = "runner_head_tag_read_capture_tests.rs"]
mod tag_read_captures;
#[path = "runner_head_voice_handoff_tests.rs"]
mod voice_handoff;

type ProviderReply = Arc<dyn Fn(&str, &Value) -> Value + Send + Sync>;

#[derive(Default)]
struct TagReadCaptures {
    description: Option<Value>,
    replies: std::collections::VecDeque<(FrameType, Vec<u8>)>,
}

pub(crate) struct RunnerDaemon {
    calls: Arc<Mutex<Vec<Value>>>,
    tag_replies: Arc<Mutex<std::collections::VecDeque<Value>>>,
    compacted_tag: Arc<Mutex<Option<u64>>>,
    tag_read_captures: Arc<Mutex<TagReadCaptures>>,
    head_replies: Arc<Mutex<std::collections::VecDeque<Value>>>,
    /// Connections the daemon accepted.
    connections: Arc<std::sync::atomic::AtomicUsize>,
    /// Error bodies the next `session.send` calls are refused with, in order.
    send_refusals: Arc<Mutex<std::collections::VecDeque<Value>>>,
    /// When set, every `role.describe` after the first names another
    /// implementation version, as a runner restarted on a newer build would.
    newer_after_first_describe: Arc<std::sync::atomic::AtomicBool>,
    /// When set, `role.describe` answers Broca's captured runner contract,
    /// which core requires before it sends to a Broca head.
    broca_contract: Arc<std::sync::atomic::AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl RunnerDaemon {
    async fn start(connection_file: &Path, runner: &'static str, harness: &'static str) -> Self {
        Self::start_with_catalog(connection_file, runner, harness, vec![], None).await
    }

    async fn start_with_catalog(
        connection_file: &Path,
        runner: &'static str,
        harness: &'static str,
        modules: Vec<Value>,
        voice: Option<Arc<voice_handoff::VoiceWire>>,
    ) -> Self {
        Self::start_with_provider_calls(connection_file, runner, harness, modules, voice, None)
            .await
    }

    pub(crate) async fn start_with_runner_calls(
        connection_file: &Path,
        runner: &'static str,
        harness: &'static str,
        reply: ProviderReply,
    ) -> Self {
        Self::start_with_provider_calls(connection_file, runner, harness, vec![], None, Some(reply))
            .await
    }

    async fn start_with_provider_calls(
        connection_file: &Path,
        runner: &'static str,
        harness: &'static str,
        modules: Vec<Value>,
        voice: Option<Arc<voice_handoff::VoiceWire>>,
        provider_reply: Option<ProviderReply>,
    ) -> Self {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let key = [0x5a; 32];
        let daemon_id = [0x2c; 16];
        std::fs::write(
            connection_file,
            serde_json::to_vec(&json!({
                "schema": 1,
                "endpoints": [{"host": "127.0.0.1", "port": listener.local_addr().unwrap().port()}],
                "key": key.to_vec(), "daemon_id": daemon_id.to_vec(),
                "pid": std::process::id(), "daemon_ver": "0.48.1",
            }))
            .unwrap(),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(connection_file, std::fs::Permissions::from_mode(0o600))
                .unwrap();
        }
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = calls.clone();
        let tag_replies = Arc::new(Mutex::new(std::collections::VecDeque::<Value>::new()));
        let replies = tag_replies.clone();
        let compacted_tag = Arc::new(Mutex::new(None));
        let history_tag = compacted_tag.clone();
        let tag_read_captures = Arc::new(Mutex::new(TagReadCaptures::default()));
        let captures = tag_read_captures.clone();
        let head_replies = Arc::new(Mutex::new(std::collections::VecDeque::<Value>::new()));
        let heads = head_replies.clone();
        let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let accepted = connections.clone();
        let send_refusals = Arc::new(Mutex::new(std::collections::VecDeque::<Value>::new()));
        let refusals = send_refusals.clone();
        let newer_after_first_describe = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let newer = newer_after_first_describe.clone();
        let broca_contract = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let contract = broca_contract.clone();
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let calls = recorded.clone();
                let replies = replies.clone();
                let history_tag = history_tag.clone();
                let captures = captures.clone();
                let heads = heads.clone();
                let refusals = refusals.clone();
                let newer = newer.clone();
                let broca_contract = contract.clone();
                let modules = modules.clone();
                let voice = voice.clone();
                let provider_reply = provider_reply.clone();
                connections.spawn(async move {
                    authenticate_server(&mut stream, &key, &daemon_id, "test", Duration::from_secs(5))
                        .await
                        .unwrap();
                    let mut next_channel = 1;
                    let mut voice_channel = None;
                    let mut targets = std::collections::BTreeMap::new();
                    while let Some(frame) = read_frame(&mut stream).await.unwrap() {
                        let h = frame.header;
                        let (ty, reply) = match h.ty {
                            FrameType::Ping => (FrameType::Pong, Vec::new()),
                            FrameType::Request => {
                                let request: Value = serde_json::from_slice(&frame.body).unwrap();
                                if h.channel == 0 && request["op"] == "server.describe" {
                                    let reply = Frame::build_with_version(h.ver, FrameType::Error,
                                        Flags::new(false, Priority::Interactive, false), 0, 0, h.corr,
                                        br#"{"code":"unknown_op","message":"unknown op"}"#.to_vec()).unwrap();
                                    write_frame(&mut stream, &reply).await.unwrap();
                                    continue;
                                }
                                let body = if h.channel == 0 && request["op"] == "catalog.list" {
                                    json!({"op":"catalog.list","generation":1,"subc_ops":["catalog.list"],"modules":modules})
                                } else if h.channel == 0 && request["op"] == "route.close" && provider_reply.is_some() {
                                    json!({"op":"route.close"})
                                } else if h.channel == 0 {
                                    assert_eq!(request["op"], "route.open", "{request}");
                                    let channel = next_channel;
                                    next_channel += 1;
                                    if voice.as_ref().is_some_and(|voice| voice.opens(&request)) {
                                        voice_channel = Some(channel);
                                    } else {
                                        let target = request["target"]["module_id"].as_str().unwrap();
                                        assert!(target == runner || (provider_reply.is_some()
                                            && modules.iter().any(|entry| entry["module_id"] == target)), "{request}");
                                        targets.insert(channel, target.to_owned());
                                    }
                                    json!({"op":"route.open", "route_channel":channel, "route_epoch":1})
                                } else if voice_channel == Some(h.channel) {
                                    let Some((ty, answer)) = voice.as_ref().unwrap().answer(request).await else {
                                        return;
                                    };
                                    let reply = Frame::build_with_version(h.ver, ty,
                                        Flags::new(false, Priority::Interactive, false), h.channel, h.epoch, h.corr,
                                        serde_json::to_vec(&answer).unwrap()).unwrap();
                                    if write_frame(&mut stream, &reply).await.is_err() {
                                        return;
                                    }
                                    continue;
                                } else if let Some(reply) = &provider_reply {
                                    let target = &targets[&h.channel];
                                    let result = reply(target, &request);
                                    if target == runner { json!({"result":result}) } else { result }
                                } else {
                                    let describes = {
                                        let mut calls = calls.lock().unwrap();
                                        calls.push(request.clone());
                                        calls.iter().filter(|call| call["method"] == "role.describe").count()
                                    };
                                    let capture = if request["method"] == "session.read" {
                                        captures.lock().unwrap().replies.pop_front()
                                    } else {
                                        None
                                    };
                                    if let Some((ty, body)) = capture {
                                        let reply = Frame::build_with_version(h.ver, ty,
                                            Flags::new(false, Priority::Interactive, false), h.channel, h.epoch, h.corr, body).unwrap();
                                        if write_frame(&mut stream, &reply).await.is_err() {
                                            return;
                                        }
                                        continue;
                                    }
                                    let result = match request["method"].as_str().unwrap() {
                                        "role.describe" => {
                                            let captured_description = captures.lock().unwrap().description.clone();
                                            let mut describe = if let Some(description) = captured_description {
                                                description
                                            } else if broca_contract.load(std::sync::atomic::Ordering::SeqCst) {
                                                // Broca heads need its full runner contract.
                                                let wire: Value = serde_json::from_slice(include_bytes!(
                                                    "../../../test-vectors/broca-head-selection-v2/after/role.describe.json"
                                                ))
                                                .unwrap();
                                                wire["result"].clone()
                                            } else {
                                                json!({"capabilities":["tag_read","message_senders","message_marks","client_message_id","read_display_facts"]})
                                            };
                                            if history_tag.lock().unwrap().is_some() {
                                                describe["capabilities"].as_array_mut().unwrap().push(json!("tag_read_history"));
                                            }
                                            if describes > 1 && newer.load(std::sync::atomic::Ordering::SeqCst) {
                                                describe["implementation_version"] = json!("restarted-newer-build");
                                            }
                                            describe
                                        }
                                        "session.send" => {
                                            let refusal = refusals.lock().unwrap().pop_front();
                                            if let Some(refusal) = refusal {
                                                let reply = Frame::build_with_version(h.ver, FrameType::Error,
                                                    Flags::new(false, Priority::Interactive, false), h.channel, h.epoch, h.corr,
                                                    serde_json::to_vec(&refusal).unwrap()).unwrap();
                                                if write_frame(&mut stream, &reply).await.is_err() {
                                                    return;
                                                }
                                                continue;
                                            }
                                            json!({"state":"active","run_id":"run-sent"})
                                        }
                                        "session.read" => replies.lock().unwrap().pop_front().unwrap_or_else(|| {
                                            let compacted = *history_tag.lock().unwrap();
                                            if compacted.is_some() && compacted == request["params"]["tag"].as_u64()
                                                && request["params"]["window"] != "history"
                                            {
                                                return json!({"code":"unknown_tag","message":"Tag is not in this call's view"});
                                            }
                                            let message = if harness == "opencode2" {
                                                json!({"id":"runner-message", "type":"user",
                                                    "skills":[{"text":"Uncited earlier part."}],
                                                    "text":"Keep the rollout small.", "files":[]})
                                            } else {
                                                json!({"parts":[
                                                    {"type":"text","text":"Uncited earlier part."},
                                                    {"type":"text","text":"Keep the rollout small."}
                                                ]})
                                            };
                                            let mut entry = cortexkit_role_llm_runner::read::ReadMessage::new(
                                                1, "runner-message", message,
                                            ).with_role("user");
                                            entry.sender = Some("occipital".into());
                                            entry.client_message_id = Some("app-message".into());
                                            json!(prefrontal_core_module::attestation::TagReadReply::new(entry, 1))
                                        }),
                                        "session.head" => heads.lock().unwrap().pop_front().unwrap_or_else(|| {
                                            let sample = if harness == "broca" {
                                                include_bytes!("../../../test-vectors/broca-spend-limit-writer-v1/with-card.head.json").as_slice()
                                            } else {
                                                include_bytes!("../../../test-vectors/host-retry-waits-v1/opencode2-session-head.json").as_slice()
                                            };
                                            serde_json::from_slice(sample).unwrap()
                                        }),
                                        other => panic!("unexpected runner operation {other}"),
                                    };
                                    if matches!(request["method"].as_str(), Some("session.read" | "session.head")) && result.get("code").is_some() {
                                        let reply = Frame::build_with_version(h.ver, FrameType::Error,
                                            Flags::new(false, Priority::Interactive, false), h.channel, h.epoch, h.corr,
                                            serde_json::to_vec(&result).unwrap()).unwrap();
                                        if write_frame(&mut stream, &reply).await.is_err() {
                                            return;
                                        }
                                        continue;
                                    }
                                    json!({"result":result})
                                };
                                (FrameType::Response, serde_json::to_vec(&body).unwrap())
                            }
                            _ => continue,
                        };
                        let reply = Frame::build_with_version(h.ver, ty,
                            Flags::new(false, Priority::Interactive, false), h.channel, h.epoch, h.corr, reply).unwrap();
                        if write_frame(&mut stream, &reply).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        Self {
            calls,
            tag_replies,
            compacted_tag,
            tag_read_captures,
            head_replies,
            connections,
            send_refusals,
            newer_after_first_describe,
            broca_contract,
            task,
        }
    }

    fn calls_to(&self, method: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == method)
            .count()
    }
}

impl Drop for RunnerDaemon {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct HeldHeadScope(tokio::sync::watch::Sender<prefrontal_core_module::scope_owner::SyncedView>);

impl prefrontal_core_module::scope_owner::upgrade_readiness::ReadinessOwner for HeldHeadScope {}

#[subc_client_rs::async_trait]
impl prefrontal_core_module::scope_owner::RunScopeOwner for HeldHeadScope {
    fn synced_view(
        &self,
    ) -> tokio::sync::watch::Receiver<prefrontal_core_module::scope_owner::SyncedView> {
        self.0.subscribe()
    }
    fn scope_apply_supported(&self) -> bool {
        false
    }
    fn coordinator(&self) -> Arc<prefrontal_core_module::scope_owner::PublicationCoordinator> {
        prefrontal_core_module::scope_owner::publication_coordinator()
    }
    fn next_generation(&self, _: i64) -> u64 {
        1
    }
    async fn apply_run_scope(
        &self,
        _: u64,
        _: prefrontal_core_module::scope_owner::RunScopeChange,
    ) -> Result<prefrontal_core_module::scope_owner::AcceptedApply, subc_client_rs::ScopeCallError>
    {
        Err(subc_client_rs::ScopeCallError::Refused {
            code: "unsupported".into(),
            message: "the attestation fixture only holds its head scope".into(),
            detail: None,
        })
    }
}

pub(crate) struct RegisteredScope(Arc<dyn prefrontal_core_module::scope_owner::RunScopeOwner>);

impl Drop for RegisteredScope {
    fn drop(&mut self) {
        prefrontal_core_module::scope_owner::clear_current_scope_owner(&self.0);
    }
}

pub(crate) fn hold_runner_wire_scope(scope: &subc_protocol::scope::ScopeStamp) -> RegisteredScope {
    let mut held = prefrontal_core_module::scope_owner::SyncedView::default();
    held.scopes
        .insert(scope.scope_ref.clone(), scope.scope_epoch);
    let owner = RegisteredScope(Arc::new(HeldHeadScope(tokio::sync::watch::channel(held).0)));
    prefrontal_core_module::scope_owner::set_current_scope_owner(owner.0.clone());
    owner
}

fn in_nonce_child(test: &str) -> bool {
    in_runner_wire_child(&format!(
        "runner_head_tool_runtime::tests::attestation::{test}"
    ))
}

pub(crate) fn in_runner_wire_child(test: &str) -> bool {
    const CHILD: &str = "CORE_HEAD_ATTESTATION_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return true;
    }
    // The launch nonce is cached per process, so each wire fixture needs a child.
    let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
        .args(["--exact", test, "--nocapture", "--include-ignored"])
        .env(CHILD, "1")
        .env(
            subc_protocol::SUBC_MODULE_ID_ENV,
            prefrontal_core::MODULE_ID,
        )
        .env(
            subc_protocol::SUBC_LAUNCH_NONCE_ENV,
            "head-attestation-test",
        )
        .env_remove("SUBC_LAUNCH_NONCE_FD")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    false
}

use prefrontal_base::test_support::steer_frame_claude_code;

async fn runner_head_attests(
    harness: &'static str,
    runner: &'static str,
    cases: &[(Option<Value>, Value)],
) {
    use prefrontal_core::rooms::{CreateRoomInput, RoomKind};

    let f = Fixture::with_runner(harness, runner, &["peer_send", "room"], |_| {}).await;
    let mut binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    binding.plan["senders"] = json!([{"module":"occipital", "person":true}]);
    f.state.store.record_runner_head_plan(&binding, 2).unwrap();
    let scope = f.head.scope.as_ref().unwrap();
    let mut held = prefrontal_core_module::scope_owner::SyncedView::default();
    held.scopes
        .insert(scope.scope_ref.clone(), scope.scope_epoch);
    let owner = RegisteredScope(Arc::new(HeldHeadScope(tokio::sync::watch::channel(held).0)));
    prefrontal_core_module::scope_owner::set_current_scope_owner(owner.0.clone());
    let daemon =
        RunnerDaemon::start(&f.head.route_origin_path.join("subc.json"), runner, harness).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let mut expected_reads = Vec::new();
    for (index, (bind_harness, bind_session)) in [
        ("alfonso", prefrontal_core::MODULE_ID),
        (
            prefrontal_core_module::llm_runner_consumer::tool_route_harness(harness),
            "ses_caller",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let route = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(1010 + index as u16, 1),
                    RouteTarget::ToolProvider {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new(bind_harness, bind_session),
                )
                .with_principal(Principal::Reserved {
                    module_id: runner.into(),
                })
                .with_scope(f.head.scope.clone().unwrap()),
            )
            .await;
        let raw = f
            .state
            .route_contexts
            .lock()
            .unwrap()
            .records
            .get(&route)
            .unwrap()
            .clone();
        assert_eq!(
            route_runner_head(&f.state, &raw).unwrap().unwrap().agent_id,
            f.agent_id
        );
        let normalized = codemode_head_runtime::runner_head_route(
            &f.state.store,
            &raw,
            &(&binding).into(),
            "peer_send",
        )
        .unwrap();
        assert_eq!(normalized.harness, harness);
        assert_eq!(normalized.session, "ses_caller");
        assert!(route_runner_head(&f.state, &normalized).unwrap().is_none());
        for (case, (tag_reply, expected)) in cases.iter().enumerate() {
            let room_id = format!("runner-attestation-room-{index}-{case}");
            let mut input = CreateRoomInput::meeting("Attested words", vec![]);
            input.room_id = Some(room_id.clone());
            input.mode = RoomKind::Channel;
            input.chair_agent_id = Some(f.agent_id.clone());
            f.state
                .store
                .create_room(&RoomIdentity::new(harness, "ses_caller"), &input)
                .unwrap();
            for tool in ["peer_send", "room"] {
                if let Some(reply) = tag_reply {
                    daemon.tag_replies.lock().unwrap().push_back(reply.clone());
                }
                let key = format!("attest-{index}-{case}-{tool}");
                let args = if tool == "peer_send" {
                    json!({"agent":"Caller", "send_id":key, "message":key, "attest":[{"user_message":{"tag":10658}}]})
                } else {
                    json!({"action":"post", "room_id":room_id, "text":key, "attest":[{"user_message":{"tag":10658}}]})
                };
                let (ty, reply) = call_keyed(&mut module, route, tool, args, &key).await;
                assert_eq!(ty, FrameType::Response, "{reply}");
                assert_eq!(reply["isError"], false, "{reply}");
                expected_reads.push(json!({"tag":10658, "call_key":key}));
                if tool == "peer_send" {
                    let inbox = codemode_head_runtime::op(&f.state, &f.head, crate::operations::Op::PeerListInbox, json!({
                    "toSessionID":"ses_caller", "callerHarness":harness,
                    "callerDirectory":f.head.route_origin_path, "state":"all", "limit":100, "offset":0,
                })).await.unwrap();
                    let message = inbox
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|message| message["body"] == key)
                        .unwrap();
                    let words = f
                        .state
                        .store
                        .peer_verified_words(message["id"].as_str().unwrap())
                        .unwrap();
                    assert_eq!(&serde_json::to_value(words).unwrap(), expected, "{message}");
                    assert_eq!(message["fromAgentID"], f.agent_id);
                } else {
                    let post = f
                        .state
                        .store
                        .list_room_events(&room_id)
                        .unwrap()
                        .into_iter()
                        .find(|event| {
                            event.kind == prefrontal_core::rooms::RoomEventKind::Post
                                && event.body["text"] == key
                        })
                        .unwrap();
                    assert_eq!(&post.body["verifiedWords"], expected);
                }
            }
        }
    }
    let calls = daemon.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|call| call["method"] == "role.describe")
            .count(),
        4 * cases.len()
    );
    assert_eq!(
        calls
            .iter()
            .filter(|call| call["method"] == "session.read")
            .map(|call| call["params"].clone())
            .collect::<Vec<_>>(),
        expected_reads
    );
    drop(calls);
    module.shutdown().await;
}

fn plain_attestation_case() -> (Option<Value>, Value) {
    (
        None,
        json!([{"kind":"user_message", "message_id":"app-message", "part_index":1, "text":"Keep the rollout small."}]),
    )
}

#[tokio::test]
async fn a_broca_head_attests_user_message_on_peer_send_and_room() {
    if in_nonce_child("a_broca_head_attests_user_message_on_peer_send_and_room") {
        runner_head_attests("broca", "broca", &[plain_attestation_case()]).await;
    }
}

#[tokio::test]
async fn an_agent_runner_head_attests_user_message_on_peer_send_and_room() {
    if in_nonce_child("an_agent_runner_head_attests_user_message_on_peer_send_and_room") {
        runner_head_attests("opencode2", RUNNER, &[plain_attestation_case()]).await;
    }
}

#[tokio::test]
async fn program_peer_attestation_reads_the_outer_call_key() {
    if in_nonce_child("program_peer_attestation_reads_the_outer_call_key") {
        peer_attestation_read_keys(true).await;
    }
}

#[tokio::test]
async fn direct_peer_attestation_reads_its_own_call_key() {
    if in_nonce_child("direct_peer_attestation_reads_its_own_call_key") {
        peer_attestation_read_keys(false).await;
    }
}

async fn peer_attestation_read_keys(program: bool) {
    use prefrontal_core_module::scope_owner::{run_scope_record, SyncedView};
    use prefrontal_core_store::run_scope::{NewOwnedRunScope, RunScopeOwner};

    const HARNESS: &str = "opencode2";
    const OUTER_KEY: &str = "head-message/codemode-call";
    let f = Fixture::with_runner(HARNESS, RUNNER, &["peer_send"], |_| {}).await;
    let mut binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    binding.plan["senders"] = json!([{"module":"occipital", "person":true}]);
    f.state.store.record_runner_head_plan(&binding, 2).unwrap();
    let head = f.head.scope.as_ref().unwrap();
    let mut held = SyncedView::default();
    held.scopes.insert(head.scope_ref.clone(), head.scope_epoch);
    let owner = RegisteredScope(Arc::new(HeldHeadScope(tokio::sync::watch::channel(held).0)));
    prefrontal_core_module::scope_owner::set_current_scope_owner(owner.0.clone());

    let stored_run = f
        .state
        .store
        .insert_owned_run_scope(&NewOwnedRunScope {
            run_id: "attestation-program".into(),
            outer_call_key: Some(OUTER_KEY.into()),
            owner: RunScopeOwner::Head(f.agent_id.clone()),
            invoking_ref: head.scope_ref.clone(),
            invoking_epoch: head.scope_epoch,
            expires_at_ms: now_ms() as i64 + 60_000,
            catalog_json: json!([{"tool":"peer_send", "module":prefrontal_core::MODULE_ID,
            "op":"peer_send", "capabilities":[prefrontal_core_module::codemode_head::TOOL_CAPABILITY]}])
            .to_string(),
        })
        .unwrap()
        .row;
    assert!(f.state.store.start_run_scope(&stored_run.run_id).unwrap());
    let daemon =
        RunnerDaemon::start(&f.head.route_origin_path.join("subc.json"), RUNNER, HARNESS).await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;

    let (carrier, identity, scope) = if program {
        let record = run_scope_record(&stored_run).unwrap();
        (
            "basal",
            subc_protocol::BindIdentity::new("basal", "program-executor-not-the-head"),
            subc_protocol::scope::ScopeStamp::new(
                Principal::Reserved {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                record.scope_ref,
                record.scope_epoch,
                record.kind,
            )
            .with_parent(record.parent)
            .with_attributes(record.attributes),
        )
    } else {
        (
            RUNNER,
            subc_protocol::BindIdentity::new(
                prefrontal_core_module::llm_runner_consumer::tool_route_harness(HARNESS),
                "ses_caller",
            ),
            head.clone(),
        )
    };
    let route = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(1012, 1),
                RouteTarget::ToolProvider {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                identity,
            )
            .with_principal(Principal::Reserved {
                module_id: carrier.into(),
            })
            .with_scope(scope),
        )
        .await;

    let keys: &[&str] = if program {
        &["program-call-1", "program-call-2"]
    } else {
        &["head-message/direct-call"]
    };
    for key in keys {
        let (ty, reply) = call_keyed(
            &mut module,
            route,
            "peer_send",
            json!({
                "agent":"Caller", "message":key, "attest":[{"user_message":{"tag":10658}}],
            }),
            key,
        )
        .await;
        assert_eq!(ty, FrameType::Response, "{reply}");
        assert_eq!(reply["isError"], false, "{reply}");
    }
    let reads = daemon
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "session.read")
        .map(|call| call["params"].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        reads,
        keys.iter()
            .map(|key| json!({
                "tag":10658, "call_key":if program { OUTER_KEY } else { key },
            }))
            .collect::<Vec<_>>()
    );

    let inbox = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::PeerListInbox,
        json!({
            "toSessionID":"ses_caller", "callerHarness":HARNESS,
            "callerDirectory":f.head.route_origin_path, "state":"all", "limit":100, "offset":0,
        }),
    )
    .await
    .unwrap();
    let (_, expected) = plain_attestation_case();
    for key in keys {
        let message = inbox
            .as_array()
            .unwrap()
            .iter()
            .find(|msg| msg["body"] == *key)
            .unwrap_or_else(|| panic!("missing send {key}: {inbox}"));
        let words = f
            .state
            .store
            .peer_verified_words(message["id"].as_str().unwrap())
            .unwrap();
        assert_eq!(serde_json::to_value(words).unwrap(), expected);
    }
    module.shutdown().await;
}

#[tokio::test]
async fn broca_peer_send_attests_desktop_decision_with_photo_clarification() {
    use prefrontal_core::attestation::AnswerChannel;
    use prefrontal_core_store::{ArtifactAssociation, ArtifactKind, CreateArtifact};

    let f = Fixture::with_runner("broca", "broca", &["peer_send"], |_| {}).await;
    let store = &f.state.store;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(1012, 1),
                RouteTarget::ToolProvider {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(
                    prefrontal_core_module::llm_runner_consumer::tool_route_harness("broca"),
                    "ses_caller",
                ),
            )
            .with_principal(Principal::Reserved {
                module_id: "broca".into(),
            })
            .with_scope(f.head.scope.clone().unwrap()),
        )
        .await;
    let ask_id = "ask_fa4e000000000012";
    let question = "How should the runners share capacity?";
    let answer = "Keep one shared pool";
    let options = json!([{"label":answer}, {"label":"Split the pool"}]);
    let ask = store
        .record_with_attachments_and_artifacts(
            &serde_json::from_value(json!({"requestID":ask_id, "recipientKind":"user",
                "askerSessionID":"ses_caller", "question":question, "answerKind":"single",
                "options":options, "askedAt":1000}))
            .unwrap(),
            &[],
            &[],
            0,
        )
        .unwrap();
    let projection = store.ask_wire_projection(&ask).unwrap();
    assert_eq!(projection["askerAgentID"], f.agent_id);
    assert!(projection["headAgentId"].is_null());
    let photo = store
        .create_artifact(&CreateArtifact {
            owner_agent_id: f.agent_id.clone(),
            project_id: None,
            title: "pool.png".into(),
            mime: "image/png".into(),
            kind: ArtifactKind::File,
            sealed: true,
            digest: Some("a".repeat(64)),
            byte_count: Some(42),
            url: None,
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 1150,
            sealed_at: Some(1150),
        })
        .unwrap();
    store
        .append_ask_context_with_artifacts(ask_id, "Current layout.", &[], &[], 0, 1100)
        .unwrap();
    let clarification = "Does the shared pool cover both runners in this photo?";
    let (reply, _) = store
        .write_ask_photo_response(
            ask_id,
            "clarification",
            "decision-photo",
            &json!({"requestText":clarification}),
            &[ArtifactAssociation::Existing(photo.artifact_id.clone())],
            1200,
            Some("operator:local-direct"),
            None,
            None,
            None,
        )
        .unwrap();
    assert_eq!(
        reply["thread"][1]["attachments"][0]["artifactId"],
        photo.artifact_id
    );
    let thread = store
        .append_ask_context_with_artifacts(ask_id, "Both runners, yes.", &[], &[], 0, 1300)
        .unwrap();
    assert_eq!(thread.len(), 3);
    store
        .persist_answer_by_at_revision_with_channel(
            ask_id,
            answer,
            2000,
            Some("operator:local-direct"),
            None,
            Some(AnswerChannel::DesktopApp),
        )
        .unwrap();

    let message = "The desktop decision covers both runners.";
    let (ty, reply) = call(
        &mut module,
        route,
        "peer_send",
        json!({"agent":"Caller", "message":message, "attest":[{"ask":ask_id,"entries":[2]}]}),
    )
    .await;
    assert_eq!(ty, FrameType::Response, "{reply}");
    let inbox = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::PeerListInbox,
        json!({"toSessionID":"ses_caller", "callerHarness":"broca",
            "callerDirectory":f.head.route_origin_path, "state":"all", "limit":100, "offset":0}),
    )
    .await
    .unwrap();
    let message = inbox
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["body"] == message);
    assert_eq!(
        reply["isError"],
        false,
        "queued={}: {reply}",
        message.is_some()
    );
    let message = message.unwrap_or_else(|| panic!("peer_send wrote no message: {reply}"));
    let words = store
        .peer_verified_words(message["id"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        serde_json::to_value(words).unwrap(),
        json!([
            {"kind":"ask", "ask_id":ask_id, "question":question, "options":options,
             "clarification_count":1, "answer":answer, "answered_at":2000, "channel":"desktop_app"},
            {"kind":"ask_clarification", "ask_id":ask_id, "question":question,
             "entry_number":2, "text":clarification, "clarified_at":1200}
        ])
    );
    module.shutdown().await;
}

#[tokio::test]
async fn desktop_form_answers_and_clarifications_attest_on_peer_send_and_room() {
    use prefrontal_core::attestation::AnswerChannel;
    use prefrontal_core::rooms::{CreateRoomInput, RoomEventKind, RoomKind};

    let f = Fixture::new(&["peer_send", "room"]).await;
    let store = &f.state.store;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 1012).await;
    let questions = json!([
        {"id":"scope", "kind":"single", "title":"Scope",
         "options":[{"id":"staging", "label":"Staging"},{"id":"all", "label":"All"}],
         "recommended":"staging"},
        {"id":"when", "kind":"single", "title":"When",
         "options":[{"id":"now", "label":"Now"},{"id":"later", "label":"Later"}],
         "recommended":"later"},
        {"id":"note", "kind":"text", "title":"Note", "recommended":""}
    ]);
    for (case, own, clarified) in [
        ("listed", false, false),
        ("own", true, false),
        ("clarified-own", true, true),
        ("clarified-listed", false, true),
    ] {
        let select_clarification = clarified && own;
        let ask_id = format!("ask-form-{case}");
        let room_id = format!("rm_form_{case}");
        let title = "Rollout options";
        let mut room = CreateRoomInput::meeting(title, vec![]);
        room.room_id = Some(room_id.clone());
        room.mode = RoomKind::Channel;
        room.chair_agent_id = Some(f.agent_id.clone());
        store
            .create_room(&RoomIdentity::new("opencode", "ses_caller"), &room)
            .unwrap();
        store
            .record_form_with_attachments_and_artifacts(
                &serde_json::from_value(json!({"requestID":ask_id, "recipientKind":"user",
                    "askerSessionID":"ses_caller", "question":title, "askedAt":1000}))
                .unwrap(),
                &json!(title),
                &questions,
                &[],
                &[],
                0,
            )
            .unwrap();
        store.bind_ask_head_agent(&ask_id, &f.agent_id).unwrap();
        if clarified {
            store
                .append_ask_context_with_artifacts(&ask_id, "Initial context.", &[], &[], 0, 1100)
                .unwrap();
            store
                .request_ask_clarification(&ask_id, "Which build?", 1200)
                .unwrap();
            store
                .append_ask_context_with_artifacts(
                    &ask_id,
                    "Only the trial build.",
                    &[],
                    &[],
                    0,
                    1300,
                )
                .unwrap();
        }
        let when = if own {
            json!({"own":"After the trial"})
        } else {
            json!("later")
        };
        store
            .persist_form_answers_by_at_revision_with_channel(
                &ask_id,
                &json!({"scope":"staging", "when":when, "note":"Watch the metrics"}),
                2000,
                Some("operator:local-direct"),
                Some(1),
                Some(AnswerChannel::DesktopApp),
            )
            .unwrap();
        assert!(store
            .mark_consumed_at_revision(&ask_id, 2100, Some(1))
            .unwrap());
        assert!(store
            .mark_answer_delivered_at_revision(&ask_id, 2100, Some(1))
            .unwrap());

        let rendered_when = if own {
            "own answer: \"After the trial\""
        } else {
            "Later"
        };
        let when_metadata = if own {
            json!({"question_id":"when", "title":"When"})
        } else {
            json!({"question_id":"when", "title":"When", "selected_options":[{"label":"Later"}]})
        };
        let mut expected = vec![json!({
            "kind":"ask", "ask_id":ask_id, "question":title, "options":[],
            "clarification_count":if clarified { 1 } else { 0 },
            "form_answers":[
                {"question_id":"scope", "title":"Scope", "selected_options":[{"label":"Staging"}]},
                when_metadata,
                {"question_id":"note", "title":"Note"}
            ],
            "answer":format!("- Scope [scope]: Staging (answered)\n- When [when]: {rendered_when} (answered)\n- Note [note]: Watch the metrics (answered)"),
            "answered_at":2000, "channel":"desktop_app"
        })];
        let citations = if select_clarification {
            expected.push(json!({"kind":"ask_clarification", "ask_id":ask_id,
                "entry_number":2, "question":title, "text":"Which build?", "clarified_at":1200}));
            json!([{"ask":ask_id,"entries":[2]}])
        } else {
            json!([{"ask":ask_id}])
        };
        let peer_key = format!("form-peer-{case}");
        let (peer_ty, peer_reply) = call_keyed(
            &mut module,
            route,
            "peer_send",
            json!({"agent":"Caller", "message":peer_key, "attest":citations}),
            &peer_key,
        )
        .await;
        let room_key = format!("form-room-{case}");
        let (room_ty, room_reply) = call_keyed(
            &mut module,
            route,
            "room",
            json!({"action":"post", "room_id":room_id, "text":room_key, "attest":citations}),
            &room_key,
        )
        .await;
        assert!(
            peer_ty == FrameType::Response
                && room_ty == FrameType::Response
                && peer_reply["isError"] == false
                && room_reply["isError"] == false,
            "{case}: peer_send {peer_reply}; room {room_reply}",
        );
        let message = inbox_message(&f, &peer_key)
            .await
            .unwrap_or_else(|| panic!("peer_send {case} wrote no message: {peer_reply}"));
        let words = store
            .peer_verified_words(message["id"].as_str().unwrap())
            .unwrap();
        assert_eq!(
            serde_json::to_value(words).unwrap(),
            json!(expected),
            "peer_send {case}"
        );

        let post = store
            .list_room_events(&room_id)
            .unwrap()
            .into_iter()
            .find(|event| event.kind == RoomEventKind::Post && event.body["text"] == room_key)
            .unwrap_or_else(|| panic!("room {case} wrote no post: {room_reply}"));
        assert_eq!(post.body["verifiedWords"], json!(expected), "room {case}");
    }
    module.shutdown().await;
}

#[tokio::test]
async fn runner_head_posts_answered_form_attestations_in_local_and_pending_rooms() {
    use prefrontal_core::attestation::AnswerChannel;
    use prefrontal_core::rooms::{CreateRoomInput, RoomEventKind, RoomKind};

    let f = Fixture::new(&["ask", "room"]).await;
    let store = &f.state.store;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, RUNNER, 1013).await;
    ok_text(
        "file form ask",
        &call(
            &mut module,
            route,
            "ask",
            json!({"title":"Release plan", "questions":[{
                "id":"scope", "kind":"single", "title":"Scope",
                "options":[{"id":"staging", "label":"Staging"},{"id":"all", "label":"All"}],
                "recommended":"staging"
            }]}),
        )
        .await,
    );
    let asks = codemode_head_runtime::op(
        &f.state,
        &f.head,
        crate::operations::Op::AskListPendingForUser,
        json!({"askerSessionID":"ses_caller", "callerHarness":"opencode", "state":"open"}),
    )
    .await
    .unwrap();
    let ask = asks[0]["requestID"].as_str().unwrap();
    let now = now_ms() as i64;
    store
        .request_ask_clarification(ask, "Which build?", now)
        .unwrap();
    store
        .persist_form_answers_by_at_revision_with_channel(
            ask,
            &json!({"scope":"staging"}),
            now + 1,
            Some("operator:local-direct"),
            Some(1),
            Some(AnswerChannel::DesktopApp),
        )
        .unwrap();
    assert!(store
        .mark_consumed_at_revision(ask, now + 2, Some(1))
        .unwrap());
    assert!(store
        .mark_answer_delivered_at_revision(ask, now + 2, Some(1))
        .unwrap());

    let caller = RoomIdentity::new("opencode", "ses_caller");
    for (shared, key, room_id) in [
        (false, "attest-local:1", "rm_attest-local%3A1"),
        (true, "attest-shared:1", "rm_attest-shared%3A1"),
    ] {
        if shared {
            crate::room_hub_test_support::attach(store);
            let args = json!({"action":"create", "title":"Release channel", "invitees":[]});
            let created = call_keyed(&mut module, route, "room", args, key).await;
            let text = ok_text("create shared room", &created);
            assert!(
                text.contains(&format!("Room {room_id} is being created")),
                "{text}"
            );
            assert!(store.get_room(room_id).unwrap().is_none());
        } else {
            let mut input = CreateRoomInput::meeting("Local release discussion", vec![]);
            input.room_id = Some(room_id.into());
            input.chair_agent_id = Some(f.agent_id.clone());
            input.mode = RoomKind::Channel;
            store.create_room(&caller, &input).unwrap();
        }

        let citations = if shared {
            json!([{"ask":ask,"entries":[1]}])
        } else {
            json!([{"ask":ask}])
        };
        let posted = call_keyed(
            &mut module,
            route,
            "room",
            json!({"action":"post", "room_id":room_id, "text":"Release plan confirmed", "attest":citations}),
            &format!("{key}-post"),
        )
        .await;
        ok_text(
            &format!("{room_id} post (pending create: {shared})"),
            &posted,
        );
        if shared {
            echo_room(&f);
            echo_room(&f);
        }
        let events = store.list_room_events(room_id).unwrap();
        let posts: Vec<_> = events
            .iter()
            .filter(|event| event.kind == RoomEventKind::Post)
            .collect();
        assert_eq!(posts.len(), 1, "{room_id}: {events:?}");
        let post = posts[0];
        let words = post.body["verifiedWords"].as_array().unwrap();
        assert_eq!(words.len(), if shared { 2 } else { 1 });
        assert_eq!(words[0]["ask_id"], ask);
        assert_eq!(words[0]["clarification_count"], 1);
        assert_eq!(
            words[0]["form_answers"][0]["selected_options"][0]["label"],
            "Staging"
        );
        if shared {
            assert_eq!(words[1]["kind"], "ask_clarification");
            assert_eq!(words[1]["entry_number"], 1);
            assert_eq!(words[1]["text"], "Which build?");
        }
    }
    module.shutdown().await;
}

#[tokio::test]
async fn steer_frame_claude_code_room_and_peer_attest_person_words() {
    if in_nonce_child("steer_frame_claude_code_room_and_peer_attest_person_words") {
        let cases: Vec<_> = steer_frame_claude_code::steer_frames()
            .flat_map(|sample| {
                let original = sample.entry["message"]["content"].as_str().unwrap().to_owned();
                let unframed = sample.without_host_frame();
                [(sample.entry, sample.words), (unframed, original)]
                    .map(|(entry, text)| (
                        Some(json!({"entry": entry, "part": 0})),
                        json!([{"kind":"user_message", "message_id":format!("client-steer-{}", sample.number), "part_index":0, "text":text}]),
                    ))
            })
            .collect();
        runner_head_attests("claude-code", RUNNER, &cases).await;
    }
}

async fn attest_host_text_recording(
    harness: &'static str,
    host: &[u8],
    user: &[u8],
    host_code: Option<&str>,
    message_id: &str,
    text: &str,
) {
    use prefrontal_core::attestation::{AttestationRef, TaggedMessage, VerifiedWords};
    use prefrontal_core_module::attestation::TagReadReply;

    let (f, _owner, daemon) = sending_head_on(harness, RUNNER).await;
    let mut binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    binding.plan["senders"] = json!([
        {"module":"occipital", "person":true},
        {"module":prefrontal_core::MODULE_ID, "person":true}
    ]);
    let decoded: TagReadReply = serde_json::from_slice(host).unwrap();
    assert_eq!(decoded.part, 0);
    assert!(decoded.host);
    assert_eq!(decoded.host_code.as_deref(), host_code);

    let host: Value = serde_json::from_slice(host).unwrap();
    let user: Value = serde_json::from_slice(user).unwrap();
    assert!(user.get("host").is_none());
    // Even a part that would otherwise verify must be refused when its tag
    // answer reports a host code this reader has never seen before.
    let mut marked = user.clone();
    marked["host"] = json!(true);
    marked["host_code"] = json!("future_host_origin");
    daemon
        .tag_replies
        .lock()
        .unwrap()
        .extend([host, marked, user]);

    let mut expected_reads = Vec::new();
    for (tag, key, refused) in [
        (7, "call/recorded-host", true),
        (8, "call/unknown-host-code", true),
        (9, "call/recorded-user", false),
    ] {
        let refs = [AttestationRef::UserMessage {
            user_message: TaggedMessage { tag },
        }];
        let result = f
            .state
            .manager
            .resolve_head_attestations(&binding, &refs, Some(key))
            .await;
        if refused {
            assert_eq!(
                result.unwrap_err().code,
                "attest_host_written",
                "{harness}: {key}"
            );
        } else {
            assert_eq!(
                result.unwrap(),
                [VerifiedWords::UserMessage {
                    message_id: message_id.into(),
                    part_index: 0,
                    text: text.into()
                }],
                "{harness}: {key}"
            );
        }
        expected_reads.push(json!({"tag":tag, "call_key":key}));
    }
    let calls = daemon.calls.lock().unwrap();
    let reads: Vec<_> = calls
        .iter()
        .filter(|call| call["method"] == "session.read")
        .map(|call| call["params"].clone())
        .collect();
    assert_eq!(reads, expected_reads);
}

#[tokio::test]
async fn host_text_opencode2_tag_read_attest() {
    if in_nonce_child("host_text_opencode2_tag_read_attest") {
        attest_host_text_recording(
            "opencode2",
            include_bytes!("../../../test-vectors/host-text-v1/opencode2-tag-read.json"),
            include_bytes!(
                "../../../test-vectors/opencode2-attest-v1/app-text-only.tag-read.reply.json"
            ),
            None,
            "app-message-text-1",
            "ATTEST_APP_TEXT the person's words from the app.",
        )
        .await;
    }
}

#[tokio::test]
async fn host_text_claude_code_tag_read_attest() {
    if in_nonce_child("host_text_claude_code_tag_read_attest") {
        attest_host_text_recording(
            "claude-code",
            include_bytes!("../../../test-vectors/host-text-v1/claude-code-tag-read.json"),
            include_bytes!("../../../test-vectors/claude-code-attest-v1/tag-read.json"),
            Some("safety_stop_note"),
            "person-message-1",
            "[[script:plain]] the person's original words",
        )
        .await;
    }
}

/// A runner-hosted head with its scope held by the daemon and a fake runner
/// that answers sends.
async fn sending_head() -> (Fixture, RegisteredScope, RunnerDaemon) {
    sending_head_on("opencode2", RUNNER).await
}

async fn sending_head_on(
    harness: &'static str,
    runner: &'static str,
) -> (Fixture, RegisteredScope, RunnerDaemon) {
    let f = Fixture::with_runner(harness, runner, &[], |_| {}).await;
    let scope = f.head.scope.as_ref().unwrap();
    let mut held = prefrontal_core_module::scope_owner::SyncedView::default();
    held.scopes
        .insert(scope.scope_ref.clone(), scope.scope_epoch);
    let owner = RegisteredScope(Arc::new(HeldHeadScope(tokio::sync::watch::channel(held).0)));
    prefrontal_core_module::scope_owner::set_current_scope_owner(owner.0.clone());
    let daemon =
        RunnerDaemon::start(&f.head.route_origin_path.join("subc.json"), runner, harness).await;
    (f, owner, daemon)
}

async fn send(f: &Fixture, send_id: &str) {
    // The fake runner answers `active`, which is not a delivery receipt, so
    // the prompt result is an error; the test reads what reached the runner.
    let _ = f
        .state
        .manager
        .runner_head_send_prompt(
            &f.agent_id,
            send_id,
            "Hello",
            json!({"provider":"p","model":"m"}),
        )
        .await;
}

#[tokio::test]
async fn runner_head_sends_share_one_connection_and_describe() {
    if in_nonce_child("runner_head_sends_share_one_connection_and_describe") {
        let (f, _owner, daemon) = sending_head().await;
        send(&f, "first").await;
        send(&f, "second").await;
        assert_eq!(daemon.calls_to("session.send"), 2);
        assert_eq!(
            daemon.connections.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the second send must reuse the first one's connection"
        );
        assert_eq!(daemon.calls_to("role.describe"), 1);
    }
}

#[tokio::test]
async fn a_capability_refusal_describes_the_runner_again_and_resends_once() {
    if in_nonce_child("a_capability_refusal_describes_the_runner_again_and_resends_once") {
        let (f, _owner, daemon) = sending_head().await;
        let refusal = json!({"code":"invalid_params", "message":"delivery is not served",
            "detail":{"field":"delivery"}});
        // The runner still declares what it declared: the refusal stands.
        daemon
            .send_refusals
            .lock()
            .unwrap()
            .push_back(refusal.clone());
        send(&f, "unchanged-runner").await;
        assert_eq!(daemon.calls_to("session.send"), 1);
        assert_eq!(daemon.calls_to("role.describe"), 2);
        // A runner restarted on a newer build behind the same connection: the
        // cached answer is stale, so the send is retried after a fresh description.
        daemon
            .newer_after_first_describe
            .store(true, std::sync::atomic::Ordering::SeqCst);
        daemon.send_refusals.lock().unwrap().push_back(refusal);
        send(&f, "restarted-runner").await;
        assert_eq!(daemon.calls_to("session.send"), 3);
        assert_eq!(daemon.calls_to("role.describe"), 3);
        assert_eq!(
            daemon.connections.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
    }
}

/// A Broca head's first send carries its plan. When the runner refuses it for
/// a member its restarted build doesn't serve, the resend is again a full
/// first send, and the head is adopted once it lands.
#[tokio::test]
async fn a_broca_first_send_refused_for_a_capability_is_resent_with_its_plan() {
    if in_nonce_child("a_broca_first_send_refused_for_a_capability_is_resent_with_its_plan") {
        let (f, _owner, daemon) = sending_head_on("broca", "broca").await;
        daemon
            .broca_contract
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let store = &f.state.store;
        let mut binding = store.runner_head_binding(&f.agent_id).unwrap().unwrap();
        binding.plan_identity = "plan-first-send".into();
        binding.adopted_at_ms = None;
        store.record_runner_head_plan(&binding, 2).unwrap();
        let binding = store.runner_head_binding(&f.agent_id).unwrap().unwrap();
        assert!(binding.adopted_at_ms.is_none());
        store
            .await_typed_runner_head_first_send(&binding, 3)
            .unwrap();
        daemon
            .newer_after_first_describe
            .store(true, std::sync::atomic::Ordering::SeqCst);
        daemon.send_refusals.lock().unwrap().push_back(json!({
            "code":"invalid_params", "message":"delivery is not served",
            "detail":{"field":"delivery"}}));
        send(&f, "first-send").await;
        let sends: Vec<Value> = daemon
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "session.send")
            .map(|call| call["params"].clone())
            .collect();
        assert_eq!(sends.len(), 2, "{sends:?}");
        for sent in &sends {
            assert_eq!(sent["plan"], binding.plan, "{sent}");
        }
        assert_eq!(daemon.calls_to("role.describe"), 2);
        assert!(store
            .runner_head_binding(&f.agent_id)
            .unwrap()
            .unwrap()
            .adopted_at_ms
            .is_some());
    }
}

struct SayDisplayPort {
    modules: Vec<Value>,
    limit: u64,
    reply: Value,
    writes: Mutex<Vec<Value>>,
    hold_write: bool,
    writing: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl SayDisplayPort {
    fn new() -> Self {
        Self {
            modules: vec![
                json!({"module_id":"display-test", "capabilities":{"provides":["tool-display/v1"]}}),
            ],
            limit: 16384,
            reply: json!({"result":"stored"}),
            writes: Mutex::new(Vec::new()),
            hold_write: false,
            writing: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }
}

#[subc_client_rs::async_trait]
impl prefrontal_core_module::forwarding_provider::tool_display::DisplayPort for SayDisplayPort {
    async fn server(
        &self,
    ) -> Option<prefrontal_core_module::forwarding_provider::tool_display::DisplayServer> {
        use prefrontal_core_module::forwarding_provider::tool_display::{
            display_server, DisplayServer,
        };
        display_server(&self.modules).map(|name| DisplayServer::new(name.to_owned()))
    }

    async fn request(
        &self,
        module: &str,
        request: Value,
    ) -> Result<Value, subc_client_rs::CallError> {
        assert_eq!(module, "display-test");
        match request["name"].as_str().unwrap() {
            "role.describe" => Ok(json!({"tool_display": {"max_record_bytes":self.limit,
                "max_detail_bytes":0,"max_completion_bytes":0,"loading_window_ms":1}})),
            "display.write" => {
                self.writes.lock().unwrap().push(request);
                if self.hold_write {
                    self.writing.notify_one();
                    self.release.notified().await;
                }
                Ok(self.reply.clone())
            }
            name => panic!("unexpected display request: {name}"),
        }
    }
}

fn say_caller<'a>(
    f: &'a Fixture,
    call_key: &'a str,
    carrier: &str,
) -> prefrontal_core_module::say::Caller<'a> {
    let mut route = f.head.clone();
    route.surface = RouteSurface::ToolProvider;
    route.carrier = Some(Principal::Reserved {
        module_id: carrier.into(),
    });
    let call = ToolCallEnvelope {
        name: "say".into(),
        call_key: Some(call_key.into()),
        schema_pin: json!("pin:say"),
        ..Default::default()
    };
    prefrontal_core_module::say::Caller {
        scope: f.head.scope.as_ref(),
        call_key,
        session: "ses_caller",
        harness: "broca",
        runner: Some("broca"),
        project_id: None,
        folder: Some(&f.head.route_origin_path),
        display: Some(call.say_display_record(&route).unwrap()),
    }
}

#[tokio::test]
async fn say_writes_the_upstream_chat_sample_once_before_answering() {
    let f = Fixture::with_runner("broca", "broca", &["say"], |_| {}).await;
    let port = SayDisplayPort {
        hold_write: true,
        ..SayDisplayPort::new()
    };
    let send = f.state.manager.say_call(
        say_caller(&f, "call:say:2", "runner"),
        json!({"text":"A plain message"}),
        2,
        &port,
    );
    tokio::pin!(send);
    tokio::select! {
        () = port.writing.notified() => {},
        result = &mut send => panic!("say answered before the display write: {result}"),
    }
    let pending = std::future::poll_fn(|cx| {
        std::task::Poll::Ready(std::future::Future::poll(send.as_mut(), cx).is_pending())
    })
    .await;
    assert!(pending);
    port.release.notify_one();
    let result = send.await;
    assert_eq!(result["content"][0]["text"], "sent");
    let replay = f
        .state
        .manager
        .say_call(
            say_caller(&f, "call:say:2", "runner"),
            json!({"text":"A retry"}),
            3,
            &port,
        )
        .await;
    assert_eq!(replay, result);
    let vectors: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/say-message-v1/messages.json"
    )))
    .unwrap();
    let sample: Value =
        serde_json::from_str(vectors["requests"]["chat"].as_str().unwrap()).unwrap();
    assert_eq!(*port.writes.lock().unwrap(), vec![sample]);
}

#[tokio::test]
async fn say_keeps_sent_when_message_display_cannot_be_stored() {
    let f = Fixture::with_runner("broca", "broca", &["say"], |_| {}).await;
    for (key, port, writes) in [
        (
            "say-no-display",
            SayDisplayPort {
                modules: vec![],
                ..SayDisplayPort::new()
            },
            0,
        ),
        (
            "say-too-large",
            SayDisplayPort {
                limit: 1,
                ..SayDisplayPort::new()
            },
            0,
        ),
        (
            "say-display-refused",
            SayDisplayPort {
                reply: json!({"code":"display_record_conflict"}),
                ..SayDisplayPort::new()
            },
            1,
        ),
    ] {
        let result = f
            .state
            .manager
            .say_call(
                say_caller(&f, key, "broca"),
                json!({"text":"Still visible"}),
                2,
                &port,
            )
            .await;
        assert_eq!(result["content"][0]["text"], "sent");
        assert_eq!(port.writes.lock().unwrap().len(), writes);
    }
}

#[tokio::test]
async fn say_links_a_compacted_tag_without_quoting_words_outside_the_request() {
    if !in_nonce_child("say_links_a_compacted_tag_without_quoting_words_outside_the_request") {
        return;
    }
    let vectors: Value =
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file("tag-read.json").unwrap())
            .unwrap();
    let history_request = &vectors["window_requests"][1];
    let tag = history_request["tag"].as_u64().unwrap();
    let call_key = history_request["call_key"].as_str().unwrap();
    let mut request_window = history_request.clone();
    request_window.as_object_mut().unwrap().remove("window");

    let (f, _owner, daemon) = sending_head().await;
    *daemon.compacted_tag.lock().unwrap() = Some(tag);
    let mut binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    binding.plan["senders"] = json!([{"module":"occipital", "person":true}]);
    f.state.store.record_runner_head_plan(&binding, 2).unwrap();
    let display = SayDisplayPort::new();
    let send = |call_key, tag| {
        let caller = prefrontal_core_module::say::Caller {
            harness: "opencode2",
            runner: Some(RUNNER),
            ..say_caller(&f, call_key, RUNNER)
        };
        f.state.manager.say_call(
            caller,
            json!({"text":"I’ll check.", "reply_to":tag, "quote":"Keep the rollout small."}),
            3,
            &display,
        )
    };
    let sent = send(call_key, tag).await;
    assert_eq!(
        sent["structuredContent"],
        json!({"warning":"quote_mismatch","tag":tag})
    );
    let visible = send("call-with-visible-tag", tag + 1).await;
    assert_eq!(visible["content"][0]["text"], "sent");

    let rejected_attest = crate::attestation_runtime::resolve(
        &f.state,
        &f.head,
        "ses_caller",
        Some(&json!([{"user_message":{"tag":tag}}])),
        Some(call_key),
    )
    .await
    .unwrap_err();
    assert_eq!(rejected_attest.code, "attest_tag_outside_window");

    let writes = display.writes.lock().unwrap();
    assert_eq!(writes.len(), 2);
    let body = &writes[0]["arguments"]["body"];
    assert_eq!(body["reply_to"], "runner-message");
    assert!(body.get("quote").is_none());
    assert_eq!(
        writes[1]["arguments"]["body"]["quote"],
        "Keep the rollout small."
    );

    let calls = daemon.calls.lock().unwrap();
    let tag_reads: Vec<_> = calls
        .iter()
        .filter(|call| call["method"] == "session.read")
        .map(|call| &call["params"])
        .collect();
    assert_eq!(
        tag_reads,
        [
            history_request,
            &request_window,
            &json!({"tag":tag + 1,"call_key":"call-with-visible-tag","window":"history"}),
            &json!({"tag":tag + 1,"call_key":"call-with-visible-tag"}),
            &request_window,
            history_request,
        ]
    );
}

#[tokio::test]
async fn say_links_and_quotes_a_known_tag_when_compaction_hides_it() {
    if !in_nonce_child("say_links_and_quotes_a_known_tag_when_compaction_hides_it") {
        return;
    }
    let f = Fixture::with_runner("opencode2", RUNNER, &["say"], |_| {}).await;
    let mut binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    binding.plan["senders"] = json!([{"module":"occipital", "person":true}]);
    f.state.store.record_runner_head_plan(&binding, 2).unwrap();
    let scope = f.head.scope.as_ref().unwrap();
    let mut held = prefrontal_core_module::scope_owner::SyncedView::default();
    held.scopes
        .insert(scope.scope_ref.clone(), scope.scope_epoch);
    let (held_scopes, _) = tokio::sync::watch::channel(held);
    let owner = RegisteredScope(Arc::new(HeldHeadScope(held_scopes.clone())));
    prefrontal_core_module::scope_owner::set_current_scope_owner(owner.0.clone());
    let daemon = RunnerDaemon::start(
        &f.head.route_origin_path.join("subc.json"),
        RUNNER,
        "opencode2",
    )
    .await;
    let display = SayDisplayPort::new();
    let send = |call_key, session, harness, words| {
        let caller = prefrontal_core_module::say::Caller {
            session,
            harness,
            runner: Some(RUNNER),
            ..say_caller(&f, call_key, RUNNER)
        };
        f.state.manager.say_call(
            caller,
            json!({"text":"I’ll check.", "reply_to":10658, "quote":words}),
            3,
            &display,
        )
    };
    let unknown_tag = json!({"code":"unknown_tag","message":"Tag is not in this call's view"});

    let words = "Keep the rollout small.";
    let first = send("read-visible", "ses_caller", "opencode2", words).await;
    assert_eq!(first["content"][0]["text"], "sent");
    daemon
        .tag_replies
        .lock()
        .unwrap()
        .push_back(unknown_tag.clone());
    let compacted = send("read-compacted", "ses_caller", "opencode2", words).await;
    assert_eq!(compacted["content"][0]["text"], "sent");
    assert_eq!(daemon.calls_to("session.read"), 2);
    assert_eq!(daemon.calls_to("session.head"), 2);

    for (key, session, harness) in [
        ("other-session", "ses_other", "opencode2"),
        ("other-harness", "ses_caller", "opencode"),
    ] {
        let result = send(key, session, harness, words).await;
        assert_eq!(
            result["structuredContent"],
            json!({"warning":"reply_unverified","tag":10658})
        );
    }
    assert_eq!(daemon.calls_to("session.read"), 2);

    daemon
        .tag_replies
        .lock()
        .unwrap()
        .push_back(json!({"code":"unknown_call","message":"Call is gone"}));
    let refused = send("unknown-call", "ses_caller", "opencode2", words).await;
    assert_eq!(refused["structuredContent"]["warning"], "reply_unverified");
    assert_eq!(daemon.calls_to("session.head"), 2);

    daemon
        .tag_replies
        .lock()
        .unwrap()
        .push_back(unknown_tag.clone());
    daemon
        .head_replies
        .lock()
        .unwrap()
        .push_back(json!({"code":"runner_busy","message":"Head unavailable"}));
    let no_head = send("head-unavailable", "ses_caller", "opencode2", words).await;
    assert_eq!(no_head["structuredContent"]["warning"], "reply_unverified");
    assert_eq!(daemon.calls_to("session.head"), 3);

    daemon
        .tag_replies
        .lock()
        .unwrap()
        .push_back(unknown_tag.clone());
    let rejected_attest = crate::attestation_runtime::resolve(
        &f.state,
        &f.head,
        "ses_caller",
        Some(&json!([{"user_message":{"tag":10658}}])),
        Some("strict-attest"),
    )
    .await
    .unwrap_err();
    assert_eq!(rejected_attest.code, "attest_unknown_tag");
    assert_eq!(daemon.calls_to("session.head"), 3);

    let mut rewritten_head: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/host-retry-waits-v1/opencode2-session-head.json"
    ))
    .unwrap();
    rewritten_head["history_version"] = json!(1);
    daemon
        .tag_replies
        .lock()
        .unwrap()
        .push_back(unknown_tag.clone());
    daemon
        .head_replies
        .lock()
        .unwrap()
        .push_back(rewritten_head.clone());
    let undone = send("undo-then-compaction", "ses_caller", "opencode2", words).await;
    assert_eq!(undone["structuredContent"]["warning"], "reply_unverified");
    assert_eq!(daemon.calls_to("session.head"), 4);

    let replacement = "Limit it to staging.";
    let mut entry = cortexkit_role_llm_runner::read::ReadMessage::new(
        1,
        "replacement-mid",
        json!({
            "id":"replacement-mid", "type":"user", "text":replacement, "files":[],
        }),
    )
    .with_role("user");
    entry.sender = Some("occipital".into());
    entry.client_message_id = Some("replacement-source".into());
    daemon.tag_replies.lock().unwrap().push_back(json!(
        prefrontal_core_module::attestation::TagReadReply::new(entry, 0)
    ));
    daemon
        .head_replies
        .lock()
        .unwrap()
        .push_back(rewritten_head.clone());
    let refreshed = send("reused-tag", "ses_caller", "opencode2", replacement).await;
    assert_eq!(refreshed["content"][0]["text"], "sent");
    daemon
        .tag_replies
        .lock()
        .unwrap()
        .push_back(unknown_tag.clone());
    daemon
        .head_replies
        .lock()
        .unwrap()
        .push_back(rewritten_head);
    let later = send(
        "reused-tag-compacted",
        "ses_caller",
        "opencode2",
        replacement,
    )
    .await;
    assert_eq!(later["content"][0]["text"], "sent");
    assert_eq!(daemon.calls_to("session.head"), 6);

    let writes = display.writes.lock().unwrap();
    assert_eq!(writes.len(), 9);
    for write in &writes[..2] {
        let body = &write["arguments"]["body"];
        assert_eq!(body["reply_to"], "runner-message");
        assert_eq!(body["quote"], words);
    }
    for write in &writes[2..7] {
        let body = &write["arguments"]["body"];
        assert!(body.get("reply_to").is_none());
        assert!(body.get("quote").is_none());
    }
    for write in &writes[7..] {
        let body = &write["arguments"]["body"];
        assert_eq!(body["reply_to"], "replacement-mid");
        assert_eq!(body["quote"], replacement);
    }
    drop(writes);

    let store = &f.state.store;
    let old = store
        .get_agent_row(&f.agent_id)
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let mut next = old.clone();
    next.epoch += 1;
    next.address_json =
        json!({"session":"ses_other","project_root":f.head.route_origin_path}).to_string();
    store
        .set_runner_head_residence(&f.agent_id, Some(&old), &next, 4)
        .unwrap();
    binding.native_session = "ses_other".into();
    store.record_runner_head_plan(&binding, 4).unwrap();
    let row = store.session_scope_for_agent(&f.agent_id).unwrap().unwrap();
    let record =
        prefrontal_core_module::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
    let scope = subc_protocol::scope::ScopeStamp::new(
        scope.owner.clone(),
        record.scope_ref,
        record.scope_epoch,
        record.kind,
    )
    .with_attributes(record.attributes)
    .with_parent(record.parent);
    held_scopes.send_modify(|held| {
        held.scopes
            .insert(scope.scope_ref.clone(), scope.scope_epoch);
    });
    daemon.tag_replies.lock().unwrap().push_back(unknown_tag);
    let caller = prefrontal_core_module::say::Caller {
        scope: Some(&scope),
        session: "ses_other",
        harness: "opencode2",
        runner: Some(RUNNER),
        ..say_caller(&f, "rebound-session", RUNNER)
    };
    let rebound = f
        .state
        .manager
        .say_call(
            caller,
            json!({"text":"I’ll check.", "reply_to":10658, "quote":replacement}),
            4,
            &display,
        )
        .await;
    assert_eq!(rebound["structuredContent"]["warning"], "reply_unverified");
    assert_eq!(daemon.calls_to("session.read"), 9);
    assert_eq!(daemon.calls_to("session.head"), 6);
    assert!(daemon
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["method"] == "session.read")
        .all(|call| call["params"].get("window").is_none()));
    let writes = display.writes.lock().unwrap();
    assert_eq!(writes.len(), 10);
    let last = &writes[9]["arguments"]["body"];
    assert!(last.get("reply_to").is_none());
    assert!(last.get("quote").is_none());
}

#[tokio::test]
async fn say_message_uses_verified_runner_mid_and_resolved_media_sizes() {
    if !in_nonce_child("say_message_uses_verified_runner_mid_and_resolved_media_sizes") {
        return;
    }
    let f = Fixture::with_runner("broca", "broca", &["say"], |_| {}).await;
    let mut binding = f
        .state
        .store
        .runner_head_binding(&f.agent_id)
        .unwrap()
        .unwrap();
    binding.plan["senders"] = json!([{"module":"occipital", "person":true}]);
    f.state.store.record_runner_head_plan(&binding, 2).unwrap();
    let scope = f.head.scope.as_ref().unwrap();
    let mut held = prefrontal_core_module::scope_owner::SyncedView::default();
    held.scopes
        .insert(scope.scope_ref.clone(), scope.scope_epoch);
    let owner = RegisteredScope(Arc::new(HeldHeadScope(tokio::sync::watch::channel(held).0)));
    prefrontal_core_module::scope_owner::set_current_scope_owner(owner.0.clone());
    let daemon = RunnerDaemon::start(
        &f.head.route_origin_path.join("subc.json"),
        "broca",
        "broca",
    )
    .await;

    let root = &f.head.route_origin_path;
    let image_path = root.join("preview.png");
    image::DynamicImage::new_rgb8(3, 4)
        .save(&image_path)
        .unwrap();
    let image_bytes = std::fs::read(image_path).unwrap();
    std::fs::write(root.join("note.txt"), b"notes").unwrap();
    let port = SayDisplayPort::new();
    let sent = f.state.manager.say_call(say_caller(&f, "say-verified", "broca"), json!({
        "text":"The rollout is small.", "reply_to":10658, "quote":"Keep the rollout small.",
        "media":[{"path":"preview.png"},{"path":"note.txt"}], "level":"info", "key":"rollout",
    }), 3, &port).await;
    assert_eq!(sent["content"][0]["text"], "sent");
    let unverified = f
        .state
        .manager
        .say_call(
            say_caller(&f, "say-unverified", "broca"),
            json!({"text":"A follow-up", "reply_to":0,"quote":"Unverified words"}),
            4,
            &port,
        )
        .await;
    assert_eq!(unverified["isError"], false);
    assert_eq!(
        unverified["structuredContent"],
        json!({"warning":"reply_unverified","tag":0})
    );

    let writes = port.writes.lock().unwrap();
    assert_eq!(writes.len(), 2);
    let body = &writes[0]["arguments"]["body"];
    let image_id = body["media"][0]["artifact"].as_str().unwrap();
    let file_id = body["media"][1]["artifact"].as_str().unwrap();
    assert_eq!(
        prefrontal_core_module::artifacts_v2::read_core_file(&f.state.store, image_id).unwrap(),
        image_bytes
    );
    assert_eq!(
        prefrontal_core_module::artifacts_v2::read_core_file(&f.state.store, file_id).unwrap(),
        b"notes"
    );
    assert_eq!(
        *body,
        json!({
            "v":1, "reply_to":"runner-message", "quote":"Keep the rollout small.",
            "media":[
                {"kind":"image", "artifact":image_id, "mime":"image/png", "byteCount":image_bytes.len(), "width":3, "height":4},
                {"kind":"file", "artifact":file_id, "mime":"text/plain", "byteCount":5, "name":"note.txt"},
            ],
            "level":"info", "key":"rollout", "done":false, "deliver":"none",
        })
    );
    assert_eq!(
        writes[1]["arguments"]["body"],
        json!({"v":1, "media":[], "level":"chat"})
    );
    assert!(daemon.calls.lock().unwrap().iter().any(
        |call| call["method"] == "session.read" && call["params"]["call_key"] == "say-verified"
    ));
}

#[tokio::test]
async fn runner_attestation_keeps_sender_route_mismatch_and_unscoped_refusals() {
    let f = Fixture::new(&["peer_send"]).await;
    for (harness, session, scoped, expected) in [
        (
            "opencode",
            "another-session",
            true,
            "attest_sender_route_mismatch",
        ),
        ("pi", "ses_caller", true, "attest_sender_route_mismatch"),
        (
            "alfonso",
            prefrontal_core::MODULE_ID,
            true,
            "attest_sender_route_mismatch",
        ),
        (
            "alfonso",
            prefrontal_core::MODULE_ID,
            false,
            "attest_plugin_no_runner",
        ),
        ("opencode", "ses_caller", false, "attest_plugin_no_runner"),
    ] {
        let mut route = f.head.clone();
        route.harness = harness.into();
        route.session = session.into();
        if !scoped {
            route.scope = None;
        }
        let error = crate::attestation_runtime::resolve(
            &f.state,
            &route,
            "ses_caller",
            Some(&json!([{"user_message":{"tag":10658}}])),
            Some("mismatch"),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, expected);
    }
}

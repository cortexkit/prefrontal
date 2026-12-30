use super::*;
use base64::Engine;
use prefrontal_core::ask::types::{AskRecipientKind, RecordAskInput};
use prefrontal_core_module::artifacts_v2::{self, ArtifactCaller};
use sha2::{Digest, Sha256};
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::{BindIdentity, Frame, FrameType, Principal};

mod occipital_tests;
mod provider_tests;

const SEALED: &str = "art_0000000000000001";
const SIZE: usize = 1024 * 1024 + 37;
const UNSEALED_BYTES: &[u8] = b"growing\0\xfffile";

fn payload() -> Vec<u8> {
    (0..SIZE).map(|index| (index % 256) as u8).collect()
}

struct Rig {
    handler: CoreHandler,
    module: ModuleHarness,
    phone: RouteHandle,
    root: PathBuf,
}

#[derive(Clone)]
struct ReadGateHarness {
    core: CoreHandler,
    internal_reads: bool,
}

#[subc_client_rs::async_trait]
impl ModuleHandler for ReadGateHarness {
    async fn on_bind(&self, request: &RouteBindRequest) -> BindDecision {
        self.core.on_bind(request).await
    }

    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let state = self.core.state().unwrap();
        let route = state
            .route_contexts
            .lock()
            .unwrap()
            .records
            .get(&ctx.route_handle())
            .cloned();
        if !self.internal_reads || !route.as_ref().is_some_and(|route| route.scope.is_some()) {
            return self.core.handle(ctx, body).await;
        }
        // Exercise the internal read gates without granting these raw RPCs to a scoped route.
        let request: Value = serde_json::from_slice(&body).unwrap();
        let method = request["method"].as_str().unwrap();
        let params = request["params"].clone();
        let route = route.unwrap();
        let binding = route.binding_snapshot();
        if artifact_routes::is_range_read(method) {
            let read = dispatch::artifact_range::ReadContext {
                store: &state.store,
                principal: bound_session(Some(&route)),
                binding: binding.as_ref(),
                caller_route: Some(&route),
            };
            return if method == dispatch::artifact_range::OP_STAT {
                dispatch::artifact_range::stat(params, read)
            } else {
                dispatch::artifact_range::read_range(&ctx, params, read)
            };
        }
        match codemode_head_runtime::op(
            &state,
            &route,
            crate::operations::Op::from_name(method).unwrap(),
            params,
        )
        .await
        {
            Ok(result) => result_outcome(result),
            Err(error) => error_body_outcome(error),
        }
    }
}

impl Rig {
    async fn new() -> Self {
        Self::with_read_gate(true).await
    }

    async fn with_read_gate(internal_reads: bool) -> Self {
        let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
        let module = ModuleHarness::start(
            |_| ReadGateHarness {
                core: handler.clone(),
                internal_reads,
            },
            std::iter::empty(),
        )
        .await;
        let mut rig = Self {
            handler,
            module,
            phone: RouteHandle::detached(7, 1),
            root,
        };
        rig.phone = rig
            .bind(7, "fed-phone:range-fixture", "ckios-range", true)
            .await;
        let state = rig.handler.state().unwrap();
        let store = &state.store;
        let owner = ArtifactCaller {
            agent_id: "range-owner".into(),
            project_id: Some("range-project".into()),
        };
        let sealed = artifacts_v2::create_artifact(
            json!({
                "kind": "file", "title": "range.bin", "mime": "application/octet-stream",
                "bytes_b64": base64::engine::general_purpose::STANDARD.encode(payload()),
            }),
            store,
            &owner,
        )
        .unwrap();
        let conn = rusqlite::Connection::open(rig.root.join("store.sqlite")).unwrap();
        assert_eq!(
            conn.execute(
                "UPDATE artifact SET artifact_id = ?1 WHERE artifact_id = ?2",
                rusqlite::params![SEALED, sealed["artifact_id"].as_str().unwrap()]
            )
            .unwrap(),
            1
        );
        let unsealed = artifacts_v2::create_artifact(
            json!({
                "kind": "file", "title": "growing.bin", "mime": "video/mp4",
            }),
            store,
            &owner,
        )
        .unwrap();
        let unsealed_id = unsealed["artifact_id"].as_str().unwrap();
        artifacts_v2::append_artifact(
            json!({
                "artifact_id": unsealed_id, "offset": 0,
                "bytes_b64": base64::engine::general_purpose::STANDARD.encode(UNSEALED_BYTES),
            }),
            store,
            &owner,
        )
        .unwrap();
        rig.ask("ask_range_sealed", AskRecipientKind::User, SEALED);
        rig.ask("ask_range_unsealed", AskRecipientKind::User, unsealed_id);
        rig.ask("ask_range_parent", AskRecipientKind::ParentSession, SEALED);
        rig
    }

    fn ask(&self, id: &str, recipient_kind: AskRecipientKind, artifact: &str) {
        self.handler
            .state()
            .unwrap()
            .store
            .record_with_attachments_and_artifacts(
                &RecordAskInput {
                    request_id: Some(id.into()),
                    recipient_kind,
                    asker_session_id: "range-owner-session".into(),
                    task_id: None,
                    parent_session_id: Some("parent-session".into()),
                    owner_instance_id: None,
                    question: "Read the attached file?".into(),
                    context: None,
                    why_it_matters: None,
                    reversibility: None,
                    scope: None,
                    material_damage: None,
                    refs: None,
                    default_decision: None,
                    silence_policy: None,
                    options: None,
                    answer_kind: None,
                    urgency: None,
                    blocking: Some(false),
                    asked_at: Some(1),
                },
                &[],
                &[artifact.to_string()],
                2 * 1024 * 1024,
            )
            .unwrap();
    }

    async fn bind(
        &mut self,
        channel: u16,
        harness: &str,
        session: &str,
        operator: bool,
    ) -> RouteHandle {
        let principal = if operator {
            Principal::Reserved {
                module_id: "callosum".into(),
            }
        } else {
            Principal::Direct
        };
        self.module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(channel, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    BindIdentity::new(harness, session),
                )
                .with_principal(principal),
            )
            .await
    }

    async fn call(&mut self, route: RouteHandle, request: Value) -> Frame {
        call(&mut self.module, route, request).await
    }

    async fn phone_call(&mut self, method: &str, params: Value) -> Frame {
        self.call(self.phone, json!({"method": method, "params": params}))
            .await
    }

    fn inline_ask(&self, id: &str, recipient_kind: AskRecipientKind, asker: &str) {
        self.handler
            .state()
            .unwrap()
            .store
            .record_with_attachments(
                &RecordAskInput {
                    request_id: Some(id.into()),
                    recipient_kind,
                    asker_session_id: asker.into(),
                    task_id: None,
                    parent_session_id: Some("inline-parent".into()),
                    owner_instance_id: None,
                    question: "Read the inline file?".into(),
                    context: None,
                    why_it_matters: None,
                    reversibility: None,
                    scope: None,
                    material_damage: None,
                    refs: None,
                    default_decision: None,
                    silence_policy: None,
                    options: None,
                    answer_kind: None,
                    urgency: None,
                    blocking: Some(false),
                    asked_at: Some(1),
                },
                &[prefrontal_core_store::AskAttachment {
                    title: "inline.bin".into(),
                    mime: "application/octet-stream".into(),
                    byte_count: 4,
                    content_b64: "AP+AQA==".into(),
                }],
                1024,
            )
            .unwrap();
    }

    async fn agent_route(
        &mut self,
        channel: u16,
        session: &str,
        project: Option<&str>,
    ) -> RouteHandle {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
        };
        let state = self.handler.state().unwrap();
        let machine = state.store.ensure_local_machine_binding().unwrap();
        let agent = state
            .store
            .create_agent_row(&CreateAgentRow {
                name: session.into(),
                tag: "inline authority".into(),
                role: if project.is_some() {
                    AgentRole::Hiree
                } else {
                    AgentRole::Assistant
                },
                project_id: project.map(str::to_string),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: json!({"server": "local", "session": session, "version": 1})
                        .to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        self.bind_agent(channel, session, &agent.agent_id, project)
            .await
    }

    async fn bind_agent(
        &mut self,
        channel: u16,
        session: &str,
        agent_id: &str,
        project: Option<&str>,
    ) -> RouteHandle {
        let state = self.handler.state().unwrap();
        state
            .store
            .register_head_session_scope(agent_id, 2)
            .unwrap();
        let row = state
            .store
            .session_scope_for_agent(agent_id)
            .unwrap()
            .unwrap();
        let record =
            prefrontal_core_module::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID);
        let stamp = subc_protocol::scope::ScopeStamp::new(
            Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            record.scope_ref,
            record.scope_epoch,
            record.kind,
        )
        .with_attributes(record.attributes)
        .with_parent(record.parent)
        .with_workdir(Some(self.root.to_string_lossy().into_owned()))
        .with_project_id(project.map(str::to_owned))
        .with_owner_authorized(true);
        let route = self
            .module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(channel, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    BindIdentity::new("opencode", session),
                )
                .with_principal(Principal::Reserved {
                    module_id: prefrontal_core::MODULE_ID.into(),
                })
                .with_scope(stamp),
            )
            .await;
        state
            .route_contexts
            .lock()
            .unwrap()
            .records
            .get_mut(&route)
            .unwrap()
            .classified_project_id = project.map(str::to_owned);
        route
    }

    async fn inline_call(&mut self, route: RouteHandle, method: &str, id: &str) -> Frame {
        let mut params = json!({"requestID": id, "index": 0});
        if method == "artifact.read_range" {
            params["offset"] = json!(0);
            params["length"] = json!(4);
        }
        self.call(route, json!({"method": method, "params": params}))
            .await
    }
}

#[tokio::test]
async fn scoped_raw_artifact_management_rpcs_are_refused_before_the_read_gate() {
    let mut rig = Rig::with_read_gate(false).await;
    let route = rig
        .agent_route(16, "scoped-artifact-caller", Some("pj-scoped"))
        .await;
    for method in [
        "artifact.create",
        "artifact.stat",
        "artifact.read_range",
        "ask.attachment_content",
    ] {
        let frame = rig
            .call(
                route,
                json!({"method":method,"params":{"artifactId":SEALED}}),
            )
            .await;
        error(&frame, "carrier_op_not_permitted");
    }
    rig.module.shutdown().await;
}

async fn call(module: &mut ModuleHarness, route: RouteHandle, request: Value) -> Frame {
    let corr = module
        .send_request(route, serde_json::to_vec(&request).unwrap())
        .await;
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        module.read_reply(route, corr),
    )
    .await
    .expect("artifact reply must terminate")
}

fn error(frame: &Frame, code: &str) -> Value {
    assert_eq!(frame.header.ty, FrameType::Error);
    assert!(
        !frame.header.flags.is_binary(),
        "errors must not carry FLAG_BINARY"
    );
    let body: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(body["code"], code);
    body
}

fn stat(frame: &Frame) -> Value {
    assert_eq!(frame.header.ty, FrameType::Response);
    assert!(!frame.header.flags.is_binary(), "stat must stay JSON");
    serde_json::from_slice::<Value>(&frame.body).unwrap()["result"].clone()
}

fn bytes(frame: &Frame, expected: &[u8]) {
    assert_eq!(frame.header.ty, FrameType::Response);
    assert!(
        frame.header.flags.is_binary(),
        "raw range must carry FLAG_BINARY"
    );
    assert_eq!(frame.body.as_slice(), expected);
}

fn vector(name: &str, request: Value, frame: &Frame) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/artifact-range-v1");
    let update = std::env::var_os("UPDATE_ARTIFACT_RANGE_VECTORS").is_some();
    record_range_vector(&root, update, name, request, frame);
}

fn record_range_vector(root: &Path, update: bool, name: &str, request: Value, frame: &Frame) {
    let mut value = json!({
        "request": request,
        "frame": {
            "type": if frame.header.ty == FrameType::Error { "error" } else { "response" },
            "flags": frame.header.flags.0, "binary": frame.header.flags.is_binary(),
        },
    });
    if frame.header.flags.is_binary() {
        let file = format!("{name}.bin");
        value["body"] = json!({"file": file, "size": frame.body.len(),
            "sha256": format!("{:x}", Sha256::digest(&frame.body))});
        if update {
            std::fs::create_dir_all(root).unwrap();
            std::fs::write(root.join(&file), &frame.body).unwrap();
        }
        assert_eq!(std::fs::read(root.join(file)).unwrap(), frame.body);
    } else {
        value["reply"] = serde_json::from_slice::<Value>(&frame.body).unwrap();
        if name == "stat-unsealed" {
            value["reply"]["result"]["artifactId"] = json!("<unsealed-artifact>");
        }
    }
    let encoded = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
    let path = root.join(format!("{name}.json"));
    if update {
        std::fs::create_dir_all(root).unwrap();
        std::fs::write(&path, &encoded).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), encoded);
}

async fn sample(name: &str) {
    let mut rig = Rig::new().await;
    let (method, params) = match name {
        "stat-sealed" => ("artifact.stat", json!({"artifactId": SEALED})),
        "stat-unsealed" => (
            "artifact.stat",
            json!({"requestID": "ask_range_unsealed", "index": 0}),
        ),
        "full-range" => (
            "artifact.read_range",
            json!({"artifactId": SEALED, "offset": 0, "length": 1048576}),
        ),
        "last-range" => (
            "artifact.read_range",
            json!({"requestID": "ask_range_sealed", "index": 0, "offset": 1048576, "length": 1048576}),
        ),
        "end-range" => (
            "artifact.read_range",
            json!({"artifactId": SEALED, "offset": SIZE, "length": 1048576}),
        ),
        "range-too-large" => (
            "artifact.read_range",
            json!({"artifactId": SEALED, "offset": 0, "length": 1048577}),
        ),
        _ => unreachable!(),
    };
    let request = json!({"method": method, "params": params});
    let frame = rig.call(rig.phone, request.clone()).await;
    match name {
        "stat-sealed" => assert_eq!(
            stat(&frame),
            json!({
                "artifactId": SEALED,
                "size": SIZE, "sealed": true, "sha256": format!("{:x}", Sha256::digest(payload())),
                "mime": "application/octet-stream", "title": "range.bin",
            })
        ),
        "stat-unsealed" => assert_eq!(
            stat(&frame),
            json!({
                "artifactId": rig.handler.state().unwrap().store.ask_artifact_pointers("ask_range_unsealed").unwrap()[0].artifact_id,
                "size": UNSEALED_BYTES.len(), "sealed": false, "mime": "video/mp4", "title": "growing.bin",
            })
        ),
        "full-range" => bytes(&frame, &payload()[..1048576]),
        "last-range" => bytes(&frame, &payload()[1048576..]),
        "end-range" => bytes(&frame, &[]),
        "range-too-large" => assert_eq!(
            error(&frame, "range_too_large")["detail"],
            json!({"maxLength": 1048576})
        ),
        _ => unreachable!(),
    }
    vector(name, request, &frame);
    rig.module.shutdown().await;
}

macro_rules! sample_test {
    ($test:ident, $name:literal) => {
        #[tokio::test]
        async fn $test() {
            sample($name).await;
        }
    };
}

sample_test!(artifact_range_vectors_stat_sealed, "stat-sealed");
sample_test!(artifact_range_vectors_stat_unsealed, "stat-unsealed");
sample_test!(artifact_range_vectors_full_range, "full-range");
sample_test!(artifact_range_vectors_last_range, "last-range");
sample_test!(artifact_range_vectors_end_range, "end-range");
sample_test!(artifact_range_vectors_range_too_large, "range-too-large");

#[tokio::test]
async fn desktop_ask_attachment_reads_do_not_enter_writer() {
    let mut rig = Rig::new().await;
    let desktop = rig
        .module
        .bind_route(operator_app_authority::desktop_bind_request(
            29,
            "ck-desktop",
            "ckdesk-range",
        ))
        .await;
    let state = rig.handler.state().unwrap();
    let write_entries = state.store.writer_access_call_count();

    let stat = rig
        .call(
            desktop,
            json!({"method": "artifact.stat", "params": {
                "requestID": "ask_range_sealed", "artifactId": SEALED,
            }}),
        )
        .await;
    assert_eq!(stat.header.ty, FrameType::Response);
    let stat: Value = serde_json::from_slice(&stat.body).unwrap();
    assert_eq!(
        stat["result"]["sha256"],
        format!("{:x}", Sha256::digest(payload()))
    );
    assert_eq!(
        state.store.writer_access_call_count(),
        write_entries,
        "stat must not enter the writer when the checksum is cached"
    );

    let range = rig
        .call(
            desktop,
            json!({"method": "artifact.read_range", "params": {
                "requestID": "ask_range_sealed", "artifactId": SEALED,
                "offset": 0, "length": 4,
            }}),
        )
        .await;
    assert_eq!(range.header.ty, FrameType::Response);
    assert!(range.header.flags.is_binary());
    assert_eq!(range.body.as_slice(), [0, 1, 2, 3]);
    assert_eq!(
        state.store.writer_access_call_count(),
        write_entries,
        "range must not enter the writer"
    );
    rig.module.shutdown().await;
}

#[tokio::test]
async fn paired_phone_reads_sealed_ask_attachment_from_a_temp_file() {
    let mut rig = Rig::new().await;
    let state = rig.handler.state().unwrap();
    let source = rig.root.join("capture.png");
    let original = &payload()[..52_903];
    std::fs::write(&source, original).unwrap();
    let created = artifacts_v2::create_from_read_path(
        json!({
            "kind": "file", "title": "capture.png", "mime": "image/png",
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(std::fs::read(&source).unwrap()),
        }),
        &state.store,
        &ArtifactCaller {
            agent_id: "range-owner".into(),
            project_id: Some("range-project".into()),
        },
        &source,
    )
    .unwrap();
    let artifact = created["artifact_id"].as_str().unwrap();
    let ask = "ask_range_from_temp_file";
    rig.ask(ask, AskRecipientKind::User, artifact);
    std::fs::write(&source, b"new file at the same path").unwrap();

    let frame = rig
        .phone_call("artifact.stat", json!({"artifactId": artifact}))
        .await;
    let metadata = stat(&frame);
    assert_eq!(metadata["size"], original.len());
    assert_eq!(metadata["sealed"], true);
    assert_eq!(
        metadata["sha256"],
        format!("{:x}", Sha256::digest(original))
    );
    let frame = rig
        .phone_call(
            "artifact.read_range",
            json!({"artifactId": artifact, "offset": 0, "length": original.len()}),
        )
        .await;
    bytes(&frame, original);

    // A reply with a newer copy of the file: the ask shows only that one, at index 0.
    let newer = artifacts_v2::create_from_read_path(
        json!({
            "kind": "file", "title": "capture.png", "mime": "image/png",
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(std::fs::read(&source).unwrap()),
        }),
        &state.store,
        &ArtifactCaller {
            agent_id: "range-owner".into(),
            project_id: Some("range-project".into()),
        },
        &source,
    )
    .unwrap();
    let newer = newer["artifact_id"].as_str().unwrap();
    state
        .store
        .append_ask_context_with_artifacts(ask, "Newer", &[], &[newer.into()], 2 * 1024 * 1024, 1)
        .unwrap();
    let shown = state.store.ask_artifact_refresh_candidates(ask).unwrap();
    assert_eq!(shown.len(), 1);
    let frame = rig
        .phone_call("artifact.stat", json!({"requestID": ask, "index": 0}))
        .await;
    assert_eq!(stat(&frame)["artifactId"], newer);

    state
        .store
        .update_user_ask(
            &prefrontal_core_store::UpdateUserAskInput {
                request_id: ask.into(),
                asker_session_id: "range-owner-session".into(),
                question: "Read the attached file?".into(),
                context: None,
                why_it_matters: None,
                reversibility: None,
                scope: None,
                material_damage: None,
                default_decision: None,
                options: None,
                answer_kind: None,
                urgency: None,
                silence_policy: None,
                attachments: None,
                artifact_ids: Some(vec![SEALED.to_string()]),
                at: 2,
            },
            2 * 1024 * 1024,
        )
        .unwrap();
    let current = rig
        .phone_call("artifact.stat", json!({"requestID": ask, "index": 0}))
        .await;
    assert_eq!(stat(&current)["artifactId"], SEALED);
    let historical = rig
        .phone_call(
            "artifact.read_range",
            json!({"requestID": ask, "artifactId": artifact, "offset": 0, "length": original.len()}),
        )
        .await;
    bytes(&historical, original);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn artifact_ranges_share_ask_attachment_authority_and_do_not_leak_binary_flags() {
    let mut rig = Rig::new().await;
    let state = rig.handler.state().unwrap();
    let digest = state
        .store
        .artifact(SEALED)
        .unwrap()
        .unwrap()
        .digest
        .unwrap();
    state
        .store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE artifact_blob SET sha256=NULL WHERE digest=?1",
                [&digest],
            )
        })
        .unwrap();
    for method in [
        "ask.attachment_content",
        "artifact.stat",
        "artifact.read_range",
    ] {
        let mut params = json!({"requestID": "ask_range_sealed", "index": 0});
        if method == "artifact.read_range" {
            params["offset"] = json!(0);
            params["length"] = json!(4);
        }
        let allowed = rig.phone_call(method, params.clone()).await;
        assert_eq!(
            allowed.header.ty,
            FrameType::Response,
            "{method}: {:?}",
            allowed.body
        );
        assert_eq!(
            allowed.header.flags.is_binary(),
            method == "artifact.read_range"
        );
        params["requestID"] = json!("ask_range_parent");
        error(
            &rig.phone_call(method, params.clone()).await,
            "artifact_identity_required",
        );
        params["requestID"] = json!("ask_range_unsealed");
        params["artifactId"] = json!(SEALED);
        if method == "ask.attachment_content" {
            params["artifactID"] = params["artifactId"].take();
        }
        error(&rig.phone_call(method, params).await, "invalid_request");
    }
    assert_eq!(
        state.store.artifact_blob_sha256(&digest).unwrap(),
        Some(format!("{:x}", Sha256::digest(payload())))
    );
    let spoof = rig
        .bind(8, "fed-phone:range-fixture", "ckios-spoof", false)
        .await;
    for method in ["artifact.stat", "artifact.read_range"] {
        let mut params = json!({"artifactId": SEALED, "callerOperatorAuthenticated": true});
        if method == "artifact.read_range" {
            params["offset"] = json!(0);
            params["length"] = json!(4);
        }
        let frame = rig
            .call(spoof, json!({"method": method, "params": params}))
            .await;
        error(&frame, "artifact_identity_required");
    }
    rig.module.shutdown().await;
}

#[tokio::test]
async fn artifact_ranges_read_unsealed_and_bound_offsets_and_reject_invalid_requests() {
    let mut rig = Rig::new().await;
    let unsealed = rig
        .phone_call(
            "artifact.read_range",
            json!({
                "requestID": "ask_range_unsealed", "index": 0, "offset": 0, "length": 1048576,
            }),
        )
        .await;
    bytes(&unsealed, UNSEALED_BYTES);
    for offset in [SIZE as u64, SIZE as u64 + 1, u64::MAX] {
        bytes(
            &rig.phone_call(
                "artifact.read_range",
                json!({
                    "artifactId": SEALED, "offset": offset, "length": 1,
                }),
            )
            .await,
            &[],
        );
    }
    for params in [
        json!({"artifactId": SEALED, "offset": 0, "length": 0}),
        json!({"artifactId": SEALED, "offset": 0}),
        json!({"artifactId": SEALED, "length": 1}),
        json!({"artifactId": SEALED, "offset": -1, "length": 1}),
        json!({"artifactId": SEALED, "offset": 0, "length": -1}),
        json!({"artifactId": SEALED, "offset": 0, "length": 1.5}),
    ] {
        error(
            &rig.phone_call("artifact.read_range", params).await,
            "artifact_range_invalid",
        );
    }
    for params in [
        json!({"artifactId": SEALED, "offset": 0, "length": 1, "unexpected": true}),
        json!({"artifact_id": SEALED, "offset": 0, "length": 1}),
        json!({"index": 0, "offset": 0, "length": 1}),
    ] {
        error(
            &rig.phone_call("artifact.read_range", params).await,
            "invalid_request",
        );
    }
    error(
        &rig.phone_call(
            "artifact.stat",
            json!({"artifactId": "art_0000000000000099"}),
        )
        .await,
        "artifact_unknown",
    );
    error(
        &rig.phone_call("artifact.stat", json!({"artifactId": "bad-id"}))
            .await,
        "artifact_id_invalid",
    );
    error(
        &rig.phone_call("artifact.stat", json!({"artifactId": SEALED, "offset": 0}))
            .await,
        "invalid_request",
    );
    assert_eq!(
        error(
            &rig.phone_call(
                "artifact.read_range",
                json!({
                    "artifactId": SEALED, "offset": 0, "length": u64::MAX,
                })
            )
            .await,
            "range_too_large"
        )["detail"],
        json!({"maxLength": 1048576})
    );
    let stat_after_binary = rig
        .phone_call("artifact.stat", json!({"artifactId": SEALED}))
        .await;
    assert_eq!(stat(&stat_after_binary)["size"], SIZE);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn artifact_ranges_keep_agent_project_gate_for_both_address_forms() {
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    let mut rig = Rig::new().await;
    let state = rig.handler.state().unwrap();
    let store = &state.store;
    let machine = store.ensure_local_machine_binding().unwrap();
    let agent = store
        .create_agent_row(&CreateAgentRow {
            name: "Range reader".into(),
            tag: "range tests".into(),
            role: AgentRole::Head,
            project_id: Some("pj-scoped".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: json!({"server": "local", "session": "range-reader", "version": 1})
                    .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    let owner = ArtifactCaller {
        agent_id: agent.agent_id.clone(),
        project_id: Some("pj-scoped".into()),
    };
    let own = artifacts_v2::create_artifact(json!({
        "kind": "file", "title": "mine", "mime": "application/octet-stream", "bytes_b64": "bWluZQ==",
    }), store, &owner).unwrap();
    rig.ask(
        "ask_range_own",
        AskRecipientKind::User,
        own["artifact_id"].as_str().unwrap(),
    );
    let route = rig
        .bind_agent(9, "range-reader", &agent.agent_id, Some("pj-scoped"))
        .await;
    for method in ["artifact.stat", "artifact.read_range"] {
        for mut params in [
            json!({"artifactId": own["artifact_id"]}),
            json!({"requestID": "ask_range_own", "index": 0}),
        ] {
            if method == "artifact.read_range" {
                params["offset"] = json!(0);
                params["length"] = json!(4);
            }
            let frame = rig
                .call(route, json!({"method": method, "params": params}))
                .await;
            if method == "artifact.read_range" {
                bytes(&frame, b"mine");
            } else {
                assert_eq!(stat(&frame)["size"], 4);
            }
        }
        for mut params in [
            json!({"artifactId": SEALED}),
            json!({"requestID": "ask_range_sealed", "index": 0}),
        ] {
            if method == "artifact.read_range" {
                params["offset"] = json!(0);
                params["length"] = json!(4);
            }
            let frame = rig
                .call(route, json!({"method": method, "params": params}))
                .await;
            error(&frame, "artifact_foreign_project");
        }
    }
    rig.module.shutdown().await;
}

#[test]
fn artifact_range_queries_are_served_once() {
    use subc_protocol::manifest::ManagementOperationKind;
    for name in ["artifact.stat", "artifact.read_range"] {
        let advertised: Vec<_> = served_operations()
            .into_iter()
            .filter(|op| op.name == name)
            .collect();
        assert_eq!(advertised.len(), 1);
        assert_eq!(advertised[0].kind, ManagementOperationKind::Query);
    }
}

#[tokio::test]
async fn artifact_ranges_keep_legacy_inline_attachments_readable() {
    let mut rig = Rig::new().await;
    let input = RecordAskInput {
        request_id: Some("ask_range_inline".into()),
        recipient_kind: AskRecipientKind::User,
        asker_session_id: "range-owner-session".into(),
        task_id: None,
        parent_session_id: None,
        owner_instance_id: None,
        question: "Read the legacy file?".into(),
        context: None,
        why_it_matters: None,
        reversibility: None,
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: Some(false),
        asked_at: Some(1),
    };
    rig.handler
        .state()
        .unwrap()
        .store
        .record_with_attachments(
            &input,
            &[prefrontal_core_store::AskAttachment {
                title: "legacy.bin".into(),
                mime: "application/octet-stream".into(),
                byte_count: 4,
                content_b64: "AP+AQA==".into(),
            }],
            1024,
        )
        .unwrap();
    let metadata = rig
        .phone_call(
            "artifact.stat",
            json!({"requestID": "ask_range_inline", "index": 0}),
        )
        .await;
    assert_eq!(
        stat(&metadata),
        json!({
            "size": 4, "sealed": true, "sha256": format!("{:x}", Sha256::digest([0, 255, 128, 64])),
            "title": "legacy.bin", "mime": "application/octet-stream",
        })
    );
    bytes(
        &rig.phone_call(
            "artifact.read_range",
            json!({
                "requestID": "ask_range_inline", "index": 0, "offset": 1, "length": 1048576,
            }),
        )
        .await,
        &[255, 128, 64],
    );
    rig.module.shutdown().await;
}

#[tokio::test]
async fn artifact_inline_attachments_share_artifact_ownership_authority() {
    let mut rig = Rig::new().await;
    let owner = rig.agent_route(10, "inline-owner", None).await;
    let unrelated = rig.agent_route(11, "inline-unrelated", None).await;
    let project_owner = rig
        .agent_route(12, "inline-project-owner", Some("pj-scoped"))
        .await;
    let project_peer = rig
        .agent_route(13, "inline-project-peer", Some("pj-scoped"))
        .await;
    let foreign = rig
        .agent_route(14, "inline-foreign", Some("other-project"))
        .await;
    let desktop = rig.bind(15, "fed-app:fp", "ckdesk-paired", true).await;
    let spoofed = rig.bind(16, "fed-app:fp", "ckdesk-paired", false).await;
    let empty = rig.bind(17, "fed-app:", "ckdesk-paired", true).await;
    rig.inline_ask(
        "ask_inline_user",
        AskRecipientKind::User,
        "unresolved-asker",
    );
    rig.inline_ask(
        "ask_inline_private",
        AskRecipientKind::ParentSession,
        "inline-owner",
    );
    rig.inline_ask(
        "ask_inline_project",
        AskRecipientKind::ParentSession,
        "inline-project-owner",
    );
    rig.inline_ask(
        "ask_inline_unresolved",
        AskRecipientKind::ParentSession,
        "unresolved-asker",
    );

    for (route, id) in [
        (rig.phone, "ask_inline_user"),
        (desktop, "ask_inline_user"),
        (owner, "ask_inline_private"),
        (project_owner, "ask_inline_project"),
        (project_peer, "ask_inline_project"),
    ] {
        for method in [
            "ask.attachment_content",
            "artifact.stat",
            "artifact.read_range",
        ] {
            let frame = rig.inline_call(route, method, id).await;
            match method {
                "ask.attachment_content" => {
                    assert_eq!(frame.header.ty, FrameType::Response);
                    assert!(!frame.header.flags.is_binary());
                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                    assert_eq!(body["result"]["contentB64"], "AP+AQA==");
                }
                "artifact.stat" => {
                    assert_eq!(
                        stat(&frame),
                        json!({
                            "title": "inline.bin", "mime": "application/octet-stream", "size": 4,
                            "sealed": true, "sha256": format!("{:x}", Sha256::digest([0, 255, 128, 64])),
                        })
                    );
                }
                "artifact.read_range" => bytes(&frame, &[0, 255, 128, 64]),
                _ => unreachable!(),
            }
        }
    }

    for (route, id, code) in [
        (spoofed, "ask_inline_user", "artifact_identity_required"),
        (empty, "ask_inline_user", "artifact_identity_required"),
        (unrelated, "ask_inline_private", "artifact_unauthorized"),
        (
            rig.phone,
            "ask_inline_private",
            "artifact_identity_required",
        ),
        (foreign, "ask_inline_project", "artifact_foreign_project"),
        (owner, "ask_inline_unresolved", "artifact_identity_required"),
    ] {
        let legacy = error(
            &rig.inline_call(route, "ask.attachment_content", id).await,
            code,
        );
        for method in ["artifact.stat", "artifact.read_range"] {
            let refusal = error(&rig.inline_call(route, method, id).await, code);
            assert_eq!(
                refusal["message"], legacy["message"],
                "{method} must share the legacy gate"
            );
        }
    }
    rig.module.shutdown().await;
}

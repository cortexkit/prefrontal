//! Exercise core's scope-registration publisher using the subc-daemon control handler.

use super::*;
use subc_daemon::router::OutboundFrame;
use subc_daemon::{
    ConnectionId, ControlHandler, ForwardingTable, FrameSink, ModuleSpec, Registry, RestartPolicy,
    RouteCtx, Supervisor, SupervisorHandle,
};
use subc_protocol::manifest::{
    Concurrency, ExecutionMode, IdentityScope, ModuleManifest, ProviderRole, Tool,
};
use subc_protocol::session::{ModuleControlRequestFromModule, ModuleControlResponseToModule};
use subc_protocol::{
    Flags, Frame, FrameType, ModuleHelloAckBody, ModuleHelloBody, Priority, PROTOCOL_VERSION,
};
use tokio::sync::{mpsc, Mutex as AsyncMutex};

pub mod workdir;

pub struct DaemonPort {
    pub handler: ControlHandler,
    owner: RouteCtx,
    incoming: AsyncMutex<mpsc::Receiver<OutboundFrame>>,
    capabilities: Vec<String>,
    pub syncs: Mutex<Vec<(Vec<ScopeRecord>, AcceptedSync)>>,
    legacy_direct_head: bool,
    _supervisor: Supervisor,
}

pub struct BoundHost {
    client: RouteCtx,
    _incoming: mpsc::Receiver<OutboundFrame>,
}

pub fn context(id: u64) -> (RouteCtx, mpsc::Receiver<OutboundFrame>) {
    let (tx, rx) = mpsc::channel(64);
    (
        RouteCtx {
            connection_id: ConnectionId::new(id),
            egress: FrameSink::new(tx),
        },
        rx,
    )
}

pub fn frame(ty: FrameType, value: impl serde::Serialize) -> Frame {
    Frame::build(
        ty,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        77,
        serde_json::to_vec(&value).unwrap(),
    )
    .unwrap()
}

impl DaemonPort {
    async fn scope_status(&self, scope_ref: &str) -> subc_protocol::scope::ScopeStatus {
        let ModuleControlResponseToModule::ScopeDescribe { status, .. } = self
            .rpc(ModuleControlRequestFromModule::ScopeDescribe {
                owner: reserved(CORE),
                scope_ref: scope_ref.into(),
            })
            .await
            .unwrap()
        else {
            panic!("unexpected describe reply")
        };
        status
    }
    async fn new() -> Arc<Self> {
        Self::with_wall_clock(None).await
    }

    /// Use the Direct carrier older core releases published to test how those
    /// hosts open routes and hold an epoch with a bind proof from core.
    async fn with_legacy_direct_head() -> Arc<Self> {
        let mut port = Self::new().await;
        Arc::get_mut(&mut port).unwrap().legacy_direct_head = true;
        port
    }

    async fn with_wall_clock(clock: Option<Arc<std::sync::atomic::AtomicU64>>) -> Arc<Self> {
        let registry = Arc::new(Registry::default());
        let handle = SupervisorHandle::new();
        let supervisor = Supervisor::new(Arc::clone(&registry), RestartPolicy::default())
            .with_handle(handle.clone());
        supervisor
            .supervise_configured(
                ModuleSpec {
                    carry_containment: false,
                    script: None,
                    module_id: CORE.into(),
                    program: "/nonexistent/scope-registration-test".into(),
                    args: vec![],
                    env: vec![],
                    reserved: true,
                    reserved_prefixes: vec![],
                    protocol: serde_json::from_value(serde_json::json!("subc")).unwrap(),
                    overlap: Default::default(),
                },
                false,
            )
            .unwrap();
        handle.set_spawn_nonce(CORE, "core-nonce".into());
        handle.set_reserved_nonce(CORE, "core-nonce".into());
        supervisor
            .supervise_configured(
                ModuleSpec {
                    carry_containment: false,
                    script: None,
                    module_id: "broca".into(),
                    program: "/nonexistent/scope-registration-test".into(),
                    args: vec![],
                    env: vec![],
                    reserved: true,
                    reserved_prefixes: vec![],
                    protocol: serde_json::from_value(serde_json::json!("subc")).unwrap(),
                    overlap: Default::default(),
                },
                false,
            )
            .unwrap();
        handle.set_spawn_nonce("broca", "broca-nonce".into());
        handle.set_reserved_nonce("broca", "broca-nonce".into());
        let handler =
            ControlHandler::with_forwarding(registry, Arc::new(ForwardingTable::default()))
                .with_supervisor(handle)
                .with_scope_authority_owners(vec![
                    prefrontal_core::MODULE_ID.into(),
                    prefrontal_core::LEGACY_MODULE_ID.into(),
                ]);
        let handler = match clock {
            Some(clock) => handler.with_wall_clock(move || clock.load(Ordering::SeqCst)),
            None => handler,
        };
        let (owner, mut incoming) = context(1);
        let manifest = ModuleManifest::builder(CORE, "0.0.0")
            .protocol_ver(PROTOCOL_VERSION)
            .provides(vec![ProviderRole::ToolProvider {
                tools: vec![Tool {
                    name: "fixture".into(),
                    description: None,
                    execution_mode: ExecutionMode::Pure,
                    schema: serde_json::json!({"type":"object"}),
                }],
                identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
                concurrency: Concurrency::ModuleManaged,
                emits_push: true,
                sub_supervises: false,
            }])
            .build();
        let responses = handler
            .handle_control_frame(
                &owner,
                frame(
                    FrameType::Hello,
                    ModuleHelloBody {
                        module_capabilities: None,
                        resume_token: None,
                        manifest,
                        protocol_ver: PROTOCOL_VERSION,
                        control_ops: None,
                        launch_nonce: Some("core-nonce".into()),
                    },
                ),
            )
            .await
            .unwrap();
        assert!(responses.is_empty());
        let ack: ModuleHelloAckBody =
            serde_json::from_slice(&incoming.recv().await.unwrap().frame.body).unwrap();
        Arc::new(Self {
            handler,
            owner,
            incoming: AsyncMutex::new(incoming),
            capabilities: ack.subc_capabilities,
            syncs: Mutex::new(Vec::new()),
            legacy_direct_head: false,
            _supervisor: supervisor,
        })
    }

    async fn rpc(
        &self,
        request: ModuleControlRequestFromModule,
    ) -> Result<ModuleControlResponseToModule, ScopeCallError> {
        let responses = self
            .handler
            .handle_control_frame(&self.owner, frame(FrameType::Request, request))
            .await
            .unwrap();
        assert_eq!(responses.len(), 1);
        if responses[0].header.ty == FrameType::Error {
            let error: subc_protocol::ErrorBody =
                serde_json::from_slice(&responses[0].body).unwrap();
            eprintln!("daemon control refusal code={}", error.code);
            return Err(ScopeCallError::Refused {
                code: error.code,
                message: "daemon refused test publication".into(),
                detail: error.detail,
            });
        }
        let reply = serde_json::from_slice(&responses[0].body).unwrap();
        if let ModuleControlResponseToModule::ScopeApply { results, .. } = &reply {
            for result in results
                .iter()
                .filter(|r| r.outcome == ScopeRecordOutcome::Refused)
            {
                eprintln!(
                    "daemon record refusal code={}",
                    result.code.as_deref().unwrap_or("unknown")
                );
            }
        }
        Ok(reply)
    }

    async fn open(
        &self,
        connection: u64,
        selector: subc_protocol::scope::ScopeSelector,
        reserved: bool,
        root: &std::path::Path,
    ) -> BoundHost {
        self.open_as(
            connection,
            selector,
            reserved.then_some(CORE),
            root,
            "ses_head",
        )
        .await
    }

    async fn open_as(
        &self,
        connection: u64,
        selector: subc_protocol::scope::ScopeSelector,
        carrier: Option<&str>,
        root: &std::path::Path,
        session: &str,
    ) -> BoundHost {
        let (client, mut rx) = context(connection);
        let mut request = serde_json::json!({"op":"route.open", "target":{"kind":"tool_provider","module_id":CORE},
            "identity":{"project_root":root,"harness":if carrier == Some("broca") { "runner" } else { "opencode" },"session":session},"scope":selector});
        if let Some(carrier) = carrier {
            request["consumer_identity"] = serde_json::json!({"module_id":carrier,"launch_nonce":if carrier == CORE { "core-nonce" } else { "broca-nonce" }});
        }
        let handler = self.handler.clone();
        let opened = client.clone();
        let task = tokio::spawn(async move {
            handler
                .handle_control_frame(&opened, frame(FrameType::Request, request))
                .await
                .unwrap()
        });
        let bind = tokio::time::timeout(Duration::from_secs(2), async {
            let mut incoming = self.incoming.lock().await;
            loop {
                let frame = incoming
                    .recv()
                    .await
                    .expect("module sink remains live")
                    .frame;
                if frame.header.ty == FrameType::Request {
                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                    if body["op"] == "route.bind" {
                        break frame;
                    }
                }
            }
        })
        .await
        .expect("provider receives route.bind");
        let ack = Frame::build(
            FrameType::Response,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            bind.header.corr,
            serde_json::to_vec(&subc_protocol::session::ModuleControlResponse::RouteBindAck {})
                .unwrap(),
        )
        .unwrap();
        self.handler
            .handle_control_frame(&self.owner, ack)
            .await
            .unwrap();
        let replies = task.await.unwrap();
        assert!(replies.is_empty());
        let reply = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply.frame.header.ty, FrameType::Response);
        BoundHost {
            client,
            _incoming: rx,
        }
    }
}

#[async_trait]
impl ScopeSyncPort for Arc<DaemonPort> {
    async fn scope_metadata(
        &self,
        owner: Principal,
        scope_ref: String,
    ) -> Result<Option<subc_protocol::scope::ScopeStamp>, ScopeCallError> {
        let ModuleControlResponseToModule::ScopeDescribe { scope, .. } = self
            .rpc(ModuleControlRequestFromModule::ScopeDescribe { owner, scope_ref })
            .await?
        else {
            panic!("unexpected describe reply")
        };
        Ok(scope)
    }
    async fn scope_epoch(
        &self,
        owner: Principal,
        scope_ref: String,
    ) -> Result<Option<u64>, ScopeCallError> {
        let reply = self
            .rpc(ModuleControlRequestFromModule::ScopeDescribe { owner, scope_ref })
            .await?;
        let ModuleControlResponseToModule::ScopeDescribe { scope_epoch, .. } = reply else {
            panic!("unexpected describe reply")
        };
        Ok(scope_epoch)
    }
    async fn scope_sync(
        &self,
        generation: u64,
        mut scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        if self.legacy_direct_head {
            let [head] = scopes.as_mut_slice() else {
                panic!("expected one legacy head");
            };
            assert_eq!(head.kind, ScopeKind::Head);
            head.carriers.insert(0, bare(Principal::Direct));
        }
        let sent = scopes.clone();
        let ModuleControlResponseToModule::ScopeSync {
            generation,
            results,
            ended,
        } = self
            .rpc(ModuleControlRequestFromModule::ScopeSync { generation, scopes })
            .await?
        else {
            panic!("unexpected sync reply")
        };
        let accepted = AcceptedSync {
            generation,
            results,
            ended,
        };
        self.syncs.lock().unwrap().push((sent, accepted.clone()));
        Ok(accepted)
    }
    async fn scope_apply(
        &self,
        generation: u64,
        change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        let (upsert, end) = match change {
            RunScopeChange::Open(record) => (vec![record], vec![]),
            RunScopeChange::End(record) => (vec![], vec![record]),
        };
        let ModuleControlResponseToModule::ScopeApply {
            generation,
            results,
            end_results,
            ended,
        } = self
            .rpc(ModuleControlRequestFromModule::ScopeApply {
                generation,
                upsert,
                end,
            })
            .await?
        else {
            panic!("unexpected apply reply")
        };
        Ok(AcceptedApply {
            generation,
            results,
            end_results,
            ended,
        })
    }
}

#[tokio::test]
async fn scope_owner_ends_previously_registered_flow_scopes_on_its_first_sync() {
    use subc_protocol::scope::ScopeStatus;

    let fixture = Fixture::new("retire-core-flow-scopes");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let now = now_ms();
    let legacy_rows = [1, 2].map(|version| prefrontal_core_store::flow_scope::FlowScopeRow {
        flow_id: "versioned-flow".into(),
        version,
        code_hash: "0".repeat(64),
        install_id: format!("legacy-{version}"),
        scope_ref: format!("{version:032x}"),
        scope_epoch: 1,
        agent_id: None,
        targets: vec![CORE.into()],
    });
    let legacy_records = legacy_rows
        .iter()
        .map(|row| {
            ScopeRecord::new(row.scope_ref.clone(), row.scope_epoch, ScopeKind::Head)
                .with_carriers(vec![targeted("basal", &[CORE])])
                .with_attributes(
                    ScopeAttributes::new()
                        .with_flow_id(Some(row.flow_id.clone()))
                        .with_flow_version(Some(row.version as u64))
                        .with_flow_code_hash(Some(row.code_hash.clone()))
                        .with_flow_install_id(Some(row.install_id.clone())),
                )
        })
        .collect();
    let port = DaemonPort::new().await;
    let seeded = port.scope_sync(1, legacy_records).await.unwrap();
    assert_eq!(seeded.results.len(), 2);
    for row in &legacy_rows {
        assert_eq!(port.scope_status(&row.scope_ref).await, ScopeStatus::Live);
    }

    let owner = ScopeOwner::new(fixture.store().clone(), port.clone(), CORE)
        .with_flow_catalog_port(Arc::new(FakePort::default()));
    assert!(
        matches!(owner.sync_once(now).await, SyncOutcome::Sent { ref refused, .. } if refused.is_empty())
    );
    for row in &legacy_rows {
        assert_eq!(port.scope_status(&row.scope_ref).await, ScopeStatus::Ended);
    }
    let head_ref = {
        let syncs = port.syncs.lock().unwrap();
        let (sent, accepted) = &syncs[1];
        assert_eq!(accepted.ended.len(), 2);
        assert_eq!(sent.len(), 1);
        assert!(sent[0].attributes.flow_id.is_none());
        assert_eq!(sent[0].attributes.agent_id.as_deref(), Some("agent_head"));
        sent[0].scope_ref.clone()
    };
    assert_eq!(port.scope_status(&head_ref).await, ScopeStatus::Live);
    assert_eq!(owner.sync_once(now).await, SyncOutcome::Unchanged);
}

#[tokio::test]
async fn released_daemon_registers_and_removes_a_flow_read_child() {
    let (fixture, row) = registration_fixture("daemon-flow-read");
    let port = DaemonPort::new().await;
    let mut owner = ScopeOwner::new(Arc::clone(fixture.store()), port.clone(), CORE)
        .with_scope_apply_supported(true);
    owner.coordinator = fixture.coordinator.clone();
    let owner = Arc::new(owner);
    assert!(matches!(
        owner.sync_once(now_ms()).await,
        SyncOutcome::Sent { .. }
    ));
    let mut read = crate::flow_read_scope::ReadScope::for_tool(
        Some(owner),
        &reserved("basal"),
        "flow",
        ScopeParent::new(reserved(CORE), row.scope_ref.clone(), row.scope_epoch),
        scope_record(&row, CORE).attributes,
        "daemon-call",
        now_ms() as u64 + 30_000,
        tokio::time::Instant::now() + Duration::from_secs(30),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        port.scope_epoch(reserved(CORE), read.record.scope_ref.clone())
            .await
            .unwrap(),
        Some(1)
    );
    read.close().await;
    assert!(matches!(
        port.rpc(ModuleControlRequestFromModule::ScopeDescribe {
            owner: reserved(CORE),
            scope_ref: read.record.scope_ref.clone(),
        })
        .await
        .unwrap(),
        ModuleControlResponseToModule::ScopeDescribe {
            status: subc_protocol::scope::ScopeStatus::Ended,
            ..
        }
    ));
}

#[tokio::test]
async fn released_daemon_expires_a_flow_read_child_without_core_cleanup() {
    let (fixture, row) = registration_fixture("daemon-flow-read-expiry");
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(now_ms() as u64));
    let port = DaemonPort::with_wall_clock(Some(clock.clone())).await;
    let mut owner = ScopeOwner::new(Arc::clone(fixture.store()), port.clone(), CORE)
        .with_scope_apply_supported(true);
    owner.coordinator = fixture.coordinator.clone();
    let owner = Arc::new(owner);
    assert!(matches!(
        owner.sync_once(now_ms()).await,
        SyncOutcome::Sent { .. }
    ));
    let mut read = crate::flow_read_scope::ReadScope::for_tool(
        Some(owner.clone()),
        &reserved("basal"),
        "flow",
        ScopeParent::new(reserved(CORE), row.scope_ref.clone(), row.scope_epoch),
        scope_record(&row, CORE).attributes,
        "daemon-expiring-call",
        now_ms() as u64 + 1_000,
        tokio::time::Instant::now() + Duration::from_secs(1),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        port.scope_epoch(reserved(CORE), read.record.scope_ref.clone())
            .await
            .unwrap(),
        Some(1)
    );
    // Keep ReadScope alive and send no end record. Advancing the daemon's clock
    // and applying an empty delta drives its expiry processing, not core cleanup.
    clock.store(read.record.expires_at_ms.unwrap(), Ordering::SeqCst);
    port.rpc(ModuleControlRequestFromModule::ScopeApply {
        generation: owner.next_generation(now_ms()),
        upsert: vec![],
        end: vec![],
    })
    .await
    .unwrap();
    assert!(matches!(
        port.rpc(ModuleControlRequestFromModule::ScopeDescribe {
            owner: reserved(CORE),
            scope_ref: read.record.scope_ref.clone(),
        })
        .await
        .unwrap(),
        ModuleControlResponseToModule::ScopeDescribe {
            status: subc_protocol::scope::ScopeStatus::Ended,
            ..
        }
    ));
    read.close().await;
}

#[tokio::test]
async fn released_daemon_accepts_legacy_registration_without_a_hash_for_v1_only_readers() {
    let (fixture, row) = registration_fixture("daemon-v1-reader");
    let port = DaemonPort::with_legacy_direct_head().await;
    assert!(port
        .capabilities
        .iter()
        .any(|c| c == crate::scope_bind_proof::CAP_SCOPE_REPLACE_IF_IDLE_V1));
    let capabilities = crate::scope_bind_proof::Capabilities::from_advertised(&[
        crate::scope_bind_proof::CAP_SCOPE_BIND_PROOF_V1.into(),
        crate::scope_bind_proof::CAP_SCOPE_REPLACE_IF_IDLE_V1.into(),
    ]);
    let mut owner = ScopeOwner::new(Arc::clone(fixture.store()), Arc::clone(&port), CORE)
        .with_scope_apply_supported(true)
        .with_bind_proof_supported(capabilities.bind_proof)
        .with_replace_if_idle_supported(capabilities.replace_if_idle);
    owner.coordinator = Arc::clone(&fixture.coordinator);
    let reply = owner
        .register_test_head_scope(
            row.scope_ref.clone(),
            row.scope_epoch,
            Some(crate::scope_bind_proof::BindProofSupport::V1),
        )
        .await
        .unwrap();
    assert!(reply.bind_proof.is_none());
    assert_eq!(
        fixture
            .store()
            .head_scope_bind_proof_sha256(&row.scope_ref, reply.scope.scope_epoch)
            .unwrap(),
        None
    );
    let selector = subc_protocol::scope::ScopeSelector::new(
        Principal::Reserved {
            module_id: CORE.into(),
        },
        row.scope_ref.clone(),
        Some(reply.scope.scope_epoch),
    );
    let host = port.open(10, selector, false, fixture.scratch.path()).await;
    let refusal = owner
        .register_test_head_scope(
            row.scope_ref,
            reply.scope.scope_epoch,
            Some(crate::scope_bind_proof::BindProofSupport::V1),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, crate::scope_bind_proof::EPOCH_IN_USE);
    port.handler
        .cleanup_connection(host.client.connection_id)
        .unwrap();
}

#[tokio::test]
async fn released_daemon_refuses_live_host_rotation_and_allows_proofless_core_carriers() {
    use crate::scope_bind_proof::{self, BindProofSupport, Capabilities};
    use subc_protocol::scope::ScopeSelector;
    let (fixture, row) = registration_fixture("daemon-bind-proof");
    let port = DaemonPort::with_legacy_direct_head().await;
    let capabilities = Capabilities::from_advertised(&port.capabilities);
    assert!(
        capabilities.replace_if_idle,
        "released daemon must advertise atomic idle replacement"
    );
    assert!(
        capabilities.bind_proof,
        "this contract requires the reserved-carrier v2 exemption"
    );
    let mut owner = ScopeOwner::new(Arc::clone(fixture.store()), Arc::clone(&port), CORE)
        .with_scope_apply_supported(true)
        .with_bind_proof_supported(capabilities.bind_proof)
        .with_replace_if_idle_supported(capabilities.replace_if_idle);
    owner.coordinator = Arc::clone(&fixture.coordinator);
    let legacy = owner
        .register_test_head_scope(row.scope_ref.clone(), row.scope_epoch, None)
        .await
        .unwrap();
    assert!(legacy.bind_proof.is_none());
    assert_eq!(
        fixture
            .store()
            .head_scope_bind_proof_sha256(&row.scope_ref, legacy.scope.scope_epoch)
            .unwrap(),
        None
    );
    let legacy_host = port
        .open(
            5,
            ScopeSelector::new(
                Principal::Reserved {
                    module_id: CORE.into(),
                },
                row.scope_ref.clone(),
                Some(legacy.scope.scope_epoch),
            ),
            false,
            fixture.scratch.path(),
        )
        .await;
    let refused_upgrade = owner
        .register_test_head_scope(
            row.scope_ref.clone(),
            legacy.scope.scope_epoch,
            Some(BindProofSupport::V1),
        )
        .await
        .unwrap_err();
    assert_eq!(refused_upgrade.code, scope_bind_proof::EPOCH_IN_USE);
    assert_eq!(
        fixture
            .store()
            .head_scope_bind_proof_sha256(&row.scope_ref, legacy.scope.scope_epoch)
            .unwrap(),
        None
    );
    port.handler
        .cleanup_connection(legacy_host.client.connection_id)
        .unwrap();
    let first = owner
        .register_test_head_scope(
            row.scope_ref.clone(),
            legacy.scope.scope_epoch,
            Some(BindProofSupport::V1),
        )
        .await
        .unwrap();
    let proof = serde_json::to_value(&first).unwrap()["bind_proof"]
        .as_str()
        .unwrap()
        .to_owned();
    let selector = ScopeSelector::new(
        Principal::Reserved {
            module_id: CORE.into(),
        },
        row.scope_ref.clone(),
        Some(first.scope.scope_epoch),
    );
    let host = port
        .open(
            10,
            selector
                .clone()
                .with_bind_proof(Some(proof.clone()))
                .with_hold_presence(true),
            false,
            fixture.scratch.path(),
        )
        .await;
    let _core = port
        .open(
            11,
            selector.with_hold_presence(true),
            true,
            fixture.scratch.path(),
        )
        .await;
    let old_hash = fixture
        .store()
        .head_scope_bind_proof_sha256(&row.scope_ref, first.scope.scope_epoch)
        .unwrap();
    let refusal = owner
        .register_test_head_scope(
            row.scope_ref.clone(),
            first.scope.scope_epoch,
            Some(BindProofSupport::V1),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, scope_bind_proof::EPOCH_IN_USE);
    assert!(refusal.detail.is_none());
    assert!(!serde_json::to_string(&refusal).unwrap().contains(&proof));
    assert_eq!(
        fixture
            .store()
            .head_scope_bind_proof_sha256(&row.scope_ref, first.scope.scope_epoch)
            .unwrap(),
        old_hash
    );
    port.handler
        .cleanup_connection(host.client.connection_id)
        .unwrap();
    let next = owner
        .register_test_head_scope(
            row.scope_ref.clone(),
            first.scope.scope_epoch,
            Some(BindProofSupport::V1),
        )
        .await
        .unwrap();
    assert!(next.scope.scope_epoch > first.scope.scope_epoch);
    assert_ne!(serde_json::to_value(next).unwrap()["bind_proof"], proof);
}

#[tokio::test]
async fn direct_head_cannot_register_even_with_its_current_bind_proof() {
    use crate::host_scope::validate_register;

    let (fixture, row) = registration_fixture("daemon-refuse-direct-registration");
    let port = DaemonPort::new().await;
    let mut owner = ScopeOwner::new(Arc::clone(fixture.store()), Arc::clone(&port), CORE)
        .with_scope_apply_supported(true)
        .with_bind_proof_supported(true)
        .with_replace_if_idle_supported(true);
    owner.coordinator = Arc::clone(&fixture.coordinator);
    let admit = |params| {
        validate_register(
            fixture.store(),
            params,
            Some(("opencode", "ses_head", Some(&Principal::Direct))),
        )
    };
    let installed = owner
        .register_test_head_scope(
            row.scope_ref.clone(),
            row.scope_epoch,
            Some(crate::scope_bind_proof::BindProofSupport::V1),
        )
        .await
        .unwrap();
    let proof = serde_json::to_value(&installed.bind_proof.unwrap()).unwrap();
    let store = fixture.store();
    assert!(store.runner_head_binding("agent_head").unwrap().is_none());
    let before = store
        .session_scope_for_ref(&row.scope_ref)
        .unwrap()
        .unwrap();
    let floor = store.session_scope_epoch_floor(&row.scope_ref).unwrap();
    let hash = store
        .head_scope_bind_proof_sha256(&row.scope_ref, before.scope_epoch)
        .unwrap();
    assert!(hash.is_some());
    let syncs = port.syncs.lock().unwrap().len();
    let mut request = json!({"harness":"opencode","session":"ses_head","bind_proof":"v1"});
    assert_eq!(
        admit(request.clone()).unwrap_err().code,
        "scope_register_not_permitted"
    );
    request["previous_bind_proof"] = proof;
    assert_eq!(
        admit(request).unwrap_err().code,
        "scope_register_not_permitted"
    );
    assert!(store
        .pending_head_scope_registration(&row.scope_ref)
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .session_scope_for_ref(&row.scope_ref)
            .unwrap()
            .unwrap(),
        before
    );
    assert_eq!(
        store.session_scope_epoch_floor(&row.scope_ref).unwrap(),
        floor
    );
    assert_eq!(
        store
            .head_scope_bind_proof_sha256(&row.scope_ref, before.scope_epoch)
            .unwrap(),
        hash
    );
    assert_eq!(port.syncs.lock().unwrap().len(), syncs);
}

#[tokio::test]
async fn a_confirmed_end_keeps_the_sync_baseline_with_the_real_daemon() {
    let (fixture, row) = registration_fixture("daemon-end-baseline");
    let port = DaemonPort::new().await;
    let mut owner = ScopeOwner::new(Arc::clone(fixture.store()), port.clone(), CORE)
        .with_scope_apply_supported(true);
    owner.coordinator = fixture.coordinator.clone();
    let owner = Arc::new(owner);
    assert!(matches!(
        owner.sync_once(now_ms()).await,
        SyncOutcome::Sent { .. }
    ));
    let mut read = crate::flow_read_scope::ReadScope::for_tool(
        Some(owner.clone()),
        &reserved("basal"),
        "flow",
        ScopeParent::new(reserved(CORE), row.scope_ref.clone(), row.scope_epoch),
        scope_record(&row, CORE).attributes,
        "read-call",
        now_ms() as u64 + 30_000,
        tokio::time::Instant::now() + Duration::from_secs(30),
    )
    .await
    .unwrap()
    .unwrap();
    // Let any change from the open settle before measuring the close.
    owner.sync_once(now_ms()).await;
    assert_eq!(owner.sync_once(now_ms()).await, SyncOutcome::Unchanged);
    let full_syncs = port.syncs.lock().unwrap().len();

    read.close().await;
    assert_eq!(
        owner.sync_once(now_ms()).await,
        SyncOutcome::Unchanged,
        "the daemon confirmed the end; it must not cost a full scope.sync"
    );
    assert_eq!(port.syncs.lock().unwrap().len(), full_syncs);
}

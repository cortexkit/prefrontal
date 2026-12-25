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
use tokio::sync::mpsc;

pub mod workdir;

pub struct DaemonPort {
    pub handler: ControlHandler,
    owner: RouteCtx,
    /// Held so the module's connection stays open.
    _incoming: mpsc::Receiver<OutboundFrame>,
    capabilities: Vec<String>,
    pub syncs: Mutex<Vec<(Vec<ScopeRecord>, AcceptedSync)>>,
    _supervisor: Supervisor,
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
    async fn new() -> Arc<Self> {
        Self::with_wall_clock(None).await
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
            _incoming: incoming,
            capabilities: ack.subc_capabilities,
            syncs: Mutex::new(Vec::new()),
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
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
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

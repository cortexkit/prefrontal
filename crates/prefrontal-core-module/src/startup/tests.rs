use super::*;
use std::time::Duration;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

const SLOW_RECOVERY: Duration = Duration::from_secs(20);
const BIND_DEADLINE: Duration = Duration::from_secs(12);
const CATALOG_UPDATE: &str = subc_protocol::session::MODULE_TO_SUBC_OP_CATALOG_UPDATE;

fn prepare_non_breaker_startup(
    label: &str,
) -> (
    prefrontal_test_support::ScratchDir,
    CoreHandler,
    PreparedStartup,
) {
    let scratch = prefrontal_test_support::ScratchDir::new(label);
    let path = scratch.path().join("core.sqlite");
    let descriptor = prefrontal_core_store::dev_descriptor(label, path.to_string_lossy());
    let handler = CoreHandler::new(
        PREFRONTAL_MODULE_ID.to_owned(),
        scratch.path().join("missing-connection.json"),
        RequestLedger::new(),
        ProjectsRegistryConfig::default(),
    );
    let prepared = handler
        .prepare_startup(&descriptor, path, &BootDecision::Normal, None)
        .unwrap();
    (scratch, handler, prepared)
}

fn user_view(effective: Value) -> subc_protocol::config::ConfigView {
    subc_protocol::config::ConfigView::new(
        1,
        effective,
        Default::default(),
        vec![],
        subc_protocol::config::ConfigStatus::Unstamped,
    )
}

/// A runner whose model list is withdrawn.
struct Withdrawn;

#[async_trait::async_trait]
impl prefrontal_base::inbox::runner_head::RunnerHeadSender for Withdrawn {
    async fn send(&self, _: &str, _: Value) -> Result<Value, subc_protocol::ErrorBody> {
        Err(subc_protocol::ErrorBody::new("catalog_withdrawn", ""))
    }
}

/// Deliver one message to a head on that runner. Returns whether a hold keeps it.
async fn holds_a_refused_message(prepared: &PreparedStartup) -> bool {
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    use prefrontal_core_store::inbox::{
        head_catalog::{HeadCatalogKind, HeadCatalogScope},
        ActivityObservation, BytesCommit, ClaimReply, ClaimTrigger, InboxClaim, InboxContext,
        InboxTarget, RenderedMember,
    };
    use prefrontal_core_store::runner_head::RunnerHeadBinding;

    let store = &prepared.store;
    let head = "startup-catalog-head";
    store
        .register_inbox_test_head(head, "opencode", "ses_startup_catalog")
        .unwrap();
    store
        .record_runner_head_plan(
            &RunnerHeadBinding {
                agent_id: head.into(),
                runner_module: "fixture-runner".into(),
                harness: "opencode".into(),
                native_session: "ses_startup_catalog".into(),
                project_root: "/startup-catalog".into(),
                model: json!({"provider":"fixture", "model":"fixture"}),
                plan: json!({}),
                plan_identity: "fixture-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    store
        .mark_runner_head_adopted(head, "fixture-plan", 1)
        .unwrap();
    let target = InboxTarget::Head(head.into());
    let item = store
        .inbox_insert(
            &InboxContext::core("fixture_notice", Attention::Wake),
            &target,
            &Notice::new("message", Content::text("Fixture input"), Attention::Wake),
            &[],
            2,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let ClaimReply::Claimed(claim) = store
        .inbox_claim(&InboxClaim {
            expected_residence_epoch: store
                .inbox_target_residence(&target)
                .unwrap()
                .unwrap()
                .epoch,
            target,
            candidate_ids: vec![item.clone()],
            trigger: ClaimTrigger::UserInput,
            observation: ActivityObservation {
                boot_id: "startup-catalog".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: 3,
        })
        .unwrap()
    else {
        panic!("expected the message to be claimed")
    };
    let id = claim.attempt.attempt_id;
    store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: id.clone(),
            members: vec![RenderedMember {
                item_id: item,
                kept: true,
                render_failed: false,
                counted_only: false,
            }],
            bytes: b"fixture".to_vec(),
            bytes_hash: "fixture".into(),
            wire_request: json!({"send_id":claim.attempt.send_id}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: 4,
        })
        .unwrap();
    assert!(store.inbox_mark_sending(&id, 5).unwrap());
    let attempt = store.inbox_attempt(&id).unwrap().unwrap();
    let scope = HeadCatalogScope::of_attempt(&attempt).unwrap();
    prefrontal_base::inbox::runner_head::RunnerHeadAdapter::new(
        Arc::clone(store),
        Arc::new(Withdrawn),
    )
    .with_head_catalog(prepared.manager.catalog_policy_for_tests())
    .deliver(attempt)
    .await;
    store
        .inbox_head_catalog_hold(&scope, HeadCatalogKind::PendingInbox)
        .unwrap()
        .is_some()
}

#[tokio::test]
async fn startup_follows_the_trust_file_of_the_model_catalog() {
    for trust_file in [true, false] {
        let scratch = prefrontal_test_support::ScratchDir::new("startup-catalog-trust");
        // Core's store is in its own folder in the data directory.
        let path = scratch.path().join("core/core.sqlite");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        if trust_file {
            let file = scratch.path().join("fusiform/catalog-trust.json");
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            let record = json!({"format":"cortexkit-catalog-trust/v1", "state":"withdrawn",
                "id":"0123456789abcdef0123456789abcdef", "since_ms":1, "key_list_seq":1,
                "reason":"test"});
            std::fs::write(file, record.to_string()).unwrap();
        }
        let descriptor =
            prefrontal_core_store::dev_descriptor("startup-catalog-trust", path.to_string_lossy());
        let handler = CoreHandler::new(
            PREFRONTAL_MODULE_ID.to_owned(),
            scratch.path().join("missing-connection.json"),
            RequestLedger::new(),
            ProjectsRegistryConfig::default(),
        );
        let prepared = handler
            .prepare_startup(&descriptor, path.clone(), &BootDecision::Normal, None)
            .unwrap();
        assert_eq!(holds_a_refused_message(&prepared).await, trust_file);
        drop(prepared);

        // A safe-mode start opens the store read-only and could not save a hold.
        let ledger = boot_breaker::ledger_path_for_store(&path);
        for at_ms in [10, 20] {
            BootAttempt::begin(ledger.clone(), at_ms).record_failure("store_open", "test failure");
        }
        let third = BootAttempt::begin(ledger, 30);
        assert!(matches!(third.decision(), BootDecision::Breaker(_)));
        let safe = handler
            .prepare_startup(&descriptor, path, third.decision(), None)
            .unwrap();
        assert!(safe.manager.catalog_policy_for_tests().is_none());
    }
}

#[test]
fn startup_checks_routing_before_inbox_retries() {
    let (_scratch, _handler, prepared) = prepare_non_breaker_startup("startup-inbox-check");
    assert!(prepared.store.inbox_account_gate_enabled());
}

#[tokio::test]
async fn startup_applies_the_initial_view_without_selecting_defaults() {
    let (_scratch, handler, prepared) = prepare_non_breaker_startup("startup-initial-settings");
    let view = user_view(json!({"plans": {"apply_at_next_view": false}}));
    let core = tokio::task::spawn_blocking(move || handler.initialize(prepared, Some(view), None))
        .await
        .unwrap()
        .unwrap();
    let settings = core.manager.core_config_files();
    assert_eq!(
        settings
            .latest(None)
            .unwrap()
            .pointer("/plans/apply_at_next_view"),
        Some(&json!(false))
    );
    assert!(!settings.uses_builtin_defaults());
    core._background_tasks.abort_all();
}

#[tokio::test]
async fn startup_selects_defaults_without_an_initial_view() {
    let (_scratch, handler, prepared) = prepare_non_breaker_startup("startup-default-settings");
    let core = tokio::task::spawn_blocking(move || handler.initialize(prepared, None, None))
        .await
        .unwrap()
        .unwrap();
    let settings = core.manager.core_config_files();
    assert!(settings.uses_builtin_defaults());
    assert!(settings.user_view().is_none());
    core._background_tasks.abort_all();
}

#[tokio::test]
async fn startup_reports_failed_initial_apply_as_core_config_failure() {
    let (_scratch, handler, prepared) = prepare_non_breaker_startup("startup-invalid-settings");
    let manager = Arc::clone(&prepared.manager);
    let view = user_view(json!({"tools": {"meetings": 42}}));
    let Err(failure) =
        tokio::task::spawn_blocking(move || handler.initialize(prepared, Some(view), None))
            .await
            .unwrap()
    else {
        panic!("initial settings must not be bypassed");
    };
    assert_eq!(failure.phase, InitializationPhase::CoreConfig);
    assert!(!manager.core_config_files().is_initialized());
}

#[test]
fn management_config_schema_does_not_declare_harness_attachment() {
    let manifest = manifest(PREFRONTAL_MODULE_ID, &ProjectsRegistryConfig::default());
    let schema = manifest
        .provides
        .iter()
        .find_map(|role| match role {
            ProviderRole::ManagementSurface { config_schema, .. } => Some(config_schema),
            _ => None,
        })
        .unwrap();
    assert!(schema.pointer("/properties/harness").is_none());
}

pub(crate) struct StartupHold {
    reactor: std::thread::ThreadId,
    entered: std::sync::Mutex<Option<oneshot::Sender<()>>>,
    release: std::sync::Mutex<Option<oneshot::Receiver<()>>>,
}

impl StartupHold {
    pub(super) fn before_recovery(&self) {
        assert_ne!(self.reactor, std::thread::current().id());
        let _ = self.entered.lock().unwrap().take().unwrap().send(());
        let _ = self.release.lock().unwrap().take().unwrap().blocking_recv();
    }
}

struct StartupPeer {
    wire: TcpStream,
    handler: CoreHandler,
    registered: ModuleManifest,
    hello_at: tokio::time::Instant,
    version: u8,
    scope_ref: String,
    recovery_entered: oneshot::Receiver<()>,
    resume_recovery: oneshot::Sender<()>,
    module: tokio::task::JoinHandle<Result<(), ModuleError>>,
    _scratch: prefrontal_test_support::ScratchDir,
}

impl StartupPeer {
    async fn start() -> Self {
        Self::start_on(|_| {}).await
    }

    /// `prepare` gets the path of the store before the module opens it.
    async fn start_on(prepare: impl FnOnce(&Path)) -> Self {
        let (scratch, descriptor, scope_ref) = {
            let fixture = prefrontal_core_module::scope_owner::tests::Fixture::new("wire-startup");
            fixture.add_head("startup-head", "opencode", "startup-session");
            fixture
                .store()
                .register_head_session_scope("startup-head", 1)
                .unwrap();
            let row = fixture
                .store()
                .list_live_session_scopes()
                .unwrap()
                .pop()
                .unwrap();
            let descriptor =
                prefrontal_core_store::production_descriptor(fixture.path().to_string_lossy());
            prepare(&fixture.path());
            (fixture.scratch, descriptor, row.scope_ref)
        };
        let connection_file = scratch.path().join("connection.json");
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let key = [0x41; 32];
        let id = [0x42; 16];
        let discovery = json!({
            "schema": 1, "endpoints": [{"host":"127.0.0.1", "port":listener.local_addr().unwrap().port()}],
            "key": key, "daemon_id": id, "pid": std::process::id(), "daemon_ver": "0.50.32",
        });
        prefrontal_base::private_state::write_private_file(
            &connection_file,
            discovery.to_string().as_bytes(),
        )
        .unwrap();
        let (entered, recovery_entered) = oneshot::channel();
        let (resume_recovery, release) = oneshot::channel();
        let handler = CoreHandler::new(
            PREFRONTAL_MODULE_ID.to_owned(),
            // Auxiliary connections see an unavailable catalog, not another
            // listener that accepts their dials and never answers.
            scratch.path().join("missing-connection.json"),
            RequestLedger::new(),
            ProjectsRegistryConfig::default(),
        );
        assert!(handler
            .inner
            .startup_hold
            .set(StartupHold {
                reactor: std::thread::current().id(),
                entered: std::sync::Mutex::new(Some(entered)),
                release: std::sync::Mutex::new(Some(release)),
            })
            .is_ok());
        let served = handler.clone();
        let module = tokio::spawn(async move {
            let handler = served;
            let (_, mut initial) = tokio::sync::mpsc::channel(1);
            let (handle, serving) = subc_client_rs::serve_with_handle(
                &connection_file,
                starting_manifest(PREFRONTAL_MODULE_ID, &ProjectsRegistryConfig::default()),
                handler.clone(),
            )
            .await
            .map_err(ModuleError::Serve)?;
            tokio::pin!(serving);
            tokio::select! {
                ended = &mut serving => return ended.map_err(ModuleError::Serve),
                boot = handler.startup_with_config(&handle, &mut initial) => boot?,
            }
            serving.await.map_err(ModuleError::Serve)
        });
        let (mut wire, _) = listener.accept().await.unwrap();
        authenticate_server(&mut wire, &key, &id, "test", Duration::from_secs(3))
            .await
            .unwrap();
        let hello = read_frame(&mut wire).await.unwrap().unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let registered = serde_json::from_slice::<subc_protocol::ModuleHelloBody>(&hello.body)
            .unwrap()
            .manifest;
        let mut peer = Self {
            wire,
            handler,
            registered,
            hello_at: tokio::time::Instant::now(),
            version: hello.header.ver,
            scope_ref,
            recovery_entered,
            resume_recovery,
            module,
            _scratch: scratch,
        };
        peer.send(
            FrameType::HelloAck,
            hello.header.corr,
            json!({
                "negotiated_ver": peer.version,
                "subc_ops": [subc_protocol::scope::SCOPE_SYNC_OP, CATALOG_UPDATE],
                "subc_capabilities": [], "storage": descriptor,
            }),
        )
        .await;
        peer
    }

    async fn send(&mut self, ty: FrameType, corr: u64, value: Value) {
        let frame = Frame::build_with_version(
            self.version,
            ty,
            Flags::new(false, Priority::Interactive, false),
            0,
            0,
            corr,
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();
        write_frame(&mut self.wire, &frame).await.unwrap();
    }

    async fn acknowledge_first_scope_sync(&mut self) -> Duration {
        let frame = tokio::select! {
            biased;
            _ = &mut self.recovery_entered => panic!("recovery started before the first scope.sync"),
            frame = read_frame(&mut self.wire) => frame.unwrap().unwrap(),
        };
        let at = self.hello_at.elapsed();
        assert_eq!(frame.header.ty, FrameType::Request);
        let sync: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(sync["op"], "scope.sync");
        let rows = sync["scopes"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["ref"], self.scope_ref);
        self.send(FrameType::Response, frame.header.corr, json!({
            "op": "scope.sync", "generation": sync["generation"],
            "results": [{"ref": self.scope_ref, "scope_epoch": rows[0]["scope_epoch"], "outcome":"created", "version":1}],
            "ended": [],
        })).await;
        at
    }

    /// Finish the held recovery, which lets startup complete.
    fn release_recovery(&mut self) {
        let (closed, _) = oneshot::channel();
        drop(std::mem::replace(&mut self.resume_recovery, closed));
    }

    /// Answer everything else as unavailable until the next `catalog.update`.
    async fn next_catalog_update(&mut self) -> (u64, Value) {
        tokio::time::timeout(BIND_DEADLINE, async {
            loop {
                let frame = read_frame(&mut self.wire).await.unwrap().unwrap();
                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                if body["op"] == CATALOG_UPDATE {
                    return (frame.header.corr, body);
                }
                self.refuse(frame.header.corr).await;
            }
        })
        .await
        .expect("the module sends catalog.update")
    }

    async fn accept(&mut self, corr: u64) {
        self.send(FrameType::Response, corr, json!({"op": CATALOG_UPDATE}))
            .await;
    }

    async fn refuse(&mut self, corr: u64) {
        self.send(
            FrameType::Error,
            corr,
            json!({"code": "registry_error", "message": "refused by the test peer"}),
        )
        .await;
    }

    /// Fails if the module sends a `catalog.update` within `wait`.
    async fn assert_no_catalog_update(&mut self, wait: Duration) {
        let quiet = tokio::time::sleep(wait);
        tokio::pin!(quiet);
        loop {
            tokio::select! {
                () = &mut quiet => return,
                frame = read_frame(&mut self.wire) => {
                    let frame = frame.unwrap().unwrap();
                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                    assert_ne!(body["op"], CATALOG_UPDATE, "{body}");
                    self.refuse(frame.header.corr).await;
                }
            }
        }
    }

    async fn stop(self) {
        drop(self.wire);
        drop(self.resume_recovery);
        self.module.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn startup_first_scope_sync_precedes_slow_recovery() {
    let mut peer = StartupPeer::start().await;
    let first_sync_at = peer.acknowledge_first_scope_sync().await;
    (&mut peer.recovery_entered).await.unwrap();
    tokio::time::pause();
    tokio::time::advance(SLOW_RECOVERY).await;
    eprintln!("HELLO to first scope.sync: {first_sync_at:?}; recovery held for {SLOW_RECOVERY:?} virtual time");
    peer.stop().await;
}

#[tokio::test]
async fn route_bind_returns_retryable_answer_during_slow_startup() {
    let mut peer = StartupPeer::start().await;
    peer.acknowledge_first_scope_sync().await;
    (&mut peer.recovery_entered).await.unwrap();
    tokio::time::pause();
    let opened = tokio::time::Instant::now();
    let corr = 42;
    peer.send(
        FrameType::Request,
        corr,
        json!({
            "op": "route.bind", "route_channel": 7, "epoch": 1,
            "target": {"kind":"management_surface", "module_id": PREFRONTAL_MODULE_ID},
            "identity": {"harness": "broca", "session": "startup-session"},
        }),
    )
    .await;
    let frame = tokio::time::timeout(BIND_DEADLINE, read_frame(&mut peer.wire))
        .await
        .expect("the bind deadline expired while recovery was held")
        .unwrap()
        .unwrap();
    assert!(opened.elapsed() < BIND_DEADLINE);
    assert_eq!(frame.header.corr, corr);
    assert_eq!(frame.header.ty, FrameType::Error);
    let refusal: subc_protocol::ErrorBody = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(refusal.code, subc_protocol::error_codes::BIND_BUSY);
    let detail = refusal.detail.unwrap();
    assert_eq!(detail["reason"], "startup");
    assert_eq!(detail["retry_after_ms"], 100);
    tokio::time::advance(SLOW_RECOVERY).await;
    peer.stop().await;
}

#[tokio::test]
async fn startup_registers_as_not_ready_and_says_ready_once_after_the_store_steps() {
    let mut peer = StartupPeer::start().await;
    assert_eq!(peer.registered.ready, Some(false));
    peer.acknowledge_first_scope_sync().await;
    (&mut peer.recovery_entered).await.unwrap();
    peer.assert_no_catalog_update(Duration::from_millis(200))
        .await;

    peer.release_recovery();
    let (corr, update) = peer.next_catalog_update().await;
    assert_eq!(update["ready"], true);
    assert_eq!(update["provides"], json!(peer.registered.provides));
    assert!(peer.handler.state().is_some());
    peer.accept(corr).await;
    // Longer than the first two retries would take.
    peer.assert_no_catalog_update(Duration::from_millis(600))
        .await;
    peer.stop().await;
}

#[tokio::test]
async fn startup_with_a_tripped_breaker_becomes_ready() {
    let mut peer = StartupPeer::start_on(|store| {
        std::fs::write(
            boot_breaker::ledger_path_for_store(store),
            r#"{"attempts":[{"at_ms":10,"phase":"breaker","error":"fixture boot failure","first_failure_at_ms":10,"store_damaged":true}],"breaker_tripped_at_ms":20}"#,
        )
        .unwrap();
    })
    .await;
    assert_eq!(peer.registered.ready, Some(false));
    let (corr, update) = peer.next_catalog_update().await;
    assert_eq!(update["ready"], true);
    assert!(peer.handler.state().unwrap().breaker.is_some());
    peer.accept(corr).await;
    peer.stop().await;
}

#[tokio::test]
async fn a_failed_ready_update_is_sent_again() {
    let mut peer = StartupPeer::start().await;
    peer.acknowledge_first_scope_sync().await;
    peer.release_recovery();
    let (corr, update) = peer.next_catalog_update().await;
    assert_eq!(update["ready"], true);
    peer.refuse(corr).await;

    let (corr, update) = peer.next_catalog_update().await;
    assert_eq!(update["ready"], true, "a refused update is sent again");
    // The SDK can't read this reply, so it no longer knows the roles in force.
    peer.send(FrameType::Response, corr, json!({"op": "unreadable"}))
        .await;

    let (corr, update) = peer.next_catalog_update().await;
    assert_eq!(update["ready"], Value::Null, "the roles are settled first");
    assert_eq!(update["provides"], json!(peer.registered.provides));
    peer.accept(corr).await;
    let (corr, update) = peer.next_catalog_update().await;
    assert_eq!(update["ready"], true);
    peer.accept(corr).await;
    peer.assert_no_catalog_update(Duration::from_millis(600))
        .await;
    peer.stop().await;
}

use super::*;
use prefrontal_core_module::request_liveness::LONG_HELD_REQUEST_LIMIT;
use std::time::Duration;
use subc_client_rs::{
    HealthReport, HealthStatus, ModuleHandle, ModuleServeFuture, RequestPool, RequestPools,
};
use subc_protocol::{Flags, Frame, FrameType, Priority, PROTOCOL_VERSION};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};

// Hold synthetic sidekick calls without launching models, but use core's actual
// pool declaration and health implementation through the SDK's real serve loop.
struct HeldSidekick {
    core: CoreHandler,
    release: Arc<Semaphore>,
}

#[async_trait]
impl ModuleHandler for HeldSidekick {
    fn request_pools(&self) -> RequestPools {
        self.core.request_pools()
    }

    async fn health(&self) -> HealthReport {
        self.core.health().await
    }

    async fn on_bind(&self, _: &RouteBindRequest) -> BindDecision {
        BindDecision::accept()
    }

    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        if serde_json::from_slice::<Value>(&body).unwrap()["name"] == "sidekick" {
            tokio::select! {
                permit = self.release.acquire() => permit.unwrap().forget(),
                _ = ctx.cancelled() => {},
            }
        }
        HandlerOutcome::Response(body)
    }
}

struct WireRig {
    daemon: TcpStream,
    handle: ModuleHandle,
    serving: tokio::task::JoinHandle<Result<(), subc_client_rs::SubcModuleError>>,
    release: Arc<Semaphore>,
    _scratch: prefrontal_test_support::ScratchDir,
}

pub(super) async fn connect_test_module<H: ModuleHandler>(
    connection: &Path,
    handler: H,
) -> (TcpStream, ModuleHandle, ModuleServeFuture) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let key = [0x5au8; 32];
    let daemon_id = [0x2cu8; 16];
    std::fs::write(
        connection,
        serde_json::to_vec(&json!({
            "schema": 1,
            "endpoints": [{"host": "127.0.0.1", "port": listener.local_addr().unwrap().port()}],
            "key": key.to_vec(), "daemon_id": daemon_id.to_vec(),
            "pid": std::process::id(), "daemon_ver": "0.46.0",
        }))
        .unwrap(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(connection, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let accept = async {
        let (mut daemon, _) = listener.accept().await.unwrap();
        daemon.set_nodelay(true).unwrap();
        authenticate_server(
            &mut daemon,
            &key,
            &daemon_id,
            "test",
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let hello = read_frame(&mut daemon).await.unwrap().unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let ack = Frame::build(
            FrameType::HelloAck,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            hello.header.corr,
            serde_json::to_vec(&ModuleHelloAckBody {
                resume_token: None,
                negotiated_ver: PROTOCOL_VERSION,
                subc_ops: vec![],
                subc_capabilities: vec![],
                storage: None,
                machine_id: None,
            })
            .unwrap(),
        )
        .unwrap();
        write_frame(&mut daemon, &ack).await.unwrap();
        daemon
    };
    let (connected, daemon) = tokio::join!(
        subc_client_rs::serve_with_handle(
            connection,
            manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default()),
            handler
        ),
        accept,
    );
    let (handle, serving) = connected.unwrap();
    (daemon, handle, serving)
}

impl WireRig {
    async fn start() -> Self {
        let scratch = prefrontal_test_support::ScratchDir::new("request-pools");
        let connection = scratch.path().join("subc.json");
        let core = CoreHandler::new(
            DEFAULT_MODULE_ID.into(),
            connection.clone(),
            RequestLedger::new(),
            ProjectsRegistryConfig::default(),
        );
        let release = Arc::new(Semaphore::new(0));
        let handler = HeldSidekick {
            core,
            release: release.clone(),
        };
        let (daemon, handle, serving) = connect_test_module(&connection, handler).await;
        let mut rig = Self {
            daemon,
            handle,
            serving: tokio::spawn(serving),
            release,
            _scratch: scratch,
        };
        let bind = RouteBindRequest::new(
            RouteHandle::detached(7, 1),
            RouteTarget::ToolProvider {
                module_id: DEFAULT_MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new("test", "test"),
        );
        rig.send(
            FrameType::Request,
            0,
            1,
            serde_json::to_value(subc_protocol::session::ModuleControlRequest::RouteBind {
                route_channel: 7,
                epoch: 1,
                target: bind.target,
                identity: bind.identity,
                principal: bind.principal,
                consumer_capabilities: bind.consumer_capabilities,
                role_versions: bind.role_versions,
                admission_facts: bind.admission_facts,
                scope: bind.scope,
                call_mode: Some(bind.call_mode),
            })
            .unwrap(),
        )
        .await;
        assert_eq!(rig.reply(1).await.header.ty, FrameType::Response);
        rig
    }

    async fn send(&mut self, ty: FrameType, channel: u16, corr: u64, body: Value) {
        let body = if matches!(ty, FrameType::Cancel | FrameType::Goodbye) {
            Vec::new()
        } else {
            serde_json::to_vec(&body).unwrap()
        };
        let frame = Frame::build(
            ty,
            Flags::new(false, Priority::Interactive, false),
            channel,
            if channel == 0 { 0 } else { 1 },
            corr,
            body,
        )
        .unwrap();
        write_frame(&mut self.daemon, &frame).await.unwrap();
    }

    async fn reply(&mut self, corr: u64) -> Frame {
        let frame = timeout(Duration::from_secs(3), read_frame(&mut self.daemon))
            .await
            .expect("request must reply without waiting for held sidekick")
            .unwrap()
            .unwrap();
        assert_eq!(frame.header.corr, corr);
        frame
    }

    async fn health(&mut self, corr: u64) -> HealthReport {
        self.send(FrameType::Request, 0, corr, json!({"op": "health.check"}))
            .await;
        let frame = self.reply(corr).await;
        assert_eq!(frame.header.ty, FrameType::Response);
        serde_json::from_slice(&frame.body).unwrap()
    }
}

#[tokio::test]
async fn full_long_pool_serves_short_requests_and_degrades_health() {
    let mut rig = timeout(Duration::from_secs(10), WireRig::start())
        .await
        .unwrap();
    assert_eq!(
        rig.handle
            .request_pool_snapshots()
            .iter()
            .find(|pool| pool.pool == RequestPool::LongHeld)
            .unwrap()
            .limit,
        192
    );
    let baseline = rig.health(2).await;
    assert_eq!(baseline.status, HealthStatus::Ok);
    assert!(
        baseline.metrics.is_some(),
        "core's bus metrics must be present"
    );

    for corr in 10..=10 + LONG_HELD_REQUEST_LIMIT as u64 {
        rig.send(
            FrameType::Request,
            7,
            corr,
            json!({"name":"sidekick", "arguments":{}}),
        )
        .await;
    }
    rig.send(FrameType::Request, 7, 1_000, json!({"method":"work.show"}))
        .await;
    let short = rig.reply(1_000).await;
    assert_eq!(short.header.ty, FrameType::Response);
    assert_eq!(
        serde_json::from_slice::<Value>(&short.body).unwrap()["method"],
        "work.show"
    );
    timeout(Duration::from_secs(3), async {
        loop {
            let pools = rig.handle.request_pool_snapshots();
            if pools
                .iter()
                .any(|p| p.pool == RequestPool::LongHeld && p.in_use == 192 && p.waiting == 1)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("192 held calls and one queued call must reach the long pool");
    let default = rig
        .handle
        .request_pool_snapshots()
        .into_iter()
        .find(|p| p.pool == RequestPool::Default)
        .unwrap();
    assert_eq!((default.in_use, default.waiting, default.limit), (0, 0, 64));

    // The SDK declares saturation only after a full pool has a queued request
    // older than two seconds; occupancy alone is not evidence of a stall.
    sleep(Duration::from_millis(2_100)).await;
    let saturated = rig.health(1_001).await;
    assert_eq!(saturated.status, HealthStatus::Degraded);
    let detail = saturated.detail.unwrap();
    assert!(detail.contains("long_held"), "{detail}");
    assert!(detail.contains("192/192"), "{detail}");
    assert_eq!(saturated.metrics, baseline.metrics);

    rig.send(
        FrameType::Cancel,
        7,
        10 + LONG_HELD_REQUEST_LIMIT as u64,
        Value::Null,
    )
    .await;
    let cancelled = rig.reply(10 + LONG_HELD_REQUEST_LIMIT as u64).await;
    assert_eq!(cancelled.header.ty, FrameType::Error);
    assert_eq!(
        serde_json::from_slice::<Value>(&cancelled.body).unwrap()["code"],
        "cancelled"
    );
    assert_eq!(rig.health(1_002).await.status, HealthStatus::Ok);

    rig.release.add_permits(LONG_HELD_REQUEST_LIMIT);
    let mut completed = std::collections::HashSet::new();
    for _ in 0..LONG_HELD_REQUEST_LIMIT {
        let frame = timeout(Duration::from_secs(3), read_frame(&mut rig.daemon))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(frame.header.ty, FrameType::Response);
        assert!((10..10 + LONG_HELD_REQUEST_LIMIT as u64).contains(&frame.header.corr));
        assert!(completed.insert(frame.header.corr));
    }
    rig.send(FrameType::Goodbye, 0, 0, Value::Null).await;
    timeout(Duration::from_secs(3), rig.serving)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

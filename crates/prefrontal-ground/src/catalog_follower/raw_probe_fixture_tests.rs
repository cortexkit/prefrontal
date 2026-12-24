//! A daemon that serves recorded catalog answers over its raw socket.

use super::*;
use subc_transport::authenticate_server;
use tokio::net::TcpListener;

pub const DAEMON_ID: [u8; 16] = [0; 16];

pub const DAEMON_VERSION: &str = "0.46.0";

pub const ACCEPTING: &[u8] =
    include_bytes!("../../../../test-vectors/catalog-state-v1/catalog-list.accepting.reply.json");

pub const WARMING: &[u8] =
    include_bytes!("../../../../test-vectors/catalog-state-v1/catalog-list.warming.reply.json");

pub const WARMING_ERROR: &[u8] =
    include_bytes!("../../../../test-vectors/catalog-state-v1/route-open.warming.error.json");

pub fn write_connection_file(path: &Path, port: Option<u16>, key: &[u8; 32]) {
    let endpoints: Vec<_> = port
        .into_iter()
        .map(|port| json!({"host": "127.0.0.1", "port": port}))
        .collect();
    let body = json!({
        "schema": 1,
        "endpoints": endpoints,
        "key": key,
        "daemon_id": DAEMON_ID,
        "pid": std::process::id(),
        "daemon_ver": DAEMON_VERSION
    });
    std::fs::write(path, serde_json::to_vec(&body).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

pub async fn reply(listener: &TcpListener, key: &[u8; 32], op: &str, body: Value) {
    reply_bytes(listener, key, op, serde_json::to_vec(&body).unwrap()).await;
}

pub async fn reply_bytes(listener: &TcpListener, key: &[u8; 32], op: &str, body: Vec<u8>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut stream, _) = listener.accept().await.unwrap();
        authenticate_server(
            &mut stream,
            key,
            &DAEMON_ID,
            DAEMON_VERSION,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        let request = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(request.header.ty, FrameType::Request);
        assert_eq!(
            serde_json::from_slice::<Value>(&request.body).unwrap()["op"],
            op
        );
        let response = Frame::build(
            FrameType::Response,
            Flags::new(false, Priority::Passive, false),
            request.header.channel,
            request.header.epoch,
            request.header.corr,
            body,
        )
        .unwrap();
        write_frame(&mut stream, &response).await.unwrap();
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "did not reply to {op} on {}",
            listener.local_addr().unwrap()
        )
    });
}

pub struct RawFallback {
    scratch: prefrontal_test_support::ScratchDir,
    pub listener: TcpListener,
}

impl RawFallback {
    pub const KEY: [u8; 32] = [3; 32];

    pub async fn new() -> Self {
        let scratch = prefrontal_test_support::ScratchDir::new("raw-catalog-fallback");
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let fixture = Self { scratch, listener };
        write_connection_file(
            &fixture.path(),
            Some(fixture.listener.local_addr().unwrap().port()),
            &Self::KEY,
        );
        fixture
    }

    pub fn path(&self) -> std::path::PathBuf {
        self.scratch.path().join("connection.json")
    }

    pub async fn reply(self, modules: Vec<Value>) {
        // End the SDK consumer's first handshake so the reader uses the raw probe.
        let (stream, _) = tokio::time::timeout(Duration::from_secs(5), self.listener.accept())
            .await
            .unwrap()
            .unwrap();
        drop(stream);
        reply(
            &self.listener,
            &Self::KEY,
            "catalog.list",
            json!({"modules": modules}),
        )
        .await;
    }

    pub async fn read_recorded_list(body: &[u8]) -> Vec<Value> {
        let daemon = Self::new().await;
        let path = daemon.path();
        let (catalog, ()) = tokio::join!(
            read_daemon_catalog_modules_once(&path),
            reply_bytes(&daemon.listener, &Self::KEY, "catalog.list", body.to_vec()),
        );
        catalog.unwrap()
    }
}

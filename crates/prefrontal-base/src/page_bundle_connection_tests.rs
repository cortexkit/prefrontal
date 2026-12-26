//! `page.bundle` over a real socket, through the port that production uses.

use super::fake::FakePageProvider;
use super::tests::Rig;
use super::*;
use crate::catalog_follower::raw_probe_fixture::{RawFallback, DAEMON_ID, DAEMON_VERSION};
use crate::catalog_follower::CatalogSlot;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, write_frame};
use tokio::net::TcpStream;

const NOW: i64 = 1_700_000_000_000;
const PAGE: &[u8] = b"<!doctype html><script src=a.js></script><script src=b.js></script>";
const SCRIPT: &[u8] = b"run()";

/// Answer one connection as the daemon, with `provider` behind the routes.
async fn serve(mut stream: TcpStream, provider: Arc<FakePageProvider>) {
    authenticate_server(
        &mut stream,
        &RawFallback::KEY,
        &DAEMON_ID,
        DAEMON_VERSION,
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    while let Ok(Some(frame)) = crate::flow_relay::test_support::read_frame(&mut stream).await {
        if frame.header.ty != FrameType::Request {
            continue;
        }
        let request: Value = serde_json::from_slice(&frame.body).unwrap();
        let reply = if frame.header.channel == 0 {
            let body = match request["op"].as_str().unwrap() {
                "catalog.list" => json!({"op": "catalog.list", "generation": 1, "subc_ops": [],
                    "modules": [{"module_id": "aft", "state": "running", "ready": true,
                        "control_ops": [], "roles": [], "capabilities": {
                            "provides": [CAPABILITY], "requires": [], "must_never_reach": []}}]}),
                "route.open" => {
                    assert_eq!(request["target"]["module_id"], "aft");
                    json!({"op": "route.open", "route_channel": 17, "route_epoch": 29})
                }
                op => json!({"op": op}),
            };
            ProviderReply {
                body: serde_json::to_vec(&body).unwrap(),
                binary: false,
            }
        } else {
            provider.call("aft", request).await.unwrap()
        };
        let reply = Frame::build(
            FrameType::Response,
            Flags::new(reply.binary, Priority::Passive, false),
            frame.header.channel,
            frame.header.epoch,
            frame.header.corr,
            reply.body,
        )
        .unwrap();
        write_frame(&mut stream, &reply).await.unwrap();
    }
}

#[tokio::test]
async fn a_page_of_several_files_takes_one_connection() {
    let rig = Rig::new("page-bundle-connection");
    let provider =
        FakePageProvider::new(&[("index.html", PAGE), ("a.js", SCRIPT), ("b.js", SCRIPT)]);
    let daemon = RawFallback::new().await;
    let port = SubcPageProviderPort {
        connection_file: daemon.path(),
        catalog_consumer: CatalogSlot::default(),
    };
    let connections = Arc::new(AtomicUsize::new(0));
    let serving = tokio::spawn({
        let (provider, connections) = (provider.clone(), connections.clone());
        async move {
            loop {
                let (stream, _) = daemon.listener.accept().await.unwrap();
                connections.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(serve(stream, provider.clone()));
            }
        }
    });

    let reply = rig
        .bundle(
            &port,
            json!({"harness": "opencode", "session": "ses-head", "path": "index.html"}),
            NOW,
        )
        .await
        .unwrap();
    assert_eq!(reply["files"], 3);
    assert_eq!(
        provider.ops(),
        [OP_COLLECT, OP_READ, OP_READ, OP_READ, OP_RELEASE]
    );
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    serving.abort();
}

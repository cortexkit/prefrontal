use crate::catalog_follower::raw_probe_fixture::*;
use crate::catalog_follower::CatalogSlot;
use crate::{forwarding_provider::tool_display, inbox::wake};
use cortexkit_role_tool_display::{Principal, WakeItem, WakeRecord, WakeWrite};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, write_frame};
use tokio::{net::TcpStream, task::JoinSet};

#[derive(Debug, Default)]
struct Counts {
    connections: AtomicUsize,
    generation: AtomicUsize,
    describes: AtomicUsize,
    tool_writes: AtomicUsize,
    wake_writes: AtomicUsize,
}

async fn serve(mut stream: TcpStream, counts: Arc<Counts>) {
    authenticate_server(
        &mut stream,
        &RawFallback::KEY,
        &DAEMON_ID,
        DAEMON_VERSION,
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let mut channel = 16;
    while let Some(frame) = crate::flow_relay::test_support::read_frame(&mut stream)
        .await
        .unwrap()
    {
        if frame.header.ty != FrameType::Request {
            continue;
        }
        let request: Value = serde_json::from_slice(&frame.body).unwrap();
        let body = if frame.header.channel == 0 {
            match request["op"].as_str().unwrap() {
                "catalog.list" => {
                    let generation = counts.generation.load(SeqCst);
                    let modules = if generation == 2 {
                        vec![]
                    } else {
                        vec![
                            json!({"module_id": "display", "state": "running", "ready": true,
                            "control_ops": [], "roles": [], "capabilities": {
                                "provides": ["tool-display/v1", "wake-record-display/v1"],
                                "requires": [], "must_never_reach": []
                            }}),
                        ]
                    };
                    json!({"op":"catalog.list", "generation": generation, "subc_ops": [], "modules":modules})
                }
                "route.open" => {
                    assert_eq!(request["target"]["module_id"], "display");
                    channel += 1;
                    json!({"op":"route.open", "route_channel":channel, "route_epoch":29})
                }
                "route.close" => json!({"op":"route.close"}),
                op => panic!("unexpected daemon operation {op}"),
            }
        } else {
            match request["name"].as_str().unwrap() {
                "role.describe" => {
                    counts.describes.fetch_add(1, SeqCst);
                    json!({"tool_display":{"max_record_bytes":16384,"max_detail_bytes":0,
                        "max_completion_bytes":0,"loading_window_ms":1}})
                }
                "display.write" if request["arguments"].get("send_id").is_some() => {
                    counts.wake_writes.fetch_add(1, SeqCst);
                    json!({"status":"stored"})
                }
                "display.write" => {
                    counts.tool_writes.fetch_add(1, SeqCst);
                    json!({"result":"stored"})
                }
                name => panic!("unexpected display request {name}"),
            }
        };
        let reply = Frame::build(
            FrameType::Response,
            Flags::new(false, Priority::Passive, false),
            frame.header.channel,
            frame.header.epoch,
            frame.header.corr,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap();
        write_frame(&mut stream, &reply).await.unwrap();
    }
}

#[tokio::test]
async fn display_writes_share_one_connection_and_describe_once_per_catalog_generation() {
    let daemon = RawFallback::new().await;
    let path = daemon.path();
    let counts = Arc::new(Counts::default());
    let wire = tokio::spawn({
        let counts = counts.clone();
        async move {
            let mut sockets = JoinSet::new();
            loop {
                tokio::select! {
                    accept = daemon.listener.accept() => {
                        counts.connections.fetch_add(1, SeqCst);
                        sockets.spawn(serve(accept.unwrap().0, counts.clone()));
                    }
                    Some(done) = sockets.join_next(), if !sockets.is_empty() => done.unwrap(),
                }
            }
        }
    });
    let slot = CatalogSlot::default();
    let tool = || async {
        let principal = subc_protocol::Principal::Reserved {
            module_id: "runner".into(),
        };
        let request =
            json!({"name":"ask","call_key":"host-call","schema_pin":"tp1:host-pin","arguments":{}});
        let record = tool_display::Capture::new(&principal, &request)
            .unwrap()
            .finish(&subc_client_rs::HandlerOutcome::Response(vec![]))
            .unwrap();
        tool_display::write_record(&tool_display::core_port(&path, slot.clone()), record).await
    };
    let wake_bytes = serde_json::to_vec(&WakeWrite::new(
        Principal::Reserved {
            module_id: "broca".into(),
        },
        "session",
        "inbox-send_0123456789abcdef",
        WakeRecord::new(vec![WakeItem::new(
            "notice",
            json!({"family":"module_notice", "title":"Test notice"})
                .as_object()
                .unwrap()
                .clone(),
            1,
            "Test notice",
        )]),
    ))
    .unwrap();
    for (generation, expected_describes, expected_writes) in [(1, 1, 2), (2, 1, 2), (3, 2, 4)] {
        counts.generation.store(generation, SeqCst);
        // The two tool writes use newly constructed ports, as ask drains do.
        let (first, second) = tokio::join!(tool(), tool());
        assert_eq!(
            (first, second),
            if generation == 2 {
                (None, None)
            } else {
                (Some(()), Some(()))
            },
            "generation {generation}: {counts:?}"
        );
        for _ in 0..2 {
            wake::write(&path, &slot, &wake_bytes).await;
        }
        assert_eq!(counts.connections.load(SeqCst), 1);
        assert_eq!(counts.describes.load(SeqCst), expected_describes);
        assert_eq!(counts.tool_writes.load(SeqCst), expected_writes);
        assert_eq!(counts.wake_writes.load(SeqCst), expected_writes);
        let consumer = slot.lock().await.clone().unwrap();
        assert_eq!(consumer.follower.snapshot_builds.load(SeqCst), generation);
    }
    wire.abort();
    assert!(wire.await.unwrap_err().is_cancelled());
}

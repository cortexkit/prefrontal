use super::*;
use base64::Engine;
use prefrontal_base::attachments::commands::{APPEND, ATTACHMENT_CHUNK_BYTES};
use sha2::{Digest, Sha256};
use subc_protocol::framed_body::encode;
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Principal, Priority};
use subc_transport::{read_frame, write_frame};
use tokio::net::TcpStream;

const CHANNEL: u16 = 7;
const ONE_MIB: usize = 1_048_576;

struct UploadWire {
    daemon: TcpStream,
    serving: tokio::task::JoinHandle<Result<(), subc_client_rs::SubcModuleError>>,
    root: PathBuf,
    corr: u64,
}

impl UploadWire {
    async fn start() -> Self {
        let (handler, root) = bind_identity_tests::initialized_handler_at();
        let (daemon, _, serving) =
            request_pool_tests::connect_test_module(&root.join("subc.json"), handler).await;
        let mut wire = Self {
            daemon,
            serving: tokio::spawn(serving),
            root,
            corr: 0,
        };
        let bind = RouteBindRequest::new(
            RouteHandle::detached(CHANNEL, 1),
            RouteTarget::ManagementSurface {
                module_id: DEFAULT_MODULE_ID.into(),
            },
            BindIdentity::new("fed-phone:upload-fixture", "upload-fixture"),
        )
        .with_principal(Principal::Reserved {
            module_id: "callosum".into(),
        });
        let body = ModuleControlRequest::RouteBind {
            route_channel: CHANNEL,
            epoch: 1,
            target: bind.target,
            identity: bind.identity,
            principal: bind.principal,
            consumer_capabilities: bind.consumer_capabilities,
            role_versions: bind.role_versions,
            admission_facts: bind.admission_facts,
            scope: bind.scope,
            call_mode: Some(bind.call_mode),
        };
        let reply = wire
            .request(0, false, serde_json::to_vec(&body).unwrap())
            .await;
        assert_eq!(reply.header.ty, FrameType::Response, "{reply:?}");
        wire
    }

    async fn request(&mut self, channel: u16, binary: bool, body: Vec<u8>) -> Frame {
        let corr = self.send(channel, binary, body).await;
        let reply = self.receive().await;
        assert_eq!(reply.header.corr, corr);
        reply
    }

    async fn send(&mut self, channel: u16, binary: bool, body: Vec<u8>) -> u64 {
        self.corr += 1;
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(binary, Priority::Interactive, false),
            channel,
            u32::from(channel != 0),
            self.corr,
            body,
        )
        .unwrap();
        write_frame(&mut self.daemon, &frame).await.unwrap();
        self.corr
    }

    async fn receive(&mut self) -> Frame {
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            read_frame(&mut self.daemon),
        )
        .await
        .expect("upload request must terminate")
        .unwrap()
        .unwrap()
    }

    async fn json(&mut self, method: &str, params: Value) -> Frame {
        self.request(
            CHANNEL,
            false,
            serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
        )
        .await
    }

    async fn framed(&mut self, method: &str, params: Value, bytes: &[u8]) -> Frame {
        let body = encode(&json!({"method": method, "params": params}), bytes).unwrap();
        self.request(CHANNEL, true, body).await
    }

    async fn shutdown(mut self) {
        let goodbye = Frame::build(
            FrameType::Goodbye,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            0,
            Vec::new(),
        )
        .unwrap();
        write_frame(&mut self.daemon, &goodbye).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), self.serving)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        std::fs::remove_dir_all(self.root).unwrap();
    }
}

fn result(frame: Frame) -> Value {
    let reply: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(frame.header.ty, FrameType::Response, "{reply}");
    reply["result"].clone()
}

fn refusal(frame: Frame, code: &str) -> Value {
    let reply: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(frame.header.ty, FrameType::Error, "{reply}");
    assert_eq!(reply["code"], code, "{reply}");
    reply
}

fn declaration(bytes: &[u8]) -> Value {
    json!({"sha256": format!("{:x}", Sha256::digest(bytes)), "size": bytes.len(), "mime": "image/jpeg"})
}

#[test]
fn attachment_upload_manifest_declares_only_append_payloads() {
    let manifest = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
    manifest.validate_operation_payload().unwrap();
    assert_eq!(manifest.operation_payload.len(), 1);
    assert_eq!(manifest.operation_payload[APPEND].max_bytes(), ONE_MIB);
}

#[tokio::test]
async fn framed_attachment_upload_refuses_bad_requests_then_commits_one_binary_mib() {
    let mut wire = UploadWire::start().await;
    let bytes = [0, 0xff, 0x80, 0x7f].repeat(ONE_MIB / 4);
    let mut begin = declaration(&bytes);
    begin["max_chunk_bytes"] = json!(2 * ONE_MIB);
    let begun = result(wire.json("attachment.begin", begin.clone()).await);
    assert_eq!(begun["chunk_bytes"], ONE_MIB);
    let id = &begun["attachment_id"];
    let append = json!({"attachment_id": id, "offset": 0});

    let malformed = wire.request(CHANNEL, true, vec![0, 0, 0, 10, b'{']).await;
    assert!(refusal(malformed, "invalid_framed_body")["message"]
        .as_str()
        .unwrap()
        .contains("HeadLongerThanBody"));
    for (method, params) in [
        ("attachment.begin", begin.clone()),
        ("attachment.status", json!({"attachment_id": id})),
        ("attachment.commit", json!({"attachment_id": id})),
        ("artifact.append", append.clone()),
    ] {
        let reply = wire.framed(method, params, b"").await;
        assert!(refusal(reply, "request_payload_not_supported")["message"]
            .as_str()
            .unwrap()
            .contains(method));
    }
    let mut both = append.clone();
    both["bytes_b64"] = json!("AP8=");
    refusal(wire.framed(APPEND, both, &bytes).await, "invalid_request");
    refusal(wire.json(APPEND, append.clone()).await, "invalid_request");
    refusal(
        wire.framed(APPEND, append.clone(), &bytes[..4]).await,
        "invalid_request",
    );
    refusal(
        wire.framed(APPEND, append.clone(), &vec![0xff; ONE_MIB + 1])
            .await,
        "request_body_too_large",
    );

    let status = result(
        wire.json("attachment.status", json!({"attachment_id": id}))
            .await,
    );
    assert_eq!(status["landed_offsets"], json!([]));
    let spool = prefrontal_base::attachments::attachment_spool_location();
    let file = spool.join(id.as_str().unwrap());
    assert_eq!(std::fs::read(&file).unwrap(), vec![0; ONE_MIB]);

    assert_eq!(
        result(wire.framed(APPEND, append, &bytes).await),
        json!({
            "landed_offset": 0, "landed_count": 1,
        })
    );
    assert_eq!(std::fs::read(&file).unwrap(), bytes);
    let committed = result(
        wire.json("attachment.commit", json!({"attachment_id": id}))
            .await,
    );
    assert_eq!(
        committed,
        json!({"committed": true, "size": ONE_MIB, "sha256": begin["sha256"]})
    );
    wire.shutdown().await;
}

#[tokio::test]
async fn attachment_upload_resumes_only_compatible_chunks_and_accepts_large_base64() {
    let mut wire = UploadWire::start().await;
    let bytes = vec![0xfc; 65_536];
    let mut begin = declaration(&bytes);
    for small in [
        json!(ATTACHMENT_CHUNK_BYTES - 1),
        json!(null),
        json!("65536"),
    ] {
        begin["max_chunk_bytes"] = small;
        refusal(
            wire.json("attachment.begin", begin.clone()).await,
            "invalid_request",
        );
    }
    begin["max_chunk_bytes"] = json!(65_536);
    let large = result(wire.json("attachment.begin", begin.clone()).await);
    let id = &large["attachment_id"];
    assert_eq!(large["chunk_bytes"], 65_536);
    let reply = wire
        .json(
            APPEND,
            json!({
                "attachment_id": id,
                "offset": 0,
                "bytes_b64": base64::engine::general_purpose::STANDARD.encode(&bytes),
            }),
        )
        .await;
    assert_eq!(
        result(reply),
        json!({"landed_count": 1, "landed_offset": 0})
    );

    begin["max_chunk_bytes"] = json!(ONE_MIB);
    let resumed = result(wire.json("attachment.begin", begin.clone()).await);
    assert_eq!(resumed["resumed"], true);
    assert_eq!(&resumed["attachment_id"], id);
    assert_eq!(resumed["chunk_bytes"], 65_536);
    assert_eq!(resumed["expires_at"], large["expires_at"]);
    let status = result(
        wire.json("attachment.status", json!({"attachment_id": id}))
            .await,
    );
    assert_eq!(status["landed_offsets"], json!([0]));

    begin.as_object_mut().unwrap().remove("max_chunk_bytes");
    let legacy = result(wire.json("attachment.begin", begin.clone()).await);
    let legacy_id = &legacy["attachment_id"];
    assert_ne!(legacy_id, id);
    assert_eq!(legacy["chunk_bytes"], ATTACHMENT_CHUNK_BYTES);
    assert!(legacy.get("resumed").is_none());
    begin["max_chunk_bytes"] = json!(ATTACHMENT_CHUNK_BYTES);
    let same_legacy = result(wire.json("attachment.begin", begin.clone()).await);
    assert_eq!(same_legacy["resumed"], true);
    assert_eq!(&same_legacy["attachment_id"], legacy_id);
    let status = result(
        wire.json("attachment.status", json!({"attachment_id": legacy_id}))
            .await,
    );
    assert_eq!(status["landed_offsets"], json!([]));

    let begun = result(wire.json("attachment.begin", declaration(b"hello")).await);
    let legacy_reply = wire
        .json(
            APPEND,
            json!({
                "attachment_id": begun["attachment_id"], "offset": 0, "bytes_b64": "aGVsbG8=",
            }),
        )
        .await;
    assert_eq!(legacy_reply.header.ty, FrameType::Response);
    assert_eq!(
        legacy_reply.body,
        br#"{"result":{"landed_count":1,"landed_offset":0}}"#
    );

    let committed = result(
        wire.json("attachment.commit", json!({"attachment_id": id}))
            .await,
    );
    assert_eq!(committed["committed"], true);
    wire.shutdown().await;
}

/// Reading a big file back can hold an upload for a while. Its own requests wait for that, the
/// others don't, although this test has a single async thread.
#[tokio::test]
async fn a_held_upload_delays_only_its_own_requests() {
    let mut wire = UploadWire::start().await;
    let begun = result(wire.json("attachment.begin", declaration(b"hello")).await);
    let id = begun["attachment_id"].clone();
    let append = json!({"attachment_id": id, "offset": 0, "bytes_b64": "aGVsbG8="});
    result(wire.json(APPEND, append).await);

    for (method, params) in [
        ("attachment.begin", declaration(b"hello")),
        ("attachment.status", json!({"attachment_id": id})),
        ("attachment.commit", json!({"attachment_id": id})),
    ] {
        let (held, holding) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let upload = id.as_str().unwrap().to_owned();
        let holder = std::thread::spawn(move || {
            prefrontal_base::attachments::shared_attachments().with_upload_mutation(&upload, || {
                held.send(()).unwrap();
                released
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .is_ok()
            })
        });
        holding.recv().unwrap();

        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        let waiting = wire.send(CHANNEL, false, body).await;
        // Twice, so that the waiting request has started before the second one is sent.
        for _ in 0..2 {
            result(wire.json("attachment.begin", declaration(b"another")).await);
        }
        let _ = release.send(());
        assert!(
            holder.join().unwrap(),
            "{method} kept other requests waiting"
        );
        let reply = wire.receive().await;
        assert_eq!(reply.header.corr, waiting, "{method}");
        result(reply);
    }
    wire.shutdown().await;
}

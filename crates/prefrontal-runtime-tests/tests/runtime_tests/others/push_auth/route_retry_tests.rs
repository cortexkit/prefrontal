use super::{CredentialResolver, PublicKeyAlgorithm, FIRST_KEY, MAC_SENDER_KEY_ID, MAC_SENDER_PK};
use prefrontal_base::vault_connection::VaultConnection;
use serde_json::{json, Value};
use std::time::Duration;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, connection_file, read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};

const TIMEOUT: Duration = Duration::from_secs(5);

/// The vault's route goes away between two calls. The connection opens a new
/// one and sends the call again. It never names a launch nonce: this process
/// has none, just like core with Settings protection on.
pub(super) async fn assert_established_route_retry(code: &str) {
    let scratch = prefrontal_test_support::ScratchDir::new("push-vault-route-retry");
    let path = scratch.join("connection.json");
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let info = subc_transport::ConnectionInfo {
        schema: connection_file::SCHEMA_VERSION,
        wire_version: None,
        endpoints: vec![subc_transport::Endpoint {
            host: std::net::Ipv4Addr::LOCALHOST.to_string(),
            port: listener.local_addr().unwrap().port(),
        }],
        key: vec![7; 32],
        daemon_id: [8; 16],
        pid: std::process::id(),
        // The SDK opens no route at a service older than 0.39.
        daemon_ver: "0.41.0".into(),
    };
    connection_file::write_atomic(&path, &info).unwrap();

    let vault = VaultConnection::new(path);
    let peer = async {
        let (mut wire, _) = listener.accept().await.unwrap();
        authenticate_server(
            &mut wire,
            &info.key,
            &info.daemon_id,
            &info.daemon_ver,
            TIMEOUT,
        )
        .await
        .unwrap();
        let first = open_and_read(&mut wire, 1).await;
        assert_eq!(
            serde_json::from_slice::<Value>(&first.body).unwrap(),
            json!({"method": "credential.public_key", "params": {"credential_id": FIRST_KEY}}),
        );
        reply(
            &mut wire,
            &first,
            FrameType::Error,
            json!({"code": code, "message": "route no longer exists"}),
        )
        .await;
        let resent = open_and_read(&mut wire, 2).await;
        assert_eq!(
            resent.body, first.body,
            "retry must resend the same operation"
        );
        reply(&mut wire, &resent, FrameType::Response, json!({
            "result": {"algorithm": "x25519", "public_key_hex": MAC_SENDER_PK, "key_id": MAC_SENDER_KEY_ID},
        })).await;
        wire
    };
    let (key, _wire) = tokio::time::timeout(TIMEOUT, async {
        tokio::join!(vault.public_key(FIRST_KEY), peer)
    })
    .await
    .expect("the vault connection and the fixture must finish the retry");
    let key = key.expect("the replacement route should return its public key");
    assert_eq!(key.algorithm, PublicKeyAlgorithm::X25519);
    assert_eq!(key.key_id, MAC_SENDER_KEY_ID);
}

async fn next_request(wire: &mut TcpStream) -> Frame {
    loop {
        let frame = read_frame(wire).await.unwrap().unwrap();
        if frame.header.ty != FrameType::Request {
            continue;
        }
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        if body["op"] != "server.describe" {
            return frame;
        }
        reply(
            wire,
            &frame,
            FrameType::Response,
            json!({
                "op": "server.describe", "protocol_ver": 2, "subc_ops": [],
                "capabilities": [], "connected_clients": 1,
            }),
        )
        .await;
    }
}

async fn open_and_read(wire: &mut TcpStream, channel: u16) -> Frame {
    let open = next_request(wire).await;
    assert_eq!(open.header.channel, 0);
    let body: Value = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["op"], "route.open");
    assert_eq!(body["target"]["module_id"], "claustrum");
    assert!(body.get("consumer_identity").is_none());
    reply(
        wire,
        &open,
        FrameType::Response,
        json!({
            "op": "route.open", "route_channel": channel, "route_epoch": 1,
        }),
    )
    .await;

    let request = next_request(wire).await;
    assert_eq!(request.header.channel, channel);
    assert_eq!(request.header.epoch, 1);
    request
}

async fn reply(wire: &mut TcpStream, request: &Frame, ty: FrameType, body: Value) {
    let header = request.header;
    let frame = Frame::build_with_version(
        header.ver,
        ty,
        Flags::new(false, Priority::Interactive, false).with_daemon_origin(),
        header.channel,
        header.epoch,
        header.corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(wire, &frame).await.unwrap();
}

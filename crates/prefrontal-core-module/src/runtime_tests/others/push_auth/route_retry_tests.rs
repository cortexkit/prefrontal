use super::{
    ClaustrumCredentialResolver, CredentialResolver, PublicKeyAlgorithm, FIRST_KEY,
    MAC_SENDER_KEY_ID, MAC_SENDER_PK,
};
use serde_json::json;
use serde_json::Value;
use std::time::Duration;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, connection_file, read_frame, write_frame};
use tokio::net::{TcpListener, TcpStream};

const CHILD: &str = "PREFRONTAL_TEST_VAULT_ROUTE_RETRY_CHILD";
const NONCE: &str = "lab-vault-route-retry";
const TIMEOUT: Duration = Duration::from_secs(5);

pub(super) fn assert_established_route_retry(code: &str, test_name: &str) {
    if std::env::var(CHILD).ok().as_deref() != Some(code) {
        // The live resolver reads a process-wide cached nonce. Give it a fixture
        // nonce in a child so other tests' authentication is unaffected.
        let test = format!("runtime_tests::others::push_auth::{test_name}");
        let output =
            std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
                .args(["--exact", &test, "--format", "pretty", "--color", "never"])
                .env(CHILD, code)
                .env(subc_protocol::SUBC_LAUNCH_NONCE_ENV, NONCE)
                .env_remove("SUBC_LAUNCH_NONCE_FD")
                .env_remove("SUBC_LAUNCH_NONCE_PIPE")
                .output()
                .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success()
                && stdout
                    .lines()
                    .any(|line| line == format!("test {test} ... ok")),
            "child must run and pass {test}:\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr),
        );
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(TIMEOUT, exercise_retry(code))
                .await
                .expect("vault client and fixture must finish the retry");
        });
}

async fn exercise_retry(code: &str) {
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
        daemon_ver: "test".into(),
    };
    connection_file::write_atomic(&path, &info).unwrap();

    let resolver = ClaustrumCredentialResolver::new(path, prefrontal_core::MODULE_ID);
    let peer = async {
        let (mut first, request) = open_and_read(&listener, &info, 1).await;
        assert_eq!(
            serde_json::from_slice::<Value>(&request.body).unwrap(),
            json!({"method": "credential.public_key", "params": {"credential_id": FIRST_KEY}}),
        );
        // Keep the first socket alive: the established-route Error, not an I/O
        // failure, must trigger the resend.
        reply(
            &mut first,
            &request,
            FrameType::Error,
            json!({
                "code": code, "message": "route no longer exists",
            }),
        )
        .await;
        let (mut replacement, resent) = open_and_read(&listener, &info, 2).await;
        assert_eq!(
            resent.body, request.body,
            "retry must resend the same operation"
        );
        reply(&mut replacement, &resent, FrameType::Response, json!({
            "result": {"algorithm": "x25519", "public_key_hex": MAC_SENDER_PK, "key_id": MAC_SENDER_KEY_ID},
        })).await;
        Ok(())
    };
    let (key, ()) = tokio::try_join!(resolver.public_key(FIRST_KEY), peer)
        .expect("the replacement route should return its public key");
    assert_eq!(key.algorithm, PublicKeyAlgorithm::X25519);
    assert_eq!(key.key_id, MAC_SENDER_KEY_ID);
}

async fn open_and_read(
    listener: &TcpListener,
    info: &subc_transport::ConnectionInfo,
    channel: u16,
) -> (TcpStream, Frame) {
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
    let open = read_frame(&mut wire).await.unwrap().unwrap();
    assert_eq!(open.header.ty, FrameType::Request);
    assert_eq!(open.header.channel, 0);
    let body: Value = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["op"], "route.open");
    assert_eq!(body["target"]["module_id"], "claustrum");
    assert_eq!(
        body["consumer_identity"]["module_id"],
        prefrontal_core::MODULE_ID
    );
    assert_eq!(body["consumer_identity"]["launch_nonce"], NONCE);
    reply(
        &mut wire,
        &open,
        FrameType::Response,
        json!({
            "op": "route.open", "route_channel": channel, "route_epoch": 1,
        }),
    )
    .await;

    let request = read_frame(&mut wire).await.unwrap().unwrap();
    assert_eq!(request.header.ty, FrameType::Request);
    assert_eq!(request.header.channel, channel);
    assert_eq!(request.header.epoch, 1);
    (wire, request)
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

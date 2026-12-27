use super::*;
use crate::flow_relay::test_support::read_frame;
use prefrontal_test_support::ScratchDir;
use serde::Deserialize;
use serde_json::value::RawValue;
use subc_protocol::{ErrorBody, Frame, FrameType};
use subc_transport::{authenticate_server, write_frame};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

#[derive(Deserialize)]
struct Recording<'a> {
    #[serde(borrow)]
    cases: Vec<Case<'a>>,
}

#[derive(Deserialize)]
struct Case<'a> {
    case: &'a str,
    #[serde(borrow)]
    target: Option<&'a str>,
    #[serde(borrow)]
    request: Option<&'a RawValue>,
    #[serde(borrow)]
    reply: Option<&'a RawValue>,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
    #[serde(borrow)]
    route_open_error: Option<&'a RawValue>,
}

fn recording() -> Recording<'static> {
    serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/fleet-share-relay-v2/cases.json"
    ))
    .unwrap()
}

#[tokio::test]
async fn fleet_share_relay_maps_recorded_refusals() {
    let recording = recording();
    for (name, code, expected) in [
        ("held_for_review", "fed_not_exposed", Unavailable::NotShared),
        ("share_off", "fed_not_exposed", Unavailable::NotShared),
        (
            "peer_away_after_grace",
            "fed_peer_away",
            Unavailable::Offline,
        ),
    ] {
        let case = recording
            .cases
            .iter()
            .find(|case| case.case == name)
            .unwrap();
        let body: ErrorBody = serde_json::from_str(case.error.unwrap().get()).unwrap();
        assert_eq!(body.code, code, "{name}");
        if code == "fed_peer_away" {
            let detail = body.detail.as_ref().unwrap();
            assert_eq!(detail["away_since_ms"], 1700000000000_i64);
            assert_eq!(detail["machine"], "sample-b");
        }
        assert_eq!(
            Unavailable::from_call(CallError::Module(body)),
            expected,
            "{name}"
        );
    }

    let case = recording
        .cases
        .iter()
        .find(|case| case.case == "prefrontal_not_running")
        .unwrap();
    let relay = Relay::start(case).await;
    let module_id = case.target.unwrap();
    let consumer = SubcConsumer::connect(&relay.path, ConsumerOptions::default())
        .await
        .unwrap();
    let error = consumer
        .open_route(
            RouteTarget::ManagementSurface {
                module_id: module_id.into(),
            },
            BindIdentity::new(prefrontal_core::MODULE_ID, "fleet-share"),
            CallOptions {
                timeout: DEADLINE,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    let refusal = error
        .route_open_refusal()
        .expect("recorded daemon refusal, not a transport failure");
    assert_eq!(refusal.code, "unknown_module");
    assert_eq!(
        refusal.message,
        format!("module_id '{module_id}' is not registered")
    );
    assert_eq!(Unavailable::from_call(error), Unavailable::Offline);
    relay.task.await.unwrap();
}

struct PairedComputer(Peer);

impl HolderTarget for PairedComputer {
    fn paired(&self) -> BoxFuture<'_, Result<Vec<Peer>, Unavailable>> {
        Box::pin(async { Ok(vec![self.0.clone()]) })
    }
}

#[tokio::test]
async fn fleet_share_relay_reads_recorded_replies() {
    let recording = recording();
    for method in [BOARD_ITEM, WAITS_ON, WORKSPACE_READ] {
        let case = recording
            .cases
            .iter()
            .find(|case| case.case == method)
            .unwrap();
        let request: Value = serde_json::from_str(case.request.unwrap().get()).unwrap();
        let params = &request["params"];
        let expected: Value = serde_json::from_str(case.reply.unwrap().get()).unwrap();
        let fingerprint = case
            .target
            .unwrap()
            .strip_prefix("fed:")
            .unwrap()
            .strip_suffix(":prefrontal")
            .unwrap();
        // The target's box ID is not in the recording. Only its fingerprint
        // crosses route.open; the box ID supplies a local inventory lookup key.
        let peer = Peer {
            fingerprint: fingerprint.into(),
            box_id: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
            name: "Test holder".into(),
        };
        let relay = Relay::start(case).await;
        let client = Client::with_ports(
            Arc::new(PairedComputer(peer.clone())),
            Arc::new(ManagementRoute {
                path: relay.path.clone(),
                consumer: Default::default(),
            }),
        );

        let actual = match method {
            BOARD_ITEM => {
                let item = client
                    .board_item(&ItemKey {
                        owner_agent_id: params["owner_agent_id"].as_str().unwrap().into(),
                        item_id: params["item_id"].as_str().unwrap().into(),
                        box_id: peer.box_id.clone(),
                        epoch: 1,
                    })
                    .await
                    .unwrap();
                json!({"item":item})
            }
            WAITS_ON => {
                let waits = client
                    .waits_on(&peer, params["agent_id"].as_str().unwrap())
                    .await
                    .unwrap();
                json!({"waits":waits})
            }
            WORKSPACE_READ => client
                .workspace(
                    peer.box_id.as_deref(),
                    params["agent_id"].as_str().unwrap(),
                    params["view"].as_str().unwrap(),
                )
                .await
                .unwrap(),
            _ => unreachable!(),
        };
        assert_eq!(actual, expected["result"], "{method}");
        relay.task.await.unwrap();
    }
}

struct Relay {
    _scratch: ScratchDir,
    path: PathBuf,
    task: JoinHandle<()>,
}

impl Relay {
    async fn start(case: &Case<'_>) -> Self {
        let scratch = ScratchDir::new("fleet-share-relay");
        let path = scratch.join("subc-connection.json");
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let key = [0x5au8; 32];
        let daemon_id = [0x2cu8; 16];
        std::fs::write(
            &path,
            serde_json::to_vec(&json!({
                "schema": 1,
                "endpoints": [{"host": "127.0.0.1", "port": listener.local_addr().unwrap().port()}],
                "key": key.to_vec(),
                "daemon_id": daemon_id.to_vec(),
                "pid": std::process::id(),
                "daemon_ver": "0.46.0",
            }))
            .unwrap(),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }

        let module_id = case.target.unwrap().to_owned();
        let open_error = case
            .route_open_error
            .map(|body| body.get().as_bytes().to_vec());
        let reply = case.reply.map(|body| body.get().as_bytes().to_vec());
        let request: Value = serde_json::from_str(case.request.unwrap().get()).unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            authenticate_server(&mut stream, &key, &daemon_id, "test", DEADLINE)
                .await
                .unwrap();
            let open = read_frame(&mut stream).await.unwrap().unwrap();
            assert_eq!(open.header.channel, 0);
            assert_eq!(open.header.ty, FrameType::Request);
            let body: Value = serde_json::from_slice(&open.body).unwrap();
            assert_eq!(body["op"], "route.open");
            assert_eq!(
                body["target"],
                json!({"kind":"management_surface", "module_id":module_id})
            );
            if let Some(error) = open_error {
                send(&mut stream, &open, FrameType::Error, error).await;
                return;
            }
            send(
                &mut stream,
                &open,
                FrameType::Response,
                br#"{"op":"route.open","route_channel":1,"route_epoch":1}"#.to_vec(),
            )
            .await;
            let query = read_frame(&mut stream).await.unwrap().unwrap();
            assert_eq!(query.header.channel, 1);
            assert_eq!(query.header.ty, FrameType::Request);
            assert_eq!(
                serde_json::from_slice::<Value>(&query.body).unwrap(),
                request
            );
            send(&mut stream, &query, FrameType::Response, reply.unwrap()).await;
        });
        Self {
            _scratch: scratch,
            path,
            task,
        }
    }
}

async fn send(stream: &mut TcpStream, request: &Frame, ty: FrameType, body: Vec<u8>) {
    let header = request.header;
    let frame = Frame::build_with_version(
        header.ver,
        ty,
        header.flags,
        header.channel,
        header.epoch,
        header.corr,
        body,
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
}

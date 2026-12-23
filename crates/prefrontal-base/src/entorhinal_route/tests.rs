use super::*;
use crate::flow_relay::test_support::read_frame;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::time::Duration;
use subc_protocol::{ErrorBody, Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, write_frame};

enum Reply {
    Success,
    Disconnect,
    Module(&'static str),
}

#[derive(Default)]
struct Observed {
    connections: usize,
    opens: Vec<Value>,
    requests: Vec<Vec<u8>>,
    replies: VecDeque<Reply>,
}

struct Daemon {
    _dir: prefrontal_test_support::ScratchDir,
    file: PathBuf,
    observed: Arc<Mutex<Observed>>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Daemon {
    async fn start() -> Self {
        let dir = prefrontal_test_support::ScratchDir::new("entorhinal-route");
        let file = dir.path().join("connection.json");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let key = [0x5a; 32];
        let daemon_id = [0x2c; 16];
        std::fs::write(
            &file,
            serde_json::to_vec(&json!({
                "schema": 1,
                "endpoints": [{"host": "127.0.0.1", "port": listener.local_addr().unwrap().port()}],
                "key": key.to_vec(), "daemon_id": daemon_id.to_vec(),
                "pid": std::process::id(), "daemon_ver": "0.48.1",
            }))
            .unwrap(),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let observed = Arc::new(Mutex::new(Observed::default()));
        let captured = Arc::clone(&observed);
        let server = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let captured = Arc::clone(&captured);
                connections.spawn(async move {
                    if authenticate_server(
                        &mut stream,
                        &key,
                        &daemon_id,
                        "test",
                        Duration::from_secs(5),
                    )
                    .await
                    .is_err()
                    {
                        return;
                    }
                    captured.lock().unwrap().connections += 1;
                    let flags = Flags::new(false, Priority::Passive, false);
                    while let Ok(Some(frame)) = read_frame(&mut stream).await {
                        if frame.header.ty != FrameType::Request {
                            continue;
                        }
                        let (ty, body) = if frame.header.channel == 0 {
                            let request: Value = serde_json::from_slice(&frame.body).unwrap();
                            assert_eq!(request["op"], "route.open");
                            captured.lock().unwrap().opens.push(request);
                            (
                                FrameType::Response,
                                json!({"op":"route.open", "route_channel":7, "route_epoch":1}),
                            )
                        } else {
                            let reply = {
                                let mut observed = captured.lock().unwrap();
                                observed.requests.push(frame.body.clone());
                                observed.replies.pop_front().unwrap_or(Reply::Success)
                            };
                            match reply {
                                Reply::Disconnect => break,
                                Reply::Module(code) => (
                                    FrameType::Error,
                                    serde_json::to_value(ErrorBody::new(code, "module refused"))
                                        .unwrap(),
                                ),
                                Reply::Success => (FrameType::Response, json!({"result":{}})),
                            }
                        };
                        let response = Frame::build(
                            ty,
                            flags,
                            frame.header.channel,
                            frame.header.epoch,
                            frame.header.corr,
                            serde_json::to_vec(&body).unwrap(),
                        )
                        .unwrap();
                        if write_frame(&mut stream, &response).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        Self {
            _dir: dir,
            file,
            observed,
            server,
        }
    }

    fn route(&self, session: &str) -> Arc<ManagementRoute> {
        ManagementRoute::shared(
            &self.file,
            BindIdentity::new(prefrontal_core::MODULE_ID, session),
        )
    }

    fn reply(&self, reply: Reply) {
        self.observed.lock().unwrap().replies.push_back(reply);
    }

    fn counts(&self) -> (usize, usize, usize) {
        let observed = self.observed.lock().unwrap();
        (
            observed.connections,
            observed.opens.len(),
            observed.requests.len(),
        )
    }
}

async fn call(route: &ManagementRoute, retry: Retry) -> Result<Vec<u8>, RouteError> {
    let options = CallOptions {
        timeout: Duration::from_secs(4),
        ..Default::default()
    };
    route
        .call(
            br#"{"method":"agent.where","params":{"agent_id":"head"}}"#.to_vec(),
            options.clone(),
            options,
            retry,
        )
        .await
}

#[tokio::test]
async fn fresh_services_share_one_lazy_management_connection_and_route() {
    let daemon = Daemon::start().await;
    let first = daemon.route("agent-sessions");
    assert!(Arc::ptr_eq(&first, &daemon.route("agent-sessions")));
    assert_eq!(
        daemon.counts(),
        (0, 0, 0),
        "the holder must not dial before use"
    );
    for _ in 0..5 {
        call(&daemon.route("agent-sessions"), Retry::Transport)
            .await
            .unwrap();
    }
    assert_eq!(daemon.counts(), (1, 1, 5));
    call(&daemon.route("projects-consumer"), Retry::Transport)
        .await
        .unwrap();
    assert_eq!(
        daemon.counts(),
        (2, 2, 6),
        "different bind identities must not share a route"
    );
}

#[tokio::test]
async fn temporary_runtime_calls_do_not_reuse_or_replace_the_shared_connection() {
    let daemon = Daemon::start().await;
    let shared = daemon.route("agent-sessions");
    call(&shared, Retry::Transport).await.unwrap();
    for _ in 0..2 {
        without_reuse(async {
            let temporary = daemon.route("agent-sessions");
            assert!(!Arc::ptr_eq(&shared, &temporary));
            call(&temporary, Retry::Transport).await.unwrap();
        })
        .await;
    }
    call(&daemon.route("agent-sessions"), Retry::Transport)
        .await
        .unwrap();
    assert_eq!(daemon.counts(), (3, 3, 4));
}

#[tokio::test]
async fn route_loss_reopens_once_and_retries_the_identical_request() {
    let daemon = Daemon::start().await;
    let route = daemon.route("agent-sessions");
    call(&route, Retry::Transport).await.unwrap();
    daemon.reply(Reply::Disconnect);
    call(&route, Retry::Transport).await.unwrap();
    assert_eq!(daemon.counts(), (2, 2, 3));
    {
        let observed = daemon.observed.lock().unwrap();
        assert_eq!(observed.requests[1], observed.requests[2]);
    }
    daemon.reply(Reply::Disconnect);
    daemon.reply(Reply::Disconnect);
    assert!(call(&route, Retry::Transport).await.is_err());
    assert_eq!(
        daemon.counts(),
        (3, 3, 5),
        "a failed replacement is not retried again"
    );
    call(&route, Retry::Transport).await.unwrap();
    assert_eq!(
        daemon.counts(),
        (4, 4, 6),
        "a failed replacement is evicted"
    );
}

#[tokio::test]
async fn module_refusals_keep_the_route_even_with_reload_codes() {
    let daemon = Daemon::start().await;
    for code in ["refused", "target_unavailable", "module_reloading"] {
        call(&daemon.route("agent-sessions"), Retry::Transport)
            .await
            .unwrap();
        daemon.reply(Reply::Module(code));
        let error = call(&daemon.route("agent-sessions"), Retry::Transport)
            .await
            .unwrap_err();
        assert!(matches!(error, RouteError::Request(CallError::Module(body)) if body.code == code));
    }
    call(&daemon.route("agent-sessions"), Retry::Transport)
        .await
        .unwrap();
    assert_eq!(
        daemon.counts(),
        (1, 1, 7),
        "module refusals are neither retried nor evicted"
    );
}

#[tokio::test]
async fn relay_outcome_unknown_is_not_retried_but_the_next_call_reopens() {
    let daemon = Daemon::start().await;
    let route = daemon.route("agent-identity-relay");
    call(&route, Retry::BeforeRequest).await.unwrap();
    daemon.reply(Reply::Disconnect);
    let error = call(&route, Retry::BeforeRequest).await.unwrap_err();
    let RouteError::Request(error) = error else {
        panic!("expected a request failure")
    };
    assert!(matches!(
        crate::agent_identity_relay::classify_call_error(error),
        crate::agent_identity_relay::RelayFailure::OutcomeUnknown(_)
    ));
    assert_eq!(
        daemon.counts(),
        (1, 1, 2),
        "a sent relay mutation must not be replayed"
    );
    call(&route, Retry::BeforeRequest).await.unwrap();
    assert_eq!(daemon.counts(), (2, 2, 3));
}

//! A fake daemon that serves only the tool catalog of AFT.

use std::time::Duration;

use serde_json::json;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{read_frame, write_frame};

use crate::manager_runtime::ManagerRuntime;

/// Serves a one-module AFT tool catalog over a loopback subc socket and
/// points the runtime's connection file at it, so merge-gather prepares can
/// pass the read-tool catalog check that normally requires a live daemon.
pub async fn spawn_fake_aft_catalog_daemon(runtime: &ManagerRuntime) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let key = [0x5au8; 32];
    let daemon_id = [0x2cu8; 16];
    let conn_json = serde_json::to_vec(&json!({
        "schema": 1,
        "endpoints": [{ "host": "127.0.0.1", "port": address.port() }],
        "key": key.to_vec(),
        "daemon_id": daemon_id.to_vec(),
        "pid": std::process::id(),
        "daemon_ver": "0.46.0",
    }))
    .unwrap();
    std::fs::write(&runtime.core_ctx.connection_file, &conn_json).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            &runtime.core_ctx.connection_file,
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                if subc_transport::authenticate_server(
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
                let modules = json!([{
                    "module_id": "aft-fake-catalog",
                    "control_ops": [],
                    "roles": [{
                        "role": "tool_provider",
                        "identity_scope": [],
                        "concurrency": "module_managed",
                        "emits_push": false,
                        "sub_supervises": false,
                        "tools": [
                            { "name": "read", "description": "read", "execution_mode":"pure", "schema": {"type": "object"} },
                            { "name": "search", "description": "search", "execution_mode":"pure", "schema": {"type": "object"} },
                        ],
                    }],
                }]);
                let body = serde_json::to_vec(&json!({ "op":"catalog.list", "generation":1, "subc_ops":["catalog.list"], "modules": modules })).unwrap();
                loop {
                    let Ok(Some(frame)) = read_frame(&mut stream).await else {
                        return;
                    };
                    if frame.header.ty != FrameType::Request {
                        continue;
                    }
                    let Ok(response) = Frame::build(
                        FrameType::Response,
                        Flags::new(false, Priority::Passive, false),
                        0,
                        0,
                        frame.header.corr,
                        body.clone(),
                    ) else {
                        return;
                    };
                    if write_frame(&mut stream, &response).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
}

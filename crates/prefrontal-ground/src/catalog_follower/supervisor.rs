//! Asks the daemon which modules it supervises.

use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::net::TcpStream;

/// The supervisor table is daemon-owned: it does not need a fresh route into the
/// wedged module. A missing/slow daemon is unknown evidence, never an outage verdict.
pub async fn broca_resume_provider_health(path: &Path) -> Option<Vec<Value>> {
    broca_supervisor_modules(path).await
}

/// Read the current endpoint from disk for each probe. An empty supervisor table
/// is evidence that Broca is absent, distinct from a daemon that could not be read.
pub async fn broca_supervisor_modules(path: &Path) -> Option<Vec<Value>> {
    tokio::time::timeout(Duration::from_millis(500), async {
        let conn = connection_file::read(path).ok()?;
        let endpoint = conn.endpoints.first()?;
        let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .ok()?;
        authenticate_client(&mut stream, &conn, Duration::from_millis(500))
            .await
            .ok()?;
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            42,
            serde_json::to_vec(&json!({"op": "supervisor.list"})).ok()?,
        )
        .ok()?;
        write_frame(&mut stream, &frame).await.ok()?;
        loop {
            let frame = read_frame(&mut stream).await.ok()??;
            if frame.header.channel != 0 || frame.header.corr != 42 {
                continue;
            }
            if frame.header.ty != FrameType::Response {
                return None;
            }
            let value: Value = serde_json::from_slice(&frame.body).ok()?;
            return value
                .get("modules")
                .or_else(|| value.get("result")?.get("modules"))?
                .as_array()
                .cloned();
        }
    })
    .await
    .ok()
    .flatten()
}

use std::fs::File;
use std::path::Path;

use cortexkit_role_agent_data::errors::{ErrorBody, RefusalCode};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

use super::{stream::MAX_BYTES, unavailable, STREAM};

const CHUNK: usize = 128 * 1024;

#[async_trait::async_trait]
pub trait MoveDoor: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody>;

    async fn read_sealed(&self, params: Value) -> Result<Value, SealedReadError> {
        self.call("session.read", params).await.map_err(Into::into)
    }
}

#[derive(Debug)]
pub struct SealedReadError {
    pub(crate) error: ErrorBody,
    pub(crate) cut_item_missing: bool,
}

impl From<ErrorBody> for SealedReadError {
    fn from(error: ErrorBody) -> Self {
        Self {
            error,
            cut_item_missing: false,
        }
    }
}

pub struct EngramDoor<'a> {
    path: &'a Path,
    connection: tokio::sync::OnceCell<SubcConsumer>,
}

impl<'a> EngramDoor<'a> {
    pub fn new(path: &'a Path) -> Self {
        Self {
            path,
            connection: tokio::sync::OnceCell::new(),
        }
    }
}

#[async_trait::async_trait]
impl MoveDoor for EngramDoor<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.call_door(method, params)
            .await
            .map_err(|err| err.error)
    }

    async fn read_sealed(&self, params: Value) -> Result<Value, SealedReadError> {
        self.call_door("session.read", params).await
    }
}

impl EngramDoor<'_> {
    async fn call_door(&self, method: &str, params: Value) -> Result<Value, SealedReadError> {
        let sealed_read = method == "session.read" && params["cutId"].is_string();
        let consumer = self
            .connection
            .get_or_try_init(|| SubcConsumer::connect(self.path, ConsumerOptions::default()))
            .await
            .map_err(unavailable)?;
        let reply = prefrontal_base::route_open::call(
            consumer,
            RouteTarget::InternalService {
                module_id: "engram".into(),
                service_id: "session-door".into(),
            },
            BindIdentity::new(prefrontal_core::MODULE_ID, "agent-move"),
            serde_json::to_vec(&json!({"method":method,"params":params})).map_err(unavailable)?,
            CallOptions::default(),
        )
        .await
        .map_err(|err| match (sealed_read, err) {
            (true, CallError::Module(body)) => sealed_read_refusal(&body.code, &body.message),
            (_, err) => unavailable(err).into(),
        })?;
        let mut envelope: Value = serde_json::from_slice(&reply).map_err(unavailable)?;
        if sealed_read {
            if let Some(code) = envelope["error"]["code"].as_str() {
                return Err(sealed_read_refusal(
                    code,
                    envelope["error"]["message"].as_str().unwrap_or(code),
                ));
            }
        }
        envelope
            .as_object_mut()
            .and_then(|object| object.remove("result"))
            .ok_or_else(|| unavailable("invalid session-door reply").into())
    }
}

fn sealed_read_refusal(code: &str, message: &str) -> SealedReadError {
    let error = match code {
        "cut_import_pending" | "not_found" => ErrorBody::new(RefusalCode::CutNotReady, message),
        "verify_failed" => damaged(message),
        "cut_item_missing"
        | "cut_not_published"
        | "cut_takeover_closed"
        | "cut_range_not_local" => ErrorBody::new(
            RefusalCode::ParticipantFailed,
            format!("Could not read sealed move stream: {message}"),
        ),
        _ => unavailable(message),
    };
    SealedReadError {
        error,
        cut_item_missing: code == "cut_item_missing",
    }
}

fn hex(data: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    data.iter()
        .flat_map(|byte| {
            [
                HEX[(byte >> 4) as usize] as char,
                HEX[(byte & 15) as usize] as char,
            ]
        })
        .collect()
}

pub(super) async fn cover(door: &dyn MoveDoor, session: &str, end: u64) -> Result<(), ErrorBody> {
    let cover = door
        .call("session.cover", json!({"sessionRef":session}))
        .await?;
    if cover["durableOffset"].as_u64() != Some(end)
        || cover["cloudOffset"].as_u64().unwrap_or(0) < end
    {
        return Err(unavailable("the move stream is not covered yet"));
    }
    Ok(())
}

pub(super) async fn upload(
    door: &dyn MoveDoor,
    session: &str,
    file: File,
    len: u64,
) -> Result<(), ErrorBody> {
    let mut file = tokio::fs::File::from_std(file);
    let mut offset = 0_u64;
    let mut chunk = vec![0_u8; CHUNK];
    while offset < len {
        let count = (len - offset).min(CHUNK as u64) as usize;
        tokio::io::AsyncReadExt::read_exact(&mut file, &mut chunk[..count])
            .await
            .map_err(unavailable)?;
        let bytes = hex(&chunk[..count]);
        let next = offset + count as u64;
        match door
            .call(
                "session.admit",
                json!({"sessionRef":session,"fromOffset":offset,"bytes":bytes}),
            )
            .await
        {
            Ok(reply) if reply["durableOffset"].as_u64() == Some(next) => {}
            Ok(_) => return Err(unavailable("unexpected move stream admission reply")),
            Err(admission) => {
                // An admit can commit before its reply is lost. A readback is
                // safe for both that case and a resend after a restart.
                let existing = door
                    .call(
                        "session.read",
                        json!({"sessionRef":session,"fromOffset":offset,"limit":count}),
                    )
                    .await;
                match existing
                    .as_ref()
                    .ok()
                    .and_then(|reply| reply["bytes"].as_str())
                {
                    Some(seen) if seen == bytes => {}
                    Some(seen) if seen.len() == bytes.len() => {
                        return Err(ErrorBody::new(
                            RefusalCode::ParticipantFailed,
                            "the door already holds different bytes for this move stream",
                        ))
                    }
                    _ => return Err(admission),
                }
            }
        }
        offset = next;
    }
    cover(door, session, len).await
}

pub(super) struct SealedStream {
    pub bytes: Vec<u8>,
    pub digest: String,
    pub source_cut: Option<String>,
}

pub(super) async fn download(
    door: &dyn MoveDoor,
    cut: &str,
    session: &str,
) -> Result<SealedStream, SealedReadError> {
    use sha2::{Digest, Sha256};

    let read = |offset: u64, limit: u64| {
        door.read_sealed(
            json!({"sessionRef":session,"stream":STREAM,"cutId":cut,"fromOffset":offset,"limit":limit}),
        )
    };
    let mut page = read(0, CHUNK as u64).await?;
    let end = page["streamEnd"]
        .as_u64()
        .filter(|end| *end > 0 && *end <= MAX_BYTES)
        .ok_or_else(|| damaged("invalid sealed move stream length"))?;
    let digest = page["digest"]
        .as_str()
        .ok_or_else(|| damaged("sealed move stream has no digest"))?
        .to_owned();
    let source_cut = page["sourceCutId"].as_str().map(str::to_owned);
    let mut bytes = Vec::with_capacity(end as usize);
    loop {
        let from = bytes.len() as u64;
        let count = (end - from).min(CHUNK as u64);
        if page["fromOffset"].as_u64() != Some(from)
            || page["endOffset"].as_u64() != Some(from + count)
            || page["streamEnd"].as_u64() != Some(end)
            || page["digest"].as_str() != Some(&digest)
            || page["sourceCutId"].as_str() != source_cut.as_deref()
        {
            return Err(damaged("door page does not match the sealed move stream").into());
        }
        let encoded = page["bytes"]
            .as_str()
            .filter(|encoded| encoded.is_ascii() && encoded.len() as u64 == 2 * count)
            .ok_or_else(|| damaged("invalid move stream page bytes"))?;
        for i in (0..encoded.len()).step_by(2) {
            bytes.push(
                u8::from_str_radix(&encoded[i..i + 2], 16)
                    .map_err(|_| damaged("invalid move stream page hex"))?,
            );
        }
        let next = bytes.len() as u64;
        if next == end {
            break;
        }
        page = read(next, (end - next).min(CHUNK as u64))
            .await
            .map_err(|err| err.error)?;
    }
    if hex(&Sha256::digest(&bytes)) != digest {
        return Err(damaged("move stream bytes do not match the sealed digest").into());
    }
    Ok(SealedStream {
        bytes,
        digest,
        source_cut,
    })
}

pub(super) fn damaged(reason: impl Into<String>) -> ErrorBody {
    use cortexkit_role_agent_data::errors::DigestMismatchDetail;
    ErrorBody::with_digest_mismatch_detail(
        DigestMismatchDetail::new("staging_digest_mismatch"),
        reason,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    struct RestoredReply;

    #[async_trait::async_trait]
    impl MoveDoor for RestoredReply {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            let sample: Value = serde_json::from_str(include_str!(
                "../../../../test-vectors/engram-archive-v1/session-read-restore.json"
            ))
            .unwrap();
            assert_eq!(sample["method"], method);
            assert_eq!(
                params,
                json!({"cutId":"installing-cut","sessionRef":"fixture-session",
                       "stream":"reserved:prefrontal","fromOffset":0,"limit":CHUNK})
            );
            Ok(sample["reply"]["result"].clone())
        }
    }

    #[tokio::test]
    async fn restored_session_read_sample_preserves_verified_source_cut() {
        let sealed = download(&RestoredReply, "installing-cut", "fixture-session")
            .await
            .unwrap();
        assert_eq!(sealed.bytes, b"archived conversation\n");
        assert_eq!(sealed.source_cut.as_deref(), Some("<id-10>"));
    }
}

//! Deterministic request/reply samples from the attachment method dispatcher.

use crate::attachments::commands::{
    append_upload_at, begin_upload_at, commit_upload_at, dispatch_framed_append_at,
    upload_status_at, AttachmentOpError, APPEND,
};
use crate::runtime_tests::others::attachments::{digest, rig};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use base64::Engine;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const NOW: i64 = 1_800_000_000_000;

struct Capture {
    store: AlfonsoCoreStore,
    spool: PathBuf,
    now: i64,
    samples: BTreeMap<String, Value>,
}

impl Capture {
    fn new() -> Self {
        let (store, spool) = rig("upload-vectors");
        // Replace only SQLite's id entropy on this fixture's writer connection.
        // The real upload transaction and persisted rows remain in use.
        let next_id = AtomicU64::new(1);
        store
            .with_board_write_for_test(|conn| {
                conn.create_scalar_function(
                    "randomblob",
                    1,
                    rusqlite::functions::FunctionFlags::SQLITE_UTF8,
                    move |context| {
                        assert_eq!(context.get::<i64>(0)?, 8);
                        Ok(next_id
                            .fetch_add(1, Ordering::SeqCst)
                            .to_be_bytes()
                            .to_vec())
                    },
                )
            })
            .unwrap();
        Self {
            store,
            spool,
            now: NOW,
            samples: BTreeMap::new(),
        }
    }

    fn call(&mut self, name: &str, method: &str, params: Value) -> Value {
        let input = params.clone();
        let response = match method {
            "attachment.begin" => begin_upload_at(input, &self.store, &self.spool, self.now, None),
            APPEND => append_upload_at(input, &self.store, &self.spool, self.now),
            "attachment.status" => upload_status_at(input, &self.store, &self.spool, self.now),
            "attachment.commit" => commit_upload_at(input, &self.store, &self.spool, self.now),
            _ => panic!("unknown attachment sample method {method}"),
        };
        self.record(name, method, params, None, response)
    }

    fn framed_append(&mut self, name: &str, params: Value, payload: &[u8]) -> Value {
        let response =
            dispatch_framed_append_at(params.clone(), payload, &self.store, &self.spool, self.now);
        self.record(name, APPEND, params, Some(payload), response)
    }

    fn record(
        &mut self,
        name: &str,
        method: &str,
        params: Value,
        payload: Option<&[u8]>,
        response: Result<Value, AttachmentOpError>,
    ) -> Value {
        let (outcome, reply) = match response {
            Ok(reply) => ("result", reply),
            Err(error) => (
                "error",
                json!({"code": error.code, "message": error.message}),
            ),
        };
        let mut sample = json!({
            "now_ms": self.now,
            "request": {"method": method, "params": params},
            "outcome": outcome,
            "reply": reply,
        });
        if let Some(payload) = payload {
            sample["payload_base64"] =
                json!(base64::engine::general_purpose::STANDARD.encode(payload));
        }
        assert!(self.samples.insert(name.to_string(), sample).is_none());
        reply
    }

    fn begin(&mut self, name: &str, bytes: &[u8]) -> Value {
        self.call(
            name,
            "attachment.begin",
            json!({"sha256": digest(bytes), "size": bytes.len(), "mime": "text/plain"}),
        )
    }

    fn append(&mut self, name: &str, id: &Value, offset: i64, bytes: &[u8]) {
        self.call(
            name,
            "attachment.append",
            json!({
                "attachment_id": id,
                "offset": offset,
                "bytes_b64": base64::engine::general_purpose::STANDARD.encode(bytes),
            }),
        );
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(self.spool.parent().unwrap());
    }
}

#[test]
fn attachment_upload_vectors_match_real_dispatch() {
    let mut capture = Capture::new();
    let hello = b"hello";
    let begun = capture.begin("01-begin.json", hello);
    let id = &begun["attachment_id"];
    let params = json!({"attachment_id": id});
    capture.call(
        "02-status-before-append.json",
        "attachment.status",
        params.clone(),
    );
    capture.append("03-append.json", id, 0, hello);
    capture.call(
        "04-status-after-append.json",
        "attachment.status",
        params.clone(),
    );
    capture.call("05-commit.json", "attachment.commit", params);

    capture.call(
        "refused-begin-too-large.json",
        "attachment.begin",
        json!({
            "sha256": digest(hello),
            "size": begun["max_bytes"].as_i64().unwrap() + 1,
            "mime": "text/plain",
        }),
    );

    let gap = capture.begin("gap-begin.json", b"gap!!");
    capture.call(
        "refused-commit-gap.json",
        "attachment.commit",
        json!({"attachment_id": gap["attachment_id"]}),
    );
    capture.append(
        "refused-append-wrong-offset.json",
        &gap["attachment_id"],
        1,
        b"gap!!",
    );

    let mismatch = capture.begin("digest-mismatch-begin.json", hello);
    capture.append(
        "digest-mismatch-append.json",
        &mismatch["attachment_id"],
        0,
        b"world",
    );
    capture.call(
        "refused-commit-digest-mismatch.json",
        "attachment.commit",
        json!({"attachment_id": mismatch["attachment_id"]}),
    );
    let resumed = capture.begin("digest-mismatch-begin-again.json", hello);
    let params = json!({"attachment_id": resumed["attachment_id"]});
    capture.call(
        "digest-mismatch-status.json",
        "attachment.status",
        params.clone(),
    );
    capture.append(
        "digest-mismatch-append-again.json",
        &resumed["attachment_id"],
        0,
        hello,
    );
    capture.call(
        "digest-mismatch-commit-again.json",
        "attachment.commit",
        params,
    );

    capture.call(
        "refused-status-unknown.json",
        "attachment.status",
        json!({"attachment_id": "att_ffffffffffffffff"}),
    );

    let expired = capture.begin("expired-begin.json", b"later");
    capture.now = expired["expires_at"].as_i64().unwrap();
    capture.append(
        "refused-append-expired.json",
        &expired["attachment_id"],
        0,
        b"later",
    );
    capture.call(
        "expired-status.json",
        "attachment.status",
        json!({"attachment_id": expired["attachment_id"]}),
    );

    let bytes = b"\x00\xff\x80\x7f";
    let mut begin = json!({
        "sha256": digest(bytes), "size": bytes.len(), "mime": "image/jpeg", "max_chunk_bytes": 47_612,
    });
    capture.call(
        "refused-begin-small-chunk.json",
        "attachment.begin",
        begin.clone(),
    );
    begin["max_chunk_bytes"] = json!(1_048_576);
    let framed = capture.call("framed-begin.json", "attachment.begin", begin);
    let params = json!({"attachment_id": framed["attachment_id"], "offset": 0});
    capture.call("refused-append-no-bytes.json", APPEND, params.clone());
    let mut both = params.clone();
    both["bytes_b64"] = json!(base64::engine::general_purpose::STANDARD.encode(bytes));
    capture.framed_append("refused-framed-append-both-forms.json", both, bytes);
    capture.framed_append(
        "refused-framed-append-wrong-length.json",
        params.clone(),
        &bytes[..3],
    );
    capture.framed_append("framed-append.json", params, bytes);

    let dir = std::env::var_os("ATTACHMENT_UPLOAD_VECTOR_DIR").map_or_else(
        || {
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/attachment-upload-v1")
        },
        PathBuf::from,
    );
    let update = std::env::var_os("UPDATE_ATTACHMENT_UPLOAD_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let mut sums = String::new();
    for (name, sample) in &capture.samples {
        let bytes = format!("{}\n", serde_json::to_string_pretty(sample).unwrap()).into_bytes();
        if update {
            std::fs::write(dir.join(name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(dir.join(name)).unwrap_or_default(),
            bytes,
            "served sample drifted: {name}; regenerate with UPDATE_ATTACHMENT_UPLOAD_VECTORS=1"
        );
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    if update {
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap_or_default(),
        sums,
        "attachment upload SHA256SUMS drifted"
    );
}

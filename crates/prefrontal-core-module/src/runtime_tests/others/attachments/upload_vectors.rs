//! Deterministic request/reply samples from the attachment method dispatcher.

use crate::attachments::commands::dispatch_at;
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
        let (outcome, reply) = match dispatch_at(
            method,
            params.clone(),
            &self.store,
            &self.spool,
            self.now,
            None,
        ) {
            Ok(reply) => ("result", reply),
            Err(error) => (
                "error",
                json!({"code": error.code, "message": error.message}),
            ),
        };
        assert!(self
            .samples
            .insert(
                name.to_string(),
                json!({
                    "now_ms": self.now,
                    "request": {"method": method, "params": params},
                    "outcome": outcome,
                    "reply": reply,
                }),
            )
            .is_none());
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

    let dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/attachment-upload-v1");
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

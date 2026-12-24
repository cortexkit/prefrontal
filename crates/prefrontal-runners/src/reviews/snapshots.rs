//! Immutable review-version copies. Caller-supplied hashes are never treated as
//! evidence that today's local file still contains the reviewed bytes.

use sha2::{Digest, Sha256};

use super::{local_computer, ReviewError, ReviewRecord, ReviewSnapshot};
use prefrontal_core_store::reviews::RoundRecord;
use prefrontal_core_store::AlfonsoCoreStore;

pub(super) const MAX_FILE_BYTES: usize = 20 * 1024 * 1024;

pub(super) fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn unavailable(reason: &str) -> ReviewSnapshot {
    ReviewSnapshot::Unavailable {
        reason: reason.into(),
    }
}

pub(super) fn artifact_snapshot(
    record: &prefrontal_core_store::ArtifactRecord,
    version: &str,
) -> ReviewSnapshot {
    ReviewSnapshot::Stored {
        artifact_id: record.artifact_id.clone(),
        sha256: version.to_string(),
        size_bytes: record.byte_count.unwrap_or(0) as u64,
    }
}

pub(super) fn store_bytes(
    store: &AlfonsoCoreStore,
    agent: &str,
    title: &str,
    mime: &str,
    bytes: &[u8],
) -> Result<ReviewSnapshot, ReviewError> {
    let artifact_id = crate::artifacts_v2::store_core_file(store, agent, title, mime, bytes)
        .map_err(|e| ReviewError::new(e.code, e.message))?;
    Ok(ReviewSnapshot::Stored {
        artifact_id,
        sha256: sha256(bytes),
        size_bytes: bytes.len() as u64,
    })
}

/// Use the same buffer that supplied the version hash, never a second file read.
pub(super) fn file_bytes(
    store: &AlfonsoCoreStore,
    agent: &str,
    bytes: &[u8],
    version: &str,
) -> Result<ReviewSnapshot, ReviewError> {
    if bytes.len() > MAX_FILE_BYTES {
        return Ok(ReviewSnapshot::TooLarge {
            size_bytes: bytes.len() as u64,
        });
    }
    if sha256(bytes) != version {
        return Ok(unavailable("version_mismatch"));
    }
    store_bytes(
        store,
        agent,
        "review file snapshot",
        "application/octet-stream",
        bytes,
    )
}

pub(super) fn capture_file(
    store: &AlfonsoCoreStore,
    agent: &str,
    computer: &str,
    path: &str,
    version: &str,
) -> Result<ReviewSnapshot, ReviewError> {
    if computer != local_computer(store)? {
        return Ok(unavailable("remote_computer"));
    }
    // Avoid loading a known oversized file. The buffer length is checked again
    // below in case the file grows between metadata and the single content read.
    if let Ok(metadata) = std::fs::metadata(path) {
        if metadata.len() > MAX_FILE_BYTES as u64 {
            return Ok(ReviewSnapshot::TooLarge {
                size_bytes: metadata.len(),
            });
        }
    }
    match std::fs::read(path) {
        Ok(bytes) => file_bytes(store, agent, &bytes, version),
        Err(_) => Ok(unavailable("file_unreadable")),
    }
}

/// When snapshot metadata is absent, resolve the round's legacy artifact id so
/// diff snapshots captured before snapshot metadata existed remain accessible.
pub(super) fn round_snapshot(
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    round: &RoundRecord,
) -> Option<ReviewSnapshot> {
    if let Some(snapshot) = &round.snapshot {
        return Some(snapshot.clone());
    }
    if review.subject_kind == "artifact" {
        return Some(
            match store.artifact(review.subject["artifact"].as_str().unwrap_or_default()) {
                Ok(Some(record)) => artifact_snapshot(&record, &round.version),
                _ => unavailable("artifact_unreadable"),
            },
        );
    }
    if let Some(id) = &round.snapshot_artifact_id {
        return Some(match crate::artifacts_v2::read_core_file(store, id) {
            Ok(bytes) => ReviewSnapshot::Stored {
                artifact_id: id.clone(),
                sha256: sha256(&bytes),
                size_bytes: bytes.len() as u64,
            },
            Err(_) => unavailable("artifact_unreadable"),
        });
    }
    match review.subject_kind.as_str() {
        "file" | "diff" => Some(unavailable("not_captured")),
        _ => None,
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static AFTER_FILE_HASH: std::cell::RefCell<Option<Vec<u8>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn after_file_hash(path: &str) {
    AFTER_FILE_HASH.with(|hook| {
        if let Some(bytes) = hook.borrow_mut().take() {
            std::fs::write(path, bytes).unwrap();
        }
    });
}

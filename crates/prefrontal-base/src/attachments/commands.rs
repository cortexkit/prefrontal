//! Chunked attachment staging for management callers.
//!
//! Offsets are measured in raw bytes for both JSON and framed requests.

use std::borrow::Cow;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use base64::Engine;
use prefrontal_core_store::{AlfonsoCoreStore, AttachmentUploadRecord, CreateAttachmentUpload};

use super::AttachmentsStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

/// Keep the default for callers that have not opted into larger chunks.
pub const ATTACHMENT_CHUNK_BYTES: i64 = 47_613;
pub const ATTACHMENT_MAX_CHUNK_BYTES: usize = 1024 * 1024;
pub const APPEND: &str = "attachment.append";
pub const DEFAULT_ATTACHMENT_MAX_BYTES: i64 = 20 * 1024 * 1024;
pub const STAGING_TTL_MS: i64 = 24 * 60 * 60 * 1000;
pub const EXPIRED_ROW_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;
pub const UNENQUEUED_COMMITTED_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentOpError {
    pub code: &'static str,
    pub message: String,
}

impl AttachmentOpError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
        }
    }

    pub(super) fn store(error: impl std::fmt::Display) -> Self {
        Self {
            code: "store_error",
            message: error.to_string(),
        }
    }

    fn unknown(attachment_id: &str) -> Self {
        Self {
            code: "attachment_unknown",
            message: format!("unknown attachment id {attachment_id}"),
        }
    }

    fn expired(attachment_id: &str) -> Self {
        Self {
            code: "attachment_expired",
            message: format!("attachment {attachment_id} has expired"),
        }
    }

    pub(super) fn missing(attachment_id: &str, upload: Option<&AttachmentUploadRecord>) -> Self {
        let timestamps = upload.map_or_else(
            || "committed_at=null expires_at=null".to_string(),
            |upload| {
                format!(
                    "committed_at={} expires_at={}",
                    upload
                        .committed_at
                        .map_or_else(|| "null".to_string(), |value| value.to_string()),
                    upload.expires_at
                )
            },
        );
        Self {
            code: "attachment_missing",
            message: format!(
                "attachment {attachment_id} is missing from the delivery spool ({timestamps})"
            ),
        }
    }
}

pub fn handles(method: &str) -> bool {
    matches!(
        method,
        "attachment.begin" | APPEND | "attachment.status" | "attachment.commit"
    )
}

pub fn advertised_operations() -> Vec<ManagementOperation> {
    let op = |name: &str, kind| ManagementOperation {
        name: name.to_string(),
        kind,
        description: None,
    };
    vec![
        op("attachment.begin", ManagementOperationKind::Mutate),
        op(APPEND, ManagementOperationKind::Mutate),
        op("attachment.status", ManagementOperationKind::Query),
        op("attachment.commit", ManagementOperationKind::Mutate),
    ]
}

pub fn dispatch(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
) -> Result<Value, AttachmentOpError> {
    super::shared_attachments().dispatch(method, params, store)
}

pub fn dispatch_append(
    params: Value,
    payload: Option<&[u8]>,
    store: &AlfonsoCoreStore,
) -> Result<Value, AttachmentOpError> {
    append(
        &super::shared_attachments(),
        params,
        payload,
        store,
        &super::queries::attachment_spool_location(),
        now_ms(),
    )
}

impl super::Attachments {
    pub fn dispatch(
        &self,
        method: &str,
        params: Value,
        store: &dyn AttachmentsStore,
    ) -> Result<Value, AttachmentOpError> {
        let now = now_ms();
        let spool = super::queries::attachment_spool_location();
        self.dispatch_at(method, params, store, &spool, now, None)
    }

    fn dispatch_at(
        &self,
        method: &str,
        params: Value,
        store: &dyn AttachmentsStore,
        spool: &Path,
        now: i64,
        max_bytes_override: Option<i64>,
    ) -> Result<Value, AttachmentOpError> {
        match method {
            "attachment.begin" => {
                // An override replaces the stored ceiling, so the stored value is
                // read, and its errors raised, only when no override is given.
                let max_bytes = match max_bytes_override {
                    Some(max_bytes) => max_bytes,
                    None => load_max_bytes(store)?,
                };
                begin(self, params, store, spool, now, max_bytes)
            }
            APPEND => append(self, params, None, store, spool, now),
            "attachment.status" => status(self, params, store, spool, now),
            "attachment.commit" => commit(self, params, store, spool, now),
            _ => Err(AttachmentOpError {
                code: "unknown_method",
                message: format!("unknown method '{method}'"),
            }),
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn dispatch_at(
    method: &str,
    params: Value,
    store: &dyn AttachmentsStore,
    spool: &Path,
    now: i64,
    max_bytes_override: Option<i64>,
) -> Result<Value, AttachmentOpError> {
    super::shared_attachments().dispatch_at(method, params, store, spool, now, max_bytes_override)
}

#[cfg(any(test, feature = "test-support"))]
pub fn dispatch_framed_append_at(
    params: Value,
    payload: &[u8],
    store: &dyn AttachmentsStore,
    spool: &Path,
    now: i64,
) -> Result<Value, AttachmentOpError> {
    append(
        &super::shared_attachments(),
        params,
        Some(payload),
        store,
        spool,
        now,
    )
}

pub fn load_max_bytes(store: &dyn AttachmentsStore) -> Result<i64, AttachmentOpError> {
    let Some(raw) = store
        .attachment_max_bytes_config()
        .map_err(AttachmentOpError::store)?
    else {
        return Ok(DEFAULT_ATTACHMENT_MAX_BYTES);
    };
    let parsed: Value = serde_json::from_str(&raw).map_err(|error| {
        AttachmentOpError::store(format!("stored attachments config is invalid: {error}"))
    })?;
    let config = parsed.get("attachments").unwrap_or(&parsed);
    let Some(max_bytes) = config.get("max_bytes").and_then(Value::as_i64) else {
        return Ok(DEFAULT_ATTACHMENT_MAX_BYTES);
    };
    if max_bytes <= 0 {
        return Err(AttachmentOpError::store(
            "stored attachments.max_bytes must be a positive integer",
        ));
    }
    Ok(max_bytes)
}

fn begin(
    component: &super::Attachments,
    params: Value,
    store: &dyn AttachmentsStore,
    spool: &Path,
    now: i64,
    max_bytes: i64,
) -> Result<Value, AttachmentOpError> {
    let sha256 = required_string(&params, "sha256")?.to_ascii_lowercase();
    if sha256.len() != 64 || !sha256.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(AttachmentOpError::invalid(
            "sha256 must be a 64-character hexadecimal digest",
        ));
    }
    let size = required_nonnegative_i64(&params, "size")?;
    let mime = required_string(&params, "mime")?;
    if mime.trim().is_empty() {
        return Err(AttachmentOpError::invalid("mime must not be empty"));
    }
    // The host-owned ceiling is checked before directory, file, or row creation so
    // an oversized declaration cannot consume any staging state.
    if size > max_bytes {
        return Err(AttachmentOpError {
            code: "attachment_too_large",
            message: format!("the file is {size} bytes, over the {max_bytes}-byte phone upload limit set by attachments.max_mb"),
        });
    }

    let chunk_bytes = match params.get("max_chunk_bytes") {
        None => ATTACHMENT_CHUNK_BYTES,
        Some(value) => value
            .as_u64()
            .filter(|&value| value >= ATTACHMENT_CHUNK_BYTES as u64)
            .map(|value| value.min(ATTACHMENT_MAX_CHUNK_BYTES as u64) as i64)
            .ok_or_else(|| {
                AttachmentOpError::invalid(format!(
                    "Set max_chunk_bytes to an integer of at least {ATTACHMENT_CHUNK_BYTES}, or omit it to use {ATTACHMENT_CHUNK_BYTES}."
                ))
            })?,
    };

    let expires_at = now.saturating_add(STAGING_TTL_MS);
    let (upload, adopted) = store
        .begin_attachment_upload(&CreateAttachmentUpload {
            sha256,
            size,
            mime,
            chunk_bytes,
            created_at: now,
            expires_at,
        })
        .map_err(AttachmentOpError::store)?;

    finish_begin(component, store, spool, upload, adopted, size, max_bytes)
}

/// The half of `begin` after the store has adopted or minted the row. Split out
/// so a test can run one caller's continuation after another caller has already
/// finished the same upload's birth.
pub fn finish_begin(
    component: &super::Attachments,
    store: &dyn AttachmentsStore,
    spool: &Path,
    upload: AttachmentUploadRecord,
    adopted: bool,
    size: i64,
    max_bytes: i64,
) -> Result<Value, AttachmentOpError> {
    if adopted && upload.size != size {
        return Err(AttachmentOpError::invalid(
            "a live upload with this sha256 declares a different size",
        ));
    }
    // The row commits before the spool file exists, and two begins for the same
    // bytes can straddle that gap: the minter pausing before its create while an
    // adopter finishes the birth, or a process dying in between. Both paths
    // therefore initialize the spool the same
    // way, under the per-upload lock append and commit take, and a file that is
    // already there is the other caller's finished work, not a failure: the
    // minter used to refuse on it and delete the shared row out from under the
    // adopter that had just been told `resumed`. A missing file
    // beside acknowledged chunks is data loss and stays a refusal on append.
    let initialized = component.with_upload_mutation(&upload.attachment_id, || {
        ensure_spool_initialized(spool, &upload)
    });
    if let Err(error) = initialized {
        if !adopted && !spool_file(spool, &upload.attachment_id).exists() {
            // Only the minter retracts, and only while nobody has a file to lose.
            let _ = store.delete_attachment_upload(&upload.attachment_id);
        }
        return Err(AttachmentOpError::store(error));
    }

    let mut reply = json!({
        "attachment_id": upload.attachment_id,
        "chunk_bytes": upload.chunk_bytes,
        "max_bytes": max_bytes,
        // This persisted value is both the wire deadline and the GC deadline.
        "expires_at": upload.expires_at,
    });
    if adopted {
        reply["resumed"] = json!(true);
    }
    Ok(reply)
}

/// Create the spool for an upload with no acknowledged chunk, or accept the one
/// already there. Never truncates: an existing file is either the other begin's
/// finished initialization or a spool with landed bytes.
fn ensure_spool_initialized(spool: &Path, upload: &AttachmentUploadRecord) -> std::io::Result<()> {
    if !upload.landed_offsets.is_empty() || spool_file(spool, &upload.attachment_id).exists() {
        return Ok(());
    }
    match create_spool_file(spool, upload) {
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        other => other,
    }
}

fn create_spool_file(spool: &Path, upload: &AttachmentUploadRecord) -> std::io::Result<()> {
    crate::private_state::create_private_dir(spool)?;
    let file =
        crate::private_state::create_new_private_file(&spool_file(spool, &upload.attachment_id))?;
    file.set_len(upload.size as u64)?;
    file.sync_data()
}

fn append(
    component: &super::Attachments,
    params: Value,
    payload: Option<&[u8]>,
    store: &dyn AttachmentsStore,
    spool: &Path,
    now: i64,
) -> Result<Value, AttachmentOpError> {
    let attachment_id = required_upload_id(&params)?;
    let offset = required_nonnegative_i64(&params, "offset")?;
    enum Chunk<'a> {
        Raw(&'a [u8]),
        Base64(String),
    }
    let chunk = match (payload, params.get("bytes_b64")) {
        (Some(bytes), None) => Chunk::Raw(bytes),
        (None, Some(_)) => Chunk::Base64(required_string(&params, "bytes_b64")?),
        _ => {
            return Err(AttachmentOpError::invalid(
                "Send bytes_b64 in a JSON request or raw bytes in a framed request, not both.",
            ))
        }
    };
    component.with_upload_mutation(&attachment_id, || {
        let upload = live_upload(store, spool, &attachment_id, now)?;
        if upload.state == "committed" {
            return Err(AttachmentOpError::invalid(format!(
                "attachment {attachment_id} is already committed"
            )));
        }
        if offset % upload.chunk_bytes != 0 {
            return Err(AttachmentOpError::invalid(format!(
                "offset {offset} is not aligned to chunk_bytes {}",
                upload.chunk_bytes
            )));
        }

        let bytes = match chunk {
            Chunk::Raw(bytes) => Cow::Borrowed(bytes),
            Chunk::Base64(encoded) => Cow::Owned(decode_chunk(&encoded)?),
        };
        let expected = expected_chunk_len(&upload, offset)?;
        if bytes.len() as i64 != expected {
            return Err(AttachmentOpError::invalid(format!(
                "chunk at offset {offset} must contain exactly {expected} bytes, got {}",
                bytes.len()
            )));
        }
        if upload.landed_offsets.binary_search(&offset).is_ok() {
            return Ok(json!({
                "landed_offset": offset,
                "landed_count": upload.landed_offsets.len(),
            }));
        }

        let spool_entry = spool_file(spool, &attachment_id);
        let mut file = crate::private_state::open_existing_private_file(&spool_entry)
            .map_err(AttachmentOpError::store)?;
        file.seek(SeekFrom::Start(offset as u64))
            .map_err(AttachmentOpError::store)?;
        file.write_all(&bytes).map_err(AttachmentOpError::store)?;
        // Persist bytes before the SQLite map claims them. After a crash, the map is
        // therefore a subset claim; commit's digest remains the final authority.
        file.sync_data().map_err(AttachmentOpError::store)?;
        let landed = store
            .record_attachment_offset(&attachment_id, offset)
            .map_err(AttachmentOpError::store)?;
        Ok(json!({
            "landed_offset": offset,
            "landed_count": landed.len(),
        }))
    })
}

fn decode_chunk(encoded: &str) -> Result<Vec<u8>, AttachmentOpError> {
    base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(encoded))
        .map_err(|error| {
            AttachmentOpError::invalid(format!("bytes_b64 is invalid base64: {error}"))
        })
}

fn expected_chunk_len(
    upload: &AttachmentUploadRecord,
    offset: i64,
) -> Result<i64, AttachmentOpError> {
    if offset >= upload.size {
        return Err(AttachmentOpError::invalid(format!(
            "offset {offset} is outside declared size {}",
            upload.size
        )));
    }
    Ok((upload.size - offset).min(upload.chunk_bytes))
}

fn status(
    component: &super::Attachments,
    params: Value,
    store: &dyn AttachmentsStore,
    spool: &Path,
    now: i64,
) -> Result<Value, AttachmentOpError> {
    let attachment_id = required_upload_id(&params)?;
    component.with_upload_mutation(&attachment_id, || {
        let Some(upload) = store
            .attachment_upload(&attachment_id)
            .map_err(AttachmentOpError::store)?
        else {
            return Err(AttachmentOpError::unknown(&attachment_id));
        };
        if upload.state == "expired" || (upload.state == "staging" && upload.expires_at <= now) {
            if upload.state != "expired" {
                expire_upload(store, spool, &upload, now)?;
            }
            return Ok(json!({
                "landed_offsets": [],
                "next_offset": 0,
                "state": "expired",
            }));
        }
        let next_offset = lowest_missing_offset(&upload);
        Ok(json!({
            "landed_offsets": upload.landed_offsets,
            "next_offset": next_offset,
            "state": upload.state,
        }))
    })
}

fn commit(
    component: &super::Attachments,
    params: Value,
    store: &dyn AttachmentsStore,
    spool: &Path,
    now: i64,
) -> Result<Value, AttachmentOpError> {
    let attachment_id = required_upload_id(&params)?;
    component.with_upload_mutation(&attachment_id, || {
        let upload = live_upload(store, spool, &attachment_id, now)?;
        if upload.state == "committed" {
            return Ok(commit_success(&upload));
        }

        let missing_offsets = missing_offsets(&upload);
        if !missing_offsets.is_empty() {
            // A commit gap is queryable upload state, not a transport failure. Returning
            // the same structured information as status keeps missing offsets out of
            // presentation text while preserving the stable attachment_incomplete code.
            return Ok(json!({
                "committed": false,
                "code": "attachment_incomplete",
                "missing_offsets": missing_offsets,
                "next_offset": lowest_missing_offset(&upload),
            }));
        }

        let actual = sha256_file(&spool_file(spool, &attachment_id))?;
        if actual != upload.sha256 {
            // Nobody can tell which chunk is wrong, and a chunk that has landed is
            // never written twice. So the client sends all of them again.
            store
                .forget_attachment_offsets(&attachment_id)
                .map_err(AttachmentOpError::store)?;
            return Err(AttachmentOpError {
                code: "attachment_digest_mismatch",
                message: format!(
                    "attachment {attachment_id} digest does not match its declaration"
                ),
            });
        }
        store
            .mark_attachment_committed(&attachment_id, now)
            .map_err(AttachmentOpError::store)?;
        Ok(commit_success(&upload))
    })
}

fn commit_success(upload: &AttachmentUploadRecord) -> Value {
    json!({
        "committed": true,
        "size": upload.size,
        "sha256": upload.sha256,
    })
}

fn sha256_file(file_name: &Path) -> Result<String, AttachmentOpError> {
    let mut file = File::open(file_name).map_err(AttachmentOpError::store)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).map_err(AttachmentOpError::store)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

fn live_upload(
    store: &dyn AttachmentsStore,
    spool: &Path,
    attachment_id: &str,
    now: i64,
) -> Result<AttachmentUploadRecord, AttachmentOpError> {
    let Some(upload) = store
        .attachment_upload(attachment_id)
        .map_err(AttachmentOpError::store)?
    else {
        return Err(AttachmentOpError::unknown(attachment_id));
    };
    if upload.state == "expired" {
        return Err(AttachmentOpError::expired(attachment_id));
    }
    if upload.state == "staging" && upload.expires_at <= now {
        expire_upload(store, spool, &upload, now)?;
        return Err(AttachmentOpError::expired(attachment_id));
    }
    Ok(upload)
}

pub(super) fn expire_upload(
    store: &dyn AttachmentsStore,
    spool: &Path,
    upload: &AttachmentUploadRecord,
    expired_at: i64,
) -> Result<(), AttachmentOpError> {
    match std::fs::remove_file(spool_file(spool, &upload.attachment_id)) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(AttachmentOpError::store(error)),
    }
    store
        .mark_attachment_expired(&upload.attachment_id, expired_at)
        .map_err(AttachmentOpError::store)
}

pub fn spool_file(spool: &Path, attachment_id: &str) -> PathBuf {
    spool.join(attachment_id)
}

fn required_string(params: &Value, key: &str) -> Result<String, AttachmentOpError> {
    params
        .get(key)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| AttachmentOpError::invalid(format!("missing string param '{key}'")))
}

/// The caller's `attachment_id`, refused as unknown unless it is `att_`
/// followed by hex digits, the only shape the store mints. The check runs
/// before the upload lock is taken, so a malformed id never enters the lock map
/// or reaches the store; no row can carry such an id, so the refusal is the one
/// a row lookup would have produced.
fn required_upload_id(params: &Value) -> Result<String, AttachmentOpError> {
    let attachment_id = required_string(params, "attachment_id")?;
    if !super::queries::is_attachment_id(&attachment_id) {
        return Err(AttachmentOpError::unknown(&attachment_id));
    }
    Ok(attachment_id)
}

fn required_nonnegative_i64(params: &Value, key: &str) -> Result<i64, AttachmentOpError> {
    let value = params
        .get(key)
        .and_then(Value::as_i64)
        .ok_or_else(|| AttachmentOpError::invalid(format!("missing integer param '{key}'")))?;
    if value < 0 {
        return Err(AttachmentOpError::invalid(format!(
            "param '{key}' must be nonnegative"
        )));
    }
    Ok(value)
}

fn missing_offsets(upload: &AttachmentUploadRecord) -> Vec<i64> {
    let mut missing = Vec::new();
    let mut offset = 0;
    while offset < upload.size {
        if upload.landed_offsets.binary_search(&offset).is_err() {
            missing.push(offset);
        }
        offset += upload.chunk_bytes;
    }
    missing
}

fn lowest_missing_offset(upload: &AttachmentUploadRecord) -> i64 {
    missing_offsets(upload)
        .into_iter()
        .next()
        .unwrap_or(upload.size)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

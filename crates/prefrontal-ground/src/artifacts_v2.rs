//! Durable artifact operations. The shipped `attachment.*` implementation remains
//! a separate phone-upload staging plane; this module owns only `art_` identities.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use base64::Engine;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::{
    valid_artifact_id, AdoptCommittedAttachment, AlfonsoCoreStore, ArtifactAssociation,
    ArtifactKind, ArtifactQueryScope, ArtifactRecord, CreateArtifact, ImageDimensions,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest as ShaDigest, Sha256};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

use crate::attachment_thumbnail::{image_dimensions, ImageHeader};
use crate::attachments::ATTACHMENT_CHUNK_BYTES;

pub const OP_CREATE: &str = "artifact.create";
pub const OP_APPEND: &str = "artifact.append";
pub const OP_STREAM_STATUS: &str = "artifact.stream_status";
pub const OP_SEAL: &str = "artifact.seal";
pub const OP_READ: &str = "artifact.read";
pub const OP_GET: &str = "artifact.get";
pub const OP_USAGE: &str = "artifact.usage";
pub const OP_USAGE_BY_AGENT: &str = "artifact.usage_by_agent";

pub const OPERATIONS: [(&str, ManagementOperationKind); 8] = [
    (OP_CREATE, ManagementOperationKind::Mutate),
    (OP_APPEND, ManagementOperationKind::Mutate),
    (OP_STREAM_STATUS, ManagementOperationKind::Query),
    (OP_SEAL, ManagementOperationKind::Mutate),
    (OP_READ, ManagementOperationKind::Query),
    (OP_GET, ManagementOperationKind::Query),
    (OP_USAGE, ManagementOperationKind::Query),
    (OP_USAGE_BY_AGENT, ManagementOperationKind::Query),
];

pub const DEFAULT_ARTIFACT_MAX_BYTES: i64 = 1024 * 1024 * 1024;
/// Keep the existing base64 read page at 32 KiB. The 47,613-byte upload chunk
/// fits a base64 request into one 65,535-byte Noise record; it is not a reply
/// limit. Replies have core's 4,128,768-byte guard and the daemon's 4 MiB frame.
pub const ARTIFACT_READ_MAX_BYTES: i64 = 32 * 1024;

pub const ARTIFACT_RANGE_MAX_BYTES: i64 = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactOpError {
    pub code: &'static str,
    pub message: String,
}

impl ArtifactOpError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new("invalid_request", message)
    }

    fn store(error: impl std::fmt::Display) -> Self {
        let message = error.to_string();
        if prefrontal_core_store::CoreStoreError::is_move_frozen_message(&message) {
            return Self::new(
                "agent_move_frozen",
                prefrontal_core_store::agent_move::FROZEN_REFUSAL,
            );
        }
        if let Some(holder) = prefrontal_core_store::CoreStoreError::move_released_detail(&message)
        {
            return Self::new(
                "agent_move_released",
                prefrontal_core_store::agent_move::released_refusal(holder),
            );
        }
        Self::new("store_error", message)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactCaller {
    pub agent_id: String,
    pub project_id: Option<String>,
}

pub fn handles(method: &str) -> bool {
    OPERATIONS.iter().any(|(name, _)| *name == method)
}

pub fn is_module_write(method: &str) -> bool {
    matches!(method, OP_CREATE | OP_APPEND | OP_SEAL)
}

pub fn operations() -> Vec<ManagementOperation> {
    OPERATIONS
        .iter()
        .map(|(name, kind)| ManagementOperation {
            name: (*name).to_string(),
            kind: kind.clone(),
            // subc-protocol 0.12.x: optional operator-facing description; None until
            // somebody writes real ones: no description is better than a made-up one.
            description: None,
        })
        .collect()
}

/// Resolve the stable owner identity from the authenticated route session. A
/// project-bearing agent must also have the route binding selected by the route
/// owner; request fields never recover or override that binding. This is the same
/// stamped route-binding authority used by the sibling `peer.*` family.
pub fn caller_from_route(
    store: &AlfonsoCoreStore,
    principal_session: Option<&str>,
    route_project_id: Option<&str>,
) -> Result<ArtifactCaller, ArtifactOpError> {
    caller_from_route_inner(store, principal_session, route_project_id, false)
        .map(|(caller, _)| caller)
}

/// Resolve an agent for a read and retain whether its route lacked the agent's
/// project ID, so authorization can still refuse readers with unresolved scope.
pub fn caller_from_route_for_read(
    store: &AlfonsoCoreStore,
    principal_session: Option<&str>,
    route_project_id: Option<&str>,
) -> Result<(ArtifactCaller, bool), ArtifactOpError> {
    caller_from_route_inner(store, principal_session, route_project_id, true)
}

fn caller_from_route_inner(
    store: &AlfonsoCoreStore,
    principal_session: Option<&str>,
    route_project_id: Option<&str>,
    allow_unbound_project_reader: bool,
) -> Result<(ArtifactCaller, bool), ArtifactOpError> {
    let agent = agent_from_session(store, principal_session)?;
    let unresolved_project_binding =
        allow_unbound_project_reader && route_project_id.is_none() && agent.project_id.is_some();
    if route_project_id.is_none() && agent.project_id.is_some() && !allow_unbound_project_reader {
        return Err(ArtifactOpError::new(
            "artifact_scope_unresolved",
            "a project agent artifact operation requires its stamped route binding",
        ));
    }
    Ok((
        ArtifactCaller {
            agent_id: agent.agent_id,
            project_id: route_project_id.map(str::to_string),
        },
        unresolved_project_binding,
    ))
}

/// Resolve recorded ownership without borrowing a reader's route project. A
/// missing or ambiguous owner session is refused, never treated as null-project.
pub fn owner_from_session(
    store: &AlfonsoCoreStore,
    session: Option<&str>,
) -> Result<ArtifactCaller, ArtifactOpError> {
    let agent = agent_from_session(store, session)?;
    Ok(ArtifactCaller {
        agent_id: agent.agent_id,
        project_id: agent.project_id,
    })
}

fn agent_from_session(
    store: &AlfonsoCoreStore,
    principal_session: Option<&str>,
) -> Result<prefrontal_core_store::agent_registry::AgentRow, ArtifactOpError> {
    let session = principal_session
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            ArtifactOpError::new(
                "artifact_identity_required",
                "artifact operations require an authenticated agent route",
            )
        })?;
    let agent_id = match store
        .resolve_live_agent_id_by_session_id(session)
        .map_err(ArtifactOpError::store)?
    {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent_id) => agent_id,
        prefrontal_core_store::agent_registry::ResolveSessionAgent::NotFound => {
            return Err(ArtifactOpError::new(
                "artifact_identity_required",
                "the authenticated route does not resolve to a live agent",
            ));
        }
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Ambiguous => {
            return Err(ArtifactOpError::new(
                "artifact_identity_ambiguous",
                "the authenticated route resolves to more than one live agent",
            ));
        }
    };
    store
        .get_agent_row(&agent_id)
        .map_err(ArtifactOpError::store)?
        .ok_or_else(|| {
            ArtifactOpError::new(
                "artifact_identity_required",
                "the route agent is no longer live",
            )
        })
}

pub fn dispatch(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
) -> Result<Value, ArtifactOpError> {
    dispatch_with_route_authority(method, params, store, Some(caller), false, false)
}

pub fn dispatch_with_route_authority(
    method: &str,
    mut params: Value,
    store: &AlfonsoCoreStore,
    caller: Option<&ArtifactCaller>,
    paired_phone_operator: bool,
    unresolved_project_binding: bool,
) -> Result<Value, ArtifactOpError> {
    // The caller identity field is consumed by the transport layer that built
    // `caller`; the request decoders close their field sets and must not see it.
    if let Some(object) = params.as_object_mut() {
        object.remove("callerSession");
        if matches!(method, OP_GET | OP_READ) {
            // The phone adds install identity and its app directory to every call;
            // those ambient fields are not the daemon-attested artifact identity.
            for key in ["harness", "session", "sessionId", "callerDirectory"] {
                object.remove(key);
            }
        }
    }
    let root = artifact_store_location();
    if paired_phone_operator && caller.is_none() && matches!(method, OP_GET | OP_READ) {
        // A phone is the operator reading for the user, so its route session
        // does not need to resolve to an agent record.
        let _ = load_max_bytes(store)?;
        return match method {
            OP_READ => read_artifact(params, store, None, &root, true, false),
            OP_GET => get(params, store, None, true, false),
            _ => unreachable!("the operator-reader guard covers get and read only"),
        };
    }
    let caller = caller.ok_or_else(|| {
        ArtifactOpError::new(
            "artifact_identity_required",
            "artifact operations require an authenticated agent route",
        )
    })?;
    dispatch_at_with_route_authority(
        method,
        params,
        store,
        caller,
        &root,
        None,
        paired_phone_operator,
        unresolved_project_binding,
        None,
    )
}

/// Dispatch only writes for a module and head already authenticated by the serving route.
/// Advertised in prefrontal's catalog entry once a module with a head-scoped
/// route may create, append to and seal artifacts owned by that scope's Alfonso.
pub const MODULE_MAKER_CAPABILITY: &str = "artifact-module-maker/v1";
/// A module carrying an Alfonso's head scope may stat and range-read that
/// Alfonso's artifacts and its project's.
pub const MODULE_READER_CAPABILITY: &str = "artifact-module-reader/v1";

pub fn dispatch_module_write(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    module_id: &str,
) -> Result<Value, ArtifactOpError> {
    if !is_module_write(method) {
        return Err(ArtifactOpError::new(
            "unknown_method",
            "A module can call only artifact.create, artifact.append and artifact.seal here.",
        ));
    }
    dispatch_at_with_route_authority(
        method,
        params,
        store,
        caller,
        &artifact_store_location(),
        None,
        false,
        false,
        Some(module_id),
    )
}

pub fn adopt_committed_attachment(
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    attachment_id: &str,
    title: &str,
    mime: &str,
) -> Result<ArtifactRecord, ArtifactOpError> {
    adopt_committed_attachment_at(
        store,
        caller,
        attachment_id,
        title,
        mime,
        &crate::attachments::attachment_spool_location(),
        &artifact_store_location(),
    )
}

pub fn adopt_committed_attachment_at(
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    attachment_id: &str,
    title: &str,
    mime: &str,
    spool_root: &Path,
    artifact_root: &Path,
) -> Result<ArtifactRecord, ArtifactOpError> {
    let _blob_guard = blob_lifecycle_lock(artifact_root)?;
    let lock = artifact_lock(attachment_id);
    let _guard = lock.lock().expect("attachment adoption lock poisoned");
    let input = match prepare_committed_attachment_adoption(
        store,
        caller,
        attachment_id,
        title,
        mime,
        spool_root,
        artifact_root,
    )? {
        PreparedAdoption::Existing(existing) => return Ok(existing),
        PreparedAdoption::Adopt(input) => input,
    };
    let record = store
        .adopt_committed_attachment(&input)
        .map_err(ArtifactOpError::store)?;
    remove_adopted_spool(&spool_root.join(attachment_id), attachment_id);
    Ok(record)
}

/// A staged upload a caller wants turned into an artifact as part of its own write.
#[derive(Debug, Clone)]
pub struct StagedAdoption {
    pub attachment_id: String,
    pub title: String,
    pub mime: String,
}

/// Pin uploads for a photo notice before adoption releases their staging files.
pub fn with_pinned_committed_attachment_adoptions<T, E>(
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    staged: &[StagedAdoption],
    write: impl FnOnce(Vec<ArtifactAssociation>) -> Result<T, E>,
) -> Result<Result<T, E>, ArtifactOpError> {
    let attachments = crate::attachments::Attachments::default();
    for part in staged {
        attachments
            .pin_committed_attachment_for_delivery(store, &part.attachment_id)
            .map_err(|error| ArtifactOpError::new(error.code, error.message))?;
    }
    with_committed_attachment_adoptions(store, caller, staged, write)
}

/// Check and prepare each staged upload, then hand `write` one association per
/// upload in the same order. `write` must pass the associations to a store write
/// that mints adoptions in its own transaction (for example
/// `append_ask_context_with_associations`), so that a refused or failed write
/// leaves every upload committed, its spool file in place and no artifact
/// minted. Spool files are removed only after `write` succeeds.
///
/// The outer error is a refusal from preparation, before anything is written;
/// the inner result is `write`'s own. Every upload's adoption lock is held
/// across `write`, so a concurrent adoption of the same upload cannot interleave.
pub fn with_committed_attachment_adoptions<T, E>(
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    staged: &[StagedAdoption],
    write: impl FnOnce(Vec<ArtifactAssociation>) -> Result<T, E>,
) -> Result<Result<T, E>, ArtifactOpError> {
    with_committed_attachment_adoptions_at(
        store,
        caller,
        staged,
        &crate::attachments::attachment_spool_location(),
        &artifact_store_location(),
        write,
    )
}

pub fn with_committed_attachment_adoptions_at<T, E>(
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    staged: &[StagedAdoption],
    spool_root: &Path,
    artifact_root: &Path,
    write: impl FnOnce(Vec<ArtifactAssociation>) -> Result<T, E>,
) -> Result<Result<T, E>, ArtifactOpError> {
    let _blob_guard = blob_lifecycle_lock(artifact_root)?;
    // Take the locks in sorted order, once per upload, so two calls that share
    // uploads cannot deadlock and a repeated id does not lock its mutex twice.
    let mut lock_ids = staged
        .iter()
        .map(|staged| staged.attachment_id.as_str())
        .collect::<Vec<_>>();
    lock_ids.sort_unstable();
    lock_ids.dedup();
    let locks = lock_ids.into_iter().map(artifact_lock).collect::<Vec<_>>();
    let _guards = locks
        .iter()
        .map(|lock| lock.lock().expect("attachment adoption lock poisoned"))
        .collect::<Vec<_>>();
    let mut associations = Vec::with_capacity(staged.len());
    let mut adopted = Vec::new();
    for staged in staged {
        match prepare_committed_attachment_adoption(
            store,
            caller,
            &staged.attachment_id,
            &staged.title,
            &staged.mime,
            spool_root,
            artifact_root,
        )? {
            PreparedAdoption::Existing(existing) => {
                associations.push(ArtifactAssociation::Existing(existing.artifact_id));
            }
            PreparedAdoption::Adopt(input) => {
                adopted.push(staged.attachment_id.as_str());
                associations.push(ArtifactAssociation::AdoptCommitted(input));
            }
        }
    }
    let outcome = write(associations);
    if outcome.is_ok() {
        for attachment_id in adopted {
            remove_adopted_spool(&spool_root.join(attachment_id), attachment_id);
        }
    }
    Ok(outcome)
}

enum PreparedAdoption {
    /// The upload was adopted earlier; this is its artifact, authorized for the caller.
    Existing(ArtifactRecord),
    /// The upload is committed and its bytes are linked into the artifact store;
    /// the database mint still has to happen.
    Adopt(AdoptCommittedAttachment),
}

/// Verify a committed upload and link its spool bytes into the artifact store,
/// writing nothing to the database. The caller holds the upload's adoption lock.
fn prepare_committed_attachment_adoption(
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    attachment_id: &str,
    title: &str,
    mime: &str,
    spool_root: &Path,
    artifact_root: &Path,
) -> Result<PreparedAdoption, ArtifactOpError> {
    require_nonempty(title, "title")?;
    require_nonempty(mime, "mime")?;
    if let Some(existing) = store
        .artifact_staged_from(attachment_id)
        .map_err(ArtifactOpError::store)?
    {
        return authorize_record(existing, caller).map(PreparedAdoption::Existing);
    }
    let upload = store
        .attachment_upload(attachment_id)
        .map_err(ArtifactOpError::store)?
        .ok_or_else(|| {
            ArtifactOpError::new(
                "attachment_unknown",
                format!("attachment {attachment_id} failed the existence check"),
            )
        })?;
    if upload.state != "committed" {
        return Err(ArtifactOpError::new(
            "attachment_incomplete",
            format!("attachment {attachment_id} failed the committed-state check"),
        ));
    }
    if upload.mime != mime {
        return Err(ArtifactOpError::invalid(format!(
            "attachment {attachment_id} failed the MIME check: declared {} but use supplied {mime}",
            upload.mime
        )));
    }
    let spool_path = spool_root.join(attachment_id);
    let mut image_header = ImageHeader::default();
    let (actual_sha256, digest, byte_count) =
        adoption_digests(&spool_path, attachment_id, &mut image_header)?;
    if (actual_sha256 != upload.sha256 || byte_count != upload.size)
        && adoption_digest_check_enabled()
    {
        return Err(ArtifactOpError::new(
            "attachment_digest_mismatch",
            format!("attachment {attachment_id} failed the committed digest-and-size recheck"),
        ));
    }
    let destination = cas_path(artifact_root, &digest);
    if !destination.exists() {
        std::fs::create_dir_all(
            destination
                .parent()
                .expect("artifact CAS path always has a parent"),
        )
        .map_err(ArtifactOpError::store)?;
        match std::fs::hard_link(&spool_path, &destination) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => {
                return Err(ArtifactOpError::new(
                    "artifact_adoption_failed",
                    format!("attachment {attachment_id} failed no-copy blob adoption: {error}"),
                ));
            }
        }
    }
    let now = now_ms();
    Ok(PreparedAdoption::Adopt(AdoptCommittedAttachment {
        attachment_id: attachment_id.to_string(),
        expected_sha256: upload.sha256,
        owner_agent_id: caller.agent_id.clone(),
        project_id: caller.project_id.clone(),
        title: title.to_string(),
        mime: mime.to_string(),
        digest,
        byte_count,
        image_dimensions: image_header.dimensions(),
        created_at: now,
    }))
}

/// The artifact store now holds the bytes through its own hard link, so the
/// spool name is only a leftover; failing to remove it is logged, not fatal.
fn remove_adopted_spool(spool_path: &Path, attachment_id: &str) {
    match std::fs::remove_file(spool_path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => eprintln!(
            "[{PREFRONTAL_MODULE_ID}] adopted attachment spool cleanup failed: attachment_id={attachment_id} error={error}"
        ),
    }
}

fn adoption_digests(
    path: &Path,
    attachment_id: &str,
    image_header: &mut ImageHeader,
) -> Result<(String, String, i64), ArtifactOpError> {
    let mut source = File::open(path).map_err(|error| {
        ArtifactOpError::new(
            "attachment_unknown",
            format!("attachment {attachment_id} failed the committed spool check: {error}"),
        )
    })?;
    let mut sha256 = Sha256::new();
    let mut blake3 = blake3::Hasher::new();
    let mut byte_count = 0_i64;
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = source.read(&mut buffer).map_err(ArtifactOpError::store)?;
        if read == 0 {
            break;
        }
        sha256.update(&buffer[..read]);
        blake3.update(&buffer[..read]);
        image_header.append(&buffer[..read]);
        byte_count = byte_count
            .checked_add(read as i64)
            .ok_or_else(|| ArtifactOpError::store("committed attachment size overflow"))?;
    }
    Ok((
        format!("{:x}", sha256.finalize()),
        blake3.finalize().to_hex().to_string(),
        byte_count,
    ))
}

#[cfg(test)]
fn dispatch_at(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    root: &Path,
    max_bytes_override: Option<i64>,
) -> Result<Value, ArtifactOpError> {
    dispatch_at_with_route_authority(
        method,
        params,
        store,
        caller,
        root,
        max_bytes_override,
        false,
        false,
        None,
    )
}

fn dispatch_at_with_route_authority(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    root: &Path,
    max_bytes_override: Option<i64>,
    paired_phone_operator: bool,
    unresolved_project_binding: bool,
    maker_module: Option<&str>,
) -> Result<Value, ArtifactOpError> {
    let publishes_bytes =
        method == OP_SEAL || (method == OP_CREATE && params["kind"].as_str() != Some("link"));
    let _blob_guard = if publishes_bytes {
        Some(blob_lifecycle_lock(root)?)
    } else {
        None
    };
    let max_bytes = max_bytes_override.unwrap_or(load_max_bytes(store)?);
    match method {
        OP_CREATE => {
            create_with_provenance(params, store, caller, root, max_bytes, None, maker_module)
        }
        OP_APPEND => append(params, store, caller, root, max_bytes),
        OP_STREAM_STATUS => stream_status(params, store, caller),
        OP_SEAL => seal(params, store, caller, root),
        OP_READ => read_artifact(
            params,
            store,
            Some(caller),
            root,
            paired_phone_operator,
            unresolved_project_binding,
        ),
        OP_GET => get(
            params,
            store,
            Some(caller),
            paired_phone_operator,
            unresolved_project_binding,
        ),
        OP_USAGE => usage(params, store, caller),
        OP_USAGE_BY_AGENT => usage_by_agent(params, store, caller),
        _ => Err(ArtifactOpError::new(
            "unknown_method",
            format!("unknown method '{method}'"),
        )),
    }
}

pub fn load_max_bytes(store: &AlfonsoCoreStore) -> Result<i64, ArtifactOpError> {
    let Some(raw) = store
        .load_module_config("artifacts")
        .map_err(ArtifactOpError::store)?
    else {
        return Ok(DEFAULT_ARTIFACT_MAX_BYTES);
    };
    let parsed: Value = serde_json::from_str(&raw).map_err(|error| {
        ArtifactOpError::store(format!("stored artifacts config is invalid: {error}"))
    })?;
    let config = parsed.get("artifacts").unwrap_or(&parsed);
    let Some(max_bytes) = config.get("max_bytes").and_then(Value::as_i64) else {
        return Ok(DEFAULT_ARTIFACT_MAX_BYTES);
    };
    if max_bytes <= 0 {
        return Err(ArtifactOpError::store(
            "stored artifacts.max_bytes must be a positive integer",
        ));
    }
    Ok(max_bytes)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateRequest {
    kind: String,
    title: String,
    mime: String,
    bytes_b64: Option<String>,
    url: Option<String>,
    size: Option<i64>,
}

fn decode<T: for<'de> Deserialize<'de>>(params: Value) -> Result<T, ArtifactOpError> {
    serde_json::from_value(params)
        .map_err(|error| ArtifactOpError::invalid(format!("invalid artifact request: {error}")))
}

/// Create an inline file or stream for bytes core has read from `path`.
/// The path is supplied by core, never accepted from an artifact.create request.
pub fn create_from_read_path(
    params: Value,
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    path: &Path,
) -> Result<Value, ArtifactOpError> {
    let root = artifact_store_location();
    let _blob_guard = blob_lifecycle_lock(&root)?;
    create_with_provenance(
        params,
        store,
        caller,
        &root,
        load_max_bytes(store)?,
        Some(path),
        None,
    )
}

/// Store a file the caller has already read without encoding it onto the wire.
pub fn store_prepared_agent_file(
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    title: &str,
    mime: &str,
    bytes: &[u8],
    source_path: Option<&Path>,
) -> Result<(ArtifactRecord, String), ArtifactOpError> {
    let root = artifact_store_location();
    let _blob_guard = blob_lifecycle_lock(&root)?;
    let byte_count = i64::try_from(bytes.len()).map_err(ArtifactOpError::store)?;
    enforce_max(byte_count, load_max_bytes(store)?)?;
    let mime = refined_agent_file_mime(title, mime, bytes)?;
    let (digest, sha256) = publish_inline_with_sha256(&root, bytes)?;
    let now = now_ms();
    let (record, _) = store
        .create_artifact_deduplicated_with_sha256(
            &CreateArtifact {
                owner_agent_id: caller.agent_id.clone(),
                project_id: caller.project_id.clone(),
                title: title.into(),
                mime,
                kind: ArtifactKind::File,
                sealed: true,
                digest: Some(digest),
                byte_count: Some(byte_count),
                url: None,
                staged_from: None,
                source_path: source_path.map(|path| path.to_string_lossy().into_owned()),
                declared_size: Some(byte_count),
                created_at: now,
                sealed_at: Some(now),
            },
            &sha256,
            image_dimensions(bytes),
        )
        .map_err(ArtifactOpError::store)?;
    Ok((record, sha256))
}

fn create_with_provenance(
    params: Value,
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    root: &Path,
    max_bytes: i64,
    source_path: Option<&Path>,
    maker_module: Option<&str>,
) -> Result<Value, ArtifactOpError> {
    let request: CreateRequest = decode(params)?;
    require_nonempty(&request.title, "title")?;
    require_nonempty(&request.mime, "mime")?;
    if request.size.is_some_and(|size| size < 0) {
        return Err(ArtifactOpError::invalid("size must be nonnegative"));
    }
    let now = now_ms();
    match request.kind.as_str() {
        "file" => {
            if request.url.is_some() {
                return Err(ArtifactOpError::new(
                    "artifact_file_url",
                    "a file artifact cannot carry url",
                ));
            }
            if let Some(encoded) = request.bytes_b64 {
                let bytes = decode_bytes(&encoded)?;
                let byte_count = i64::try_from(bytes.len()).map_err(|_| {
                    ArtifactOpError::new(
                        "artifact_too_large",
                        "artifact bytes exceed supported size",
                    )
                })?;
                if request.size.is_some_and(|size| size != byte_count) {
                    return Err(ArtifactOpError::new(
                        "artifact_size_mismatch",
                        format!(
                            "declared size {:?} does not equal decoded byte count {byte_count}",
                            request.size
                        ),
                    ));
                }
                enforce_max(byte_count, max_bytes)?;
                let mime =
                    refined_agent_file_mime(&request.title, &request.mime, bytes.as_slice())?;
                let (digest, sha256) = publish_inline_with_sha256(root, &bytes)?;
                let (record, existing) = store
                    .create_artifact_deduplicated_with_maker(
                        &CreateArtifact {
                            owner_agent_id: caller.agent_id.clone(),
                            project_id: caller.project_id.clone(),
                            title: request.title,
                            mime,
                            kind: ArtifactKind::File,
                            sealed: true,
                            digest: Some(digest),
                            byte_count: Some(byte_count),
                            url: None,
                            staged_from: None,
                            source_path: source_path
                                .map(|path| path.to_string_lossy().into_owned()),
                            declared_size: None,
                            created_at: now,
                            sealed_at: Some(now),
                        },
                        Some(&sha256),
                        maker_module,
                        image_dimensions(&bytes),
                    )
                    .map_err(ArtifactOpError::store)?;
                Ok(create_success(&record, existing))
            } else {
                if request.size.is_some_and(|size| size > max_bytes) {
                    return Err(too_large(request.size.unwrap_or(0), max_bytes));
                }
                let (record, _) = store
                    .create_artifact_deduplicated_with_maker(
                        &CreateArtifact {
                            owner_agent_id: caller.agent_id.clone(),
                            project_id: caller.project_id.clone(),
                            title: request.title,
                            mime: request.mime,
                            kind: ArtifactKind::File,
                            sealed: false,
                            digest: None,
                            byte_count: Some(0),
                            url: None,
                            staged_from: None,
                            source_path: source_path
                                .map(|path| path.to_string_lossy().into_owned()),
                            declared_size: request.size,
                            created_at: now,
                            sealed_at: None,
                        },
                        None,
                        maker_module,
                        None,
                    )
                    .map_err(ArtifactOpError::store)?;
                let lock = artifact_lock(&record.artifact_id);
                let _guard = lock.lock().expect("artifact stream lock poisoned");
                if store
                    .artifact(&record.artifact_id)
                    .map_err(ArtifactOpError::store)?
                    .is_none()
                {
                    store
                        .check_artifact_move_write(&record.artifact_id)
                        .map_err(ArtifactOpError::store)?;
                    return Err(ArtifactOpError::new(
                        "artifact_unknown",
                        "upload was removed",
                    ));
                }
                if let Err(error) = create_staging_file(root, &record.artifact_id) {
                    let _ = store.delete_unsealed_artifact(&record.artifact_id);
                    return Err(ArtifactOpError::store(error));
                }
                Ok(json!({
                    "artifact_id": record.artifact_id,
                    "chunk_bytes": ATTACHMENT_CHUNK_BYTES,
                    "max_bytes": max_bytes,
                }))
            }
        }
        "link" => {
            if request.bytes_b64.is_some() {
                return Err(ArtifactOpError::new(
                    "artifact_link_bytes",
                    "a link artifact cannot carry bytes_b64",
                ));
            }
            if request.size.is_some() {
                return Err(ArtifactOpError::new(
                    "artifact_link_size",
                    "a link artifact cannot carry size",
                ));
            }
            let url = request.url.ok_or_else(|| {
                ArtifactOpError::new("artifact_link_url_required", "a link artifact requires url")
            })?;
            if !(url.starts_with("http://") || url.starts_with("https://")) {
                return Err(ArtifactOpError::new(
                    "artifact_link_url_invalid",
                    "link url must use http or https",
                ));
            }
            let (record, existing) = store
                .create_artifact_deduplicated_with_maker(
                    &CreateArtifact {
                        owner_agent_id: caller.agent_id.clone(),
                        project_id: caller.project_id.clone(),
                        title: request.title,
                        mime: request.mime,
                        kind: ArtifactKind::Link,
                        sealed: true,
                        digest: None,
                        byte_count: None,
                        url: Some(url),
                        staged_from: None,
                        source_path: None,
                        declared_size: None,
                        created_at: now,
                        sealed_at: None,
                    },
                    None,
                    maker_module,
                    None,
                )
                .map_err(ArtifactOpError::store)?;
            Ok(create_success(&record, existing))
        }
        _ => Err(ArtifactOpError::new(
            "artifact_kind_invalid",
            "kind must be file or link",
        )),
    }
}

fn create_success(record: &ArtifactRecord, existing: bool) -> Value {
    let mut reply = encode_record(record);
    if existing {
        reply["existing"] = json!(true);
    }
    reply
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AppendRequest {
    artifact_id: String,
    offset: i64,
    bytes_b64: String,
}

fn append(
    params: Value,
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    root: &Path,
    max_bytes: i64,
) -> Result<Value, ArtifactOpError> {
    let request: AppendRequest = decode(params)?;
    validate_id(&request.artifact_id)?;
    if request.offset < 0 || request.offset % ATTACHMENT_CHUNK_BYTES != 0 {
        return Err(ArtifactOpError::invalid(format!(
            "offset must be nonnegative and aligned to chunk_bytes {ATTACHMENT_CHUNK_BYTES}"
        )));
    }
    let bytes = decode_bytes(&request.bytes_b64)?;
    if bytes.is_empty() || bytes.len() as i64 > ATTACHMENT_CHUNK_BYTES {
        return Err(ArtifactOpError::invalid(format!(
            "bytes_b64 must decode to 1..={ATTACHMENT_CHUNK_BYTES} bytes"
        )));
    }
    let lock = artifact_lock(&request.artifact_id);
    let _guard = lock.lock().expect("artifact stream lock poisoned");
    let record = authorized_artifact_write(store, &request.artifact_id, caller)?;
    require_open_file(&record)?;
    let end = request
        .offset
        .checked_add(bytes.len() as i64)
        .ok_or_else(|| too_large(i64::MAX, max_bytes))?;
    enforce_max(end, max_bytes)?;
    if record.declared_size.is_some_and(|size| end > size) {
        return Err(ArtifactOpError::new(
            "artifact_size_mismatch",
            format!(
                "append extent {end} exceeds declared size {}",
                record.declared_size.unwrap_or(0)
            ),
        ));
    }

    if let Some(existing) = record
        .staging_chunks
        .iter()
        .find(|chunk| chunk.offset == request.offset)
    {
        if existing.byte_count != bytes.len() as i64
            || read_staging_range(
                root,
                &record.artifact_id,
                request.offset,
                existing.byte_count,
            )? != bytes
        {
            return Err(ArtifactOpError::new(
                "artifact_offset_conflict",
                format!(
                    "artifact offset {} already contains different bytes",
                    request.offset
                ),
            ));
        }
        return Ok(json!({
            "landed_offset": request.offset,
            "landed_count": record.staging_chunks.len(),
        }));
    }

    let path = staging_path(root, &record.artifact_id);
    // Creating a stream is a durable row followed by a staging file, and a
    // process that exits between them leaves a stream `stream_status` advertises
    // at offset zero whose every append refuses with a missing file, forever and
    // with no way to delete it. Finishing that interrupted birth here
    // is safe ONLY while the durable chunk ledger is empty: nothing was ever
    // acknowledged, so there are no bytes to lose. A stream with recorded chunks
    // whose file has gone missing is real data loss and must keep refusing rather
    // than silently starting over.
    if !path.exists() && record.staging_chunks.is_empty() {
        create_staging_file(root, &record.artifact_id).map_err(ArtifactOpError::store)?;
    }
    let mut file =
        crate::private_state::open_existing_private_file(&path).map_err(ArtifactOpError::store)?;
    file.seek(SeekFrom::Start(request.offset as u64))
        .map_err(ArtifactOpError::store)?;
    file.write_all(&bytes).map_err(ArtifactOpError::store)?;
    prefrontal_core::write_ledger::credit(
        prefrontal_core::write_ledger::Domain::Artifacts,
        caller.project_id.as_deref().unwrap_or(""),
        bytes.len() as u64,
        bytes.len() as u64,
    );
    file.sync_data().map_err(ArtifactOpError::store)?;
    let updated = store
        .record_artifact_chunk(&record.artifact_id, request.offset, bytes.len() as i64)
        .map_err(ArtifactOpError::store)?;
    Ok(json!({
        "landed_offset": request.offset,
        "landed_count": updated.staging_chunks.len(),
    }))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct IdRequest {
    artifact_id: String,
}

fn stream_status(
    params: Value,
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
) -> Result<Value, ArtifactOpError> {
    let request: IdRequest = decode(params)?;
    validate_id(&request.artifact_id)?;
    let record = authorized_artifact_write(store, &request.artifact_id, caller)?;
    if record.kind != ArtifactKind::File {
        return Err(not_byte_backed(&record.artifact_id));
    }
    Ok(json!({
        "landed_offsets": record.staging_chunks.iter().map(|chunk| chunk.offset).collect::<Vec<_>>(),
        "next_offset": if record.sealed { record.byte_count.unwrap_or(0) } else { next_stream_offset(&record) },
        "state": if record.sealed { "sealed" } else { "staging" },
    }))
}

fn seal(
    params: Value,
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    root: &Path,
) -> Result<Value, ArtifactOpError> {
    let request: IdRequest = decode(params)?;
    validate_id(&request.artifact_id)?;
    let lock = artifact_lock(&request.artifact_id);
    let _guard = lock.lock().expect("artifact stream lock poisoned");
    let record = authorized_artifact(store, &request.artifact_id, caller)?;
    if record.kind != ArtifactKind::File {
        return Err(not_byte_backed(&record.artifact_id));
    }
    if record.sealed {
        remove_staging_after_seal(root, &record.artifact_id);
        return Ok(seal_success(&record));
    }
    let admission = seal_admission(&record);
    if !admission.missing_offsets.is_empty() && contiguity_check_enabled() {
        return Ok(json!({
            "sealed": false,
            "code": "artifact_incomplete",
            "missing_offsets": admission.missing_offsets,
            "next_offset": admission.next_offset,
        }));
    }
    let byte_count = admission.extent;
    let (digest, sha256, image_dimensions) =
        publish_staging(root, &record.artifact_id, byte_count)?;
    let bytes = File::open(cas_path(root, &digest)).map_err(ArtifactOpError::store)?;
    let mime = refined_agent_file_mime(&record.title, &record.mime, bytes)?;
    // The seal keeps this stream's id even when an identical artifact exists:
    // a caller holding the id from `create` may never read this reply.
    let sealed = store
        .seal_artifact_with_mime_and_sha256(
            &record.artifact_id,
            &digest,
            byte_count,
            now_ms(),
            &mime,
            &sha256,
            image_dimensions,
        )
        .map_err(ArtifactOpError::store)?;
    remove_staging_after_seal(root, &record.artifact_id);
    Ok(seal_success(&sealed))
}

struct SealAdmission {
    missing_offsets: Vec<i64>,
    next_offset: i64,
    extent: i64,
}

fn seal_admission(record: &ArtifactRecord) -> SealAdmission {
    let chunks: BTreeMap<i64, i64> = record
        .staging_chunks
        .iter()
        .map(|chunk| (chunk.offset, chunk.byte_count))
        .collect();
    let highest = chunks.keys().next_back().copied();
    let target = record
        .declared_size
        .or_else(|| highest.and_then(|offset| chunks.get(&offset).map(|len| offset + len)))
        .unwrap_or(0);
    let mut missing = Vec::new();
    let mut offset = 0_i64;
    while offset < target {
        let expected = (target - offset).min(ATTACHMENT_CHUNK_BYTES);
        match chunks.get(&offset) {
            None => missing.push(offset),
            Some(actual) if *actual != expected => {
                missing.push(offset.saturating_add(*actual));
            }
            Some(_) => {}
        }
        offset = offset.saturating_add(ATTACHMENT_CHUNK_BYTES);
    }
    // Out-of-range landed offsets cannot arise through append, but retaining this
    // check makes direct-store corruption fail closed at the seal boundary.
    for landed in chunks.keys() {
        if *landed >= target && target != 0 {
            missing.push(target);
        }
    }
    missing.sort_unstable();
    missing.dedup();
    let next_offset = missing.first().copied().unwrap_or(target);
    SealAdmission {
        missing_offsets: missing,
        next_offset,
        extent: target,
    }
}

fn remove_staging_after_seal(root: &Path, artifact_id: &str) {
    match std::fs::remove_file(staging_path(root, artifact_id)) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => eprintln!(
            "[{PREFRONTAL_MODULE_ID}] sealed artifact staging cleanup failed: artifact_id={artifact_id} error={error}"
        ),
    }
}

fn seal_success(record: &ArtifactRecord) -> Value {
    json!({
        "sealed": true,
        "artifact_id": record.artifact_id,
        "digest": record.digest,
        "byte_count": record.byte_count,
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadRequest {
    artifact_id: String,
    offset: i64,
    max_bytes: Option<i64>,
}

fn read_artifact(
    params: Value,
    store: &AlfonsoCoreStore,
    caller: Option<&ArtifactCaller>,
    root: &Path,
    paired_phone_operator: bool,
    unresolved_project_binding: bool,
) -> Result<Value, ArtifactOpError> {
    let request: ReadRequest = decode(params)?;
    validate_id(&request.artifact_id)?;
    if request.offset < 0 || request.max_bytes.is_some_and(|value| value < 0) {
        return Err(ArtifactOpError::new(
            "artifact_range_invalid",
            "offset and max_bytes must be nonnegative",
        ));
    }
    let record = authorized_reader_artifact(
        store,
        &request.artifact_id,
        caller,
        paired_phone_operator,
        unresolved_project_binding,
    )?;
    if record.kind != ArtifactKind::File {
        return Err(not_byte_backed(&record.artifact_id));
    }
    let byte_count = record.byte_count.unwrap_or(0);
    if request.offset > byte_count {
        return Err(ArtifactOpError::new(
            "artifact_range_invalid",
            format!(
                "offset {} exceeds available byte_count {byte_count}",
                request.offset
            ),
        ));
    }
    let limit = request
        .max_bytes
        .unwrap_or(ARTIFACT_READ_MAX_BYTES)
        .min(ARTIFACT_READ_MAX_BYTES)
        .min(byte_count.saturating_sub(request.offset));
    let bytes = if record.sealed {
        let digest = record
            .digest
            .as_deref()
            .ok_or_else(|| ArtifactOpError::store("sealed file artifact has no digest"))?;
        read_file_range(&cas_path(root, digest), request.offset, limit)?
    } else {
        read_staging_range(root, &record.artifact_id, request.offset, limit)?
    };
    let next_offset = request.offset + bytes.len() as i64;
    let mut response = Map::from_iter([
        ("artifact_id".to_string(), json!(record.artifact_id)),
        ("offset".to_string(), json!(request.offset)),
        ("next_offset".to_string(), json!(next_offset)),
        ("byte_count".to_string(), json!(byte_count)),
        ("sealed".to_string(), json!(record.sealed)),
        ("cacheable".to_string(), json!(record.sealed)),
        (
            "content_b64".to_string(),
            json!(base64::engine::general_purpose::STANDARD.encode(bytes)),
        ),
    ]);
    if let Some(digest) = record.digest {
        response.insert("digest".to_string(), json!(digest));
    }
    Ok(Value::Object(response))
}

fn get(
    params: Value,
    store: &AlfonsoCoreStore,
    caller: Option<&ArtifactCaller>,
    paired_phone_operator: bool,
    unresolved_project_binding: bool,
) -> Result<Value, ArtifactOpError> {
    let request: IdRequest = decode(params)?;
    validate_id(&request.artifact_id)?;
    let record = authorized_reader_artifact(
        store,
        &request.artifact_id,
        caller,
        paired_phone_operator,
        unresolved_project_binding,
    )?;
    Ok(encode_record(&record))
}

pub fn authorized_reader_artifact(
    store: &AlfonsoCoreStore,
    artifact_id: &str,
    caller: Option<&ArtifactCaller>,
    allow_cross_project: bool,
    unresolved_project_binding: bool,
) -> Result<ArtifactRecord, ArtifactOpError> {
    validate_id(artifact_id)?;
    if allow_cross_project {
        // The caller has already checked its route's authority to read across projects.
        return store
            .artifact(artifact_id)
            .map_err(ArtifactOpError::store)?
            .ok_or_else(|| {
                ArtifactOpError::new(
                    "artifact_unknown",
                    format!("artifact {artifact_id} failed the existence check"),
                )
            });
    }

    if unresolved_project_binding {
        let record = store
            .artifact(artifact_id)
            .map_err(ArtifactOpError::store)?
            .ok_or_else(|| {
                ArtifactOpError::new(
                    "artifact_unknown",
                    format!("artifact {artifact_id} failed the existence check"),
                )
            })?;
        if record.project_id.is_some() {
            return Err(foreign_project(
                &record.artifact_id,
                record.project_id.as_deref().unwrap_or("null"),
                None,
            ));
        }
        return Err(ArtifactOpError::new(
            "artifact_scope_unresolved",
            "a project agent artifact read requires its stamped route binding",
        ));
    }

    let caller = caller.ok_or_else(|| {
        ArtifactOpError::new(
            "artifact_identity_required",
            "artifact reads require an authenticated agent route",
        )
    })?;
    authorized_artifact(store, artifact_id, caller)
}

/// Read an already-authorized file snapshot from content-addressed storage or its
/// growing staging file. Subtract before adding so huge offsets are empty ranges.
pub fn read_authorized_range(
    record: &ArtifactRecord,
    offset: i64,
    length: i64,
) -> Result<Vec<u8>, ArtifactOpError> {
    if record.kind != ArtifactKind::File {
        return Err(not_byte_backed(&record.artifact_id));
    }
    if offset < 0 || !(1..=ARTIFACT_RANGE_MAX_BYTES).contains(&length) {
        return Err(ArtifactOpError::new(
            "artifact_range_invalid",
            "offset must be nonnegative and length must be 1..=1048576",
        ));
    }
    let available = record.byte_count.unwrap_or(0).saturating_sub(offset);
    if available <= 0 {
        return Ok(Vec::new());
    }
    read_open_range(open_authorized_file(record)?, offset, length.min(available))
}

/// Open the bytes of a record whose read authority has already been checked.
pub fn open_authorized_file(record: &ArtifactRecord) -> Result<File, ArtifactOpError> {
    if record.kind != ArtifactKind::File {
        return Err(not_byte_backed(&record.artifact_id));
    }
    let root = artifact_store_location();
    let path = if record.sealed {
        let digest = record
            .digest
            .as_deref()
            .ok_or_else(|| ArtifactOpError::store("sealed file artifact has no digest"))?;
        cas_path(&root, digest)
    } else {
        staging_path(&root, &record.artifact_id)
    };
    File::open(path).map_err(ArtifactOpError::store)
}

/// Content-addressed storage uses BLAKE3, not the phone's SHA-256 integrity checksum.
/// Stream sealed bytes rather than mislabeling that address or buffering a file.
pub fn sealed_sha256(record: &ArtifactRecord) -> Result<String, ArtifactOpError> {
    let digest = record
        .digest
        .as_deref()
        .filter(|_| record.sealed && record.kind == ArtifactKind::File)
        .ok_or_else(|| ArtifactOpError::store("sealed file artifact has no digest"))?;
    let mut file =
        File::open(cas_path(&artifact_store_location(), digest)).map_err(ArtifactOpError::store)?;
    let mut hash = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer).map_err(ArtifactOpError::store)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

/// Legacy blobs acquire a checksum on an artifact reader, never on an ask watch.
pub fn sealed_sha256_cached(
    store: &AlfonsoCoreStore,
    record: &ArtifactRecord,
) -> Result<String, ArtifactOpError> {
    if let Some(digest) = record.digest.as_deref() {
        if let Some(sha256) = store
            .artifact_blob_sha256(digest)
            .map_err(ArtifactOpError::store)?
        {
            return Ok(sha256);
        }
    }
    let sha256 = sealed_sha256(record)?;
    if let Some(digest) = record.digest.as_deref() {
        store
            .cache_artifact_blob_sha256(digest, &sha256)
            .map_err(ArtifactOpError::store)?;
    }
    Ok(sha256)
}

/// Prime older predecessors off the pending-watch path before replacing them.
pub fn cache_ask_attachment_sha256(
    store: &AlfonsoCoreStore,
    ask: &str,
) -> Result<(), ArtifactOpError> {
    for pointer in store
        .ask_artifact_pointers(ask)
        .map_err(ArtifactOpError::store)?
    {
        if pointer.kind == ArtifactKind::File && pointer.sealed {
            if let Some(record) = store
                .artifact(&pointer.artifact_id)
                .map_err(ArtifactOpError::store)?
            {
                if let Some(digest) = record.digest.as_deref() {
                    if store
                        .artifact_blob_sha256(digest)
                        .map_err(ArtifactOpError::store)?
                        .is_none()
                    {
                        // Missing legacy bytes must not prevent a replacement. Keep
                        // their checksum unknown rather than inventing one.
                        if let Ok(sha256) = sealed_sha256(&record) {
                            store
                                .cache_artifact_blob_sha256(digest, &sha256)
                                .map_err(ArtifactOpError::store)?;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UsageRequest {
    project_id: Option<String>,
    agent_id: Option<String>,
}

fn usage(
    params: Value,
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
) -> Result<Value, ArtifactOpError> {
    let request: UsageRequest = decode(params)?;
    let scope = query_scope(
        caller,
        request.project_id.as_deref(),
        request.agent_id.as_deref(),
    )?;
    let (total_bytes, artifact_count, staging_bytes) = store
        .artifact_usage_rows(scope, request.agent_id.as_deref())
        .map_err(ArtifactOpError::store)?;
    Ok(json!({
        "total_bytes": total_bytes,
        "artifact_count": artifact_count,
        "staging_bytes": staging_bytes,
    }))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UsageByAgentRequest {
    project_id: Option<String>,
    agent_id: Option<String>,
    cursor: Option<String>,
    limit: Option<usize>,
}

fn usage_by_agent(
    params: Value,
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
) -> Result<Value, ArtifactOpError> {
    let request: UsageByAgentRequest = decode(params)?;
    let limit = page_limit(request.limit)?;
    let scope = query_scope(
        caller,
        request.project_id.as_deref(),
        request.agent_id.as_deref(),
    )?;
    let rows = store
        .list_artifacts(scope, request.agent_id.as_deref())
        .map_err(ArtifactOpError::store)?;
    let mut by_agent = BTreeMap::<String, BTreeMap<String, i64>>::new();
    for row in rows {
        if let (Some(digest), Some(byte_count)) = (row.digest, row.byte_count) {
            by_agent
                .entry(row.owner_agent_id)
                .or_default()
                .entry(digest)
                .or_insert(byte_count);
        }
    }
    let mut items = by_agent
        .into_iter()
        .map(|(agent_id, blobs)| {
            let bytes: i64 = blobs.values().copied().sum();
            (agent_id, bytes, blobs.len() as i64)
        })
        .collect::<Vec<_>>();
    items.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
    if let Some(cursor) = request.cursor {
        let (bytes, agent_id) = decode_usage_cursor(&cursor)?;
        items.retain(|item| item.1 < bytes || (item.1 == bytes && item.0 > agent_id));
    }
    let has_more = items.len() > limit;
    items.truncate(limit);
    let mut response = Map::new();
    response.insert(
        "items".to_string(),
        Value::Array(
            items
                .iter()
                .map(|(agent_id, bytes, count)| {
                    json!({ "agent_id": agent_id, "bytes": bytes, "count": count })
                })
                .collect(),
        ),
    );
    if has_more {
        if let Some((agent_id, bytes, _)) = items.last() {
            response.insert(
                "next_cursor".to_string(),
                json!(encode_cursor(json!([bytes, agent_id]))),
            );
        }
    }
    Ok(Value::Object(response))
}

fn page_limit(limit: Option<usize>) -> Result<usize, ArtifactOpError> {
    let limit = limit.unwrap_or(100);
    if limit == 0 || limit > 500 {
        return Err(ArtifactOpError::invalid("limit must be between 1 and 500"));
    }
    Ok(limit)
}

fn query_scope<'a>(
    caller: &'a ArtifactCaller,
    requested_project: Option<&str>,
    requested_agent: Option<&str>,
) -> Result<ArtifactQueryScope<'a>, ArtifactOpError> {
    match caller.project_id.as_deref() {
        Some(caller_project) => {
            if let Some(requested) = requested_project {
                if requested != caller_project {
                    return Err(foreign_project(
                        "inventory",
                        requested,
                        Some(caller_project),
                    ));
                }
            }
            Ok(ArtifactQueryScope::Project(caller_project))
        }
        None => {
            if let Some(requested) = requested_project {
                return Err(foreign_project("inventory", requested, None));
            }
            if requested_agent.is_some_and(|agent| agent != caller.agent_id) {
                return Err(ArtifactOpError::new(
                    "artifact_unauthorized",
                    "a null-project assistant may list only artifacts it owns",
                ));
            }
            Ok(ArtifactQueryScope::Owner(&caller.agent_id))
        }
    }
}

pub fn authorized_artifact(
    store: &AlfonsoCoreStore,
    artifact_id: &str,
    caller: &ArtifactCaller,
) -> Result<ArtifactRecord, ArtifactOpError> {
    let record = store
        .artifact(artifact_id)
        .map_err(ArtifactOpError::store)?
        .ok_or_else(|| {
            ArtifactOpError::new(
                "artifact_unknown",
                format!("artifact {artifact_id} failed the existence check"),
            )
        })?;
    authorize_record(record, caller)
}

fn authorized_artifact_write(
    store: &AlfonsoCoreStore,
    artifact_id: &str,
    caller: &ArtifactCaller,
) -> Result<ArtifactRecord, ArtifactOpError> {
    let record = authorized_artifact(store, artifact_id, caller);
    let owned_removed_upload = record
        .as_ref()
        .is_err_and(|err| err.code == "artifact_unknown")
        && store
            .removed_upload_owner(artifact_id)
            .map_err(ArtifactOpError::store)?
            .is_some_and(|(owner, project)| {
                authorize_artifact_owner(artifact_id, &owner, project.as_deref(), caller).is_ok()
            });
    if record.is_ok() || owned_removed_upload {
        store
            .check_artifact_move_write(artifact_id)
            .map_err(ArtifactOpError::store)?;
    }
    record
}

fn authorize_record(
    record: ArtifactRecord,
    caller: &ArtifactCaller,
) -> Result<ArtifactRecord, ArtifactOpError> {
    authorize_artifact_owner(
        &record.artifact_id,
        &record.owner_agent_id,
        record.project_id.as_deref(),
        caller,
    )?;
    Ok(record)
}

/// Apply the same project/null-project owner policy to recorded artifacts and
/// legacy inline attachments whose owner and project are resolved separately.
pub fn authorize_artifact_owner(
    artifact_id: &str,
    owner_agent_id: &str,
    project_id: Option<&str>,
    caller: &ArtifactCaller,
) -> Result<(), ArtifactOpError> {
    if authority_check_enabled() {
        match caller.project_id.as_deref() {
            Some(caller_project) if project_id != Some(caller_project) => {
                return Err(foreign_project(
                    artifact_id,
                    project_id.unwrap_or("null"),
                    Some(caller_project),
                ));
            }
            None if project_id.is_some() => {
                return Err(foreign_project(
                    artifact_id,
                    project_id.unwrap_or("null"),
                    None,
                ));
            }
            None if owner_agent_id != caller.agent_id => {
                return Err(ArtifactOpError::new(
                    "artifact_unauthorized",
                    format!(
                        "artifact {} failed the null-project ownership check for agent {}",
                        artifact_id, caller.agent_id
                    ),
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

fn foreign_project(
    artifact_id: &str,
    artifact_project: &str,
    caller_project: Option<&str>,
) -> ArtifactOpError {
    ArtifactOpError::new(
        "artifact_foreign_project",
        format!(
            "artifact {artifact_id} failed the project check: artifact project {artifact_project} does not match caller project {}",
            caller_project.unwrap_or("null")
        ),
    )
}

/// The ask/board pointer for one artifact. It is the store's
/// `AskArtifactPointer` serialized, so this helper and every ask surface emit
/// one shape: `kind` on every pointer, `byteCount` on files only, `url` on
/// links only.
pub fn pointer_digest(record: &ArtifactRecord) -> Value {
    serde_json::to_value(prefrontal_core_store::AskArtifactPointer::from(record))
        .expect("an artifact pointer holds only strings, integers, and booleans")
}

pub fn encode_record(record: &ArtifactRecord) -> Value {
    let mut value = Map::from_iter([
        ("artifact_id".to_string(), json!(record.artifact_id)),
        ("title".to_string(), json!(record.title)),
        ("mime".to_string(), json!(record.mime)),
        ("byte_count".to_string(), json!(record.byte_count)),
        ("sealed".to_string(), json!(record.sealed)),
        ("kind".to_string(), json!(record.kind.as_str())),
        ("owner_agent_id".to_string(), json!(record.owner_agent_id)),
        ("project_id".to_string(), json!(record.project_id)),
        ("created_at".to_string(), json!(record.created_at)),
    ]);
    if let Some(digest) = &record.digest {
        value.insert("digest".to_string(), json!(digest));
    }
    if let Some(url) = &record.url {
        value.insert("url".to_string(), json!(url));
    }
    if let Some(path) = &record.source_path {
        value.insert("sourcePath".to_string(), json!(path));
    }
    if let Some(module) = &record.maker_module {
        value.insert("madeBy".to_string(), json!(module));
    }
    Value::Object(value)
}

fn require_open_file(record: &ArtifactRecord) -> Result<(), ArtifactOpError> {
    if record.kind != ArtifactKind::File {
        return Err(not_byte_backed(&record.artifact_id));
    }
    if record.sealed {
        return Err(ArtifactOpError::new(
            "artifact_sealed",
            format!("artifact {} is already sealed", record.artifact_id),
        ));
    }
    Ok(())
}

fn validate_id(artifact_id: &str) -> Result<(), ArtifactOpError> {
    if !valid_artifact_id(artifact_id) {
        return Err(ArtifactOpError::new(
            "artifact_id_invalid",
            format!("invalid artifact id {artifact_id:?}"),
        ));
    }
    Ok(())
}

fn require_nonempty(value: &str, field: &str) -> Result<(), ArtifactOpError> {
    if value.trim().is_empty() {
        return Err(ArtifactOpError::invalid(format!(
            "{field} must not be empty"
        )));
    }
    Ok(())
}

fn decode_bytes(encoded: &str) -> Result<Vec<u8>, ArtifactOpError> {
    base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(encoded))
        .map_err(|error| ArtifactOpError::invalid(format!("bytes_b64 is invalid base64: {error}")))
}

// Only agent file creation and sealing use this fallback. Internal writers may
// deliberately label binary artifacts as octet-stream, even with text-like titles.
fn refined_agent_file_mime(
    title: &str,
    declared: &str,
    mut bytes: impl Read,
) -> Result<String, ArtifactOpError> {
    if declared != "application/octet-stream" {
        return Ok(declared.to_owned());
    }
    if let Some(mime) = text_mime_for_path(Path::new(title)) {
        return Ok(mime.to_owned());
    }

    // Validate the complete UTF-8 stream with bounded memory. Keep an incomplete
    // code point between reads so a character crossing a buffer boundary is valid.
    let mut buffer = [0_u8; 64 * 1024];
    let mut pending = 0;
    loop {
        let read = bytes
            .read(&mut buffer[pending..])
            .map_err(ArtifactOpError::store)?;
        if read == 0 {
            return Ok(if pending == 0 { "text/plain" } else { declared }.to_owned());
        }
        let length = pending + read;
        if buffer[..length].contains(&0) {
            return Ok(declared.to_owned());
        }
        match std::str::from_utf8(&buffer[..length]) {
            Ok(_) => pending = 0,
            Err(error) if error.error_len().is_some() => return Ok(declared.to_owned()),
            Err(error) => {
                pending = length - error.valid_up_to();
                buffer.copy_within(error.valid_up_to()..length, 0);
            }
        }
    }
}

/// Normalize a MIME type for classification, keeping the original for display.
pub fn media_type(mime: &str) -> String {
    mime.split(';')
        .next()
        .unwrap_or(mime)
        .trim()
        .to_ascii_lowercase()
}

pub fn is_text_media_type(media: &str) -> bool {
    media.starts_with("text/")
        || matches!(
            media,
            "application/json"
                | "application/xml"
                | "application/yaml"
                | "application/x-yaml"
                | "application/toml"
                | "application/javascript"
        )
        || media.ends_with("+json")
        || media.ends_with("+xml")
}

/// Text extension overrides shared by agent artifact storage and runner-hosted attachment tools.
pub fn text_mime_for_path(path: &Path) -> Option<&'static str> {
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    match extension.as_str() {
        "diff" | "patch" => Some("text/x-diff"),
        "jsonc" => Some("application/json"),
        "rs" | "ts" | "tsx" | "js" | "jsx" | "mjs" | "py" | "sh" | "bash" | "zsh" | "go"
        | "swift" | "kt" | "java" | "c" | "h" | "cpp" | "toml" | "yaml" | "yml" | "log" | "sql"
        | "ini" | "cfg" | "env" | "txt" => Some("text/plain"),
        _ => None,
    }
}

/// The MIME type a file attached by path is stored with, chosen by its extension.
/// Agents attach files to asks and notices by path and rarely name a type, so the
/// apps rely on this to open an image as an image or a page as a page.
pub fn mime_for_path(path: &Path) -> &'static str {
    if let Some(mime) = text_mime_for_path(path) {
        return mime;
    }
    let extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    match extension.as_str() {
        "md" | "markdown" => "text/markdown",
        "html" | "htm" => "text/html",
        "css" => "text/css",
        "csv" => "text/csv",
        "json" => "application/json",
        "xml" => "application/xml",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        // Video the phone and desktop can play inline; anything else stays opaque.
        "mp4" | "m4v" => "video/mp4",
        "mov" => "video/quicktime",
        "webm" => "video/webm",
        _ => "application/octet-stream",
    }
}

fn enforce_max(extent: i64, max_bytes: i64) -> Result<(), ArtifactOpError> {
    if extent > max_bytes {
        return Err(too_large(extent, max_bytes));
    }
    Ok(())
}

fn too_large(extent: i64, max_bytes: i64) -> ArtifactOpError {
    ArtifactOpError::new(
        "artifact_too_large",
        format!("the artifact is {extent} bytes, over the {max_bytes}-byte limit set by artifacts.max_mb"),
    )
}

fn not_byte_backed(artifact_id: &str) -> ArtifactOpError {
    ArtifactOpError::new(
        "artifact_not_byte_backed",
        format!("artifact {artifact_id} is a link and has no readable bytes"),
    )
}

fn next_stream_offset(record: &ArtifactRecord) -> i64 {
    let mut expected = 0_i64;
    for chunk in &record.staging_chunks {
        if chunk.offset != expected {
            return expected;
        }
        if chunk.byte_count < ATTACHMENT_CHUNK_BYTES {
            return chunk.offset + chunk.byte_count;
        }
        expected = expected.saturating_add(ATTACHMENT_CHUNK_BYTES);
    }
    expected
}

pub fn create_staging_file(root: &Path, artifact_id: &str) -> std::io::Result<()> {
    crate::private_state::create_private_dir(&root.join(".staging"))?;
    let file = crate::private_state::create_new_private_file(&staging_path(root, artifact_id))?;
    file.sync_data()
}

#[cfg(any(test, feature = "test-support"))]
pub fn publish_inline(root: &Path, bytes: &[u8]) -> Result<String, ArtifactOpError> {
    publish_inline_with_sha256(root, bytes).map(|(digest, _)| digest)
}

fn publish_inline_with_sha256(
    root: &Path,
    bytes: &[u8],
) -> Result<(String, String), ArtifactOpError> {
    let digest = blake3::hash(bytes).to_hex().to_string();
    let sha256 = format!("{:x}", Sha256::digest(bytes));
    let path = cas_path(root, &digest);
    if path.exists() {
        return Ok((digest, sha256));
    }
    let parent = path.parent().expect("CAS path always has a fan-out parent");
    crate::private_state::create_private_dir(parent).map_err(ArtifactOpError::store)?;
    let (temp, mut file) = TempFile::create(root, "inline")?;
    file.write_all(bytes).map_err(ArtifactOpError::store)?;
    prefrontal_core::write_ledger::credit(
        prefrontal_core::write_ledger::Domain::Artifacts,
        "",
        bytes.len() as u64,
        bytes.len() as u64,
    );
    file.sync_all().map_err(ArtifactOpError::store)?;
    temp.publish(&path)?;
    Ok((digest, sha256))
}

/// Store `bytes` as a sealed file artifact owned by `owner_agent_id`, for a
/// core producer that keeps a record of its own (a review's diff snapshot).
pub fn store_core_file(
    store: &AlfonsoCoreStore,
    owner_agent_id: &str,
    title: &str,
    mime: &str,
    bytes: &[u8],
) -> Result<String, ArtifactOpError> {
    let root = artifact_store_location();
    let _blob_guard = blob_lifecycle_lock(&root)?;
    let byte_count = i64::try_from(bytes.len()).map_err(|_| {
        ArtifactOpError::new("artifact_too_large", "artifact bytes exceed supported size")
    })?;
    let (digest, sha256) = publish_inline_with_sha256(&root, bytes)?;
    let now = now_ms();
    let record = store
        .create_artifact_with_sha256(
            &CreateArtifact {
                owner_agent_id: owner_agent_id.to_string(),
                project_id: None,
                title: title.to_string(),
                mime: mime.to_string(),
                kind: ArtifactKind::File,
                sealed: true,
                digest: Some(digest),
                byte_count: Some(byte_count),
                url: None,
                staged_from: None,
                source_path: None,
                declared_size: None,
                created_at: now,
                sealed_at: Some(now),
            },
            &sha256,
            image_dimensions(bytes),
        )
        .map_err(ArtifactOpError::store)?;
    Ok(record.artifact_id)
}

/// The whole content of a sealed file artifact, for a core reader that has
/// already decided the caller may see it.
pub fn read_core_file(
    store: &AlfonsoCoreStore,
    artifact_id: &str,
) -> Result<Vec<u8>, ArtifactOpError> {
    let record = store
        .artifact(artifact_id)
        .map_err(ArtifactOpError::store)?
        .ok_or_else(|| {
            ArtifactOpError::new("artifact_not_found", format!("no artifact {artifact_id}"))
        })?;
    let digest = record
        .digest
        .as_deref()
        .filter(|_| record.sealed && record.kind == ArtifactKind::File)
        .ok_or_else(|| not_byte_backed(artifact_id))?;
    std::fs::read(cas_path(&artifact_store_location(), digest)).map_err(ArtifactOpError::store)
}

// Publication must hold this cross-process lock until its database reference
// commits. Otherwise collection could unlink bytes between publication and the
// new reference, leaving a live artifact with no file.
pub fn blob_lifecycle_lock(root: &Path) -> Result<File, ArtifactOpError> {
    crate::private_state::create_private_dir(root).map_err(ArtifactOpError::store)?;
    let file = crate::private_state::open_private_file(&root.join(".blob-lifecycle.lock"))
        .map_err(ArtifactOpError::store)?;
    file.lock().map_err(ArtifactOpError::store)?;
    Ok(file)
}

/// Unlink only files the store marked unreferenced after commit. The durable
/// queue survives crashes and failed unlinks; publication cannot race this pass.
pub fn collect_unreferenced_blobs(store: &AlfonsoCoreStore) -> Result<(), ArtifactOpError> {
    collect_unreferenced_blobs_at(store, &artifact_store_location())
}

pub fn collect_unreferenced_blobs_at(
    store: &AlfonsoCoreStore,
    root: &Path,
) -> Result<(), ArtifactOpError> {
    for id in store
        .agent_move_upload_garbage()
        .map_err(ArtifactOpError::store)?
    {
        validate_id(&id)?;
        let lock = artifact_lock(&id);
        let _guard = lock.lock().expect("artifact stream lock poisoned");
        store
            .unlink_agent_move_upload(&id, || unlink_if_present(&staging_path(root, &id)))
            .map_err(ArtifactOpError::store)?;
    }
    let _blob_guard = blob_lifecycle_lock(root)?;
    for name in store
        .agent_move_stage_garbage()
        .map_err(ArtifactOpError::store)?
    {
        if Path::new(&name).file_name().and_then(|part| part.to_str()) != Some(name.as_str()) {
            continue;
        }
        unlink_if_present(&root.join(".agent-moves").join(&name))
            .map_err(ArtifactOpError::store)?;
        store
            .agent_move_stage_removed(&name)
            .map_err(ArtifactOpError::store)?;
    }
    collect_orphaned_move_prepare_spools(store, root)?;
    for digest in store
        .artifact_blob_garbage()
        .map_err(ArtifactOpError::store)?
    {
        store
            .unlink_artifact_blob_garbage(&digest, || unlink_if_present(&cas_path(root, &digest)))
            .map_err(ArtifactOpError::store)?;
    }
    Ok(())
}

fn unlink_if_present(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

// The caller holds the blob lifecycle lock, so no prepare can be publishing a spool.
fn collect_orphaned_move_prepare_spools(
    store: &AlfonsoCoreStore,
    root: &Path,
) -> Result<(), ArtifactOpError> {
    let entries = match std::fs::read_dir(root.join(".agent-moves")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(ArtifactOpError::store(error)),
    };
    let live: std::collections::HashSet<_> = store
        .move_prepare_spool_names()
        .map_err(ArtifactOpError::store)?
        .into_iter()
        .collect();
    for entry in entries {
        let entry = entry.map_err(ArtifactOpError::store)?;
        if entry.file_name().to_str().is_some_and(|name| {
            name.starts_with(prefrontal_core_store::agent_move::PREPARE_SPOOL_PREFIX)
                && !live.contains(name)
        }) {
            unlink_if_present(&entry.path()).map_err(ArtifactOpError::store)?;
        }
    }
    Ok(())
}

fn publish_staging(
    root: &Path,
    artifact_id: &str,
    extent: i64,
) -> Result<(String, String, Option<ImageDimensions>), ArtifactOpError> {
    let mut source = File::open(staging_path(root, artifact_id)).map_err(ArtifactOpError::store)?;
    let (temp, mut target) = TempFile::create(root, artifact_id)?;
    let mut hasher = blake3::Hasher::new();
    let mut sha256 = Sha256::new();
    let write_counter = prefrontal_core::write_ledger::register(
        prefrontal_core::write_ledger::Domain::Artifacts,
        artifact_id,
    );
    let mut remaining = extent as u64;
    let mut buffer = [0_u8; 64 * 1024];
    let mut image_header = ImageHeader::default();
    while remaining > 0 {
        let wanted = usize::try_from(remaining.min(buffer.len() as u64)).unwrap_or(buffer.len());
        let read = source
            .read(&mut buffer[..wanted])
            .map_err(ArtifactOpError::store)?;
        if read == 0 {
            return Err(ArtifactOpError::store(
                "staging file ended before the admitted artifact extent",
            ));
        }
        hasher.update(&buffer[..read]);
        sha256.update(&buffer[..read]);
        image_header.append(&buffer[..read]);
        target
            .write_all(&buffer[..read])
            .map_err(ArtifactOpError::store)?;
        write_counter.credit(read as u64, read as u64);
        remaining -= read as u64;
    }
    target.sync_all().map_err(ArtifactOpError::store)?;
    let digest = hasher.finalize().to_hex().to_string();
    let path = cas_path(root, &digest);
    crate::private_state::create_private_dir(path.parent().expect("CAS path has parent"))
        .map_err(ArtifactOpError::store)?;
    temp.publish(&path)?;
    Ok((
        digest,
        format!("{:x}", sha256.finalize()),
        image_header.dimensions(),
    ))
}

/// A file under the store's `.tmp` directory that is deleted when dropped
/// unless `publish` renamed it into place. Every early return between creating
/// the file and publishing it (a failed write, fsync, directory creation or
/// rename) therefore removes the partial file instead of leaving it behind.
struct TempFile {
    path: PathBuf,
    armed: bool,
}

impl TempFile {
    fn create(root: &Path, label: &str) -> Result<(Self, File), ArtifactOpError> {
        crate::private_state::create_private_dir(&root.join(".tmp"))
            .map_err(ArtifactOpError::store)?;
        let path = temp_path(root, label);
        let file =
            crate::private_state::create_new_private_file(&path).map_err(ArtifactOpError::store)?;
        Ok((Self { path, armed: true }, file))
    }

    /// Move the file to `destination`. Content-addressed bytes already present
    /// there are identical, so the temporary copy is discarded instead.
    fn publish(mut self, destination: &Path) -> Result<(), ArtifactOpError> {
        if destination.exists() {
            std::fs::remove_file(&self.path).map_err(ArtifactOpError::store)?;
        } else {
            std::fs::rename(&self.path, destination).map_err(ArtifactOpError::store)?;
        }
        self.armed = false;
        Ok(())
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

fn read_staging_range(
    root: &Path,
    artifact_id: &str,
    offset: i64,
    byte_count: i64,
) -> Result<Vec<u8>, ArtifactOpError> {
    read_file_range(&staging_path(root, artifact_id), offset, byte_count)
}

fn read_file_range(path: &Path, offset: i64, byte_count: i64) -> Result<Vec<u8>, ArtifactOpError> {
    read_open_range(
        File::open(path).map_err(ArtifactOpError::store)?,
        offset,
        byte_count,
    )
}

fn read_open_range(
    mut file: File,
    offset: i64,
    byte_count: i64,
) -> Result<Vec<u8>, ArtifactOpError> {
    file.seek(SeekFrom::Start(offset as u64))
        .map_err(ArtifactOpError::store)?;
    let mut bytes = vec![0_u8; byte_count as usize];
    file.read_exact(&mut bytes)
        .map_err(ArtifactOpError::store)?;
    Ok(bytes)
}

fn staging_path(root: &Path, artifact_id: &str) -> PathBuf {
    root.join(".staging").join(artifact_id)
}

pub fn cas_path(root: &Path, digest: &str) -> PathBuf {
    root.join(&digest[..2]).join(digest)
}

fn temp_path(root: &Path, label: &str) -> PathBuf {
    static NONCE: AtomicU64 = AtomicU64::new(0);
    root.join(".tmp").join(format!(
        "{label}-{}-{}-{}",
        std::process::id(),
        now_ms(),
        NONCE.fetch_add(1, Ordering::Relaxed)
    ))
}

pub const ARTIFACT_STORE_DIRECTORY: &str = "artifacts";

pub fn artifact_store_location() -> PathBuf {
    if let Some(location) = std::env::var_os("PREFRONTAL_ARTIFACT_STORE_DIR") {
        let _ = crate::test_paths::scratch_path("artifacts");
        if let Some(root) = prefrontal_core_store::test_ambient_root() {
            assert!(
                Path::new(&location).starts_with(root),
                "test artifact override must be under the shared scratch root"
            );
        }
        return PathBuf::from(location);
    }
    if let Some(root) = crate::test_paths::scratch_path("artifacts") {
        return root;
    }
    PathBuf::from(cortexkit_store_types::resolve_data_home())
        .join(prefrontal_core::DATA_DIRECTORY)
        .join(ARTIFACT_STORE_DIRECTORY)
}

fn encode_cursor(value: Value) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string())
}

fn decode_usage_cursor(cursor: &str) -> Result<(i64, String), ArtifactOpError> {
    let value = decode_cursor(cursor)?;
    let values = value
        .as_array()
        .filter(|values| values.len() == 2)
        .ok_or_else(|| {
            ArtifactOpError::new("artifact_cursor_invalid", "usage cursor is malformed")
        })?;
    let bytes = values[0]
        .as_i64()
        .filter(|value| *value >= 0)
        .ok_or_else(|| {
            ArtifactOpError::new(
                "artifact_cursor_invalid",
                "usage cursor bytes are malformed",
            )
        })?;
    let agent_id = values[1]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            ArtifactOpError::new("artifact_cursor_invalid", "usage cursor agent is malformed")
        })?;
    Ok((bytes, agent_id.to_string()))
}

fn decode_cursor(cursor: &str) -> Result<Value, ArtifactOpError> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| {
            ArtifactOpError::new(
                "artifact_cursor_invalid",
                "artifact cursor is not valid base64url",
            )
        })?;
    serde_json::from_slice(&bytes).map_err(|_| {
        ArtifactOpError::new(
            "artifact_cursor_invalid",
            "artifact cursor is not valid JSON",
        )
    })
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

type ArtifactLockMap = HashMap<String, Arc<Mutex<()>>>;

/// Process-wide per-artifact mutexes. An entry lives only while some
/// `ArtifactLockHandle` for that id exists, so the map stays as small as the
/// set of artifacts currently being worked on.
fn artifact_locks() -> &'static Mutex<ArtifactLockMap> {
    static LOCKS: OnceLock<Mutex<ArtifactLockMap>> = OnceLock::new();
    LOCKS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn artifact_lock(artifact_id: &str) -> ArtifactLockHandle {
    let lock = artifact_locks()
        .lock()
        .expect("artifact lock map poisoned")
        .entry(artifact_id.to_string())
        .or_insert_with(|| Arc::new(Mutex::new(())))
        .clone();
    ArtifactLockHandle {
        artifact_id: artifact_id.to_string(),
        shared: Some(lock),
    }
}

/// A share of one artifact's mutex; dereferences to the mutex itself. Dropping
/// the last share removes the artifact's map entry.
///
/// Every clone of the `Arc` is made, and every share is released, while the map
/// mutex is held. That makes "only the map still holds it" (a strong count of
/// one) an exact test: no other thread can be between taking or giving up a
/// share at that moment.
struct ArtifactLockHandle {
    artifact_id: String,
    shared: Option<Arc<Mutex<()>>>,
}

impl std::ops::Deref for ArtifactLockHandle {
    type Target = Mutex<()>;

    fn deref(&self) -> &Mutex<()> {
        self.shared
            .as_deref()
            .expect("artifact lock is present until drop")
    }
}

impl Drop for ArtifactLockHandle {
    fn drop(&mut self) {
        let mut locks = artifact_locks()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(self.shared.take());
        if locks
            .get(&self.artifact_id)
            .is_some_and(|entry| Arc::strong_count(entry) == 1)
        {
            locks.remove(&self.artifact_id);
        }
    }
}

fn contiguity_check_enabled() -> bool {
    #[cfg(test)]
    if test_hooks::skip_contiguity_check() {
        return false;
    }
    true
}

fn authority_check_enabled() -> bool {
    #[cfg(test)]
    if test_hooks::skip_authority_check() {
        return false;
    }
    true
}

fn adoption_digest_check_enabled() -> bool {
    #[cfg(test)]
    if test_hooks::skip_adoption_digest_check() {
        return false;
    }
    true
}

#[cfg(test)]
mod test_hooks {
    use std::cell::Cell;

    thread_local! {
        static SKIP_CONTIGUITY_CHECK: Cell<bool> = const { Cell::new(false) };
        static SKIP_AUTHORITY_CHECK: Cell<bool> = const { Cell::new(false) };
        static SKIP_ADOPTION_DIGEST_CHECK: Cell<bool> = const { Cell::new(false) };
    }

    pub fn skip_contiguity_check() -> bool {
        SKIP_CONTIGUITY_CHECK.with(Cell::get)
    }

    pub fn set_skip_contiguity_check(value: bool) {
        SKIP_CONTIGUITY_CHECK.with(|cell| cell.set(value));
    }

    pub fn skip_authority_check() -> bool {
        SKIP_AUTHORITY_CHECK.with(Cell::get)
    }

    pub fn set_skip_authority_check(value: bool) {
        SKIP_AUTHORITY_CHECK.with(|cell| cell.set(value));
    }

    pub fn skip_adoption_digest_check() -> bool {
        SKIP_ADOPTION_DIGEST_CHECK.with(Cell::get)
    }

    pub fn set_skip_adoption_digest_check(value: bool) {
        SKIP_ADOPTION_DIGEST_CHECK.with(|cell| cell.set(value));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::dev_descriptor;

    fn rig(label: &str) -> (AlfonsoCoreStore, PathBuf) {
        let nonce = format!("{}-{}", std::process::id(), now_ms());
        let database = prefrontal_test_support::scratch_root()
            .join(format!("artifact-v2-{label}-{nonce}.sqlite"));
        let root =
            prefrontal_test_support::scratch_root().join(format!("artifact-v2-{label}-{nonce}"));
        let store = prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            &format!("artifact-v2-{label}"),
            database.to_string_lossy(),
        ))
        .unwrap();
        (store, root)
    }

    fn caller(agent: &str, project: Option<&str>) -> ArtifactCaller {
        ArtifactCaller {
            agent_id: agent.to_string(),
            project_id: project.map(str::to_string),
        }
    }

    fn assert_agent_file_mime(
        store: &AlfonsoCoreStore,
        root: &Path,
        streamed: bool,
        title: &str,
        declared: &str,
        bytes: &[u8],
        expected: &str,
    ) {
        let owner = caller("mime-owner", None);
        let mut request = json!({ "kind": "file", "title": title, "mime": declared });
        if !streamed {
            request["bytes_b64"] = base64::engine::general_purpose::STANDARD
                .encode(bytes)
                .into();
        }
        let created = dispatch_at(OP_CREATE, request, store, &owner, root, Some(200_000)).unwrap();
        let id = created["artifact_id"].as_str().unwrap();
        if streamed {
            assert_eq!(store.artifact(id).unwrap().unwrap().mime, declared);
            for (index, chunk) in bytes.chunks(ATTACHMENT_CHUNK_BYTES as usize).enumerate() {
                append_bytes(
                    store,
                    root,
                    &owner,
                    id,
                    index as i64 * ATTACHMENT_CHUNK_BYTES,
                    chunk,
                )
                .unwrap();
            }
            for _ in 0..2 {
                let sealed = dispatch_at(
                    OP_SEAL,
                    json!({ "artifact_id": id }),
                    store,
                    &owner,
                    root,
                    None,
                )
                .unwrap();
                assert_eq!(sealed["sealed"], true);
                assert_eq!(
                    store.artifact(id).unwrap().unwrap().mime,
                    expected,
                    "{title}"
                );
            }
        }
        assert_eq!(
            store.artifact(id).unwrap().unwrap().mime,
            expected,
            "{title}"
        );
    }

    #[test]
    fn mime_inline_diff_and_patch_are_stored_as_text_x_diff() {
        let (store, root) = rig("mime-inline-diff");
        for title in ["proposed.diff", "proposed.PATCH"] {
            assert_agent_file_mime(
                &store,
                &root,
                false,
                title,
                "application/octet-stream",
                b"-old\n+new\n",
                "text/x-diff",
            );
        }
    }

    #[test]
    fn mime_streamed_diff_and_patch_are_refined_only_at_seal() {
        let (store, root) = rig("mime-streamed-diff");
        for title in ["proposed.diff", "proposed.PATCH"] {
            assert_agent_file_mime(
                &store,
                &root,
                true,
                title,
                "application/octet-stream",
                b"-old\n+new\n",
                "text/x-diff",
            );
        }
    }

    #[test]
    fn mime_unknown_extensions_sniff_complete_utf8_and_reject_binary() {
        let (store, root) = rig("mime-sniff");
        let mut split_character = vec![b'a'; 64 * 1024 - 1];
        split_character.extend_from_slice("🦀".as_bytes());
        let mut invalid_tail = vec![b'a'; 64 * 1024];
        invalid_tail.push(0xff);
        let mut nul_tail = vec![b'a'; 64 * 1024];
        nul_tail.push(0);
        for streamed in [false, true] {
            for (title, bytes, expected) in [
                ("utf8.unknown", "hello 🦀\n".as_bytes(), "text/plain"),
                ("empty.unknown", b"".as_slice(), "text/plain"),
                ("split.unknown", split_character.as_slice(), "text/plain"),
                (
                    "nul.unknown",
                    b"hello\0world".as_slice(),
                    "application/octet-stream",
                ),
                (
                    "nul-tail.unknown",
                    nul_tail.as_slice(),
                    "application/octet-stream",
                ),
                (
                    "invalid-tail.unknown",
                    invalid_tail.as_slice(),
                    "application/octet-stream",
                ),
                (
                    "truncated.unknown",
                    b"\xf0\x9f".as_slice(),
                    "application/octet-stream",
                ),
            ] {
                assert_agent_file_mime(
                    &store,
                    &root,
                    streamed,
                    title,
                    "application/octet-stream",
                    bytes,
                    expected,
                );
            }
        }
    }

    #[test]
    fn mime_known_text_extensions_precede_content_sniffing() {
        let (store, root) = rig("mime-extensions");
        for streamed in [false, true] {
            for (title, expected) in [
                ("source.RS", "text/plain"),
                ("config.jsonc", "application/json"),
            ] {
                assert_agent_file_mime(
                    &store,
                    &root,
                    streamed,
                    title,
                    "application/octet-stream",
                    b"\0\xff",
                    expected,
                );
            }
        }
    }

    #[test]
    fn mime_explicit_types_and_internal_octet_stream_are_preserved() {
        let (store, root) = rig("mime-preserved");
        for streamed in [false, true] {
            assert_agent_file_mime(
                &store,
                &root,
                streamed,
                "explicit.diff",
                "image/png",
                b"plain text",
                "image/png",
            );
        }
        let internal = store
            .create_artifact(&CreateArtifact {
                owner_agent_id: "internal".to_owned(),
                project_id: None,
                title: "internal.diff".to_owned(),
                mime: "application/octet-stream".to_owned(),
                kind: ArtifactKind::File,
                sealed: true,
                digest: Some(publish_inline(&root, b"plain text").unwrap()),
                byte_count: Some(10),
                url: None,
                staged_from: None,
                source_path: None,
                declared_size: None,
                created_at: 1,
                sealed_at: Some(1),
            })
            .unwrap();
        assert_eq!(internal.mime, "application/octet-stream");
    }

    // Creating a stream is a durable row then a staging file. A process that exits
    // between them leaves a stream `stream_status` advertises at offset zero whose
    // every append refused forever, with no operation able to delete it. The
    // interrupted birth finishes on the first append, but only while
    // nothing has been acknowledged: a stream with recorded chunks whose file went
    // missing is real loss and must keep refusing rather than start over.
    #[test]
    fn an_interrupted_stream_birth_finishes_on_first_append_but_never_relaunders_loss() {
        let (store, root) = rig("r130-interrupted-birth");
        let owner = caller("r130-owner", None);

        // Exactly the durable half of create: the row commits, the process dies
        // before create_staging_file runs.
        let interrupted = create_stream(&store, &root, &owner, Some(3));
        let staging = staging_path(&root, &interrupted);
        std::fs::remove_file(&staging).unwrap();
        assert!(!staging.exists());

        // The stream still advertises itself as ready for offset zero.
        let status = dispatch_at(
            OP_STREAM_STATUS,
            json!({ "artifact_id": interrupted }),
            &store,
            &owner,
            &root,
            None,
        )
        .unwrap();
        assert_eq!(status["next_offset"], 0);

        // So the first append must land rather than refuse forever.
        let landed = append_bytes(&store, &root, &owner, &interrupted, 0, b"abc");
        assert!(
            landed.is_ok(),
            "an interrupted birth must finish on first append: {landed:?}"
        );

        // Acknowledged bytes are a different fact. Losing the file after a chunk
        // is recorded is data loss, and must not be silently restarted. This needs
        // a stream longer than one chunk so the second append reaches the same
        // code: a non-aligned offset refuses earlier, which would pass this
        // assertion for a reason that has nothing to do with the recovery arm.
        let acknowledged = create_stream(&store, &root, &owner, Some(200_000));
        let chunk_bytes = ATTACHMENT_CHUNK_BYTES;
        let first = vec![7u8; chunk_bytes as usize];
        append_bytes(&store, &root, &owner, &acknowledged, 0, &first).unwrap();
        std::fs::remove_file(staging_path(&root, &acknowledged)).unwrap();
        let after_loss = append_bytes(&store, &root, &owner, &acknowledged, chunk_bytes, b"def");
        assert!(
            after_loss.is_err(),
            "a stream with acknowledged chunks must refuse rather than relaunder loss: {after_loss:?}"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    fn create_stream(
        store: &AlfonsoCoreStore,
        root: &Path,
        caller: &ArtifactCaller,
        size: Option<i64>,
    ) -> String {
        dispatch_at(
            OP_CREATE,
            json!({
                "kind": "file",
                "title": "report.bin",
                "mime": "application/octet-stream",
                "size": size,
            }),
            store,
            caller,
            root,
            Some(200_000),
        )
        .unwrap()["artifact_id"]
            .as_str()
            .unwrap()
            .to_string()
    }

    fn append_bytes(
        store: &AlfonsoCoreStore,
        root: &Path,
        caller: &ArtifactCaller,
        artifact_id: &str,
        offset: i64,
        bytes: &[u8],
    ) -> Result<Value, ArtifactOpError> {
        dispatch_at(
            OP_APPEND,
            json!({
                "artifact_id": artifact_id,
                "offset": offset,
                "bytes_b64": base64::engine::general_purpose::STANDARD.encode(bytes),
            }),
            store,
            caller,
            root,
            Some(200_000),
        )
    }

    #[test]
    fn every_refusal_in_the_contract_vectors_is_typed() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/artifacts_v2/contract_vectors.json"
        ))
        .unwrap();
        let (store, root) = rig("arm-matrix");
        let caller = caller("agent-a", Some("project-a"));
        for vector in fixture["create_refusals"].as_array().unwrap() {
            let error = dispatch_at(
                OP_CREATE,
                vector["params"].clone(),
                &store,
                &caller,
                &root,
                Some(100),
            )
            .unwrap_err();
            assert_eq!(error.code, vector["code"].as_str().unwrap());
        }
    }

    #[test]
    fn digest_exists_iff_file_and_sealed_and_links_are_born_sealed() {
        let (store, root) = rig("digest-iff");
        let caller = caller("agent-a", Some("project-a"));
        let stream = create_stream(&store, &root, &caller, None);
        let open = store.artifact(&stream).unwrap().unwrap();
        assert!(!open.sealed);
        assert!(open.digest.is_none());

        let inline = dispatch_at(
            OP_CREATE,
            json!({
                "kind": "file", "title": "x", "mime": "text/plain",
                "bytes_b64": "eA=="
            }),
            &store,
            &caller,
            &root,
            Some(100),
        )
        .unwrap();
        assert_eq!(inline["sealed"], true);
        assert!(inline.get("digest").is_some());

        let link = dispatch_at(
            OP_CREATE,
            json!({
                "kind": "link", "title": "x", "mime": "text/uri-list",
                "url": "https://example.test/x"
            }),
            &store,
            &caller,
            &root,
            Some(100),
        )
        .unwrap();
        assert_eq!(link["sealed"], true);
        assert!(link.get("digest").is_none());
    }

    // A reader decides between artifact.read and opening a URL from the pointer
    // alone, so the pointer must name its kind and carry only that kind's locator.
    #[test]
    fn pointer_digest_names_kind_with_byte_count_on_files_and_url_on_links() {
        let (store, root) = rig("pointer-kind");
        let caller = caller("agent-a", Some("project-a"));
        let file = dispatch_at(
            OP_CREATE,
            json!({
                "kind": "file", "title": "notes.txt", "mime": "text/plain",
                "bytes_b64": "aGVsbG8="
            }),
            &store,
            &caller,
            &root,
            Some(100),
        )
        .unwrap();
        let file = store
            .artifact(file["artifact_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let get = dispatch_at(
            OP_GET,
            json!({"artifact_id": file.artifact_id}),
            &store,
            &caller,
            &root,
            Some(100),
        )
        .unwrap();
        assert!(get.get("sourcePath").is_none(), "{get}");
        assert_eq!(
            pointer_digest(&file),
            json!({
                "artifactId": file.artifact_id,
                "title": "notes.txt",
                "mime": "text/plain",
                "kind": "file",
                "byteCount": 5,
                "sealed": true,
            })
        );

        let link = dispatch_at(
            OP_CREATE,
            json!({
                "kind": "link", "title": "284", "mime": "text/uri-list",
                "url": "https://example.test/pull/284"
            }),
            &store,
            &caller,
            &root,
            Some(100),
        )
        .unwrap();
        let link = store
            .artifact(link["artifact_id"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let pointer = pointer_digest(&link);
        let get = dispatch_at(
            OP_GET,
            json!({"artifact_id": link.artifact_id}),
            &store,
            &caller,
            &root,
            Some(100),
        )
        .unwrap();
        assert!(get.get("sourcePath").is_none(), "{get}");
        assert_eq!(
            pointer,
            json!({
                "artifactId": link.artifact_id,
                "title": "284",
                "mime": "text/uri-list",
                "kind": "link",
                "url": "https://example.test/pull/284",
                "sealed": true,
            })
        );
        // Absent, not null: a link has no bytes to count.
        assert!(pointer.get("byteCount").is_none());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn holes_declared_size_mismatch_and_undeclared_extent_are_pinned() {
        let (store, root) = rig("extent");
        let caller = caller("agent-a", Some("project-a"));
        let hole = create_stream(&store, &root, &caller, None);
        append_bytes(
            &store,
            &root,
            &caller,
            &hole,
            ATTACHMENT_CHUNK_BYTES,
            b"tail",
        )
        .unwrap();
        let incomplete = dispatch_at(
            OP_SEAL,
            json!({ "artifact_id": hole }),
            &store,
            &caller,
            &root,
            Some(200_000),
        )
        .unwrap();
        assert_eq!(incomplete["code"], "artifact_incomplete");
        assert_eq!(incomplete["missing_offsets"], json!([0]));

        let declared = create_stream(&store, &root, &caller, Some(10));
        append_bytes(&store, &root, &caller, &declared, 0, b"short").unwrap();
        let incomplete = dispatch_at(
            OP_SEAL,
            json!({ "artifact_id": declared }),
            &store,
            &caller,
            &root,
            Some(200_000),
        )
        .unwrap();
        assert_eq!(incomplete["code"], "artifact_incomplete");
        assert_eq!(incomplete["next_offset"], 5);

        let undeclared = create_stream(&store, &root, &caller, None);
        append_bytes(&store, &root, &caller, &undeclared, 0, b"final extent").unwrap();
        let sealed = dispatch_at(
            OP_SEAL,
            json!({ "artifact_id": undeclared }),
            &store,
            &caller,
            &root,
            Some(200_000),
        )
        .unwrap();
        assert_eq!(sealed["sealed"], true);
        assert_eq!(sealed["byte_count"], 12);
    }

    #[test]
    fn unsealed_read_is_explicitly_non_cacheable_and_frame_bounded() {
        let (store, root) = rig("read");
        let caller = caller("agent-a", Some("project-a"));
        let id = create_stream(&store, &root, &caller, None);
        let bytes = vec![7_u8; ATTACHMENT_CHUNK_BYTES as usize];
        append_bytes(&store, &root, &caller, &id, 0, &bytes).unwrap();
        let response = dispatch_at(
            OP_READ,
            json!({ "artifact_id": id, "offset": 0, "max_bytes": 100_000 }),
            &store,
            &caller,
            &root,
            Some(200_000),
        )
        .unwrap();
        assert_eq!(response["sealed"], false);
        assert_eq!(response["cacheable"], false);
        assert!(response.get("digest").is_none());
        assert!(serde_json::to_vec(&response).unwrap().len() < ATTACHMENT_CHUNK_BYTES as usize);
    }

    #[test]
    fn project_scope_refuses_foreign_artifact_and_names_both_projects() {
        let (store, root) = rig("foreign");
        let owner = caller("agent-a", Some("project-a"));
        let other = caller("agent-b", Some("project-b"));
        let created = dispatch_at(
            OP_CREATE,
            json!({
                "kind": "link", "title": "x", "mime": "text/uri-list",
                "url": "https://example.test"
            }),
            &store,
            &owner,
            &root,
            Some(100),
        )
        .unwrap();
        let error = dispatch_at(
            OP_GET,
            json!({ "artifact_id": created["artifact_id"] }),
            &store,
            &other,
            &root,
            Some(100),
        )
        .unwrap_err();
        assert_eq!(error.code, "artifact_foreign_project");
        assert!(error.message.contains("project-a"));
        assert!(error.message.contains("project-b"));
    }

    #[test]
    fn mutation_proof_seal_contiguity_check_changes_hole_admission_by_name() {
        let (store, root) = rig("contiguity-mutation");
        let caller = caller("agent-a", Some("project-a"));
        let id = create_stream(&store, &root, &caller, None);
        append_bytes(&store, &root, &caller, &id, ATTACHMENT_CHUNK_BYTES, b"tail").unwrap();
        let normal = dispatch_at(
            OP_SEAL,
            json!({ "artifact_id": id }),
            &store,
            &caller,
            &root,
            Some(200_000),
        )
        .unwrap();
        assert_eq!(normal["code"], "artifact_incomplete");

        test_hooks::set_skip_contiguity_check(true);
        let broken = dispatch_at(
            OP_SEAL,
            json!({ "artifact_id": id }),
            &store,
            &caller,
            &root,
            Some(200_000),
        );
        test_hooks::set_skip_contiguity_check(false);
        assert_eq!(broken.unwrap()["sealed"], true);
    }

    #[test]
    fn mutation_proof_foreign_project_refusal_changes_authorization_by_name() {
        let (store, root) = rig("foreign-mutation");
        let owner = caller("agent-a", Some("project-a"));
        let other = caller("agent-b", Some("project-b"));
        let id = dispatch_at(
            OP_CREATE,
            json!({
                "kind": "link", "title": "x", "mime": "text/uri-list",
                "url": "https://example.test"
            }),
            &store,
            &owner,
            &root,
            Some(100),
        )
        .unwrap()["artifact_id"]
            .as_str()
            .unwrap()
            .to_string();
        let normal = dispatch_at(
            OP_GET,
            json!({ "artifact_id": id }),
            &store,
            &other,
            &root,
            Some(100),
        )
        .unwrap_err();
        assert_eq!(normal.code, "artifact_foreign_project");

        test_hooks::set_skip_authority_check(true);
        let broken = dispatch_at(
            OP_GET,
            json!({ "artifact_id": id }),
            &store,
            &other,
            &root,
            Some(100),
        );
        test_hooks::set_skip_authority_check(false);
        assert_eq!(broken.unwrap()["project_id"], "project-a");
    }

    #[test]
    fn repeated_inline_and_link_creates_return_the_existing_reply_and_one_row() {
        for kind in ["file", "link"] {
            let (store, root) = rig(&format!("retry-create-{kind}"));
            let caller = caller("agent-a", Some("project-a"));
            let params = if kind == "file" {
                json!({"kind": "file", "title": "x", "mime": "text/plain", "bytes_b64": "c2FtZQ=="})
            } else {
                json!({"kind": "link", "title": "x", "mime": "text/uri-list", "url": "https://example.test/issues/1258"})
            };
            let first =
                dispatch_at(OP_CREATE, params.clone(), &store, &caller, &root, None).unwrap();
            assert!(first.get("existing").is_none());
            let mut retry = dispatch_at(OP_CREATE, params, &store, &caller, &root, None).unwrap();
            assert_eq!(
                retry.as_object_mut().unwrap().remove("existing"),
                Some(json!(true))
            );
            assert_eq!(retry, first);
            assert_eq!(
                store
                    .list_artifacts_for_agent("agent-a", None)
                    .unwrap()
                    .len(),
                1
            );
            if kind == "file" {
                let digest = first["digest"].as_str().unwrap();
                assert_eq!(store.artifact_blob(digest).unwrap().unwrap().refcount, 1);
                assert_eq!(std::fs::read(cas_path(&root, digest)).unwrap(), b"same");
            }
        }
    }

    /// A host plugin streams a large file, keeps the id `create` returned, and
    /// attaches that id without reading the seal reply. So a repeated stream of
    /// identical bytes must seal under its own id and stay readable; replacing it
    /// with the earlier artifact broke every such attachment.
    #[test]
    fn repeated_stream_seal_keeps_its_own_id_and_stays_readable() {
        let (store, root) = rig("retry-seal");
        let owner = caller("agent-a", Some("project-a"));
        let first_id = create_stream(&store, &root, &owner, Some(4));
        append_bytes(&store, &root, &owner, &first_id, 0, b"same").unwrap();
        let first = dispatch_at(
            OP_SEAL,
            json!({"artifact_id": first_id}),
            &store,
            &owner,
            &root,
            None,
        )
        .unwrap();
        let retry_id = create_stream(&store, &root, &owner, Some(4));
        assert_ne!(retry_id, first_id);
        append_bytes(&store, &root, &owner, &retry_id, 0, b"same").unwrap();
        let retry = dispatch_at(
            OP_SEAL,
            json!({"artifact_id": retry_id}),
            &store,
            &owner,
            &root,
            None,
        )
        .unwrap();
        assert_eq!(retry["artifact_id"], retry_id);
        assert!(retry.get("existing").is_none());
        assert_eq!(retry["digest"], first["digest"]);
        dispatch_at(
            OP_GET,
            json!({"artifact_id": retry_id}),
            &store,
            &owner,
            &root,
            None,
        )
        .unwrap();
        assert_eq!(
            store
                .list_artifacts_for_agent("agent-a", None)
                .unwrap()
                .len(),
            2
        );
        let digest = first["digest"].as_str().unwrap();
        assert_eq!(
            store.artifact_blob_sha256(digest).unwrap(),
            Some(format!("{:x}", Sha256::digest(b"same")))
        );
        assert_eq!(store.artifact_blob(digest).unwrap().unwrap().refcount, 2);
        assert_eq!(std::fs::read(cas_path(&root, digest)).unwrap(), b"same");
    }

    #[test]
    fn identical_inline_bytes_share_one_cas_blob_and_increment_refcount() {
        let (store, root) = rig("dedup");
        let caller = caller("agent-a", Some("project-a"));
        let params = json!({
            "kind": "file", "title": "x", "mime": "text/plain", "bytes_b64": "c2FtZQ=="
        });
        let first =
            dispatch_at(OP_CREATE, params.clone(), &store, &caller, &root, Some(100)).unwrap();
        let mut distinct = params;
        distinct["title"] = json!("other");
        let second = dispatch_at(OP_CREATE, distinct, &store, &caller, &root, Some(100)).unwrap();
        assert_ne!(first["artifact_id"], second["artifact_id"]);
        let digest = first["digest"].as_str().unwrap();
        assert_eq!(
            store.artifact_blob_sha256(digest).unwrap(),
            Some(format!("{:x}", Sha256::digest(b"same")))
        );
        assert_eq!(store.artifact_blob(digest).unwrap().unwrap().refcount, 2);
        assert_eq!(std::fs::read(cas_path(&root, digest)).unwrap(), b"same");
    }

    #[test]
    fn artifact_id_grammar_refusals_surface_the_typed_code() {
        let (store, root) = rig("id-grammar");
        let caller = caller("agent-a", Some("project-a"));
        for invalid in [
            "art_0123456789abcde",
            "art_0123456789abcdeF",
            "art_0123456789abcdeg",
        ] {
            let error = dispatch_at(
                OP_GET,
                json!({ "artifact_id": invalid }),
                &store,
                &caller,
                &root,
                Some(100),
            )
            .unwrap_err();
            assert_eq!(error.code, "artifact_id_invalid");
        }
    }

    #[test]
    fn artifacts_max_bytes_defaults_to_one_gib_and_honors_stored_config() {
        let (store, _) = rig("config");
        assert_eq!(load_max_bytes(&store).unwrap(), 1024 * 1024 * 1024);
        store
            .save_module_config(
                "artifacts",
                &json!({ "artifacts": { "max_bytes": 1234 } }).to_string(),
                now_ms(),
            )
            .unwrap();
        assert_eq!(load_max_bytes(&store).unwrap(), 1234);
    }

    #[test]
    fn usage_by_agent_is_paged_and_omits_the_final_cursor() {
        let (store, root) = rig("usage-by-agent");
        let caller_a = caller("agent-a", Some("project-a"));
        let caller_b = caller("agent-b", Some("project-a"));
        for (owner, content) in [(&caller_a, "YQ=="), (&caller_b, "YmI=")] {
            dispatch_at(
                OP_CREATE,
                json!({
                    "kind": "file", "title": "x", "mime": "text/plain",
                    "bytes_b64": content
                }),
                &store,
                owner,
                &root,
                Some(100),
            )
            .unwrap();
        }
        let first = dispatch_at(
            OP_USAGE_BY_AGENT,
            json!({ "limit": 1 }),
            &store,
            &caller_a,
            &root,
            Some(100),
        )
        .unwrap();
        assert_eq!(first["items"].as_array().unwrap().len(), 1);
        let cursor = first["next_cursor"].as_str().unwrap();
        let second = dispatch_at(
            OP_USAGE_BY_AGENT,
            json!({ "limit": 1, "cursor": cursor }),
            &store,
            &caller_a,
            &root,
            Some(100),
        )
        .unwrap();
        assert_eq!(second["items"].as_array().unwrap().len(), 1);
        assert!(second.get("next_cursor").is_none());
    }

    fn committed_upload(
        store: &AlfonsoCoreStore,
        spool_root: &Path,
        bytes: &[u8],
        mime: &str,
    ) -> String {
        let sha256 = format!("{:x}", Sha256::digest(bytes));
        let now = now_ms();
        let upload = store
            .create_attachment_upload(&prefrontal_core_store::CreateAttachmentUpload {
                sha256,
                size: bytes.len() as i64,
                mime: mime.to_string(),
                chunk_bytes: ATTACHMENT_CHUNK_BYTES,
                created_at: now,
                expires_at: now + 60_000,
            })
            .unwrap();
        std::fs::create_dir_all(spool_root).unwrap();
        std::fs::write(spool_root.join(&upload.attachment_id), bytes).unwrap();
        store
            .record_attachment_offset(&upload.attachment_id, 0)
            .unwrap();
        store
            .mark_attachment_committed(&upload.attachment_id, now)
            .unwrap();
        upload.attachment_id
    }

    #[test]
    fn committed_staging_converts_to_released_disjoint_artifact_without_copy() {
        let (store, artifact_root) = rig("adoption");
        let spool_root = artifact_root.with_extension("phone-spool");
        let bytes = b"store-real committed phone bytes";
        let attachment_id = committed_upload(&store, &spool_root, bytes, "application/pdf");
        let source_identity =
            crate::disk_truth::file_identity(&spool_root.join(&attachment_id)).unwrap();
        let artifact = adopt_committed_attachment_at(
            &store,
            &caller("agent-a", Some("project-a")),
            &attachment_id,
            "phone-proof.pdf",
            "application/pdf",
            &spool_root,
            &artifact_root,
        )
        .unwrap();

        assert!(artifact.artifact_id.starts_with("art_"));
        assert!(!artifact.artifact_id.contains(&attachment_id));
        assert_eq!(
            artifact.staged_from.as_deref(),
            Some(attachment_id.as_str())
        );
        assert!(store.attachment_upload(&attachment_id).unwrap().is_none());
        assert!(!spool_root.join(&attachment_id).exists());
        let destination = cas_path(&artifact_root, artifact.digest.as_deref().unwrap());
        assert_eq!(std::fs::read(&destination).unwrap(), bytes);
        assert_eq!(
            source_identity,
            crate::disk_truth::file_identity(&destination).unwrap(),
            "CAS adoption must retain the spool file rather than copying bytes"
        );
        assert_eq!(
            pointer_digest(&artifact),
            json!({
                "artifactId": artifact.artifact_id,
                "title": "phone-proof.pdf",
                "mime": "application/pdf",
                "kind": "file",
                "byteCount": bytes.len(),
                "sealed": true,
            })
        );
        assert!(!pointer_digest(&artifact)
            .to_string()
            .contains(&attachment_id));
    }

    #[test]
    fn corrupted_committed_spool_refuses_mint_and_mutation_arm_proves_digest_recheck() {
        let (store, artifact_root) = rig("adoption-corruption");
        let spool_root = artifact_root.with_extension("phone-spool");
        let attachment_id = committed_upload(&store, &spool_root, b"good", "text/plain");
        std::fs::write(spool_root.join(&attachment_id), b"evil").unwrap();

        let error = adopt_committed_attachment_at(
            &store,
            &caller("agent-a", Some("project-a")),
            &attachment_id,
            "corrupted.txt",
            "text/plain",
            &spool_root,
            &artifact_root,
        )
        .unwrap_err();
        assert_eq!(error.code, "attachment_digest_mismatch");
        assert!(error.message.contains(&attachment_id));
        assert!(store
            .artifact_staged_from(&attachment_id)
            .unwrap()
            .is_none());
        assert!(store.attachment_upload(&attachment_id).unwrap().is_some());

        test_hooks::set_skip_adoption_digest_check(true);
        let mutated = adopt_committed_attachment_at(
            &store,
            &caller("agent-a", Some("project-a")),
            &attachment_id,
            "corrupted.txt",
            "text/plain",
            &spool_root,
            &artifact_root,
        );
        test_hooks::set_skip_adoption_digest_check(false);
        assert!(
            mutated.is_ok(),
            "disabling the digest-already-verified recheck must change the named refusal"
        );
    }

    #[test]
    fn aggregate_usage_envelope_has_no_items() {
        let (store, root) = rig("paging");
        let caller = caller("agent-a", Some("project-a"));
        for &byte in b"ab" {
            dispatch_at(
                OP_CREATE,
                json!({
                    "kind": "file", "title": "x", "mime": "text/plain",
                    "bytes_b64": base64::engine::general_purpose::STANDARD.encode([byte])
                }),
                &store,
                &caller,
                &root,
                Some(100),
            )
            .unwrap();
        }
        let usage = dispatch_at(OP_USAGE, json!({}), &store, &caller, &root, Some(100)).unwrap();
        assert_eq!(usage.as_object().unwrap().len(), 3);
        assert!(usage.get("items").is_none());
    }

    fn temp_entries(root: &Path) -> Vec<PathBuf> {
        match std::fs::read_dir(root.join(".tmp")) {
            Ok(entries) => entries.map(|entry| entry.unwrap().path()).collect(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => panic!("cannot list temp directory: {error}"),
        }
    }

    // The staging file is shorter than the extent the seal admitted, so the copy
    // fails partway through, after its temporary file already exists.
    #[test]
    fn a_staging_copy_that_runs_short_leaves_no_temporary_file() {
        let (_store, root) = rig("temp-short-staging");
        let artifact_id = "art_temp_short_staging";
        create_staging_file(&root, artifact_id).unwrap();
        std::fs::write(staging_path(&root, artifact_id), b"abc").unwrap();

        let outcome = publish_staging(&root, artifact_id, 10);

        assert!(
            outcome.is_err(),
            "a short staging file must refuse: {outcome:?}"
        );
        assert!(root.join(".tmp").is_dir(), "the copy must have started");
        assert_eq!(temp_entries(&root), Vec::<PathBuf>::new());
        let _ = std::fs::remove_dir_all(&root);
    }

    // Every byte is written and fsynced, then creating the content-addressed
    // fan-out directory fails because a regular file sits at its path.
    #[test]
    fn a_publication_that_fails_after_fsync_leaves_no_temporary_file() {
        let (_store, root) = rig("temp-blocked-fanout");
        let artifact_id = "art_temp_blocked_fanout";
        create_staging_file(&root, artifact_id).unwrap();
        std::fs::write(staging_path(&root, artifact_id), b"abc").unwrap();
        let digest = blake3::hash(b"abc").to_hex().to_string();
        std::fs::write(root.join(&digest[..2]), b"not a directory").unwrap();

        let outcome = publish_staging(&root, artifact_id, 3);

        assert!(
            outcome.is_err(),
            "a blocked fan-out must refuse: {outcome:?}"
        );
        assert!(root.join(".tmp").is_dir(), "the copy must have started");
        assert_eq!(temp_entries(&root), Vec::<PathBuf>::new());
        assert!(!cas_path(&root, &digest).exists());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_successful_publication_keeps_the_published_file_and_no_temporary() {
        let (_store, root) = rig("temp-published");
        let digest = publish_inline(&root, b"published bytes").unwrap();

        assert_eq!(
            std::fs::read(cas_path(&root, &digest)).unwrap(),
            b"published bytes"
        );
        assert_eq!(temp_entries(&root), Vec::<PathBuf>::new());
        let _ = std::fs::remove_dir_all(&root);
    }

    fn lock_map_has(artifact_id: &str) -> bool {
        artifact_locks().lock().unwrap().contains_key(artifact_id)
    }

    #[test]
    fn the_lock_map_drops_an_artifact_once_its_last_holder_releases_it() {
        let artifact_id = format!("art_lock_prune_{}_{}", std::process::id(), now_ms());

        let first = artifact_lock(&artifact_id);
        let second = artifact_lock(&artifact_id);
        assert!(
            std::ptr::eq::<Mutex<()>>(&*first, &*second),
            "holders of one artifact must share one mutex"
        );
        {
            let _guard = first.lock().unwrap();
            assert!(lock_map_has(&artifact_id));
        }

        drop(first);
        assert!(
            lock_map_has(&artifact_id),
            "a remaining holder keeps the entry"
        );
        drop(second);
        assert!(
            !lock_map_has(&artifact_id),
            "no entry may outlive the last holder"
        );

        // A later caller gets a fresh entry, which is pruned again on release.
        let again = artifact_lock(&artifact_id);
        assert!(lock_map_has(&artifact_id));
        drop(again.lock().unwrap());
        drop(again);
        assert!(!lock_map_has(&artifact_id));
    }
}

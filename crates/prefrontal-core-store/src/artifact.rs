use std::collections::BTreeMap;

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::{AlfonsoCoreStore, CoreStoreError};

// Agents retry shares after uncertain replies; bound reuse so deliberate later shares stay distinct.
const ARTIFACT_RESHARE_WINDOW_MS: i64 = 10 * 60 * 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ArtifactKind {
    File,
    Link,
}

impl ArtifactKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Link => "link",
        }
    }

    fn parse(value: &str) -> Result<Self, CoreStoreError> {
        match value {
            "file" => Ok(Self::File),
            "link" => Ok(Self::Link),
            other => Err(invariant(format!("unknown artifact kind {other:?}"))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactChunk {
    pub offset: i64,
    pub byte_count: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageDimensions {
    pub width: u32,
    pub height: u32,
}

impl ImageDimensions {
    fn from_columns(width: Option<u32>, height: Option<u32>) -> Option<Self> {
        let (width, height) = (width?, height?);
        (width > 0 && height > 0).then_some(Self { width, height })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactRecord {
    pub artifact_id: String,
    pub owner_agent_id: String,
    pub maker_module: Option<String>,
    pub project_id: Option<String>,
    pub title: String,
    pub mime: String,
    pub kind: ArtifactKind,
    pub sealed: bool,
    pub digest: Option<String>,
    pub byte_count: Option<i64>,
    pub image_dimensions: Option<ImageDimensions>,
    pub url: Option<String>,
    /// The absolute path on this machine that core read when attaching the file.
    /// It may have changed or been deleted (including a reclaimed worker checkout).
    /// Readers always use the stored bytes, never re-read this path.
    pub source_path: Option<String>,
    /// The staged upload this artifact was made from. It stays inside the store:
    /// no artifact reply carries it.
    pub staged_from: Option<String>,
    pub declared_size: Option<i64>,
    pub staging_chunks: Vec<ArtifactChunk>,
    pub created_at: i64,
    pub sealed_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct CreateArtifact {
    pub owner_agent_id: String,
    pub project_id: Option<String>,
    pub title: String,
    pub mime: String,
    pub kind: ArtifactKind,
    pub sealed: bool,
    pub digest: Option<String>,
    pub byte_count: Option<i64>,
    pub url: Option<String>,
    pub source_path: Option<String>,
    pub staged_from: Option<String>,
    pub declared_size: Option<i64>,
    pub created_at: i64,
    pub sealed_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct AdoptCommittedAttachment {
    pub attachment_id: String,
    pub expected_sha256: String,
    pub owner_agent_id: String,
    pub project_id: Option<String>,
    pub title: String,
    pub mime: String,
    pub digest: String,
    pub byte_count: i64,
    pub image_dimensions: Option<ImageDimensions>,
    pub created_at: i64,
}

/// One artifact a write will associate with its record: either an artifact
/// that already exists, or a committed upload to mint into a new artifact
/// inside the same database transaction as the association. Minting there
/// means a refused or failed write leaves the upload committed and unadopted,
/// so the caller can retry with the same attachment id.
#[derive(Debug, Clone)]
pub enum ArtifactAssociation {
    Existing(String),
    AdoptCommitted(AdoptCommittedAttachment),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactBlobRecord {
    pub digest: String,
    pub byte_count: i64,
    pub refcount: i64,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub enum ArtifactQueryScope<'a> {
    Project(&'a str),
    Owner(&'a str),
}

fn invariant(message: impl Into<String>) -> CoreStoreError {
    CoreStoreError::new(format!("artifact invariant: {}", message.into()))
}

pub fn valid_artifact_id(value: &str) -> bool {
    value.len() == 20
        && value.starts_with("art_")
        && value[4..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub fn valid_artifact_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn validate_shape(record: &ArtifactRecord) -> Result<(), CoreStoreError> {
    if record.source_path.as_deref().is_some_and(|path| {
        record.kind != ArtifactKind::File || !std::path::Path::new(path).is_absolute()
    }) {
        return Err(invariant(
            "An artifact source path must be an absolute path to a file.",
        ));
    }
    if !valid_artifact_id(&record.artifact_id) {
        return Err(invariant("artifact id has invalid grammar"));
    }
    let digest_expected = record.kind == ArtifactKind::File && record.sealed;
    if record.digest.is_some() != digest_expected {
        return Err(invariant(
            "digest must be present iff kind=file and sealed=true",
        ));
    }
    if record
        .digest
        .as_deref()
        .is_some_and(|value| !valid_artifact_digest(value))
    {
        return Err(invariant("artifact digest has invalid grammar"));
    }
    match record.kind {
        ArtifactKind::File => {
            if record.url.is_some() || record.byte_count.is_none() {
                return Err(invariant("file artifact has invalid URL or byte count"));
            }
            if record.sealed != record.sealed_at.is_some() {
                return Err(invariant("file sealed_at does not match sealed state"));
            }
        }
        ArtifactKind::Link => {
            if !record.sealed
                || record.digest.is_some()
                || record.url.is_none()
                || record.byte_count.is_some()
                || record.sealed_at.is_some()
                || record.declared_size.is_some()
                || !record.staging_chunks.is_empty()
            {
                return Err(invariant("link artifact has invalid byte lifecycle state"));
            }
        }
    }
    if record.sealed && !record.staging_chunks.is_empty() {
        return Err(invariant(
            "sealed artifact retains streaming transport history",
        ));
    }
    Ok(())
}

fn decode_chunks(raw: String) -> rusqlite::Result<Vec<ArtifactChunk>> {
    let mut chunks: Vec<ArtifactChunk> = serde_json::from_str(&raw).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            raw.len(),
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })?;
    chunks.sort_unstable_by_key(|chunk| chunk.offset);
    if chunks
        .iter()
        .any(|chunk| chunk.offset < 0 || chunk.byte_count <= 0)
        || chunks
            .windows(2)
            .any(|pair| pair[0].offset == pair[1].offset)
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(chunks)
}

pub(crate) const ARTIFACT_COLUMNS: &str =
    "artifact_id,owner_agent_id,project_id,title,mime,kind,sealed,digest,byte_count,url,\
      staged_from,declared_size,staging_chunks_json,created_at,sealed_at,source_path,maker_module,\
      image_width,image_height";

pub(crate) fn row_to_artifact(row: &rusqlite::Row<'_>) -> rusqlite::Result<ArtifactRecord> {
    let kind: String = row.get(5)?;
    let record = ArtifactRecord {
        artifact_id: row.get(0)?,
        owner_agent_id: row.get(1)?,
        project_id: row.get(2)?,
        title: row.get(3)?,
        mime: row.get(4)?,
        kind: ArtifactKind::parse(&kind).map_err(|_| rusqlite::Error::InvalidQuery)?,
        sealed: row.get(6)?,
        digest: row.get(7)?,
        byte_count: row.get(8)?,
        url: row.get(9)?,
        staged_from: row.get(10)?,
        declared_size: row.get(11)?,
        staging_chunks: decode_chunks(row.get(12)?)?,
        created_at: row.get(13)?,
        sealed_at: row.get(14)?,
        source_path: row.get(15)?,
        maker_module: row.get(16)?,
        image_dimensions: ImageDimensions::from_columns(row.get(17)?, row.get(18)?),
    };
    validate_shape(&record).map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(record)
}

pub(crate) fn artifact_in_connection(
    connection: &Connection,
    artifact_id: &str,
) -> rusqlite::Result<Option<ArtifactRecord>> {
    connection
        .prepare_cached(&format!(
            "SELECT {ARTIFACT_COLUMNS} FROM artifact WHERE artifact_id=?1"
        ))?
        .query_row(params![artifact_id], row_to_artifact)
        .optional()
}

fn add_blob_reference(
    connection: &Connection,
    digest: &str,
    byte_count: i64,
    created_at: i64,
) -> rusqlite::Result<()> {
    let changed = connection.execute(
        "INSERT INTO artifact_blob(digest,byte_count,refcount,created_at)
         VALUES (?1,?2,1,?3)
         ON CONFLICT(digest) DO UPDATE SET refcount=artifact_blob.refcount+1
         WHERE artifact_blob.byte_count=excluded.byte_count",
        params![digest, byte_count, created_at],
    )?;
    if changed != 1 {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(())
}

fn cache_blob_sha256_in(
    connection: &Connection,
    digest: &str,
    sha256: &str,
) -> rusqlite::Result<()> {
    let changed = connection.execute(
        "UPDATE artifact_blob SET sha256=?2 WHERE digest=?1 AND (sha256 IS NULL OR sha256=?2)",
        params![digest, sha256],
    )?;
    if changed != 1 {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(())
}

fn artifact_staged_from_in_connection(
    connection: &Connection,
    attachment_id: &str,
) -> rusqlite::Result<Option<ArtifactRecord>> {
    connection
        .query_row(
            &format!(
                "SELECT {ARTIFACT_COLUMNS} FROM artifact WHERE staged_from=?1 ORDER BY created_at LIMIT 1"
            ),
            params![attachment_id],
            row_to_artifact,
        )
        .optional()
}

/// Check adoption metadata before any transaction opens, so malformed input is
/// reported as an invariant rather than as an opaque SQL failure.
pub(crate) fn validate_adoption(input: &AdoptCommittedAttachment) -> Result<(), CoreStoreError> {
    if input.attachment_id.trim().is_empty()
        || input.expected_sha256.len() != 64
        || !input
            .expected_sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || input.owner_agent_id.trim().is_empty()
        || input.title.trim().is_empty()
        || input.mime.trim().is_empty()
        || !valid_artifact_digest(&input.digest)
        || input.byte_count < 0
        || input.created_at < 0
    {
        return Err(invariant(
            "committed attachment adoption metadata is invalid",
        ));
    }
    Ok(())
}

/// Mint the artifact for a committed upload and release the upload row, inside
/// a transaction the caller owns and commits. Fails when the upload was already
/// adopted or is no longer committed with the expected digest, size and MIME,
/// so the caller's whole transaction rolls back instead of associating a
/// different artifact than it prepared.
pub(crate) fn adopt_committed_attachment_in_transaction(
    transaction: &Connection,
    input: &AdoptCommittedAttachment,
) -> rusqlite::Result<ArtifactRecord> {
    if artifact_staged_from_in_connection(transaction, &input.attachment_id)?.is_some() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let upload =
        crate::attachments::attachment_upload_in_connection(transaction, &input.attachment_id)?
            .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    if upload.state != "committed"
        || upload.sha256 != input.expected_sha256
        || upload.size != input.byte_count
        || upload.mime != input.mime
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    let random: String =
        transaction.query_row("SELECT lower(hex(randomblob(8)))", [], |row| row.get(0))?;
    let artifact_id = format!("art_{random}");
    add_blob_reference(
        transaction,
        &input.digest,
        input.byte_count,
        input.created_at,
    )?;
    cache_blob_sha256_in(transaction, &input.digest, &input.expected_sha256)?;
    transaction.execute(
        "INSERT INTO artifact(
           artifact_id,owner_agent_id,project_id,title,mime,kind,sealed,digest,
            byte_count,url,staged_from,declared_size,staging_chunks_json,created_at,sealed_at,
            image_width,image_height
         ) VALUES (?1,?2,?3,?4,?5,'file',1,?6,?7,NULL,?8,NULL,'[]',?9,?9,?10,?11)",
        params![
            artifact_id,
            input.owner_agent_id,
            input.project_id,
            input.title,
            input.mime,
            input.digest,
            input.byte_count,
            input.attachment_id,
            input.created_at,
            input.image_dimensions.map(|size| size.width),
            input.image_dimensions.map(|size| size.height),
        ],
    )?;
    let released = transaction.execute(
        "DELETE FROM attachment_upload WHERE attachment_id=?1 AND state='committed'",
        params![input.attachment_id],
    )?;
    if released != 1 {
        return Err(rusqlite::Error::InvalidQuery);
    }
    artifact_in_connection(transaction, &artifact_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)
}

/// Resolve every association to its artifact id, in order, minting committed
/// uploads inside the caller's open transaction.
pub(crate) fn resolve_artifact_associations_in_transaction(
    transaction: &Connection,
    associations: &[ArtifactAssociation],
) -> rusqlite::Result<Vec<String>> {
    associations
        .iter()
        .map(|association| match association {
            ArtifactAssociation::Existing(artifact_id) => Ok(artifact_id.clone()),
            ArtifactAssociation::AdoptCommitted(input) => {
                adopt_committed_attachment_in_transaction(transaction, input)
                    .map(|record| record.artifact_id)
            }
        })
        .collect()
}

/// Validate every adoption an association list carries; see `validate_adoption`.
pub(crate) fn validate_artifact_associations(
    associations: &[ArtifactAssociation],
) -> Result<(), CoreStoreError> {
    associations
        .iter()
        .try_for_each(|association| match association {
            ArtifactAssociation::Existing(_) => Ok(()),
            ArtifactAssociation::AdoptCommitted(input) => validate_adoption(input),
        })
}

fn recent_matching_artifact_in_connection(
    connection: &Connection,
    candidate: &ArtifactRecord,
    at: i64,
) -> rusqlite::Result<Option<ArtifactRecord>> {
    if !candidate.sealed {
        return Ok(None);
    }
    connection
        .query_row(
            &format!(
                "SELECT {ARTIFACT_COLUMNS} FROM artifact
                 WHERE owner_agent_id=?1 AND project_id IS ?2 AND title=?3
                   AND kind=?4 AND sealed=1
                   AND ((kind='file' AND digest=?5) OR (kind='link' AND url=?6))
                   AND created_at BETWEEN ?7 AND ?8 AND source_path IS ?9 AND maker_module IS ?10
                 ORDER BY created_at,artifact_id LIMIT 1"
            ),
            params![
                candidate.owner_agent_id,
                candidate.project_id,
                candidate.title,
                candidate.kind.as_str(),
                candidate.digest,
                candidate.url,
                at.saturating_sub(ARTIFACT_RESHARE_WINDOW_MS),
                at,
                candidate.source_path,
                candidate.maker_module,
            ],
            row_to_artifact,
        )
        .optional()
}

impl AlfonsoCoreStore {
    pub fn check_artifact_move_write(&self, artifact_id: &str) -> Result<(), CoreStoreError> {
        self.with_read(|c| crate::agent_move::artifact_write(c, artifact_id))
    }
    pub fn create_artifact(
        &self,
        input: &CreateArtifact,
    ) -> Result<ArtifactRecord, CoreStoreError> {
        self.create_artifact_inner(input, false, None, None, None)
            .map(|(record, _)| record)
    }

    /// Reuse a recent matching artifact and report whether reuse occurred.
    /// Ordinary `create_artifact` calls always allocate a distinct artifact.
    pub fn create_artifact_deduplicated(
        &self,
        input: &CreateArtifact,
    ) -> Result<(ArtifactRecord, bool), CoreStoreError> {
        self.create_artifact_inner(input, true, None, None, None)
    }

    /// Store a producer's byte checksum atomically with the new sealed blob.
    pub fn create_artifact_with_sha256(
        &self,
        input: &CreateArtifact,
        sha256: &str,
        image_dimensions: Option<ImageDimensions>,
    ) -> Result<ArtifactRecord, CoreStoreError> {
        self.create_artifact_inner(input, false, Some(sha256), None, image_dimensions)
            .map(|(record, _)| record)
    }

    pub fn create_artifact_deduplicated_with_sha256(
        &self,
        input: &CreateArtifact,
        sha256: &str,
        image_dimensions: Option<ImageDimensions>,
    ) -> Result<(ArtifactRecord, bool), CoreStoreError> {
        self.create_artifact_inner(input, true, Some(sha256), None, image_dimensions)
    }

    pub fn create_artifact_deduplicated_with_maker(
        &self,
        input: &CreateArtifact,
        sha256: Option<&str>,
        maker_module: Option<&str>,
        image_dimensions: Option<ImageDimensions>,
    ) -> Result<(ArtifactRecord, bool), CoreStoreError> {
        self.create_artifact_inner(input, true, sha256, maker_module, image_dimensions)
    }

    fn create_artifact_inner(
        &self,
        input: &CreateArtifact,
        deduplicate: bool,
        sha256: Option<&str>,
        maker_module: Option<&str>,
        image_dimensions: Option<ImageDimensions>,
    ) -> Result<(ArtifactRecord, bool), CoreStoreError> {
        if input.owner_agent_id.trim().is_empty()
            || input.title.trim().is_empty()
            || input.mime.trim().is_empty()
            || input.created_at < 0
        {
            return Err(invariant("required creation metadata is invalid"));
        }
        let provisional = ArtifactRecord {
            artifact_id: "art_0000000000000000".to_string(),
            owner_agent_id: input.owner_agent_id.clone(),
            maker_module: maker_module.map(str::to_owned),
            project_id: input.project_id.clone(),
            title: input.title.clone(),
            mime: input.mime.clone(),
            kind: input.kind,
            sealed: input.sealed,
            digest: input.digest.clone(),
            byte_count: input.byte_count,
            image_dimensions,
            url: input.url.clone(),
            source_path: input.source_path.clone(),
            staged_from: input.staged_from.clone(),
            declared_size: input.declared_size,
            staging_chunks: Vec::new(),
            created_at: input.created_at,
            sealed_at: input.sealed_at,
        };
        validate_shape(&provisional)?;

        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction_with_behavior(
                connection,
                if deduplicate {
                    rusqlite::TransactionBehavior::Immediate
                } else {
                    rusqlite::TransactionBehavior::Deferred
                },
            )?;
            crate::agent_move::refuse_released(&transaction, &input.owner_agent_id)?;
            if crate::agent_move::frozen(&transaction, &input.owner_agent_id)? {
                return Err(crate::StoreRefusal::AgentMoveFrozen.error());
            }
            if deduplicate {
                if let Some(existing) = recent_matching_artifact_in_connection(
                    &transaction,
                    &provisional,
                    input.created_at,
                )? {
                    if let (Some(digest), Some(sha256)) = (existing.digest.as_deref(), sha256) {
                        cache_blob_sha256_in(&transaction, digest, sha256)?;
                    }
                    transaction.commit_input()?;
                    return Ok((existing, true));
                }
            }
            let random: String =
                transaction.query_row("SELECT lower(hex(randomblob(8)))", [], |row| row.get(0))?;
            let artifact_id = format!("art_{random}");
            if let (Some(digest), Some(byte_count)) = (input.digest.as_deref(), input.byte_count) {
                add_blob_reference(&transaction, digest, byte_count, input.created_at)?;
                if let Some(sha256) = sha256 {
                    cache_blob_sha256_in(&transaction, digest, sha256)?;
                }
            }
            transaction.execute(
                "INSERT INTO artifact(
                   artifact_id,owner_agent_id,project_id,title,mime,kind,sealed,digest,
                    byte_count,url,staged_from,declared_size,staging_chunks_json,created_at,sealed_at,
                    source_path,maker_module,image_width,image_height
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'[]',?13,?14,?15,?16,?17,?18)",
                params![
                    artifact_id,
                    input.owner_agent_id,
                    input.project_id,
                    input.title,
                    input.mime,
                    input.kind.as_str(),
                    input.sealed,
                    input.digest,
                    input.byte_count,
                    input.url,
                    input.staged_from,
                    input.declared_size,
                    input.created_at,
                    input.sealed_at,
                    input.source_path,
                    maker_module,
                    image_dimensions.map(|size| size.width),
                    image_dimensions.map(|size| size.height),
                ],
            )?;
            let record = artifact_in_connection(&transaction, &artifact_id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            transaction.commit_input()?;
            Ok((record, false))
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn artifact(&self, artifact_id: &str) -> Result<Option<ArtifactRecord>, CoreStoreError> {
        self.with_read(|connection| artifact_in_connection(connection, artifact_id))
            .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn artifact_staged_from(
        &self,
        attachment_id: &str,
    ) -> Result<Option<ArtifactRecord>, CoreStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    &format!(
                        "SELECT {ARTIFACT_COLUMNS} FROM artifact WHERE staged_from=?1 ORDER BY created_at LIMIT 1"
                    ),
                    params![attachment_id],
                    row_to_artifact,
                )
                .optional()
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Mint a sealed file artifact and release its committed upload row in one database transaction.
    pub fn adopt_committed_attachment(
        &self,
        input: &AdoptCommittedAttachment,
    ) -> Result<ArtifactRecord, CoreStoreError> {
        validate_adoption(input)?;
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            if let Some(existing) =
                artifact_staged_from_in_connection(&transaction, &input.attachment_id)?
            {
                transaction.commit_input()?;
                return Ok(existing);
            }
            crate::agent_move::refuse_released(&transaction, &input.owner_agent_id)?;
            if crate::agent_move::frozen(&transaction, &input.owner_agent_id)? {
                return Err(crate::StoreRefusal::AgentMoveFrozen.error());
            }
            let record = adopt_committed_attachment_in_transaction(&transaction, input)?;
            transaction.commit_input()?;
            Ok(record)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Record one flushed staging write. A JSON chunk ledger is intentionally kept
    /// on the artifact row rather than in a second landed-offset table: the shared
    /// store serializes each update, while one row makes artifact id the only resume
    /// identity and lets seal inspect one atomic lifecycle snapshot.
    pub fn record_artifact_chunk(
        &self,
        artifact_id: &str,
        offset: i64,
        byte_count: i64,
    ) -> Result<ArtifactRecord, CoreStoreError> {
        if offset < 0 || byte_count <= 0 {
            return Err(invariant("staging chunk extent is invalid"));
        }
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            crate::agent_move::artifact_write(&transaction, artifact_id)?;
            let mut record = artifact_in_connection(&transaction, artifact_id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            if record.kind != ArtifactKind::File || record.sealed {
                return Err(rusqlite::Error::InvalidQuery);
            }
            match record
                .staging_chunks
                .binary_search_by_key(&offset, |chunk| chunk.offset)
            {
                Ok(index) if record.staging_chunks[index].byte_count == byte_count => {}
                Ok(_) => return Err(rusqlite::Error::InvalidQuery),
                Err(index) => record
                    .staging_chunks
                    .insert(index, ArtifactChunk { offset, byte_count }),
            }
            // `byte_count` is the readable contiguous prefix, not sparse-file
            // extent. Out-of-order chunks still count toward staging usage below,
            // but reads never mistake filesystem-created holes for landed bytes.
            let mut contiguous = 0_i64;
            for chunk in &record.staging_chunks {
                if chunk.offset != contiguous {
                    break;
                }
                contiguous = contiguous
                    .checked_add(chunk.byte_count)
                    .ok_or(rusqlite::Error::InvalidQuery)?;
            }
            let encoded = serde_json::to_string(&record.staging_chunks)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            transaction.execute(
                "UPDATE artifact SET staging_chunks_json=?2,byte_count=?3
                 WHERE artifact_id=?1 AND kind='file' AND sealed=0",
                params![artifact_id, encoded, contiguous],
            )?;
            let updated = artifact_in_connection(&transaction, artifact_id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            transaction.commit_input()?;
            Ok(updated)
        })
    }

    pub fn seal_artifact(
        &self,
        artifact_id: &str,
        digest: &str,
        byte_count: i64,
        sealed_at: i64,
    ) -> Result<ArtifactRecord, CoreStoreError> {
        self.seal_artifact_inner(artifact_id, digest, byte_count, sealed_at, None, None, None)
    }

    pub fn seal_artifact_with_mime_and_sha256(
        &self,
        artifact_id: &str,
        digest: &str,
        byte_count: i64,
        sealed_at: i64,
        mime: &str,
        sha256: &str,
        image_dimensions: Option<ImageDimensions>,
    ) -> Result<ArtifactRecord, CoreStoreError> {
        self.seal_artifact_inner(
            artifact_id,
            digest,
            byte_count,
            sealed_at,
            Some(mime),
            Some(sha256),
            image_dimensions,
        )
    }

    pub fn artifact_blob_sha256(&self, digest: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT sha256 FROM artifact_blob WHERE digest=?1",
                [digest],
                |row| row.get(0),
            )
            .optional()
            .map(Option::flatten)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// A reader may fill a legacy blob's missing checksum after hashing outside
    /// the write lock. A known checksum is immutable and must agree.
    pub fn cache_artifact_blob_sha256(
        &self,
        digest: &str,
        sha256: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| cache_blob_sha256_in(c, digest, sha256))
            .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Sealing always keeps the stream's own artifact id. A caller learns that id
    /// when it creates the stream and may never read the seal reply, so the seal
    /// must not swap it for an earlier matching artifact.
    fn seal_artifact_inner(
        &self,
        artifact_id: &str,
        digest: &str,
        byte_count: i64,
        sealed_at: i64,
        mime: Option<&str>,
        sha256: Option<&str>,
        image_dimensions: Option<ImageDimensions>,
    ) -> Result<ArtifactRecord, CoreStoreError> {
        if !valid_artifact_digest(digest) || byte_count < 0 || sealed_at < 0 {
            return Err(invariant("seal metadata is invalid"));
        }
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction_with_behavior(
                connection,
                rusqlite::TransactionBehavior::Deferred,
            )?;
            let current = artifact_in_connection(&transaction, artifact_id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            crate::agent_move::artifact_write(&transaction, artifact_id)?;
            if current.kind != ArtifactKind::File {
                return Err(rusqlite::Error::InvalidQuery);
            }
            if current.sealed {
                if current.digest.as_deref() != Some(digest)
                    || current.byte_count != Some(byte_count)
                {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                if let Some(sha256) = sha256 {
                    cache_blob_sha256_in(&transaction, digest, sha256)?;
                }
                transaction.commit_input()?;
                return Ok(current);
            }
            add_blob_reference(&transaction, digest, byte_count, sealed_at)?;
            if let Some(sha256) = sha256 {
                cache_blob_sha256_in(&transaction, digest, sha256)?;
            }
            let changed = transaction.execute(
                "UPDATE artifact
                 SET sealed=1,digest=?2,byte_count=?3,sealed_at=?4,
                      declared_size=NULL,staging_chunks_json='[]',
                       mime=CASE WHEN mime='application/octet-stream' THEN COALESCE(?5,mime) ELSE mime END,
                       image_width=?6,image_height=?7
                 WHERE artifact_id=?1 AND kind='file' AND sealed=0",
                 params![artifact_id, digest, byte_count, sealed_at, mime,
                     image_dimensions.map(|size| size.width), image_dimensions.map(|size| size.height)],
            )?;
            if changed != 1 {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let updated = artifact_in_connection(&transaction, artifact_id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            transaction.commit_input()?;
            Ok(updated)
        })
    }

    pub fn delete_unsealed_artifact(&self, artifact_id: &str) -> Result<bool, CoreStoreError> {
        self.with_board_input(|connection| {
            crate::agent_move::artifact_write(connection, artifact_id)?;
            connection.execute(
                "DELETE FROM artifact WHERE artifact_id=?1 AND kind='file' AND sealed=0",
                params![artifact_id],
            )
        })
        .map(|changed| changed == 1)
    }

    /// Delete an artifact that core just created for an attachment and then
    /// could not attach, unless an ask or a review round already uses it.
    /// Blob references are released by the artifact delete trigger.
    pub fn release_unattached_artifact(&self, artifact_id: &str) -> Result<bool, CoreStoreError> {
        self.with_board_input(|connection| {
            crate::agent_move::artifact_write(connection, artifact_id)?;
            connection.execute(
                "DELETE FROM artifact WHERE artifact_id=?1
                 AND NOT EXISTS (SELECT 1 FROM ask_artifact WHERE artifact_id=?1)
                 AND NOT EXISTS (SELECT 1 FROM review_round WHERE snapshot_artifact_id=?1)",
                params![artifact_id],
            )
        })
        .map(|changed| changed == 1)
    }

    pub fn list_artifacts(
        &self,
        scope: ArtifactQueryScope<'_>,
        agent_id: Option<&str>,
    ) -> Result<Vec<ArtifactRecord>, CoreStoreError> {
        self.with_conn(|connection| {
            let (sql, scope_value) = match (&scope, agent_id) {
                (ArtifactQueryScope::Project(project_id), None) => (
                    format!(
                        "SELECT {ARTIFACT_COLUMNS} FROM artifact
                         WHERE project_id=?1 ORDER BY created_at DESC,artifact_id DESC"
                    ),
                    (*project_id).to_string(),
                ),
                (ArtifactQueryScope::Project(project_id), Some(_)) => (
                    format!(
                        "SELECT {ARTIFACT_COLUMNS} FROM artifact
                         WHERE project_id=?1 AND owner_agent_id=?2
                         ORDER BY created_at DESC,artifact_id DESC"
                    ),
                    (*project_id).to_string(),
                ),
                (ArtifactQueryScope::Owner(owner), _) => (
                    format!(
                        "SELECT {ARTIFACT_COLUMNS} FROM artifact
                         WHERE project_id IS NULL AND owner_agent_id=?1
                         ORDER BY created_at DESC,artifact_id DESC"
                    ),
                    (*owner).to_string(),
                ),
            };
            let mut statement = connection.prepare(&sql)?;
            let rows = if matches!(scope, ArtifactQueryScope::Project(_)) && agent_id.is_some() {
                statement
                    .query_map(params![scope_value, agent_id], row_to_artifact)?
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                statement
                    .query_map(params![scope_value], row_to_artifact)?
                    .collect::<Result<Vec<_>, _>>()?
            };
            Ok(rows)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// An operator's agent inventory, including project-owned artifacts.
    /// Agent callers must continue to use `list_artifacts`' project/owner scope.
    pub fn list_artifacts_for_agent(
        &self,
        agent_id: &str,
        project_id: Option<&str>,
    ) -> Result<Vec<ArtifactRecord>, CoreStoreError> {
        if let Some(project) = project_id {
            return self.list_artifacts(ArtifactQueryScope::Project(project), Some(agent_id));
        }
        self.with_conn(|connection| {
            connection
                .prepare(&format!(
                    "SELECT {ARTIFACT_COLUMNS} FROM artifact WHERE owner_agent_id=?1
                 ORDER BY created_at DESC,artifact_id DESC"
                ))?
                .query_map([agent_id], row_to_artifact)?
                .collect::<Result<Vec<_>, _>>()
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn artifact_blob(
        &self,
        digest: &str,
    ) -> Result<Option<ArtifactBlobRecord>, CoreStoreError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    "SELECT digest,byte_count,refcount,created_at
                     FROM artifact_blob WHERE digest=?1",
                    params![digest],
                    |row| {
                        Ok(ArtifactBlobRecord {
                            digest: row.get(0)?,
                            byte_count: row.get(1)?,
                            refcount: row.get(2)?,
                            created_at: row.get(3)?,
                        })
                    },
                )
                .optional()
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Candidates whose last artifact reference was deleted by a committed
    /// transaction. Callers serialize publication and unlinking around this read.
    pub fn artifact_blob_garbage(&self) -> Result<Vec<String>, CoreStoreError> {
        if !self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM artifact_blob_garbage)",
                [],
                |r| r.get::<_, bool>(0),
            )
        })? {
            return Ok(Vec::new());
        }
        self.with_conn(|c| {
            // A publisher may have reused the bytes before collection acquired
            // its filesystem lock. That reference cancels the old deletion.
            c.execute(
                "DELETE FROM artifact_blob_garbage WHERE EXISTS (
                SELECT 1 FROM artifact_blob b WHERE b.digest=artifact_blob_garbage.digest)",
                [],
            )?;
            c.prepare("SELECT g.digest FROM artifact_blob_garbage g WHERE NOT EXISTS
                (SELECT 1 FROM agent_move_incoming_blob s WHERE s.digest=g.digest) ORDER BY g.digest")?
                .query_map([], |r| r.get(0))?
                .collect()
        })
    }

    /// Check the last committed references again with the writer held while
    /// the queued file is removed. The caller holds the artifact-blob file lock.
    pub fn unlink_artifact_blob_garbage(
        &self,
        digest: &str,
        unlink: impl FnOnce() -> std::io::Result<()>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx =
                rusqlite::Transaction::new_unchecked(c, rusqlite::TransactionBehavior::Immediate)?;
            let removable = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM artifact_blob_garbage WHERE digest=?1)
                AND NOT EXISTS(SELECT 1 FROM artifact_blob WHERE digest=?1)
                AND NOT EXISTS(SELECT 1 FROM agent_move_incoming_blob WHERE digest=?1)",
                [digest],
                |row| row.get::<_, bool>(0),
            )?;
            if removable {
                unlink().map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))?;
                tx.execute(
                    "DELETE FROM artifact_blob_garbage WHERE digest=?1",
                    [digest],
                )?;
            }
            tx.commit()
        })
    }

    pub fn artifact_usage_rows(
        &self,
        scope: ArtifactQueryScope<'_>,
        agent_id: Option<&str>,
    ) -> Result<(i64, i64, i64), CoreStoreError> {
        let rows = self.list_artifacts(scope, agent_id)?;
        let mut sealed = BTreeMap::<String, i64>::new();
        let mut staging_bytes = 0_i64;
        for row in rows {
            if let (Some(digest), Some(byte_count)) = (row.digest, row.byte_count) {
                sealed.entry(digest).or_insert(byte_count);
            } else if row.kind == ArtifactKind::File && !row.sealed {
                let landed: i64 = row
                    .staging_chunks
                    .iter()
                    .map(|chunk| chunk.byte_count)
                    .sum();
                staging_bytes = staging_bytes.saturating_add(landed);
            }
        }
        Ok((
            sealed.values().copied().sum(),
            sealed.len() as i64,
            staging_bytes,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dev_descriptor;

    fn store(label: &str) -> AlfonsoCoreStore {
        let database_file = crate::scratch_root().join(format!(
            "prefrontal-artifact-store-{label}-{}-{}.sqlite",
            std::process::id(),
            crate::now_ms()
        ));
        crate::open_migrated_for_tests(&dev_descriptor(
            &format!("prefrontal-core-artifact-{label}"),
            database_file.to_string_lossy(),
        ))
        .unwrap()
    }

    fn sealed_input(owner: &str, digest: &str) -> CreateArtifact {
        CreateArtifact {
            owner_agent_id: owner.to_string(),
            project_id: Some("project-a".to_string()),
            title: "evidence.bin".to_string(),
            mime: "application/octet-stream".to_string(),
            kind: ArtifactKind::File,
            sealed: true,
            digest: Some(digest.to_string()),
            byte_count: Some(4),
            url: None,
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 10,
            sealed_at: Some(10),
        }
    }

    fn artifact_count(store: &AlfonsoCoreStore) -> i64 {
        store
            .with_conn(|connection| {
                connection.query_row("SELECT count(*) FROM artifact", [], |row| row.get(0))
            })
            .unwrap()
    }

    fn link_input(owner: &str, url: &str) -> CreateArtifact {
        CreateArtifact {
            kind: ArtifactKind::Link,
            mime: "text/uri-list".to_string(),
            digest: None,
            byte_count: None,
            url: Some(url.to_string()),
            sealed_at: None,
            ..sealed_input(owner, &"a".repeat(64))
        }
    }

    #[test]
    fn empty_artifact_blob_garbage_skips_writer() {
        let store = store("empty-blob-garbage");
        let before = store.writer_access_call_count();
        assert!(store.artifact_blob_garbage().unwrap().is_empty());
        assert_eq!(store.writer_access_call_count(), before);
    }

    #[test]
    fn artifact_blob_garbage_preserves_reused_and_staged_blobs() {
        let store = store("blob-garbage");
        let [reused, incoming, orphan, republished] = ["a", "b", "c", "d"].map(|s| s.repeat(64));
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO artifact_blob_garbage(digest) VALUES (?1), (?2), (?3), (?4)",
                    [&reused, &incoming, &orphan, &republished],
                )?;
                c.execute_batch(
                    "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
                     VALUES ('cut','agent-a','{}','none',1);
                     INSERT INTO agent_move_incoming(cut_id,agent_id,phase,plan_json,plan_identity,project_root,staged_name)
                     VALUES ('cut','agent-a','staged','{}','plan','/project','stage');",
                )?;
                c.execute(
                    "INSERT INTO agent_move_incoming_blob(cut_id,digest) VALUES ('cut',?1)",
                    [&incoming],
                )?;
                Ok(())
            })
            .unwrap();
        store
            .create_artifact(&sealed_input("agent-a", &reused))
            .unwrap();

        assert_eq!(
            store.artifact_blob_garbage().unwrap(),
            [orphan.as_str(), republished.as_str()]
        );

        // A new reference committed after selection must still prevent unlinking.
        store
            .create_artifact(&sealed_input("agent-a", &republished))
            .unwrap();
        store
            .unlink_artifact_blob_garbage(&republished, || panic!("unlink of a referenced blob"))
            .unwrap();
        let mut unlinked = false;
        store
            .unlink_artifact_blob_garbage(&orphan, || {
                unlinked = true;
                Ok(())
            })
            .unwrap();
        assert!(unlinked);
        let queued = store
            .with_read(|c| {
                c.prepare("SELECT digest FROM artifact_blob_garbage ORDER BY digest")?
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert_eq!(queued, [incoming.as_str(), republished.as_str()]);
    }

    #[test]
    #[ignore = "requires an explicit disposable live-store clone"]
    fn source_path_live_copy_migration_rehearsal() {
        let path = std::env::var("ARTIFACT_MIGRATION_REHEARSAL_DB").unwrap();
        let before = Connection::open(&path).unwrap();
        let snapshot = |connection: &Connection| -> (i64, i64, i64) {
            connection.query_row("SELECT (SELECT count(*) FROM artifact), (SELECT count(*) FROM artifact_blob), (SELECT COALESCE(sum(refcount),0) FROM artifact_blob)", [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap()
        };
        let expected = snapshot(&before);
        assert!(before.prepare("SELECT source_path FROM artifact").is_err());
        drop(before);
        let started = std::time::Instant::now();
        let store = crate::open_production_copy(&path, crate::open_migrated_for_tests).unwrap();
        let elapsed = started.elapsed();
        store
            .with_conn(|connection| {
                assert_eq!(snapshot(connection), expected);
                let known: i64 = connection.query_row(
                    "SELECT count(*) FROM artifact WHERE source_path IS NOT NULL",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(known, 0);
                let check: String =
                    connection.query_row("PRAGMA quick_check", [], |row| row.get(0))?;
                assert_eq!(check, "ok");
                Ok(())
            })
            .unwrap();
        println!("full store open (including migrations): {elapsed:?}; rows/blobs/refs={expected:?}; old paths NULL; quick_check ok");
    }

    #[test]
    fn source_path_survives_reload_seal_and_dedup_without_crossing_sources() {
        let store = store("source-path");
        let digest = "a".repeat(64);
        let mut input = sealed_input("agent-a", &digest);
        let bytes_only = store.create_artifact_deduplicated(&input).unwrap().0;
        input.source_path = Some(
            crate::scratch_root()
                .join("project")
                .join("evidence.bin")
                .to_string_lossy()
                .into_owned(),
        );
        let (file, reused) = store.create_artifact_deduplicated(&input).unwrap();
        assert!(!reused);
        assert_ne!(file.artifact_id, bytes_only.artifact_id);
        assert_eq!(
            store
                .artifact(&file.artifact_id)
                .unwrap()
                .unwrap()
                .source_path,
            input.source_path
        );
        assert_eq!(
            store.create_artifact_deduplicated(&input).unwrap(),
            (file.clone(), true)
        );
        input.source_path = Some(
            crate::scratch_root()
                .join("worker")
                .join("evidence.bin")
                .to_string_lossy()
                .into_owned(),
        );
        assert!(!store.create_artifact_deduplicated(&input).unwrap().1);
        input.sealed = false;
        input.digest = None;
        input.sealed_at = None;
        let stream = store.create_artifact(&input).unwrap();
        assert_eq!(
            store
                .seal_artifact(&stream.artifact_id, &digest, 4, 10)
                .unwrap()
                .source_path,
            input.source_path
        );
        input.source_path = Some(String::new());
        assert!(store.create_artifact(&input).is_err());
        input.source_path = Some("relative.txt".into());
        assert!(store.create_artifact(&input).is_err());
    }

    #[test]
    fn plain_create_preserves_distinct_artifact_lifecycles() {
        for input in [
            sealed_input("agent-a", &"a".repeat(64)),
            link_input("agent-a", "https://example.test/review"),
        ] {
            let store = store(&format!("plain-create-{}", input.kind.as_str()));
            let first = store.create_artifact(&input).unwrap();
            let second = store.create_artifact(&input).unwrap();
            assert_ne!(first.artifact_id, second.artifact_id);
            assert_eq!(artifact_count(&store), 2);
            if let Some(digest) = &input.digest {
                assert_eq!(store.artifact_blob(digest).unwrap().unwrap().refcount, 2);
            }
        }
    }

    #[test]
    fn plain_seal_preserves_distinct_artifact_lifecycles() {
        let store = store("plain-seal");
        let digest = "a".repeat(64);
        let mut input = sealed_input("agent-a", &digest);
        input.sealed = false;
        input.digest = None;
        input.sealed_at = None;
        let first = store.create_artifact(&input).unwrap();
        let second = store.create_artifact(&input).unwrap();
        let first_sealed = store
            .seal_artifact(&first.artifact_id, &digest, 4, 10)
            .unwrap();
        let second_sealed = store
            .seal_artifact(&second.artifact_id, &digest, 4, 10)
            .unwrap();
        assert_eq!(first_sealed.artifact_id, first.artifact_id);
        assert_eq!(second_sealed.artifact_id, second.artifact_id);
        assert_eq!(artifact_count(&store), 2);
        assert_eq!(store.artifact_blob(&digest).unwrap().unwrap().refcount, 2);
    }

    #[test]
    fn same_owner_title_digest_within_window_returns_first_artifact() {
        let store = store("retry-file");
        let digest = "a".repeat(64);
        let mut input = sealed_input("agent-a", &digest);
        let (first, existing) = store.create_artifact_deduplicated(&input).unwrap();
        assert!(!existing);
        input.created_at += 9_400;
        input.sealed_at = Some(input.created_at);
        let (retry, existing) = store.create_artifact_deduplicated(&input).unwrap();
        assert!(existing);
        assert_eq!(retry, first);
        assert_eq!(artifact_count(&store), 1);
        assert_eq!(store.artifact_blob(&digest).unwrap().unwrap().refcount, 1);
    }

    #[test]
    fn same_owner_title_url_within_window_returns_first_artifact() {
        let store = store("retry-link");
        let mut input = link_input("agent-a", "https://example.test/issues/1258");
        let first = store.create_artifact(&input).unwrap();
        input.created_at += 7_000;
        let (retry, existing) = store.create_artifact_deduplicated(&input).unwrap();
        assert!(existing);
        assert_eq!(retry, first);
        assert_eq!(artifact_count(&store), 1);
    }

    #[test]
    fn different_share_identity_creates_new_artifacts() {
        for variant in ["owner", "title", "digest", "project", "null-project"] {
            let store = store(&format!("retry-different-{variant}"));
            let mut input = sealed_input("agent-a", &"a".repeat(64));
            let first = store.create_artifact(&input).unwrap();
            match variant {
                "owner" => input.owner_agent_id = "agent-b".to_string(),
                "title" => input.title = "other.bin".to_string(),
                "digest" => input.digest = Some("b".repeat(64)),
                "project" => input.project_id = Some("project-b".to_string()),
                "null-project" => input.project_id = None,
                _ => unreachable!(),
            }
            let (second, existing) = store.create_artifact_deduplicated(&input).unwrap();
            assert!(!existing, "{variant}");
            assert_ne!(first.artifact_id, second.artifact_id, "{variant}");
            assert_eq!(artifact_count(&store), 2, "{variant}");
        }
    }

    #[test]
    fn changed_url_or_deleted_link_is_not_reused() {
        let store = store("retry-link-live");
        let mut input = link_input("agent-a", "https://example.test/first");
        input.project_id = None;
        let first = store.create_artifact(&input).unwrap();
        assert_eq!(store.create_artifact_deduplicated(&input).unwrap().0, first);
        input.url = Some("https://example.test/second".to_string());
        let second = store.create_artifact_deduplicated(&input).unwrap().0;
        assert_ne!(first.artifact_id, second.artifact_id);
        store
            .with_conn(|connection| {
                connection.execute(
                    "DELETE FROM artifact WHERE artifact_id=?1",
                    params![second.artifact_id],
                )
            })
            .unwrap();
        let third = store.create_artifact_deduplicated(&input).unwrap().0;
        assert_ne!(second.artifact_id, third.artifact_id);
        assert_eq!(artifact_count(&store), 2);
    }

    #[test]
    fn retry_window_is_anchored_to_original_creation_not_last_retry() {
        let store = store("retry-window");
        let mut input = sealed_input("agent-a", &"a".repeat(64));
        let first = store.create_artifact(&input).unwrap();
        input.created_at += 600_000;
        input.sealed_at = Some(input.created_at);
        assert_eq!(store.create_artifact_deduplicated(&input).unwrap().0, first);
        input.created_at += 1;
        input.sealed_at = Some(input.created_at);
        let (later, existing) = store.create_artifact_deduplicated(&input).unwrap();
        assert!(!existing);
        assert_ne!(later.artifact_id, first.artifact_id);
        assert_eq!(artifact_count(&store), 2);
    }

    #[test]
    fn sealing_a_retried_stream_keeps_its_own_id() {
        let store = store("retry-seal");
        let digest = "a".repeat(64);
        let mut input = sealed_input("agent-a", &digest);
        let first = store.create_artifact(&input).unwrap();
        input.sealed = false;
        input.digest = None;
        input.sealed_at = None;
        input.created_at += 7_000;
        let stream = store.create_artifact(&input).unwrap();
        let sealed = store
            .seal_artifact(&stream.artifact_id, &digest, 4, input.created_at)
            .unwrap();
        assert_eq!(sealed.artifact_id, stream.artifact_id);
        assert_ne!(sealed.artifact_id, first.artifact_id);
        assert_eq!(artifact_count(&store), 2);
        assert_eq!(store.artifact_blob(&digest).unwrap().unwrap().refcount, 2);
    }

    #[test]
    fn artifact_id_grammar_refuses_wrong_length_uppercase_and_non_hex() {
        assert!(valid_artifact_id("art_0123456789abcdef"));
        for invalid in [
            "art_0123456789abcde",
            "art_0123456789abcdef0",
            "art_0123456789abcdeF",
            "art_0123456789abcdeg",
            "att_0123456789abcdef",
        ] {
            assert!(!valid_artifact_id(invalid), "accepted {invalid}");
        }
    }

    #[test]
    fn identical_bytes_keep_two_artifacts_and_one_refcounted_blob() {
        let store = store("dedup");
        let digest = "a".repeat(64);
        let first = store
            .create_artifact(&sealed_input("agent-a", &digest))
            .unwrap();
        let second = store
            .create_artifact(&sealed_input("agent-b", &digest))
            .unwrap();
        assert_ne!(first.artifact_id, second.artifact_id);
        assert_eq!(store.artifact_blob(&digest).unwrap().unwrap().refcount, 2);
        assert_eq!(
            store
                .artifact_usage_rows(ArtifactQueryScope::Project("project-a"), None)
                .unwrap(),
            (4, 1, 0)
        );
    }

    #[test]
    fn mutation_proof_digest_invariant_rejects_every_non_file_or_unsealed_digest() {
        let store = store("digest-invariant");
        let digest = "b".repeat(64);
        store
            .with_conn(|connection| {
                connection.execute(
                    "INSERT INTO artifact_blob(digest,byte_count,refcount,created_at)
                     VALUES (?1,1,1,1)",
                    params![digest],
                )?;
                for (id, kind, sealed, url) in [
                    ("art_0000000000000001", "file", 0, None),
                    (
                        "art_0000000000000002",
                        "link",
                        1,
                        Some("https://example.test"),
                    ),
                ] {
                    let result = connection.execute(
                        "INSERT INTO artifact(
                           artifact_id,owner_agent_id,title,mime,kind,sealed,digest,
                           byte_count,url,staging_chunks_json,created_at,sealed_at
                         ) VALUES (?1,'agent-a','x','x',?2,?3,?4,?5,?6,'[]',1,?7)",
                        params![
                            id,
                            kind,
                            sealed,
                            digest,
                            if kind == "file" { Some(1_i64) } else { None },
                            url,
                            if kind == "file" && sealed == 1 {
                                Some(1_i64)
                            } else {
                                None
                            },
                        ],
                    );
                    assert!(result.is_err(), "invalid digest state inserted for {kind}");
                }
                Ok(())
            })
            .unwrap();
    }
}

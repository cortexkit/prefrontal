//! The `peer_messages` domain's SQLite implementation over the shared
//! `AlfonsoCoreStore` handle.
//!
//! The inbox is a mirror, not a delivery queue. PEER produces a wake and its
//! transactional claim settles the registry delivery and this mirror together.

use std::collections::{BTreeMap, HashMap};

use prefrontal_core::peer_messages::store::{PeerMessageStore, PeerMessageStoreError};
use prefrontal_core::peer_messages::types::{
    EnqueueMessageInput, InboxScopeDiagnostic, InboxScopeMismatch, ListInboxInput, ListInboxResult,
    PeerMessageRecord, PeerMessageUrgency, DEFAULT_HARNESS,
};
use rusqlite::{params, Connection, OptionalExtension, Row};

use crate::{mint_id, now_ms, AlfonsoCoreStore, ProjectIdentitySnapshot};

pub(crate) fn peer_verified_words_conn(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Vec<prefrontal_core::attestation::VerifiedWords>> {
    let json: Option<String> = conn
        .query_row(
            "SELECT words_json FROM peer_verified_words WHERE message_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()?;
    json.map(|json| {
        serde_json::from_str(&json)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
    })
    .transpose()
    .map(Option::unwrap_or_default)
}

pub(crate) fn check_verified_words_conn(
    conn: &Connection,
    id: &str,
    words: &[prefrontal_core::attestation::VerifiedWords],
) -> rusqlite::Result<()> {
    if peer_verified_words_conn(conn, id)? != words {
        return Err(rusqlite::Error::InvalidParameterName(
            "attest_idempotency_conflict".into(),
        ));
    }
    Ok(())
}

pub(crate) fn persist_verified_words_conn(
    conn: &Connection,
    id: &str,
    words: &[prefrontal_core::attestation::VerifiedWords],
) -> rusqlite::Result<()> {
    if !words.is_empty() {
        let json = serde_json::to_string(words)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        conn.execute(
            "INSERT INTO peer_verified_words(message_id,words_json) VALUES (?1,?2)",
            params![id, json],
        )?;
    }
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn peer_verified_words(
        &self,
        id: &str,
    ) -> Result<Vec<prefrontal_core::attestation::VerifiedWords>, crate::CoreStoreError> {
        self.with_read(|conn| peer_verified_words_conn(conn, id))
    }
    /// The own-reply guard is global: a sent envelope can be filed under the
    /// recipient's project. Keep its stable stamps separate from wire history.
    pub fn peer_message_agent_stamps(
        &self,
        id: &str,
    ) -> Result<Option<(Option<String>, Option<String>)>, crate::CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT sender_agent_id,recipient_agent_id FROM peer_messages WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
        })
    }
}

/// The retention delete, named so its plan can be pinned: the candidate
/// subquery must seek the retention expression index rather than scan the
/// table, because it runs on every full recovery cadence whether or not any
/// message has expired.
pub const PRUNE_SETTLED_PEER_MESSAGES_SQL: &str = "DELETE FROM peer_messages WHERE id IN (
   SELECT p.id FROM peer_messages p INDEXED BY peer_messages_settled_retention_idx
   WHERE COALESCE(p.discarded_at, p.delivered_at, p.read_at) < ?1
     AND (p.discarded_at IS NOT NULL OR p.delivered_at IS NOT NULL OR NOT EXISTS (
       SELECT 1 FROM agent_delivery d WHERE d.agent_id=p.recipient_agent_id AND d.delivery_id=p.id
         AND d.state IN ('prepared','accepted_queued') AND d.bounced_at_ms IS NULL
     ))
   ORDER BY COALESCE(p.discarded_at, p.delivered_at, p.read_at) LIMIT ?2
  )";

const PRUNE_SETTLED_PEER_MESSAGES_BEFORE_INDEX_SQL: &str = "DELETE FROM peer_messages WHERE id IN (
   SELECT id FROM peer_messages
   WHERE COALESCE(discarded_at, delivered_at) IS NOT NULL
     AND COALESCE(discarded_at, delivered_at) < ?1
   ORDER BY COALESCE(discarded_at, delivered_at) LIMIT ?2
 )";

/// Scope predicate for a single-message lookup by recipient project (`?2`).
/// A message addressed to a registry agent while that agent had no residence
/// has no recipient project stamped, because the stamp is read from the
/// agent's session. Such a message still belongs to the project of the agent
/// it was addressed to, so it matches through that agent's project.
const RECIPIENT_PROJECT_MATCH: &str = "(recipient_project_id = ?2
       OR (recipient_project_id IS NULL AND recipient_agent_id IS NOT NULL
           AND EXISTS (SELECT 1 FROM agent
                        WHERE agent.agent_id = peer_messages.recipient_agent_id
                          AND agent.project_id = ?2)))";
/// Default inbox page size (TS `limit ?? 20`).
const DEFAULT_INBOX_LIMIT: i64 = 20;

// A stamped message belongs only to its recipient agent. Unstamped messages
// require both parts of their original address; display names can be reused.
// The branches are disjoint, and the partial indexes keep both seeks out of
// discarded history.
pub const LIST_INBOX_FOR_RECIPIENT_SQL: &str = "SELECT * FROM peer_messages
     WHERE rowid IN (
       SELECT rowid FROM peer_messages INDEXED BY peer_messages_inbox_idx
       WHERE discarded_at IS NULL AND recipient_agent_id IS NULL
         AND to_session_id = ?1 AND to_name = ?3
       UNION ALL
       SELECT rowid FROM peer_messages INDEXED BY peer_messages_recipient_agent_idx
       WHERE discarded_at IS NULL AND recipient_agent_id = ?2
     )
     AND (?4 = 'all' OR (?4 = 'unread' AND read_at IS NULL) OR (?4 = 'read' AND read_at IS NOT NULL))
     ORDER BY created_at DESC LIMIT ?5 OFFSET ?6";

pub const COUNT_INBOX_FOR_RECIPIENT_SQL: &str =
    "SELECT COUNT(*) FROM peer_messages WHERE rowid IN (
       SELECT rowid FROM peer_messages INDEXED BY peer_messages_inbox_idx
       WHERE discarded_at IS NULL AND recipient_agent_id IS NULL
         AND to_session_id = ?1 AND to_name = ?3
        UNION ALL
       SELECT rowid FROM peer_messages INDEXED BY peer_messages_recipient_agent_idx
       WHERE discarded_at IS NULL AND recipient_agent_id = ?2
        ) AND (?4 = 'all' OR (?4 = 'unread' AND read_at IS NULL) OR (?4 = 'read' AND read_at IS NOT NULL))";

const RECIPIENT_SCOPES_BEFORE_INDEX_SQL: &str = "SELECT recipient_project_id,
       COALESCE(NULLIF(recipient_origin_dir, ''), to_directory, '') AS scope_directory, COUNT(*)
     FROM peer_messages WHERE rowid IN (
       SELECT rowid FROM peer_messages INDEXED BY peer_messages_inbox_idx
       WHERE discarded_at IS NULL AND recipient_agent_id IS NULL
         AND to_session_id = ?1 AND to_name = ?3
       UNION ALL
       SELECT rowid FROM peer_messages INDEXED BY peer_messages_recipient_agent_idx
       WHERE discarded_at IS NULL AND recipient_agent_id = ?2
     ) AND recipient_project_id IS NOT ?4
     GROUP BY recipient_project_id, scope_directory
     ORDER BY COUNT(*) DESC, recipient_project_id, scope_directory";

const RECIPIENT_SCOPES_SQL: &str = "SELECT recipient_project_id,
       COALESCE(NULLIF(recipient_origin_dir, ''), to_directory, '') AS scope_directory, COUNT(*)
     FROM peer_messages WHERE rowid IN (
       SELECT rowid FROM peer_messages INDEXED BY peer_inbox_legacy_state_idx
       WHERE discarded_at IS NULL AND recipient_agent_id IS NULL
         AND to_session_id = ?1 AND to_name = ?3 AND recipient_project_id IS NOT ?4
       UNION ALL
       SELECT rowid FROM peer_messages INDEXED BY peer_inbox_stamped_state_idx
       WHERE discarded_at IS NULL AND recipient_agent_id = ?2 AND recipient_project_id IS NOT ?4
     )
     GROUP BY recipient_project_id, scope_directory
     ORDER BY COUNT(*) DESC, recipient_project_id, scope_directory";

struct RecipientInboxSql {
    page: &'static str,
    count: &'static str,
}

// The state predicate belongs in both index seeks. Fetch full rows only after
// paging; rowid preserves the old rowid lookup order for equal timestamps.
fn recipient_inbox_sql(state: &str) -> Option<RecipientInboxSql> {
    macro_rules! branches {
        ($prefix:literal, $state:literal, $suffix:literal) => {
            concat!(
                $prefix,
                "SELECT rowid, created_at FROM ",
                "peer_messages INDEXED BY peer_inbox_legacy_state_idx
             WHERE discarded_at IS NULL AND recipient_agent_id IS NULL
               AND to_session_id = ?1 AND to_name = ?3",
                $state,
                " UNION ALL SELECT rowid, created_at FROM ",
                "peer_messages INDEXED BY peer_inbox_stamped_state_idx
             WHERE discarded_at IS NULL AND recipient_agent_id = ?2",
                $state,
                $suffix
            )
        };
    }
    macro_rules! queries {
        ($state:literal) => {
            RecipientInboxSql {
                page: branches!(
                    "SELECT * FROM peer_messages WHERE rowid IN (SELECT rowid FROM (",
                    $state,
                    ") ORDER BY created_at DESC, rowid LIMIT ?4 OFFSET ?5)
                     ORDER BY created_at DESC, rowid"
                ),
                count: branches!("SELECT COUNT(*) FROM (", $state, ")"),
            }
        };
    }
    Some(match state {
        "unread" => queries!(" AND read_at IS NULL"),
        "read" => queries!(" AND read_at IS NOT NULL"),
        "all" => queries!(""),
        _ => return None,
    })
}

fn read_scope_diagnostic(row: &Row<'_>) -> rusqlite::Result<InboxScopeDiagnostic> {
    Ok(InboxScopeDiagnostic {
        project_id: row.get(0)?,
        directory: row.get(1)?,
        count: row.get(2)?,
    })
}

fn read_recipient_inbox_page(
    conn: &Connection,
    sql: &str,
    args: impl rusqlite::Params,
    project_id: &str,
) -> rusqlite::Result<Vec<PeerMessageRecord>> {
    conn.prepare_cached(sql)?
        .query_map(args, |row| row_to_inbox_message(row, project_id))?
        .collect()
}

/// A live registry agent's session residence and the directory hosting it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistrySessionBinding {
    pub name: String,
    pub harness: String,
    pub session_id: String,
    pub directory: String,
}

/// A registered inbox recipient. The name is only used for unstamped messages
/// addressed to the recipient's session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerInboxRecipient {
    pub agent_id: String,
    pub name: String,
}

/// The recipient a resend is matched against: a registry agent by its stable
/// id, or an outside session with no agent by its session and harness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerResendRecipient<'a> {
    Agent(&'a str),
    Session {
        session_id: &'a str,
        harness: &'a str,
    },
}

/// The query behind `recent_identical_peer_message`. The sender is matched by
/// agent id when it has one, else by session and harness; either way the
/// lookup starts from an index on the sender or recipient and `created_at`.
pub(crate) fn recent_identical_message_sql(
    sender_is_agent: bool,
    recipient_is_agent: bool,
) -> String {
    let sender = if sender_is_agent {
        "sender_agent_id = :sender_agent"
    } else {
        "from_session_id = :from_session AND from_harness = :from_harness AND sender_agent_id IS NULL"
    };
    let recipient = if recipient_is_agent {
        "recipient_agent_id = :recipient_agent"
    } else {
        "to_session_id = :to_session AND to_harness = :to_harness"
    };
    format!(
        "SELECT id, created_at FROM peer_messages
          WHERE {sender} AND {recipient} AND created_at >= :since
            AND body = :body AND reply_to_pmid IS :reply_to
          ORDER BY created_at DESC, id DESC LIMIT 1"
    )
}

/// Keep retained origins byte-for-byte.  A path is delivery metadata here, never
/// an identity key, so reads and updates must not probe or rewrite it.
pub fn retained_origin(path: &str) -> String {
    path.to_string()
}

fn err(e: impl std::fmt::Display) -> PeerMessageStoreError {
    PeerMessageStoreError::Storage(e.to_string())
}

enum RegistrySchema {
    Agent,
    HarnessInstance,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RegistryObject {
    Missing,
    Table,
    View,
}

impl RegistrySchema {
    fn exists(self, conn: &Connection) -> rusqlite::Result<bool> {
        Ok(self.object(conn)? != RegistryObject::Missing)
    }

    fn object(self, conn: &Connection) -> rusqlite::Result<RegistryObject> {
        let (name, key) = match self {
            Self::Agent => ("agent", c"prefrontal.registry.agent"),
            Self::HarnessInstance => ("harness_instance", c"prefrontal.registry.harness_instance"),
        };
        unsafe extern "C" fn drop_object(value: *mut std::ffi::c_void) {
            // SAFETY: this destructor is only registered with Box<RegistryObject> pointers.
            drop(unsafe { Box::from_raw(value.cast::<RegistryObject>()) });
        }
        // SAFETY: the keys are static, and the borrowed connection cannot close
        // or be used concurrently while these slots are being accessed.
        let cached = unsafe { rusqlite::ffi::sqlite3_get_clientdata(conn.handle(), key.as_ptr()) };
        if !cached.is_null() {
            // SAFETY: each slot holds only the Box<RegistryObject> installed below.
            return Ok(unsafe { *cached.cast::<RegistryObject>() });
        }
        // These tables are permanent, and store migrations complete before serving.
        // Older read-only schemas can cache absence as well as presence.
        let is_table = conn
            .query_row(
                "SELECT type = 'table' FROM sqlite_schema WHERE type IN ('table','view') AND name = ?1",
                [name],
                |row| row.get::<_, bool>(0),
            )
            .optional()?;
        let object = match is_table {
            Some(true) => RegistryObject::Table,
            Some(false) => RegistryObject::View,
            None => RegistryObject::Missing,
        };
        let value = Box::into_raw(Box::new(object));
        // SAFETY: SQLite owns value after this call and runs drop_object on close,
        // replacement, or allocation failure.
        let code = unsafe {
            rusqlite::ffi::sqlite3_set_clientdata(
                conn.handle(),
                key.as_ptr(),
                value.cast(),
                Some(drop_object),
            )
        };
        if code != rusqlite::ffi::SQLITE_OK {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(code),
                None,
            ));
        }
        Ok(object)
    }
}

pub(crate) fn has_harness_instance_table(conn: &Connection) -> rusqlite::Result<bool> {
    Ok(RegistrySchema::HarnessInstance.object(conn)? == RegistryObject::Table)
}

fn registry_binding_directory_sql(conn: &Connection) -> rusqlite::Result<String> {
    let host_leg = if RegistrySchema::HarnessInstance.exists(conn)? {
        "(SELECT COALESCE(NULLIF(h.session_directory_ref, ''), NULLIF(h.work_directory, ''))
            FROM harness_instance h WHERE h.session_id = bound.session_id
             AND COALESCE(NULLIF(h.session_directory_ref, ''), NULLIF(h.work_directory, ''))
                  IS NOT NULL
           LIMIT 1)"
    } else {
        "NULL"
    };
    Ok(format!(
        "COALESCE(
           (SELECT n.directory FROM primary_session_evidence n
             WHERE n.session_id = bound.session_id
               AND n.directory IS NOT NULL AND n.directory != ''),
            {host_leg}
         )"
    ))
}

fn first_non_empty_directory(
    conn: &Connection,
    sql: &str,
    session_id: &str,
) -> rusqlite::Result<Option<String>> {
    conn.prepare_cached(sql)?
        .query_row(params![session_id], |row| row.get::<_, String>(0))
        .optional()
        .map(|value| value.filter(|directory| !directory.is_empty()))
}

/// Recipient directory for a session-id-addressed (external) target.
///
/// Order is the recipient session itself, never the caller: live agent residence
/// bound to that session, then the host session registry (`harness_instance`,
/// the durable row behind `host.session_status` / the provider that owns the
/// session; it carries `directory` as `session_directory_ref` / `work_directory`),
/// then the candidacy row. A session none of them knows has no directory.
pub(crate) fn directory_for_external_session(
    conn: &Connection,
    session_id: &str,
) -> rusqlite::Result<Option<String>> {
    if session_id.is_empty() {
        return Ok(None);
    }
    if RegistrySchema::Agent.exists(conn)? {
        if let Some(directory) = first_non_empty_directory(
            conn,
            "SELECT n.directory FROM agent a
             JOIN primary_session_evidence n
               ON n.session_id = json_extract(a.residence_address_json, '$.session')
             WHERE a.terminal_reason IS NULL
               AND json_extract(a.residence_address_json, '$.session') = ?1
               AND n.directory IS NOT NULL AND n.directory != ''
             LIMIT 1",
            session_id,
        )? {
            return Ok(Some(directory));
        }
    }
    if RegistrySchema::HarnessInstance.exists(conn)? {
        if let Some(directory) = first_non_empty_directory(
            conn,
            "SELECT COALESCE(NULLIF(session_directory_ref, ''), NULLIF(work_directory, ''))
             FROM harness_instance
             WHERE session_id = ?1
               AND (
                 (session_directory_ref IS NOT NULL AND session_directory_ref != '')
                 OR (work_directory IS NOT NULL AND work_directory != '')
               )
             LIMIT 1",
            session_id,
        )? {
            return Ok(Some(directory));
        }
    }
    first_non_empty_directory(
        conn,
        "SELECT directory FROM primary_session_evidence
         WHERE session_id = ?1 AND directory IS NOT NULL AND directory != ''
         LIMIT 1",
        session_id,
    )
}

fn provisional_project_id(directory: &str) -> String {
    let digest = blake3::hash(directory.as_bytes()).to_hex();
    format!("pj-implicit1-{}", &digest[..16])
}

/// Whether `project_id` is the implicit id this store derives for `directory`
/// when the projects registry cannot answer. Rows that carry it are provisional
/// whether or not their schema has a flag to say so.
pub(crate) fn is_provisional_project_id(project_id: &str, directory: &str) -> bool {
    project_id == provisional_project_id(directory)
}

pub(crate) fn identity_for_resolved_directory(
    conn: &Connection,
    session_id: &str,
    directory: &str,
) -> rusqlite::Result<ProjectIdentitySnapshot> {
    if let Some(snapshot) = conn
        .query_row(
            "SELECT origin_dir, project_id, project_id_provisional, project_id_provisional_since
             FROM primary_session_evidence
             WHERE session_id = ?1
               AND project_id IS NOT NULL
               AND project_id_provisional IS NOT NULL
               AND (origin_dir = ?2 OR directory = ?2)",
            params![session_id, directory],
            |row| {
                ProjectIdentitySnapshot::new(
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)? != 0,
                    row.get(3)?,
                )
                .map_err(|_| {
                    rusqlite::Error::InvalidParameterName("identity-integrity".to_string())
                })
            },
        )
        .optional()?
    {
        return Ok(snapshot);
    }
    ProjectIdentitySnapshot::new(
        directory.to_string(),
        provisional_project_id(directory),
        true,
        Some(now_ms()),
    )
    .map_err(|_| rusqlite::Error::InvalidParameterName("identity-integrity".to_string()))
}

fn require_project_id(project_id: &str) -> Result<(), PeerMessageStoreError> {
    if project_id.is_empty() {
        Err(PeerMessageStoreError::Storage(
            "identity-integrity".to_string(),
        ))
    } else {
        Ok(())
    }
}

pub(crate) fn is_valid_message_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn row_to_message(row: &Row<'_>) -> rusqlite::Result<PeerMessageRecord> {
    let urgency =
        PeerMessageUrgency::normalize(row.get::<_, Option<String>>("urgency")?.as_deref());
    let to_directory = row
        .get::<_, Option<String>>("to_directory")?
        .unwrap_or_default();
    Ok(PeerMessageRecord {
        id: row.get("id")?,
        reply_to_pmid: row.get("reply_to_pmid")?,
        one_way: row.get("one_way")?,
        from_name: row.get("from_name")?,
        from_session_id: row
            .get::<_, Option<String>>("from_session_id")?
            .unwrap_or_default(),
        from_harness: row
            .get::<_, Option<String>>("from_harness")?
            .unwrap_or_else(|| DEFAULT_HARNESS.to_string()),
        to_name: row.get("to_name")?,
        to_session_id: row
            .get::<_, Option<String>>("to_session_id")?
            .unwrap_or_default(),
        to_harness: row
            .get::<_, Option<String>>("to_harness")?
            .unwrap_or_else(|| DEFAULT_HARNESS.to_string()),
        to_directory: retained_origin(&to_directory),
        body: row.get("body")?,
        urgency,
        created_at: row.get("created_at")?,
        claim_id: row.get("claim_id")?,
        claimed_at: row.get("claimed_at")?,
        delivered_at: row.get("delivered_at")?,
        read_at: row.get("read_at")?,
        discarded_at: row.get("discarded_at")?,
        last_error: row.get("last_error")?,
        attempts: row.get::<_, Option<i64>>("attempts")?.unwrap_or(0),
        scope_mismatch: None,
    })
}

fn row_to_inbox_message(
    row: &Row<'_>,
    caller_project_id: &str,
) -> rusqlite::Result<PeerMessageRecord> {
    let mut message = row_to_message(row)?;
    let stored_project_id: Option<String> = row.get("recipient_project_id")?;
    let stored_directory = row
        .get::<_, Option<String>>("recipient_origin_dir")?
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| message.to_directory.clone());
    if stored_project_id.as_deref() != Some(caller_project_id) {
        message.scope_mismatch = Some(InboxScopeMismatch {
            stored_project_id,
            stored_directory,
        });
    }
    Ok(message)
}

fn same_message_envelope(
    message: &PeerMessageRecord,
    input: &EnqueueMessageInput,
    from_harness: &str,
    to_harness: &str,
    urgency: PeerMessageUrgency,
) -> bool {
    message.from_name == input.from_name
        && message.from_session_id == input.from_session_id
        && message.from_harness == from_harness
        && message.to_name == input.to_name
        && message.to_session_id == input.to_session_id
        && message.to_harness == to_harness
        && message.reply_to_pmid == input.reply_to_pmid
        && message.one_way == input.one_way
        && message.body == input.body
        && message.urgency == urgency
}

fn message_for_send_id(
    connection: &Connection,
    from_harness: &str,
    from_session_id: &str,
    send_id: &str,
) -> rusqlite::Result<Option<PeerMessageRecord>> {
    connection
        .query_row(
            "SELECT * FROM peer_messages
             WHERE from_harness = ?1 AND from_session_id = ?2 AND send_id = ?3",
            params![from_harness, from_session_id, send_id],
            row_to_message,
        )
        .optional()
}

fn replay_for_send_id(
    connection: &Connection,
    input: &EnqueueMessageInput,
    from_harness: &str,
    to_harness: &str,
    urgency: PeerMessageUrgency,
) -> rusqlite::Result<Option<PeerMessageRecord>> {
    let Some(send_id) = input.send_id.as_deref() else {
        return Ok(None);
    };
    let Some(message) =
        message_for_send_id(connection, from_harness, &input.from_session_id, send_id)?
    else {
        return Ok(None);
    };
    if same_message_envelope(&message, input, from_harness, to_harness, urgency) {
        Ok(Some(message))
    } else {
        Err(rusqlite::Error::InvalidParameterName(
            "idempotency_conflict".to_string(),
        ))
    }
}

fn row_to_recipient_identity(row: &Row<'_>) -> rusqlite::Result<(String, ProjectIdentitySnapshot)> {
    Ok((
        row.get::<_, String>(0)?,
        ProjectIdentitySnapshot::new(
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, i64>(3)? != 0,
            row.get(4)?,
        )
        .map_err(|_| rusqlite::Error::InvalidParameterName("identity-integrity".to_string()))?,
    ))
}

/// Resolve a session-addressed recipient from the primary registry. A candidate
/// without a stamped project identity cannot supply a project-scoped inbox
/// destination, so it resolves to nothing.
fn recipient_identity_for_session(
    conn: &Connection,
    session_id: &str,
) -> rusqlite::Result<Option<(String, ProjectIdentitySnapshot)>> {
    conn.query_row(
        "SELECT directory, origin_dir, project_id, project_id_provisional,
                project_id_provisional_since
         FROM primary_session_evidence
         WHERE session_id = ?1
           AND origin_dir IS NOT NULL
           AND project_id IS NOT NULL
           AND project_id_provisional IS NOT NULL",
        params![session_id],
        row_to_recipient_identity,
    )
    .optional()
}

impl AlfonsoCoreStore {
    /// Newest non-provisional project identity the store holds for an origin
    /// directory. Used when a primary session registers under a directory: its
    /// identity must come from that directory's own recorded project, never from
    /// a caller's route binding. Sources, most authoritative first: the host
    /// provider registry (stamped by the projects registry when the provider
    /// connected), an earlier primary-session row for the same origin, then a
    /// live registry agent whose residence session is hosted in that directory.
    pub fn latest_project_identity_for_origin(
        &self,
        origin_dir: &str,
    ) -> Result<Option<ProjectIdentitySnapshot>, PeerMessageStoreError> {
        fn snapshot(row: &Row<'_>) -> rusqlite::Result<ProjectIdentitySnapshot> {
            ProjectIdentitySnapshot::new(
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)? != 0,
                row.get(3)?,
            )
            .map_err(|_| rusqlite::Error::InvalidParameterName("identity-integrity".to_string()))
        }
        self.with_read(|conn| {
            if let Some(found) = conn
                .query_row(
                    "SELECT origin_dir, project_id, project_id_provisional,
                            project_id_provisional_since
                     FROM primary_session_evidence INDEXED BY primary_session_evidence_activity_idx
                     WHERE origin_dir = ?1 AND project_id IS NOT NULL
                       AND project_id_provisional = 0
                     ORDER BY last_activity_ms DESC LIMIT 1",
                    params![origin_dir],
                    snapshot,
                )
                .optional()?
            {
                return Ok(Some(found));
            }
            if !RegistrySchema::Agent.exists(conn)?
                || !RegistrySchema::HarnessInstance.exists(conn)?
            {
                return Ok(None);
            }
            // A registry agent's project id comes from the projects registry, so
            // it is not provisional. Only a directory that maps to exactly one
            // project is answered; two projects in one directory is no answer.
            let project_ids = {
                let mut statement = conn.prepare(
                    "SELECT DISTINCT a.project_id FROM agent a
                     JOIN harness_instance h
                       ON h.session_id = json_extract(a.residence_address_json, '$.session')
                     WHERE a.terminal_reason IS NULL
                       AND a.project_id IS NOT NULL AND a.project_id != ''
                       AND (h.session_directory_ref = ?1 OR h.work_directory = ?1)
                     LIMIT 2",
                )?;
                let rows = statement
                    .query_map(params![origin_dir], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            };
            match project_ids.as_slice() {
                [project_id] => ProjectIdentitySnapshot::new(
                    origin_dir.to_string(),
                    project_id.clone(),
                    false,
                    None,
                )
                .map(Some)
                .map_err(|_| {
                    rusqlite::Error::InvalidParameterName("identity-integrity".to_string())
                }),
                _ => Ok(None),
            }
        })
        .map_err(err)
    }

    /// Enqueue a module-originated notice from the primary registry's recipient
    /// snapshot, falling back to the host session registry for non-primaries.
    pub fn enqueue_message_from_stamped_session(
        &self,
        input: &EnqueueMessageInput,
        fallback_recipient: Option<ProjectIdentitySnapshot>,
    ) -> Result<PeerMessageRecord, PeerMessageStoreError> {
        self.enqueue_message_from_stamped_session_with_sender_agent_id(
            input,
            fallback_recipient,
            None,
        )
    }

    // Sender identity is recorded as the envelope is created; read paths never fabricate a stamp.
    pub fn enqueue_message_from_stamped_session_with_sender_agent_id(
        &self,
        input: &EnqueueMessageInput,
        fallback_recipient: Option<ProjectIdentitySnapshot>,
        sender_agent_id: Option<&str>,
    ) -> Result<PeerMessageRecord, PeerMessageStoreError> {
        self.enqueue_message_with_attestation(input, fallback_recipient, sender_agent_id, &[])
    }

    pub fn enqueue_message_with_attestation(
        &self,
        input: &EnqueueMessageInput,
        fallback_recipient: Option<ProjectIdentitySnapshot>,
        sender_agent_id: Option<&str>,
        verified: &[prefrontal_core::attestation::VerifiedWords],
    ) -> Result<PeerMessageRecord, PeerMessageStoreError> {
        if sender_agent_id.is_some_and(str::is_empty) {
            return Err(PeerMessageStoreError::Storage(
                "sender-agent-id-empty".to_string(),
            ));
        }
        if input
            .send_id
            .as_deref()
            .is_some_and(|id| !is_valid_message_id(id))
        {
            return Err(PeerMessageStoreError::InvalidMessageId);
        }
        let urgency = input.urgency.unwrap_or(PeerMessageUrgency::Medium);
        let created_at = input.created_at.unwrap_or_else(now_ms);
        let from_harness = input
            .from_harness
            .clone()
            .unwrap_or_else(|| DEFAULT_HARNESS.to_string());
        let to_harness = input
            .to_harness
            .clone()
            .unwrap_or_else(|| DEFAULT_HARNESS.to_string());
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if let Some(message) = replay_for_send_id(&tx, input, &from_harness, &to_harness, urgency)? {
                check_verified_words_conn(&tx, &message.id, verified)?;
                return Ok(message);
            }
            // The recipient session's own directory, from agent residence, the
            // host session registry or candidacy; never the caller's.
            let (to_directory, recipient) = if let Some(directory) =
                directory_for_external_session(&tx, &input.to_session_id)?
            {
                let snapshot =
                    identity_for_resolved_directory(&tx, &input.to_session_id, &directory)?;
                (directory, snapshot)
            } else {
                match recipient_identity_for_session(&tx, &input.to_session_id)? {
                    Some((directory, snapshot)) => (directory, snapshot),
                    // Sessions unknown to the primary and host session registries
                    // still accept a send when the CALLER supplies both a directory
                    // and a derived recipient identity: peer_inbox replies address
                    // arbitrary sender sessions the store has never met, and
                    // dropping this arm refused every such reply (two e2e contracts
                    // pin it). The identity derivation itself lives module-side
                    // (canonical project-root semantics are not this crate's to
                    // reimplement); the store only refuses when neither a stored
                    // identity nor a caller-derived one exists.
                    None => match &fallback_recipient {
                        Some(derived) if !input.to_directory.trim().is_empty() => {
                            (input.to_directory.clone(), derived.clone())
                        }
                        Some(derived) => (derived.origin_dir.clone(), derived.clone()),
                        None => {
                            return Err(rusqlite::Error::InvalidParameterName(
                                "peer_target_unstamped".to_string(),
                            ));
                        }
                    },
                }
            };
            let recipient_agent_ids = {
                let mut statement = tx.prepare(
                    "SELECT agent_id FROM agent
                     WHERE terminal_reason IS NULL
                       AND residence_harness = ?1
                       AND json_extract(residence_address_json, '$.session') = ?2
                     ORDER BY agent_id LIMIT 2",
                )?;
                let rows = statement
                    .query_map(params![to_harness, input.to_session_id], |row| row.get(0))?
                    .collect::<rusqlite::Result<Vec<String>>>()?;
                rows
            };
            let recipient_agent_id = (recipient_agent_ids.len() == 1)
                .then(|| recipient_agent_ids[0].clone());
            let id = mint_id(&tx, "pm")?;
            tx.execute(
                "INSERT INTO peer_messages(
                   id, send_id, from_name, from_session_id, from_harness, to_name, to_session_id,
                   to_harness, to_directory, body, urgency, created_at, attempts,
                   recipient_origin_dir, recipient_project_id, recipient_project_id_provisional,
                   recipient_project_id_provisional_since, sender_agent_id, recipient_agent_id, reply_to_pmid, one_way
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 0, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20)",
                params![
                    id,
                    input.send_id,
                    input.from_name,
                    input.from_session_id,
                    from_harness,
                    input.to_name,
                    input.to_session_id,
                    to_harness,
                    to_directory,
                    input.body,
                    urgency.as_str(),
                    created_at,
                    recipient.origin_dir,
                    recipient.project_id,
                    i64::from(recipient.provisional),
                    recipient.provisional_since,
                    sender_agent_id,
                    recipient_agent_id,
                    input.reply_to_pmid,
                    input.one_way,
                ],
            )?;
            let message = tx.query_row(
                "SELECT * FROM peer_messages WHERE id = ?1",
                params![id],
                row_to_message,
            )?;
            persist_verified_words_conn(&tx, &id, verified)?;
            tx.commit_input()?;
            Ok(message)
        })
        .map_err(err)
    }

    /// Resolve a retry key within the session and harness that originated it.
    pub fn get_message_by_send_id(
        &self,
        from_harness: &str,
        from_session_id: &str,
        send_id: &str,
    ) -> Result<Option<PeerMessageRecord>, PeerMessageStoreError> {
        self.with_conn(|connection| {
            message_for_send_id(connection, from_harness, from_session_id, send_id)
        })
        .map_err(err)
    }

    pub fn mint_peer_message_id(&self) -> Result<String, PeerMessageStoreError> {
        self.with_conn(|connection| mint_id(connection, "pm"))
            .map_err(err)
    }

    /// The newest message this sender stored for this recipient at or after
    /// `since_ms` with exactly this text and reply link, as its id and
    /// `created_at`. A `peer_send` whose reply was lost resends the same
    /// message; this finds the original so the resend can answer with it.
    #[allow(clippy::too_many_arguments)]
    pub fn recent_identical_peer_message(
        &self,
        from_session_id: &str,
        from_harness: &str,
        sender_agent_id: Option<&str>,
        recipient: PeerResendRecipient<'_>,
        reply_to_pmid: Option<&str>,
        body: &str,
        since_ms: i64,
    ) -> Result<Option<(String, i64)>, PeerMessageStoreError> {
        let sql = recent_identical_message_sql(
            sender_agent_id.is_some(),
            matches!(recipient, PeerResendRecipient::Agent(_)),
        );
        self.with_conn(|connection| {
            let mut bound: Vec<(&str, &dyn rusqlite::ToSql)> = vec![
                (":since", &since_ms),
                (":body", &body),
                (":reply_to", &reply_to_pmid),
            ];
            match &sender_agent_id {
                Some(agent) => bound.push((":sender_agent", agent)),
                None => {
                    bound.push((":from_session", &from_session_id));
                    bound.push((":from_harness", &from_harness));
                }
            }
            match &recipient {
                PeerResendRecipient::Agent(agent) => bound.push((":recipient_agent", agent)),
                PeerResendRecipient::Session {
                    session_id,
                    harness,
                } => {
                    bound.push((":to_session", session_id));
                    bound.push((":to_harness", harness));
                }
            }
            connection
                .query_row(&sql, bound.as_slice(), |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()
        })
        .map_err(err)
    }

    /// Look up one message filed for `recipient_project_id`. A message addressed
    /// to a registry agent while that agent had no residence was stored without
    /// a recipient project; it still belongs to the recipient agent's project,
    /// so the recipient can read it and reply to it.
    pub fn get_message_for_project(
        &self,
        id: &str,
        recipient_project_id: &str,
    ) -> Result<Option<PeerMessageRecord>, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        self.with_conn(|conn| {
            conn.query_row(
                &format!("SELECT * FROM peer_messages WHERE id = ?1 AND {RECIPIENT_PROJECT_MATCH}"),
                params![id, recipient_project_id],
                row_to_message,
            )
            .optional()
        })
        .map_err(err)
    }

    /// Project-free heads have no legacy project inbox. Only the stable
    /// recipient id can select a message for them.
    pub fn get_peer_message_for_agent(
        &self,
        id: &str,
        agent_id: &str,
        include_discarded: bool,
    ) -> Result<Option<PeerMessageRecord>, PeerMessageStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT * FROM peer_messages WHERE id=?1 AND recipient_agent_id=?2 AND (?3 OR discarded_at IS NULL)",
            params![id, agent_id, include_discarded], row_to_message,
        ).optional()).map_err(err)
    }

    pub fn list_peer_messages_for_agent(
        &self,
        agent_id: &str,
        inbox: Option<(&ListInboxInput, &str)>,
    ) -> Result<Vec<PeerMessageRecord>, PeerMessageStoreError> {
        self.with_read(|conn| {
            let (sql, state, limit, offset) = match inbox {
                Some((input, state)) => (
                    "SELECT * FROM peer_messages WHERE recipient_agent_id=?1 AND discarded_at IS NULL
                     AND (?2='all' OR (?2='unread' AND read_at IS NULL) OR (?2='read' AND read_at IS NOT NULL))
                     ORDER BY created_at DESC, id DESC LIMIT ?3 OFFSET ?4",
                     state, input.limit.unwrap_or(DEFAULT_INBOX_LIMIT).max(1), input.offset.unwrap_or(0).max(0),
                ),
                None => ("SELECT * FROM peer_messages WHERE recipient_agent_id=?1 AND ?2='all'
                         ORDER BY created_at, id LIMIT ?3 OFFSET ?4", "all", -1, 0),
            };
            conn.prepare(sql)?.query_map(params![agent_id, state, limit, offset], row_to_message)?.collect()
        }).map_err(err)
    }

    pub fn count_peer_inbox_for_agent(
        &self,
        agent_id: &str,
        state: &str,
    ) -> Result<i64, PeerMessageStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT count(*) FROM peer_messages WHERE recipient_agent_id=?1 AND discarded_at IS NULL
             AND (?2='all' OR (?2='unread' AND read_at IS NULL) OR (?2='read' AND read_at IS NOT NULL))",
            params![agent_id, state], |row| row.get(0),
        )).map_err(err)
    }

    pub fn mark_peer_message_for_agent(
        &self,
        id: &str,
        agent_id: &str,
        at: i64,
        discard: bool,
    ) -> Result<bool, PeerMessageStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let sql = if discard {
                "UPDATE peer_messages SET discarded_at=?3 WHERE id=?1 AND recipient_agent_id=?2 AND discarded_at IS NULL"
            } else {
                "UPDATE peer_messages SET read_at=?3 WHERE id=?1 AND recipient_agent_id=?2 AND discarded_at IS NULL AND read_at IS NULL"
            };
            let changed = tx.execute(sql, params![id, agent_id, at])? > 0;
            if !discard {
                crate::inbox::record_peer_wake_reads(&tx, agent_id, &[id], at)?;
            }
            tx.commit_input()?;
            Ok(changed)
        }).map_err(err)
    }

    // Reply routing reads this stored sender stamp first. None is historical evidence, not a value to backfill.
    pub fn sender_agent_id_for_message_for_project(
        &self,
        id: &str,
        recipient_project_id: &str,
    ) -> Result<Option<String>, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        self.with_conn(|conn| {
            conn.query_row(
                &format!(
                    "SELECT sender_agent_id FROM peer_messages WHERE id = ?1 AND {RECIPIENT_PROJECT_MATCH}"
                ),
                params![id, recipient_project_id],
                |row| row.get(0),
            )
            .optional()
            .map(|stamp| stamp.flatten())
        })
        .map_err(err)
    }

    pub fn inbox_sender_name(
        &self,
        id: &str,
    ) -> Result<Option<(String, String)>, PeerMessageStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached("SELECT a.agent_id, a.name FROM peer_messages m JOIN agent a ON a.agent_id = m.sender_agent_id WHERE m.id = ?1")?
                .query_row([id], |row| Ok((row.get(0)?, row.get(1)?))).optional()
        }).map_err(err)
    }

    pub fn inbox_sender_names(
        &self,
        ids: &[&str],
    ) -> Result<HashMap<String, (String, String)>, PeerMessageStoreError> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let ids = serde_json::to_string(ids).map_err(err)?;
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT m.id, a.agent_id, a.name FROM json_each(?1) ids
                 CROSS JOIN peer_messages m ON m.id = ids.value
                 JOIN agent a ON a.agent_id = m.sender_agent_id",
            )?
            .query_map([ids], |row| Ok((row.get(0)?, (row.get(1)?, row.get(2)?))))?
            .collect()
        })
        .map_err(err)
    }

    pub fn list_messages_for_project(
        &self,
        recipient_project_id: &str,
    ) -> Result<Vec<PeerMessageRecord>, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT * FROM peer_messages
                 WHERE recipient_project_id = ?1 ORDER BY created_at ASC",
            )?;
            let rows = stmt
                .query_map(params![recipient_project_id], row_to_message)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .map_err(err)
    }

    pub fn mark_read_for_project(
        &self,
        id: &str,
        recipient_project_id: &str,
        to_session_id: Option<&str>,
        read_at: i64,
    ) -> Result<bool, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        self.with_board_input(|conn| {
            Ok(conn.execute(
                "UPDATE peer_messages SET read_at = ?1
                 WHERE id = ?2 AND recipient_project_id = ?3
                   AND (?4 IS NULL OR to_session_id = ?4)
                   AND discarded_at IS NULL AND read_at IS NULL",
                params![read_at, id, recipient_project_id, to_session_id],
            )? > 0)
        })
        .map_err(err)
    }

    pub fn mark_read_for_recipient(
        &self,
        id: &str,
        to_session_id: &str,
        recipient_project_id: &str,
        recipient: &PeerInboxRecipient,
        read_at: i64,
    ) -> Result<bool, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let changed = tx.execute(
                "UPDATE peer_messages SET read_at = ?1
                 WHERE id = ?2 AND discarded_at IS NULL AND read_at IS NULL
                   AND (recipient_agent_id = ?3 OR
                        (recipient_agent_id IS NULL AND to_session_id = ?4 AND to_name = ?5))",
                params![
                    read_at,
                    id,
                    recipient.agent_id,
                    to_session_id,
                    recipient.name
                ],
            )? > 0;
            // A previous read may already have marked the message without
            // retiring its wake. The wake must still belong to this recipient.
            crate::inbox::record_peer_wake_reads(&tx, &recipient.agent_id, &[id], read_at)?;
            tx.commit_input()?;
            Ok(changed)
        })
        .map_err(err)
    }

    /// Settle registry deliveries and suppress wakes for complete bodies shown
    /// in an inbox list without marking the messages read.
    pub fn retire_listed_peer_wakes(
        &self,
        to_session_id: &str,
        ids: &[&str],
        now: i64,
    ) -> Result<(), PeerMessageStoreError> {
        use crate::agent_registry::ResolveSessionAgent;

        if ids.is_empty() {
            return Ok(());
        }
        let ResolveSessionAgent::Live(agent_id) = self
            .resolve_live_agent_id_by_session_id(to_session_id)
            .map_err(err)?
        else {
            return Ok(());
        };
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            crate::inbox::record_peer_wake_reads(&tx, &agent_id, ids, now)?;
            tx.commit_input()
        })
        .map_err(err)
    }

    pub fn list_inbox_for_project(
        &self,
        input: &ListInboxInput,
        recipient_project_id: &str,
    ) -> Result<ListInboxResult, PeerMessageStoreError> {
        self.list_inbox_for_project_state(input, recipient_project_id, "all")
    }

    pub fn list_inbox_for_project_state(
        &self,
        input: &ListInboxInput,
        recipient_project_id: &str,
        state: &str,
    ) -> Result<ListInboxResult, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        let limit = input.limit.unwrap_or(DEFAULT_INBOX_LIMIT).max(1);
        let offset = input.offset.unwrap_or(0).max(0);
        self.with_conn(|conn| {
            let mut scopes_stmt = conn.prepare(
                "SELECT recipient_project_id, COALESCE(recipient_origin_dir, to_directory), COUNT(*)
                 FROM peer_messages
                 WHERE to_session_id = ?1 AND discarded_at IS NULL
                   AND recipient_project_id IS NOT ?2
                 GROUP BY recipient_project_id, COALESCE(recipient_origin_dir, to_directory)
                 ORDER BY COUNT(*) DESC, recipient_project_id, COALESCE(recipient_origin_dir, to_directory)",
            )?;
            let other_scopes = scopes_stmt
                .query_map(params![input.to_session_id, recipient_project_id], |row| {
                    Ok(InboxScopeDiagnostic {
                        project_id: row.get(0)?,
                        directory: row.get(1)?,
                        count: row.get(2)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let other_scope_count = other_scopes.iter().map(|scope| scope.count).sum();
            let mut stmt = conn.prepare(
                "SELECT * FROM peer_messages
                 WHERE to_session_id = ?1 AND discarded_at IS NULL
                   AND (?4 = 'all' OR (?4 = 'unread' AND read_at IS NULL) OR (?4 = 'read' AND read_at IS NOT NULL))
                 ORDER BY created_at DESC LIMIT ?2 OFFSET ?3",
            )?;
            let messages = stmt
                .query_map(
                    params![input.to_session_id, limit, offset, state],
                    |row| row_to_inbox_message(row, recipient_project_id),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(ListInboxResult {
                messages,
                other_scope_count,
                other_scopes,
            })
        })
        .map_err(err)
    }

    pub fn list_inbox_for_recipient(
        &self,
        input: &ListInboxInput,
        recipient_project_id: &str,
        recipient: &PeerInboxRecipient,
    ) -> Result<ListInboxResult, PeerMessageStoreError> {
        self.list_inbox_for_recipient_state(input, recipient_project_id, recipient, "all")
    }

    pub fn list_inbox_for_recipient_state(
        &self,
        input: &ListInboxInput,
        recipient_project_id: &str,
        recipient: &PeerInboxRecipient,
        state: &str,
    ) -> Result<ListInboxResult, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        let limit = input.limit.unwrap_or(DEFAULT_INBOX_LIMIT).max(1);
        let offset = input.offset.unwrap_or(0).max(0);
        self.with_read(|conn| {
            let indexed = crate::startup_indexes::PEER_INBOX_STATE.present(conn)?;
            let mut scopes_stmt = conn.prepare_cached(if indexed {
                RECIPIENT_SCOPES_SQL
            } else {
                RECIPIENT_SCOPES_BEFORE_INDEX_SQL
            })?;
            let other_scopes = scopes_stmt
                .query_map(
                    params![
                        input.to_session_id,
                        recipient.agent_id,
                        recipient.name,
                        recipient_project_id
                    ],
                    read_scope_diagnostic,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let other_scope_count = other_scopes.iter().map(|scope| scope.count).sum();
            let messages = match recipient_inbox_sql(state) {
                Some(sql) if indexed => read_recipient_inbox_page(
                    conn,
                    sql.page,
                    params![
                        input.to_session_id,
                        recipient.agent_id,
                        recipient.name,
                        limit,
                        offset
                    ],
                    recipient_project_id,
                )?,
                Some(_) => read_recipient_inbox_page(
                    conn,
                    LIST_INBOX_FOR_RECIPIENT_SQL,
                    params![
                        input.to_session_id,
                        recipient.agent_id,
                        recipient.name,
                        state,
                        limit,
                        offset
                    ],
                    recipient_project_id,
                )?,
                None => Vec::new(),
            };
            Ok(ListInboxResult {
                messages,
                other_scope_count,
                other_scopes,
            })
        })
        .map_err(err)
    }

    pub fn count_inbox_for_project_state(
        &self,
        to_session_id: &str,
        recipient_project_id: &str,
        state: &str,
    ) -> Result<i64, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM peer_messages
                 WHERE to_session_id = ?1 AND discarded_at IS NULL
                   AND (?2 = 'all' OR (?2 = 'unread' AND read_at IS NULL) OR (?2 = 'read' AND read_at IS NOT NULL))",
                params![to_session_id, state],
                |row| row.get(0),
            )
        })
        .map_err(err)
    }

    pub fn count_inbox_for_recipient(
        &self,
        to_session_id: &str,
        recipient_project_id: &str,
        recipient: &PeerInboxRecipient,
    ) -> Result<i64, PeerMessageStoreError> {
        self.count_inbox_for_recipient_state(to_session_id, recipient_project_id, recipient, "all")
    }

    pub fn count_inbox_for_recipient_state(
        &self,
        to_session_id: &str,
        recipient_project_id: &str,
        recipient: &PeerInboxRecipient,
        state: &str,
    ) -> Result<i64, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        let Some(sql) = recipient_inbox_sql(state) else {
            return Ok(0);
        };
        self.with_read(|conn| {
            if crate::startup_indexes::PEER_INBOX_STATE.present(conn)? {
                conn.prepare_cached(sql.count)?.query_row(
                    params![to_session_id, recipient.agent_id, recipient.name],
                    |row| row.get(0),
                )
            } else {
                conn.prepare_cached(COUNT_INBOX_FOR_RECIPIENT_SQL)?
                    .query_row(
                        params![to_session_id, recipient.agent_id, recipient.name, state],
                        |row| row.get(0),
                    )
            }
        })
        .map_err(err)
    }

    pub fn get_inbox_message_for_project(
        &self,
        id: &str,
        to_session_id: &str,
        recipient_project_id: &str,
    ) -> Result<Option<PeerMessageRecord>, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT * FROM peer_messages
                 WHERE id = ?1 AND to_session_id = ?2 AND discarded_at IS NULL",
                params![id, to_session_id],
                |row| row_to_inbox_message(row, recipient_project_id),
            )
            .optional()
        })
        .map_err(err)
    }

    pub fn get_inbox_message_for_recipient(
        &self,
        id: &str,
        to_session_id: &str,
        recipient_project_id: &str,
        recipient: &PeerInboxRecipient,
    ) -> Result<Option<PeerMessageRecord>, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT * FROM peer_messages
                 WHERE id = ?1 AND discarded_at IS NULL
                   AND (recipient_agent_id = ?2 OR
                        (recipient_agent_id IS NULL AND to_session_id = ?3 AND to_name = ?4))",
                params![id, recipient.agent_id, to_session_id, recipient.name],
                |row| row_to_inbox_message(row, recipient_project_id),
            )
            .optional()
        })
        .map_err(err)
    }

    pub fn discard_message_for_project(
        &self,
        id: &str,
        to_session_id: &str,
        recipient_project_id: &str,
        discarded_at: i64,
    ) -> Result<bool, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        self.with_board_input(|conn| {
            Ok(conn.execute(
                "UPDATE peer_messages SET discarded_at = ?1
                 WHERE id = ?2 AND to_session_id = ?3 AND recipient_project_id = ?4
                   AND discarded_at IS NULL",
                params![discarded_at, id, to_session_id, recipient_project_id],
            )? > 0)
        })
        .map_err(err)
    }

    pub fn discard_message_for_recipient(
        &self,
        id: &str,
        to_session_id: &str,
        recipient_project_id: &str,
        recipient: &PeerInboxRecipient,
        discarded_at: i64,
    ) -> Result<bool, PeerMessageStoreError> {
        require_project_id(recipient_project_id)?;
        self.with_board_input(|conn| {
            Ok(conn.execute(
                "UPDATE peer_messages SET discarded_at = ?1
                 WHERE id = ?2 AND discarded_at IS NULL
                   AND (recipient_agent_id = ?3 OR
                        (recipient_agent_id IS NULL AND to_session_id = ?4 AND to_name = ?5))",
                params![
                    discarded_at,
                    id,
                    recipient.agent_id,
                    to_session_id,
                    recipient.name
                ],
            )? > 0)
        })
        .map_err(err)
    }

    /// Delete one bounded chunk of settled messages older than the cutoff.
    pub fn prune_settled_peer_messages(
        &self,
        cutoff: i64,
        limit: usize,
    ) -> Result<usize, PeerMessageStoreError> {
        self.with_board_input(|c| {
            // Until the new index commits, keep pruning via the old index.
            let sql = if crate::startup_indexes::PEER_SETTLED_RETENTION.present(c)? {
                PRUNE_SETTLED_PEER_MESSAGES_SQL
            } else {
                PRUNE_SETTLED_PEER_MESSAGES_BEFORE_INDEX_SQL
            };
            c.execute(sql, params![cutoff, limit.max(1) as i64])
        })
        .map_err(err)
    }

    /// Resolve the delivery directory for a session-addressed room notice or
    /// external peer target.
    ///
    /// Order is the recipient session itself, never the caller: live agent
    /// residence, host session registry, then the candidacy row. `None` means
    /// no live source knows the session.
    pub fn peer_directory_for_session(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, PeerMessageStoreError> {
        // Resolve committed routing facts without waiting for unrelated write transactions.
        self.with_read(|c| directory_for_external_session(c, session_id))
            .map_err(err)
    }

    /// Every live registry agent with a session residence, and the directory
    /// that session is hosted in: the primary-session registry, then the host
    /// session registry. Agents with no known directory are left out. Most
    /// recently updated agents come first.
    pub fn registry_session_bindings(
        &self,
    ) -> Result<Vec<RegistrySessionBinding>, PeerMessageStoreError> {
        self.with_conn(|conn| {
            if !RegistrySchema::Agent.exists(conn)? {
                return Ok(Vec::new());
            }
            let directory = registry_binding_directory_sql(conn)?;
            let sql = format!(
                "SELECT name, harness, session_id, {directory} AS directory
                 FROM (
                   SELECT a.name, a.residence_harness AS harness, a.project_id,
                          json_extract(a.residence_address_json, '$.session') AS session_id,
                          a.updated_at_ms
                   FROM agent a
                   WHERE a.terminal_reason IS NULL
                     AND a.residence_harness IS NOT NULL
                     AND json_extract(a.residence_address_json, '$.session') IS NOT NULL
                 ) AS bound
                 ORDER BY bound.updated_at_ms DESC, bound.session_id"
            );
            let mut statement = conn.prepare(&sql)?;
            let rows = statement
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows
                .into_iter()
                .filter_map(|(name, harness, session_id, directory)| {
                    Some(RegistrySessionBinding {
                        name,
                        harness,
                        session_id,
                        directory: directory.filter(|directory| !directory.is_empty())?,
                    })
                })
                .collect())
        })
        .map_err(err)
    }

    /// Resolve the directory for one live registry residence. Filter before
    /// resolving directories so a status probe does not read other bindings.
    pub fn registry_session_directory(
        &self,
        harness: &str,
        session: &str,
    ) -> Result<Option<String>, PeerMessageStoreError> {
        self.with_read(|conn| {
            if !RegistrySchema::Agent.exists(conn)? {
                return Ok(None);
            }
            let directory = registry_binding_directory_sql(conn)?;
            Ok(conn
                .prepare_cached(&format!(
                    "SELECT {directory} FROM (
                       SELECT json_extract(a.residence_address_json, '$.session') AS session_id
                       FROM agent a
                       WHERE a.terminal_reason IS NULL AND a.residence_harness = ?1
                         AND json_extract(a.residence_address_json, '$.session') = ?2
                     ) AS bound LIMIT 1"
                ))?
                .query_row(params![harness, session], |row| {
                    row.get::<_, Option<String>>(0)
                })
                .optional()?
                .flatten())
        })
        .map_err(err)
    }
}

impl PeerMessageStore for AlfonsoCoreStore {
    fn enqueue_message(
        &self,
        input: &EnqueueMessageInput,
    ) -> Result<PeerMessageRecord, PeerMessageStoreError> {
        if input
            .send_id
            .as_deref()
            .is_some_and(|id| !is_valid_message_id(id))
        {
            return Err(PeerMessageStoreError::InvalidMessageId);
        }
        let urgency = input.urgency.unwrap_or(PeerMessageUrgency::Medium);
        let created_at = input.created_at.unwrap_or_else(now_ms);
        let from_harness = input
            .from_harness
            .clone()
            .unwrap_or_else(|| DEFAULT_HARNESS.to_string());
        let to_harness = input
            .to_harness
            .clone()
            .unwrap_or_else(|| DEFAULT_HARNESS.to_string());
        let to_directory = retained_origin(&input.to_directory);
        self.with_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            if let Some(message) =
                replay_for_send_id(&transaction, input, &from_harness, &to_harness, urgency)?
            {
                return Ok(message);
            }
            let id = mint_id(&transaction, "pm")?;
            transaction.execute(
                "INSERT INTO peer_messages (
                   id, send_id, from_name, from_session_id, from_harness, to_name, to_session_id,
                   to_harness, to_directory, body, urgency, created_at, attempts, reply_to_pmid, one_way
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 0, ?13, ?14)",
                params![
                    id,
                    input.send_id,
                    input.from_name,
                    input.from_session_id,
                    from_harness,
                    input.to_name,
                    input.to_session_id,
                    to_harness,
                    to_directory,
                    input.body,
                    urgency.as_str(),
                    created_at,
                    input.reply_to_pmid,
                    input.one_way,
                ],
            )?;
            let message = transaction.query_row(
                "SELECT * FROM peer_messages WHERE id = ?1",
                params![id],
                row_to_message,
            )?;
            transaction.commit_input()?;
            Ok(message)
        })
        .map_err(err)
    }

    fn get_message(&self, id: &str) -> Result<Option<PeerMessageRecord>, PeerMessageStoreError> {
        self.with_conn(|c| {
            c.query_row(
                "SELECT * FROM peer_messages WHERE id = ?1",
                params![id],
                row_to_message,
            )
            .optional()
        })
        .map_err(err)
    }

    fn mark_read(
        &self,
        id: &str,
        to_session_id: Option<&str>,
        to_directory: Option<&str>,
        read_at: i64,
    ) -> Result<bool, PeerMessageStoreError> {
        // The scoping predicates are optional because plugins built before the scoped wire shape
        // send only the id. When present, the retained directory spelling must match exactly.
        let to_directory = to_directory.map(retained_origin);
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            if let Some(to_directory) = to_directory.as_deref() {
                let stored = tx
                    .query_row(
                        "SELECT to_session_id, to_directory FROM peer_messages
                         WHERE id = ?1 AND discarded_at IS NULL AND read_at IS NULL",
                        params![id],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                    )
                    .optional()?;
                let Some((stored_session_id, stored_directory)) = stored else {
                    tx.commit_input()?;
                    return Ok(false);
                };
                if to_session_id.is_some_and(|session_id| session_id != stored_session_id)
                    || retained_origin(&stored_directory) != to_directory
                {
                    tx.commit_input()?;
                    return Ok(false);
                }
            }
            let changed = tx.execute(
                "UPDATE peer_messages SET read_at = ?1
                 WHERE id = ?2
                   AND (?3 IS NULL OR to_session_id = ?3)
                   AND discarded_at IS NULL AND read_at IS NULL",
                params![read_at, id, to_session_id],
            )?;
            tx.commit_input()?;
            Ok(changed > 0)
        })
        .map_err(err)
    }

    fn list_inbox(&self, input: &ListInboxInput) -> Result<ListInboxResult, PeerMessageStoreError> {
        let limit = input.limit.unwrap_or(DEFAULT_INBOX_LIMIT).max(1) as usize;
        let offset = input.offset.unwrap_or(0).max(0) as usize;
        let caller_scope = retained_origin(&input.to_directory);
        self.with_conn(|c| {
            let scoped_ids = {
                let mut stmt = c.prepare(
                    "SELECT id, to_directory FROM peer_messages
                     WHERE to_session_id = ?1 AND discarded_at IS NULL
                     ORDER BY created_at DESC",
                )?;
                let rows = stmt
                    .query_map(params![input.to_session_id], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let mut current_index = 0_usize;
                let mut page_ids = Vec::new();
                let mut other_scope_counts = BTreeMap::<String, i64>::new();
                for (id, stored_scope) in rows {
                    if retained_origin(&stored_scope) == caller_scope {
                        if current_index >= offset && page_ids.len() < limit {
                            page_ids.push(id);
                        }
                        current_index += 1;
                    } else {
                        *other_scope_counts
                            .entry(retained_origin(&stored_scope))
                            .or_default() += 1;
                    }
                }
                let other_scopes = other_scope_counts
                    .into_iter()
                    .map(|(directory, count)| InboxScopeDiagnostic {
                        project_id: None,
                        directory,
                        count,
                    })
                    .collect::<Vec<_>>();
                (page_ids, other_scopes)
            };
            let (page_ids, other_scopes) = scoped_ids;
            let other_scope_count = other_scopes.iter().map(|scope| scope.count).sum();
            if page_ids.is_empty() {
                return Ok(ListInboxResult {
                    messages: Vec::new(),
                    other_scope_count,
                    other_scopes,
                });
            }
            let placeholders = page_ids.iter().map(|_| "?").collect::<Vec<_>>().join(", ");
            let sql = format!("SELECT * FROM peer_messages WHERE id IN ({placeholders})");
            let mut stmt = c.prepare(&sql)?;
            let by_id = stmt
                .query_map(rusqlite::params_from_iter(page_ids.iter()), row_to_message)?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .into_iter()
                .map(|message| (message.id.clone(), message))
                .collect::<HashMap<_, _>>();
            let messages = page_ids
                .into_iter()
                .filter_map(|id| by_id.get(&id).cloned())
                .collect();
            Ok(ListInboxResult {
                messages,
                other_scope_count,
                other_scopes,
            })
        })
        .map_err(err)
    }

    fn count_inbox(
        &self,
        to_session_id: &str,
        to_directory: &str,
    ) -> Result<i64, PeerMessageStoreError> {
        let caller_scope = retained_origin(to_directory);
        self.with_conn(|c| {
            let mut stmt = c.prepare(
                "SELECT to_directory FROM peer_messages
                 WHERE to_session_id = ?1 AND discarded_at IS NULL",
            )?;
            let scopes = stmt
                .query_map(params![to_session_id], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(scopes
                .into_iter()
                .filter(|stored_scope| retained_origin(stored_scope) == caller_scope)
                .count() as i64)
        })
        .map_err(err)
    }

    fn get_inbox_message(
        &self,
        id: &str,
        to_session_id: &str,
        to_directory: &str,
    ) -> Result<Option<PeerMessageRecord>, PeerMessageStoreError> {
        let caller_scope = retained_origin(to_directory);
        self.with_conn(|c| {
            let message = c
                .query_row(
                    "SELECT * FROM peer_messages
                     WHERE id = ?1 AND to_session_id = ?2 AND discarded_at IS NULL",
                    params![id, to_session_id],
                    row_to_message,
                )
                .optional()?;
            Ok(message.filter(|message| message.to_directory == caller_scope))
        })
        .map_err(err)
    }

    fn discard_message(
        &self,
        id: &str,
        to_session_id: &str,
        to_directory: &str,
        discarded_at: i64,
    ) -> Result<bool, PeerMessageStoreError> {
        let caller_scope = retained_origin(to_directory);
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let stored_scope = tx
                .query_row(
                    "SELECT to_directory FROM peer_messages
                     WHERE id = ?1 AND to_session_id = ?2 AND discarded_at IS NULL",
                    params![id, to_session_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            if !stored_scope
                .as_deref()
                .is_some_and(|stored_scope| retained_origin(stored_scope) == caller_scope)
            {
                tx.commit_input()?;
                return Ok(false);
            }
            let changes = tx.execute(
                "UPDATE peer_messages SET discarded_at = ?1
                 WHERE id = ?2 AND to_session_id = ?3 AND discarded_at IS NULL",
                params![discarded_at, id, to_session_id],
            )?;
            tx.commit_input()?;
            Ok(changes > 0)
        })
        .map_err(err)
    }
}

#[cfg(test)]
#[path = "peer_inbox_index_tests.rs"]
mod peer_inbox_index_tests;

#[cfg(test)]
mod tests {
    use super::PeerInboxRecipient;
    use prefrontal_core::harness::{
        CreateHarnessInstanceInput, HarnessAdapterClass, HarnessLifecycleStore, HarnessOwnership,
        HarnessSessionScope, LifecycleHarness,
    };
    use prefrontal_core::peer_messages::store::PeerMessageStore;
    use prefrontal_core::peer_messages::types::{EnqueueMessageInput, ListInboxInput};

    use crate::{dev_descriptor, AlfonsoCoreStore, ProjectIdentitySnapshot};

    fn fresh_store(label: &str) -> AlfonsoCoreStore {
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let path = crate::scratch_root().join(format!(
            "alfonso-peer-overview-{label}-{}-{nanos}.sqlite",
            std::process::id()
        ));
        crate::open_migrated_for_tests(&dev_descriptor(
            &format!("alfonso-peer-overview-{label}"),
            path.to_string_lossy(),
        ))
        .unwrap()
    }

    #[test]
    fn recent_identical_message_lookup_starts_from_an_index() {
        let store = fresh_store("resend-plan");
        for sender_is_agent in [true, false] {
            for recipient_is_agent in [true, false] {
                let sql = super::recent_identical_message_sql(sender_is_agent, recipient_is_agent);
                let plan: Vec<String> = store
                    .with_conn(|conn| {
                        let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                        // Planning needs no bound values, so read the rows unbound.
                        let mut rows = statement.raw_query();
                        let mut plan = Vec::new();
                        while let Some(row) = rows.next()? {
                            plan.push(row.get::<_, String>(3)?);
                        }
                        Ok(plan)
                    })
                    .unwrap();
                assert!(
                    plan.iter().any(|step| step.contains("USING INDEX")),
                    "{sender_is_agent} {recipient_is_agent}: {plan:?}"
                );
                assert!(
                    plan.iter().all(|step| !step.starts_with("SCAN")),
                    "{sender_is_agent} {recipient_is_agent}: {plan:?}"
                );
            }
        }
    }

    #[test]
    fn sender_stamp_is_written_on_a_session_addressed_send() {
        let store = fresh_store("sender-stamp");
        seed_host_session(&store, "peer-session", "/peer/origin");
        let message = EnqueueMessageInput {
            reply_to_pmid: None,
            one_way: false,
            send_id: Some("pm-sender-stamp".to_string()),
            from_name: "Sender".to_string(),
            from_session_id: "sender-session".to_string(),
            from_harness: Some("opencode".to_string()),
            to_name: "Peer".to_string(),
            to_session_id: "peer-session".to_string(),
            to_harness: Some("opencode".to_string()),
            to_directory: "/ignored".to_string(),
            body: "body".to_string(),
            urgency: None,
            created_at: Some(2),
        };
        let queued = store
            .enqueue_message_from_stamped_session_with_sender_agent_id(
                &message,
                None,
                Some("agent-sender"),
            )
            .unwrap();
        assert_eq!(queued.to_directory, "/peer/origin");
        assert_eq!(
            store
                .sender_agent_id_for_message_for_project(
                    &queued.id,
                    &super::provisional_project_id("/peer/origin"),
                )
                .unwrap(),
            Some("agent-sender".to_string())
        );
    }

    fn seed_head(
        store: &AlfonsoCoreStore,
        name: &str,
        project_id: &str,
        session_id: &str,
    ) -> String {
        use crate::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
        };
        let machine = store.ensure_local_machine_binding().unwrap();
        store
            .create_agent_row(&CreateAgentRow {
                name: name.to_string(),
                tag: name.to_string(),
                role: AgentRole::Head,
                project_id: Some(project_id.to_string()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: format!(
                        r#"{{"server":"local","session":"{session_id}","version":1}}"#
                    ),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id
    }

    /// A primary session outranks a live agent residence in the same directory.
    #[test]
    fn latest_project_identity_for_origin_reads_the_live_registries_in_order() {
        let store = fresh_store("origin-identity-chain");
        assert_eq!(
            store
                .latest_project_identity_for_origin("/p/agent")
                .unwrap(),
            None
        );

        // Live agent residence: the only source for /p/agent.
        seed_head(&store, "HERON", "pj-heron", "ses_heron");
        seed_host_session(&store, "ses_heron", "/p/agent");
        let from_agent = store
            .latest_project_identity_for_origin("/p/agent")
            .unwrap()
            .expect("a live agent hosted in the directory names its project");
        assert_eq!(from_agent.project_id, "pj-heron");
        assert!(!from_agent.provisional);

        // An earlier primary session outranks the agent residence.
        store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_primary",
                "/p/agent",
                &ProjectIdentitySnapshot::new("/p/agent", "pj-primary", false, None).unwrap(),
                5,
            )
            .unwrap();
        assert_eq!(
            store
                .latest_project_identity_for_origin("/p/agent")
                .unwrap()
                .unwrap()
                .project_id,
            "pj-primary"
        );
    }

    #[test]
    fn registry_session_directory_matches_primary_and_host_census_bindings_on_reader() {
        let store = fresh_store("registry-session-directory");
        let session = "ses_status_probe";
        seed_head(&store, "Status", "pj-status", session);
        seed_host_session(&store, session, "/p/host");
        seed_host_session(&store, "ses_unregistered", "/p/unregistered");
        let check = |harness: &str, session: &str, expected: Option<&str>| {
            let census_directory = store
                .registry_session_bindings()
                .unwrap()
                .into_iter()
                .find(|row| row.harness == harness && row.session_id == session)
                .map(|row| row.directory);
            assert_eq!(census_directory.as_deref(), expected);
            let before = store.writer_access_call_count();
            assert_eq!(
                store.registry_session_directory(harness, session).unwrap(),
                census_directory
            );
            assert_eq!(store.writer_access_call_count(), before);
        };
        check("opencode", session, Some("/p/host"));
        check("opencode", "ses_unregistered", None);
        check("pi", session, None);

        store
            .upsert_primary_session_evidence_with_project_identity(
                session,
                "/p/primary",
                &ProjectIdentitySnapshot::new("/p/primary", "pj-status", false, None).unwrap(),
                5,
            )
            .unwrap();
        check("opencode", session, Some("/p/primary"));
    }

    #[test]
    fn stamped_session_enqueue_persists_one_way_and_fences_replays() {
        let store = fresh_store("one-way-stamped");
        let identity =
            ProjectIdentitySnapshot::new("/projects/mc", "project-mc", false, None).unwrap();
        store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_mc",
                "/projects/mc",
                &identity,
                300,
            )
            .unwrap();
        let mut input: EnqueueMessageInput = serde_json::from_value(serde_json::json!({
            "sendId": "one-way-stamped", "fromName": "SENTINEL", "fromSessionID": "sentinel",
            "fromHarness": "script", "toName": "MC", "toSessionID": "ses_mc", "toDirectory": "",
            "body": "warning", "one_way": true
        }))
        .unwrap();
        let message = store
            .enqueue_message_from_stamped_session(&input, None)
            .unwrap();
        assert!(message.one_way);
        assert_eq!(
            store
                .enqueue_message_from_stamped_session(&input, None)
                .unwrap()
                .id,
            message.id
        );
        input.one_way = false;
        assert!(store
            .enqueue_message_from_stamped_session(&input, None)
            .is_err());
    }

    #[test]
    fn stamped_session_enqueue_uses_the_primary_registry_identity() {
        let store = fresh_store("primary-recipient-authority");
        let primary_identity =
            ProjectIdentitySnapshot::new("/projects/mc", "project-mc", false, None).unwrap();
        store
            .upsert_primary_session_evidence_with_project_identity(
                "ses_mc",
                "/projects/mc",
                &primary_identity,
                300,
            )
            .unwrap();

        let message = store
            .enqueue_message_from_stamped_session(
                &EnqueueMessageInput {
                    reply_to_pmid: None,
                    one_way: false,
                    send_id: Some("primary-session-message".into()),
                    from_name: "OC Alfonso".into(),
                    from_session_id: "ses_oc".into(),
                    from_harness: None,
                    to_name: "MC".into(),
                    to_session_id: "ses_mc".into(),
                    to_harness: None,
                    to_directory: "/ignored/by/session/addressing".into(),
                    body: "notice".into(),
                    urgency: None,
                    created_at: Some(400),
                },
                None,
            )
            .unwrap();

        assert_eq!(message.to_directory, "/projects/mc");
        assert_eq!(
            store
                .peer_directory_for_session("ses_mc")
                .unwrap()
                .as_deref(),
            Some("/projects/mc")
        );
        assert_eq!(
            store
                .list_messages_for_project("project-mc")
                .unwrap()
                .iter()
                .map(|message| message.id.as_str())
                .collect::<Vec<_>>(),
            vec![message.id.as_str()]
        );
    }

    /// A session no live source knows, sent to without a caller-derived
    /// identity, is refused rather than filed somewhere nobody reads.
    #[test]
    fn stamped_session_enqueue_refuses_a_session_no_live_source_knows() {
        let store = fresh_store("unknown-session-refused");
        assert_eq!(
            store.peer_directory_for_session("ses_nobody").unwrap(),
            None
        );
        let error = store
            .enqueue_message_from_stamped_session(
                &EnqueueMessageInput {
                    reply_to_pmid: None,
                    one_way: false,
                    send_id: Some("nobody-message".into()),
                    from_name: "OC Alfonso".into(),
                    from_session_id: "ses_oc".into(),
                    from_harness: None,
                    to_name: "Nobody".into(),
                    to_session_id: "ses_nobody".into(),
                    to_harness: None,
                    to_directory: String::new(),
                    body: "notice".into(),
                    urgency: None,
                    created_at: Some(300),
                },
                None,
            )
            .expect_err("an unknown session without a derived identity must be refused");
        assert!(
            error.to_string().contains("peer_target_unstamped"),
            "{error}"
        );
        assert!(
            store
                .with_conn(
                    |c| c.query_row("SELECT COUNT(*) FROM peer_messages", [], |r| r
                        .get::<_, i64>(0))
                )
                .unwrap()
                == 0
        );
    }

    #[test]
    fn peer_directory_for_session_reads_the_host_session_registry() {
        let store = fresh_store("host-registry-directory");
        assert_eq!(
            store.peer_directory_for_session("ses_recipient").unwrap(),
            None
        );
        seed_host_session(&store, "ses_recipient", "/projects/recipient");
        assert_eq!(
            store
                .peer_directory_for_session("ses_recipient")
                .unwrap()
                .as_deref(),
            Some("/projects/recipient")
        );
    }

    #[test]
    fn stamped_session_enqueue_host_registry_outranks_the_caller_fallback() {
        let store = fresh_store("host-outranks-caller-fallback");
        let sender_scope =
            ProjectIdentitySnapshot::new("/projects/sender", "pj-sender", false, None).unwrap();
        seed_host_session(&store, "ses_recipient", "/projects/recipient");
        let message = store
            .enqueue_message_from_stamped_session(
                &EnqueueMessageInput {
                    reply_to_pmid: None,
                    one_way: false,
                    send_id: Some("next-send".into()),
                    from_name: "MC".into(),
                    from_session_id: "ses_mc".into(),
                    from_harness: None,
                    to_name: "ses_recipient".into(),
                    to_session_id: "ses_recipient".into(),
                    to_harness: None,
                    to_directory: "/projects/sender".into(),
                    body: "must follow the host registry".into(),
                    urgency: None,
                    created_at: Some(200),
                },
                Some(sender_scope),
            )
            .unwrap();
        assert_eq!(message.to_directory, "/projects/recipient");
        assert!(store
            .list_messages_for_project("pj-sender")
            .unwrap()
            .is_empty());
    }

    fn seed_host_session(store: &AlfonsoCoreStore, session_id: &str, directory: &str) {
        store
            .create_harness_instance(&CreateHarnessInstanceInput {
                instance_id: format!("host-{session_id}"),
                harness: LifecycleHarness::Opencode,
                adapter_class: HarnessAdapterClass::TcpServer,
                ownership: HarnessOwnership::Attached,
                machine_id: "machine-host".to_string(),
                work_directory: directory.to_string(),
                session_scope: Some(HarnessSessionScope {
                    session_id: session_id.to_string(),
                    directory_ref: directory.to_string(),
                }),
                cooldown_key: None,
                created_at_ms: 1_000,
            })
            .unwrap();
    }

    #[test]
    fn inbox_read_by_session_id_serves_scope_drifted_row_with_scope_mismatch() {
        let store = fresh_store("inbox-session-id-scope-mismatch");
        let drifted =
            ProjectIdentitySnapshot::new("/projects/other", "pj-other", false, None).unwrap();
        let message = store
            .enqueue_message_from_stamped_session(
                &EnqueueMessageInput {
                    reply_to_pmid: None,
                    one_way: false,
                    send_id: Some("scope-drifted".into()),
                    from_name: "Sender".into(),
                    from_session_id: "ses_sender".into(),
                    from_harness: None,
                    to_name: "ses_reader".into(),
                    to_session_id: "ses_reader".into(),
                    to_harness: None,
                    to_directory: "/projects/other".into(),
                    body: "still readable".into(),
                    urgency: None,
                    created_at: Some(400),
                },
                Some(drifted),
            )
            .unwrap();

        let inbox = store
            .list_inbox_for_project(
                &ListInboxInput {
                    to_session_id: "ses_reader".into(),
                    to_directory: String::new(),
                    limit: None,
                    offset: None,
                },
                "pj-caller",
            )
            .unwrap();
        assert_eq!(inbox.messages.len(), 1);
        assert_eq!(inbox.messages[0].id, message.id);
        let mismatch = inbox.messages[0]
            .scope_mismatch
            .as_ref()
            .expect("scope-drifted rows must be marked, not hidden");
        assert_eq!(mismatch.stored_project_id.as_deref(), Some("pj-other"));
        assert_eq!(mismatch.stored_directory, "/projects/other");
        assert_eq!(inbox.other_scope_count, 1);

        let fetched = store
            .get_inbox_message_for_project(&message.id, "ses_reader", "pj-caller")
            .unwrap()
            .expect("session id is strong identity even when the stored project differs");
        assert_eq!(
            fetched
                .scope_mismatch
                .as_ref()
                .unwrap()
                .stored_project_id
                .as_deref(),
            Some("pj-other")
        );
    }

    #[test]
    fn list_inbox_for_recipient_does_not_serve_a_different_session_in_the_same_directory() {
        let store = fresh_store("inbox-directory-requires-session");
        let shared =
            ProjectIdentitySnapshot::new("/projects/shared", "pj-shared", false, None).unwrap();
        store
            .enqueue_message_from_stamped_session(
                &EnqueueMessageInput {
                    reply_to_pmid: None,
                    one_way: false,
                    send_id: Some("other-session".into()),
                    from_name: "Sender".into(),
                    from_session_id: "ses_sender".into(),
                    from_harness: None,
                    to_name: "OtherSeat".into(),
                    to_session_id: "ses_other".into(),
                    to_harness: None,
                    to_directory: "/projects/shared".into(),
                    body: "not for this inbox".into(),
                    urgency: None,
                    created_at: Some(100),
                },
                Some(shared.clone()),
            )
            .unwrap();
        let own = store
            .enqueue_message_from_stamped_session(
                &EnqueueMessageInput {
                    reply_to_pmid: None,
                    one_way: false,
                    send_id: Some("own-session".into()),
                    from_name: "Sender".into(),
                    from_session_id: "ses_sender".into(),
                    from_harness: None,
                    to_name: "Reader".into(),
                    to_session_id: "ses_reader".into(),
                    to_harness: None,
                    to_directory: "/projects/shared".into(),
                    body: "for this inbox".into(),
                    urgency: None,
                    created_at: Some(200),
                },
                Some(shared),
            )
            .unwrap();
        let inbox = store
            .list_inbox_for_recipient(
                &ListInboxInput {
                    to_session_id: "ses_reader".into(),
                    to_directory: String::new(),
                    limit: None,
                    offset: None,
                },
                "pj-reader",
                &PeerInboxRecipient {
                    agent_id: "agent-reader".into(),
                    name: "Reader".into(),
                },
            )
            .unwrap();
        assert_eq!(inbox.messages.len(), 1);
        assert_eq!(inbox.messages[0].id, own.id);
    }

    fn enqueue_for_alfonso(store: &AlfonsoCoreStore, session: &str, project: &str) -> String {
        let directory = format!("/projects/{project}");
        store
            .enqueue_message_from_stamped_session(
                &EnqueueMessageInput {
                    reply_to_pmid: None,
                    one_way: false,
                    send_id: None,
                    from_name: "Sender".into(),
                    from_session_id: "ses_sender".into(),
                    from_harness: None,
                    to_name: "Alfonso".into(),
                    to_session_id: session.into(),
                    to_harness: None,
                    to_directory: directory.clone(),
                    body: "private peer message".into(),
                    urgency: None,
                    created_at: Some(100),
                },
                Some(ProjectIdentitySnapshot::new(directory, project, false, None).unwrap()),
            )
            .unwrap()
            .id
    }

    #[test]
    fn inbox_sender_names_batch_matches_single_lookup_without_entering_writer() {
        let store = fresh_store("peer-sender-names");
        let first = enqueue_for_alfonso(&store, "ses_recipient", "pj-a");
        let legacy = enqueue_for_alfonso(&store, "ses_recipient", "pj-a");
        let second = enqueue_for_alfonso(&store, "ses_recipient", "pj-a");
        let sender = seed_head(&store, "Registry Name", "pj-a", "ses_sender");
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE peer_messages SET sender_agent_id=?1 WHERE id IN (?2,?3)",
                    rusqlite::params![sender, first, second],
                )
            })
            .unwrap();
        let before = store.writer_access_call_count();
        let names = store
            .inbox_sender_names(&[&second, &legacy, &first, "missing"])
            .unwrap();
        let expected = (sender, "Registry Name".into());
        assert_eq!(names.len(), 2);
        for id in [&first, &second] {
            assert_eq!(names.get(id), Some(&expected));
            assert_eq!(
                store.inbox_sender_name(id).unwrap().as_ref(),
                Some(&expected)
            );
        }
        assert_eq!(store.writer_access_call_count(), before);
    }

    fn alfonso(agent_id: &str) -> PeerInboxRecipient {
        PeerInboxRecipient {
            agent_id: agent_id.into(),
            name: "Alfonso".into(),
        }
    }

    fn inbox_page(session: &str) -> ListInboxInput {
        ListInboxInput {
            to_session_id: session.into(),
            to_directory: String::new(),
            limit: None,
            offset: None,
        }
    }

    fn assert_not_in_inbox(
        store: &AlfonsoCoreStore,
        id: &str,
        session: &str,
        project: &str,
        recipient: &PeerInboxRecipient,
    ) {
        let list = store
            .list_inbox_for_recipient_state(&inbox_page(session), project, recipient, "unread")
            .unwrap();
        let count = store
            .count_inbox_for_recipient_state(session, project, recipient, "unread")
            .unwrap();
        let fetched = store
            .get_inbox_message_for_recipient(id, session, project, recipient)
            .unwrap();
        let marked = store
            .mark_read_for_recipient(id, session, project, recipient, 200)
            .unwrap();
        let discarded = store
            .discard_message_for_recipient(id, session, project, recipient, 300)
            .unwrap();
        assert_eq!(
            (
                list.messages.len(),
                list.other_scope_count,
                count,
                fetched.is_some(),
                marked,
                discarded
            ),
            (0, 0, 0, false, false, false),
        );
    }

    #[test]
    fn same_named_head_in_another_project_cannot_list_read_or_discard_the_message() {
        let store = fresh_store("peer-name-collision");
        let id = enqueue_for_alfonso(&store, "ses_b", "pj-b");
        assert_eq!(
            store.peer_message_agent_stamps(&id).unwrap().unwrap().1,
            None
        );

        assert_not_in_inbox(&store, &id, "ses_a", "pj-a", &alfonso("agent-a"));

        let recipient = alfonso("agent-b");
        let page = store
            .list_inbox_for_recipient_state(&inbox_page("ses_b"), "pj-b", &recipient, "unread")
            .unwrap();
        assert_eq!(page.messages.len(), 1);
        assert_eq!(page.messages[0].id, id);
        assert!(store
            .mark_read_for_recipient(&id, "ses_b", "pj-b", &recipient, 400)
            .unwrap());
        assert!(store
            .discard_message_for_recipient(&id, "ses_b", "pj-b", &recipient, 500)
            .unwrap());
    }

    #[test]
    fn reused_retired_name_does_not_inherit_the_peer_inbox() {
        let store = fresh_store("peer-retired-name");
        let legacy = enqueue_for_alfonso(&store, "ses_old", "pj-shared");
        let retired = seed_head(&store, "Alfonso", "pj-shared", "ses_old");
        let stamped = enqueue_for_alfonso(&store, "ses_old", "pj-shared");
        assert_eq!(
            store
                .peer_message_agent_stamps(&stamped)
                .unwrap()
                .unwrap()
                .1
                .as_deref(),
            Some(retired.as_str())
        );
        store.with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=110,updated_at_ms=110 WHERE agent_id=?1",
                [&retired],
            )
        }).unwrap();
        let replacement = seed_head(&store, "Alfonso", "pj-shared", "ses_new");
        assert_ne!(retired, replacement);

        for id in [legacy, stamped] {
            assert_not_in_inbox(&store, &id, "ses_new", "pj-shared", &alfonso(&replacement));
            let original = store.get_message(&id).unwrap().unwrap();
            assert_eq!(original.read_at, None);
            assert_eq!(original.discarded_at, None);
        }
    }

    #[test]
    fn stamped_peer_inbox_follows_the_agent_through_list_read_mark_and_discard() {
        let store = fresh_store("peer-stamped-inbox");
        let agent_id = seed_head(&store, "Alfonso", "pj-old", "ses_old");
        let id = enqueue_for_alfonso(&store, "ses_old", "pj-old");
        let recipient = PeerInboxRecipient {
            agent_id,
            name: "New name".into(),
        };
        let session = "ses_new";
        let project = "pj-new";
        let page = store
            .list_inbox_for_recipient_state(&inbox_page(session), project, &recipient, "unread")
            .unwrap();
        assert_eq!(page.messages.len(), 1);
        assert_eq!(page.messages[0].id, id);
        assert_eq!(
            store
                .get_inbox_message_for_recipient(&id, session, project, &recipient)
                .unwrap()
                .unwrap()
                .body,
            "private peer message",
        );
        assert!(store
            .mark_read_for_recipient(&id, session, project, &recipient, 200)
            .unwrap());
        assert_eq!(
            store
                .count_inbox_for_recipient_state(session, project, &recipient, "unread")
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .count_inbox_for_recipient_state(session, project, &recipient, "read")
                .unwrap(),
            1
        );
        assert!(store
            .discard_message_for_recipient(&id, session, project, &recipient, 300)
            .unwrap());
        assert_eq!(
            store
                .count_inbox_for_recipient(session, project, &recipient)
                .unwrap(),
            0
        );
        assert!(store
            .get_inbox_message_for_recipient(&id, session, project, &recipient)
            .unwrap()
            .is_none());
    }
}

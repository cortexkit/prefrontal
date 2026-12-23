//! Durable persona revision ledger and activation transactions.
//!
//! Catalog files remain the editable source. This module stores immutable source
//! revisions, render results, active pointers, and append-only activation events in
//! the same SQLite connection as the rest of prefrontal-core.

use std::collections::BTreeMap;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{mint_id, AlfonsoCoreStore};

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static PERSONA_REVISION_BODY_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Each ledger can shed 294,912 rows/day at the ten-minute maintenance cadence,
// comfortably above the observed 19,000 inserts/day, while catching up in passes.
const PERSONA_RETENTION_BATCH_SIZE: usize = 2_048;
// Release the writer between small chunks, including during backlog catch-up.
const PERSONA_RETENTION_WRITE_BATCH_SIZE: usize = 128;
pub const SINGLETON_ROLE_ORDER: [&str; 8] = [
    "mason",
    "explore",
    "librarian",
    "gather",
    "sidekick-classifier",
    "spec-member",
    "spec-aggregator",
    "wake-author",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersonaLedgerError {
    Invalid(String),
    StaleFence,
    UnknownRevision,
    Store(String),
}

impl std::fmt::Display for PersonaLedgerError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) | Self::Store(message) => formatter.write_str(message),
            Self::StaleFence => {
                formatter.write_str("expected_active does not match active pointers")
            }
            Self::UnknownRevision => formatter.write_str("persona revision was not found"),
        }
    }
}

impl std::error::Error for PersonaLedgerError {}

fn store_error(error: impl std::fmt::Display) -> PersonaLedgerError {
    let message = error.to_string();
    if message.contains("persona_correlation_target_mismatch") {
        PersonaLedgerError::Invalid("persona_correlation_target_mismatch".into())
    } else {
        PersonaLedgerError::Store(message)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PersonaActiveRevision {
    pub target: String,
    pub source_revision_hash: Option<String>,
    pub activation_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersonaLedgerScope {
    Agent(String),
    Project(String),
    Workspace(String),
    Global,
    Role(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaActivationTarget {
    pub target: String,
    pub role: String,
    pub agent_id: Option<String>,
    pub agent_name: Option<String>,
    pub persona_ref: Option<String>,
    pub project_id: Option<String>,
    pub workspace_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaTargetExpansion {
    pub targets: Vec<PersonaActivationTarget>,
    pub excluded_hirees: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedPersonaActive {
    pub target: String,
    pub source_revision_hash: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaPointerWrite {
    pub target: String,
    pub role: String,
    pub source_revision_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PersonaRevisionWrite {
    pub source_revision_hash: String,
    pub role: String,
    pub payload_json: String,
    pub template_bundle_json: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaRenderWrite {
    pub source_revision_hash: String,
    pub context_hash: String,
    pub material_hash: String,
    pub bytes_utf8: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaRevisionRecord {
    pub source_revision_hash: String,
    pub role: String,
    pub payload_json: String,
    pub template_bundle_json: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaRenderRecord {
    pub source_revision_hash: String,
    pub context_hash: String,
    pub material_hash: String,
    pub bytes_utf8: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersonaServeCorrelation {
    Session { session_id: String, turn_id: String },
    Invocation { invocation_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaServedMaterialRecord {
    pub activation_target: String,
    pub source_revision_hash: String,
    pub context_hash: String,
    pub material_hash: String,
    pub bytes_utf8: String,
    pub model_family: Option<String>,
    pub model_family_source: Option<String>,
    pub served_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaAssemblyInput {
    pub correlation: PersonaServeCorrelation,
    pub activation_target: String,
    pub material_hash: String,
    pub suffix_sha256: String,
    pub assembled_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaAssemblyRecord {
    pub activation_target: String,
    pub material_hash: String,
    pub suffix_sha256: String,
    pub assembled_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaActivationInput {
    pub actor_subject: String,
    pub actor_id: String,
    pub selector: String,
    pub reason: String,
    pub created_at: i64,
    pub changes: Vec<PersonaPointerWrite>,
    pub expected_active: Option<Vec<ExpectedPersonaActive>>,
    pub revisions: Vec<PersonaRevisionWrite>,
    pub renders: Vec<PersonaRenderWrite>,
    /// Test seam for proving the transaction cannot partially publish a target
    /// set: fail after this many pointer writes. Only builds with `cfg(test)` or
    /// the `fault-seams` feature act on it; elsewhere it is ignored, so
    /// production callers pass `None`.
    pub fail_after_pointer_writes: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersonaRollbackRevision {
    ActivationId(String),
    SourceRevisionHash(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaRollbackInput {
    pub actor_subject: String,
    pub actor_id: String,
    pub targets: Vec<String>,
    pub revision: PersonaRollbackRevision,
    pub expected_active: Vec<ExpectedPersonaActive>,
    pub reason: String,
    pub created_at: i64,
    /// Test seam, as on [`PersonaActivationInput::fail_after_pointer_writes`]:
    /// ignored outside `cfg(test)` and `fault-seams` builds.
    pub fail_after_pointer_writes: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersonaActivationChange {
    pub target: String,
    pub old_source_revision_hash: Option<String>,
    pub new_source_revision_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersonaActivationRecord {
    pub activation_id: String,
    pub actor: String,
    pub selector: String,
    pub created_at: i64,
    pub reason: String,
    pub changes: Vec<PersonaActivationChange>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PersonaRetentionConfig {
    pub enabled: bool,
    pub served_material_days: Option<i64>,
    pub revision_days: Option<i64>,
}

impl Default for PersonaRetentionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            served_material_days: Some(14),
            revision_days: Some(90),
        }
    }
}

impl PersonaRetentionConfig {
    /// Parse the persona fields from the shared `retention` object. Existing fields
    /// are accepted and ignored because one block configures several retention jobs.
    pub fn from_json(value: &Value) -> Result<Self, PersonaLedgerError> {
        let object = value
            .get("retention")
            .unwrap_or(value)
            .as_object()
            .ok_or_else(|| {
                PersonaLedgerError::Invalid("retention must be an object".to_string())
            })?;
        for key in object.keys() {
            if !matches!(
                key.as_str(),
                "enabled"
                    | "llm_attempt_payload_days"
                    | "task_blob_days"
                    | "persona_served_material_days"
                    | "persona_revision_days"
            ) {
                return Err(PersonaLedgerError::Invalid(format!(
                    "unknown retention key: {key}"
                )));
            }
        }
        let mut config = Self::default();
        if let Some(enabled) = object.get("enabled") {
            config.enabled = enabled.as_bool().ok_or_else(|| {
                PersonaLedgerError::Invalid("retention.enabled must be a boolean".to_string())
            })?;
        }
        for (field, slot) in [
            (
                "persona_served_material_days",
                &mut config.served_material_days,
            ),
            ("persona_revision_days", &mut config.revision_days),
        ] {
            let Some(value) = object.get(field) else {
                continue;
            };
            if value.is_null() {
                *slot = None;
                continue;
            }
            let days = value.as_i64().filter(|days| *days >= 0).ok_or_else(|| {
                PersonaLedgerError::Invalid(format!(
                    "retention.{field} must be a non-negative integer or null"
                ))
            })?;
            *slot = match days {
                0 => None,
                1 | 2 => Some(3),
                _ => Some(days),
            };
        }
        Ok(config)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PersonaRetentionReport {
    pub served_material_deleted: usize,
    pub assembly_records_deleted: usize,
    pub render_cache_deleted: usize,
    pub revisions_deleted: usize,
}

impl AlfonsoCoreStore {
    pub fn expand_persona_targets(
        &self,
        scope: &PersonaLedgerScope,
    ) -> Result<Vec<PersonaActivationTarget>, PersonaLedgerError> {
        Ok(self.expand_persona_targets_with_report(scope)?.targets)
    }

    pub fn expand_persona_targets_with_report(
        &self,
        scope: &PersonaLedgerScope,
    ) -> Result<PersonaTargetExpansion, PersonaLedgerError> {
        // Workspace membership and each target's workspace come from the
        // project's placement, not the agent row's stored workspace_id.
        let placed_workspace = crate::agent_identity_replica::placement_workspace_sql("agent");
        let workspace_predicate = format!("({placed_workspace}) = ?1");
        self.with_conn(|connection| {
            let (predicate, parameter): (&str, Option<&str>) = match scope {
                PersonaLedgerScope::Agent(id) => ("agent_id = ?1", Some(id)),
                PersonaLedgerScope::Project(id) => ("project_id = ?1", Some(id)),
                PersonaLedgerScope::Workspace(id) => (workspace_predicate.as_str(), Some(id)),
                PersonaLedgerScope::Global => ("1 = 1", None),
                PersonaLedgerScope::Role(_) => ("1 = 0", None),
            };
            let mut targets = Vec::new();
            if !matches!(scope, PersonaLedgerScope::Role(_)) {
                let sql = format!(
                    "SELECT agent_id, name, project_id, {placed_workspace}, 'swe-head', persona_ref
                       FROM agent
                      WHERE terminal_reason IS NULL
                        AND role IN ('head', 'workspace_head', 'hiree')
                        AND {predicate}
                      ORDER BY agent_id"
                );
                let mut statement = connection.prepare(&sql)?;
                let rows = if let Some(parameter) = parameter {
                    statement
                        .query_map(params![parameter], target_from_agent_row)?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                } else {
                    statement
                        .query_map([], target_from_agent_row)?
                        .collect::<rusqlite::Result<Vec<_>>>()?
                };
                targets.extend(rows);
            }
            match scope {
                PersonaLedgerScope::Role(role) if SINGLETON_ROLE_ORDER.contains(&role.as_str()) => {
                    targets.push(role_target(role));
                }
                PersonaLedgerScope::Role(_) => {}
                _ => {}
            }
            Ok(PersonaTargetExpansion {
                targets,
                excluded_hirees: 0,
            })
        })
        .map_err(store_error)
    }

    /// Read registry scope independently of activation eligibility.
    pub fn persona_route_scope(
        &self,
        agent_id: &str,
    ) -> Result<Option<(Option<String>, Option<String>)>, PersonaLedgerError> {
        // The route's workspace is its project's placement; see
        // placement_workspace_sql for why the stored workspace_id is not used.
        let sql = format!(
            "SELECT project_id, {} FROM agent WHERE agent_id = ?1 AND terminal_reason IS NULL",
            crate::agent_identity_replica::placement_workspace_sql("agent")
        );
        self.with_conn(|connection| {
            connection
                .query_row(&sql, params![agent_id], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .optional()
        })
        .map_err(store_error)
    }

    pub fn persona_target(
        &self,
        target: &str,
    ) -> Result<Option<PersonaActivationTarget>, PersonaLedgerError> {
        if let Some(role) = target.strip_prefix("role:") {
            return Ok(SINGLETON_ROLE_ORDER
                .contains(&role)
                .then(|| role_target(role)));
        }
        let Some(agent_id) = target.strip_prefix("agent:") else {
            return Ok(None);
        };
        let mut targets =
            self.expand_persona_targets(&PersonaLedgerScope::Agent(agent_id.into()))?;
        Ok((targets.len() == 1).then(|| targets.remove(0)))
    }

    pub fn active_persona_revisions(
        &self,
        targets: &[String],
    ) -> Result<Vec<PersonaActiveRevision>, PersonaLedgerError> {
        let targets_json = serde_json::to_string(targets).map_err(store_error)?;
        self.with_read(|connection| {
            let mut statement = connection.prepare(
                "SELECT requested.value, active.source_revision_hash, active.activation_id
                 FROM json_each(?1) AS requested
                 LEFT JOIN persona_active_revision AS active ON active.target = requested.value
                 ORDER BY CAST(requested.key AS INTEGER)",
            )?;
            let rows = statement.query_map(params![targets_json], |row| {
                Ok(PersonaActiveRevision {
                    target: row.get(0)?,
                    source_revision_hash: row.get(1)?,
                    activation_id: row.get(2)?,
                })
            })?;
            rows.collect()
        })
        .map_err(store_error)
    }

    pub fn active_persona_revision(
        &self,
        target: &str,
    ) -> Result<Option<String>, PersonaLedgerError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    "SELECT source_revision_hash FROM persona_active_revision WHERE target = ?1",
                    params![target],
                    |row| row.get(0),
                )
                .optional()
        })
        .map_err(store_error)
    }

    /// Reads the active role and source payload together without loading prompt text.
    pub fn active_persona_metadata(
        &self,
        target: &str,
    ) -> Result<Option<(String, String)>, PersonaLedgerError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT r.role, r.payload_json FROM persona_active_revision a
                     JOIN persona_source_revision r ON r.source_revision_hash = a.source_revision_hash
                     WHERE a.target = ?1",
                    [target],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
        })
        .map_err(store_error)
    }

    /// Returns the active hash and its payload without reading the template bundle.
    /// No row means no pointer; a missing payload means a dangling revision pointer.
    pub fn active_persona_boot_payload(
        &self,
        target: &str,
    ) -> Result<Option<(String, Option<String>)>, PersonaLedgerError> {
        self.with_read(|connection| {
            connection
                .prepare_cached(
                    "SELECT a.source_revision_hash, r.payload_json,
                            r.source_revision_hash IS NOT NULL AND c.digest IS NULL
                     FROM persona_active_revision a
                     LEFT JOIN persona_source_revision r USING (source_revision_hash)
                     LEFT JOIN persona_source_content c ON c.digest = r.template_bundle_digest
                     WHERE a.target = ?1",
                )?
                .query_row([target], |row| {
                    if row.get::<_, bool>(2)? {
                        return Err(crate::persona_source_content::missing_required_source(3));
                    }
                    Ok((row.get(0)?, row.get(1)?))
                })
                .optional()
        })
        .map_err(store_error)
    }

    pub fn active_retired_head_payload(
        &self,
        target: &str,
    ) -> Result<Option<String>, PersonaLedgerError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT r.payload_json FROM persona_active_revision a
                 JOIN persona_source_revision r USING (source_revision_hash)
                 WHERE a.target=?1 AND r.role IN ('alfonso','alfonso-say')",
            )?
            .query_row([target], |row| row.get(0))
            .optional()
        })
        .map_err(store_error)
    }

    pub fn persona_revision_role(&self, hash: &str) -> Result<Option<String>, PersonaLedgerError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT role FROM persona_source_revision WHERE source_revision_hash=?1",
            )?
            .query_row([hash], |row| row.get(0))
            .optional()
        })
        .map_err(store_error)
    }

    /// Catalog source pins held by applied agent persona pointers, not by revision history.
    pub fn applied_catalog_persona_pins(&self) -> Result<Vec<String>, PersonaLedgerError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare_cached(
                "SELECT DISTINCT json_extract(r.payload_json, '$.catalog_pin')
                 FROM persona_active_revision a
                 JOIN persona_source_revision r USING (source_revision_hash)
                 WHERE a.target GLOB 'agent:*'
                   AND json_type(r.payload_json, '$.catalog_pin') <> 'null'",
            )?;
            let pins = statement.query_map([], |row| row.get(0))?.collect();
            pins
        })
        .map_err(store_error)
    }

    pub fn persona_revision_belongs_to_target(
        &self,
        source_revision_hash: &str,
        target: &str,
    ) -> Result<bool, PersonaLedgerError> {
        self.with_conn(|connection| {
            connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM persona_activation_change WHERE target = ?1 AND (new_source_revision_hash = ?2 OR old_source_revision_hash = ?2))",
                params![target, source_revision_hash],
                |row| row.get(0),
            )
        }).map_err(store_error)
    }

    pub fn persona_revision(
        &self,
        source_revision_hash: &str,
    ) -> Result<Option<PersonaRevisionRecord>, PersonaLedgerError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    "SELECT r.source_revision_hash, r.role, r.payload_json, c.source_utf8, r.created_at
                       FROM persona_source_revision r
                       LEFT JOIN persona_source_content c ON c.digest=r.template_bundle_digest
                       WHERE r.source_revision_hash = ?1",
                    params![source_revision_hash],
                    |row| {
                        #[cfg(any(test, feature = "test-support"))]
                        PERSONA_REVISION_BODY_READS.with(|count| count.set(count.get() + 1));
                        Ok(PersonaRevisionRecord {
                            source_revision_hash: row.get(0)?,
                            role: row.get(1)?,
                            payload_json: row.get(2)?,
                            template_bundle_json: crate::persona_source_content::required_source(row, 3)?,
                            created_at: row.get(4)?,
                        })
                    },
                )
                .optional()
        })
        .map_err(store_error)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn persona_revision_body_reads_for_tests(&self) -> usize {
        PERSONA_REVISION_BODY_READS.with(std::cell::Cell::get)
    }

    pub fn persona_render(
        &self,
        source_revision_hash: &str,
        context_hash: &str,
    ) -> Result<Option<PersonaRenderRecord>, PersonaLedgerError> {
        self.with_read(|connection| {
            persona_render_conn(connection, source_revision_hash, context_hash)
        })
        .map_err(store_error)
    }

    pub fn persona_served_material(
        &self,
        correlation: &PersonaServeCorrelation,
        activation_target: &str,
    ) -> Result<Option<PersonaServedMaterialRecord>, PersonaLedgerError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let record = served_material_tx(&tx, correlation, activation_target)?;
            tx.commit()?;
            Ok(record)
        })
        .map_err(store_error)
    }

    #[cfg(test)]
    pub fn record_persona_serve(
        &self,
        correlation: &PersonaServeCorrelation,
        activation_target: &str,
        source_revision_hash: &str,
        context_hash: &str,
        served_at: i64,
    ) -> Result<PersonaServedMaterialRecord, PersonaLedgerError> {
        self.record_persona_serve_with_family(
            correlation,
            activation_target,
            self.persona_render(source_revision_hash, context_hash)?
                .expect("serve fixture has a cached render"),
            None,
            None,
            served_at,
        )
    }

    pub fn record_persona_serve_with_family(
        &self,
        correlation: &PersonaServeCorrelation,
        activation_target: &str,
        prepared: PersonaRenderRecord,
        model_family: Option<&str>,
        model_family_source: Option<&str>,
        served_at: i64,
    ) -> Result<PersonaServedMaterialRecord, PersonaLedgerError> {
        // A head's turn-start fetch usually finds its serve already recorded.
        // Answer that from a reader, so it doesn't wait for the shared writer.
        if let Some(existing) = self
            .with_read(|connection| served_material_tx(connection, correlation, activation_target))
            .map_err(store_error)?
        {
            return Ok(existing);
        }
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            if let Some(existing) = served_material_tx(&tx, correlation, activation_target)? {
                tx.commit()?;
                return Ok(existing);
            }
            let render = match persona_render_conn(
                &tx,
                &prepared.source_revision_hash,
                &prepared.context_hash,
            )? {
                Some(cached) => cached,
                None => {
                    // Retention can evict a cache hit before publication. Restore the
                    // prepared bytes and pin them with the serve in one transaction.
                    tx.execute(
                        "INSERT INTO persona_render_cache (
                             source_revision_hash, context_hash, material_hash, bytes_utf8, created_at
                         ) VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![prepared.source_revision_hash, prepared.context_hash,
                            prepared.material_hash, prepared.bytes_utf8, served_at],
                    )?;
                    prepared
                }
            };
            let (session_id, turn_id, invocation_id) = correlation_parts(correlation);
            let served_material_id = mint_id(&tx, "psm")?;
            tx.execute(
                "INSERT INTO persona_served_material (
                     served_material_id, session_id, turn_id, invocation_id, activation_target,
                     source_revision_hash, context_hash, material_hash, model_family,
                     model_family_source, served_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                params![
                    served_material_id,
                    session_id,
                    turn_id,
                    invocation_id,
                    activation_target,
                    render.source_revision_hash,
                    render.context_hash,
                    render.material_hash,
                    model_family,
                    model_family_source,
                    served_at,
                ],
            )?;
            let record = PersonaServedMaterialRecord {
                activation_target: activation_target.to_string(),
                source_revision_hash: render.source_revision_hash,
                context_hash: render.context_hash,
                material_hash: render.material_hash,
                bytes_utf8: render.bytes_utf8,
                model_family: model_family.map(str::to_string),
                model_family_source: model_family_source.map(str::to_string),
                served_at,
            };
            tx.commit()?;
            Ok(record)
        })
        .map_err(store_error)
    }

    /// Stamp the workspace prompt digest onto a recorded serve. The first
    /// stamp wins: a replayed turn re-serves the session's pinned section, so a
    /// later call can only carry the same digest.
    pub fn record_persona_served_workspace_digest(
        &self,
        correlation: &PersonaServeCorrelation,
        activation_target: &str,
        workspace_digest: &str,
    ) -> Result<(), PersonaLedgerError> {
        let (session_id, turn_id, invocation_id) = correlation_parts(correlation);
        self.with_conn(|connection| {
            connection.execute(
                "UPDATE persona_served_material SET workspace_digest = ?1
                  WHERE activation_target = ?2 AND workspace_digest IS NULL
                    AND ((session_id = ?3 AND turn_id = ?4) OR invocation_id = ?5)",
                params![
                    workspace_digest,
                    activation_target,
                    session_id,
                    turn_id,
                    invocation_id
                ],
            )?;
            Ok(())
        })
        .map_err(store_error)
    }

    /// The workspace prompt digest recorded for a serve, `None` when the serve
    /// carried no workspace section or no serve was recorded.
    pub fn persona_served_workspace_digest(
        &self,
        correlation: &PersonaServeCorrelation,
        activation_target: &str,
    ) -> Result<Option<String>, PersonaLedgerError> {
        let (session_id, turn_id, invocation_id) = correlation_parts(correlation);
        self.with_conn(|connection| {
            connection
                .query_row(
                    "SELECT workspace_digest FROM persona_served_material
                      WHERE activation_target = ?1
                        AND ((session_id = ?2 AND turn_id = ?3) OR invocation_id = ?4)",
                    params![activation_target, session_id, turn_id, invocation_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()
                .map(Option::flatten)
        })
        .map_err(store_error)
    }

    // Production no longer inserts persona_assembly_record rows. This writer seeds
    // rows for tests of the retained ledger, including retention tests.
    #[cfg(any(test, feature = "test-support"))]
    pub fn record_persona_assembly(
        &self,
        input: &PersonaAssemblyInput,
    ) -> Result<PersonaAssemblyRecord, PersonaLedgerError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            if let Some(existing) =
                assembly_record_tx(&tx, &input.correlation, &input.activation_target)?
            {
                if existing.material_hash != input.material_hash
                    || existing.suffix_sha256 != input.suffix_sha256
                {
                    return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "persona_assembly_identity_conflict",
                        ),
                    )));
                }
                tx.commit()?;
                return Ok(existing);
            }
            let (session_id, turn_id, invocation_id) = correlation_parts(&input.correlation);
            let assembly_record_id = mint_id(&tx, "par")?;
            tx.execute(
                "INSERT INTO persona_assembly_record (
                     assembly_record_id, session_id, turn_id, invocation_id, activation_target,
                     material_hash, suffix_sha256, assembled_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    assembly_record_id,
                    session_id,
                    turn_id,
                    invocation_id,
                    input.activation_target,
                    input.material_hash,
                    input.suffix_sha256,
                    input.assembled_at,
                ],
            )?;
            let record = PersonaAssemblyRecord {
                activation_target: input.activation_target.clone(),
                material_hash: input.material_hash.clone(),
                suffix_sha256: input.suffix_sha256.clone(),
                assembled_at: input.assembled_at,
            };
            tx.commit()?;
            Ok(record)
        })
        .map_err(store_error)
    }

    pub fn persona_activation_event(
        &self,
        activation_id: &str,
    ) -> Result<Option<PersonaActivationRecord>, PersonaLedgerError> {
        self.with_conn(|connection| {
            let event = connection
                .query_row(
                    "SELECT activation_id, actor_subject || ':' || actor_id, selector, created_at, reason
                       FROM persona_activation_event WHERE activation_id = ?1",
                    params![activation_id],
                    |row| {
                        Ok(PersonaActivationRecord {
                            activation_id: row.get(0)?,
                            actor: row.get(1)?,
                            selector: row.get(2)?,
                            created_at: row.get(3)?,
                            reason: row.get(4)?,
                            changes: Vec::new(),
                        })
                    },
                )
                .optional()?;
            let Some(mut event) = event else {
                return Ok(None);
            };
            let mut statement = connection.prepare(
                "SELECT target, old_source_revision_hash, new_source_revision_hash
                   FROM persona_activation_change
                  WHERE activation_id = ?1 ORDER BY ordinal",
            )?;
            event.changes = statement
                .query_map(params![activation_id], |row| {
                    Ok(PersonaActivationChange {
                        target: row.get(0)?,
                        old_source_revision_hash: row.get(1)?,
                        new_source_revision_hash: row.get(2)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(Some(event))
        })
        .map_err(store_error)
    }

    pub fn commit_persona_activation(
        &self,
        input: &PersonaActivationInput,
    ) -> Result<PersonaActivationRecord, PersonaLedgerError> {
        self.commit_persona_activation_with(input, |_| Ok(()))
    }

    pub fn commit_hire_local_persona(
        &self,
        input: &PersonaActivationInput,
        agent: &str,
        package: &crate::local_persona::LocalPersonaBytes,
        compose: bool,
    ) -> Result<
        Result<PersonaActivationRecord, crate::local_persona::HireLocalPersonaRefusal>,
        PersonaLedgerError,
    > {
        self.commit_persona_activation_checked(
            input,
            rusqlite::TransactionBehavior::Immediate,
            |tx| {
                crate::agent_move::agent_write(tx, agent)?;
                let active: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NULL)",
                [agent],
                |row| row.get(0),
            )?;
                if !active {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                crate::local_persona::hire_pin(tx, agent, package, compose, input.created_at)
            },
        )
    }

    fn commit_persona_activation_with(
        &self,
        input: &PersonaActivationInput,
        prepare: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<()>,
    ) -> Result<PersonaActivationRecord, PersonaLedgerError> {
        let result = self.commit_persona_activation_checked(
            input,
            rusqlite::TransactionBehavior::Deferred,
            |tx| {
                prepare(tx)?;
                Ok(Ok::<_, std::convert::Infallible>(()))
            },
        )?;
        Ok(result.unwrap_or_else(|never| match never {}))
    }

    fn commit_persona_activation_checked<E>(
        &self,
        input: &PersonaActivationInput,
        behavior: rusqlite::TransactionBehavior,
        prepare: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<Result<(), E>>,
    ) -> Result<Result<PersonaActivationRecord, E>, PersonaLedgerError> {
        validate_actor_and_changes(
            &input.actor_subject,
            &input.actor_id,
            &input.changes,
            input.expected_active.as_deref(),
        )?;
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction_with_behavior(connection, behavior)?;
            if let Err(refusal) = prepare(&tx)? {
                return Ok(Err(refusal));
            }
            insert_revisions(&tx, &input.revisions)?;
            insert_renders(&tx, &input.renders)?;
            let event = apply_pointer_transaction(
                &tx,
                &input.actor_subject,
                &input.actor_id,
                &input.selector,
                &input.reason,
                input.created_at,
                &input.changes,
                input.expected_active.as_deref(),
                input.fail_after_pointer_writes,
            )?;
            tx.commit_at(input.created_at)?;
            Ok(Ok(event))
        })
        .map_err(|error| map_transaction_error(error))
    }

    pub fn rollback_persona_activation(
        &self,
        input: &PersonaRollbackInput,
    ) -> Result<PersonaActivationRecord, PersonaLedgerError> {
        if input.targets.is_empty() {
            return Err(PersonaLedgerError::Invalid(
                "persona.rollback targets must be non-empty".to_string(),
            ));
        }
        let canonical = self.canonical_persona_targets(&input.targets)?;
        if canonical != input.targets {
            return Err(PersonaLedgerError::Invalid(
                "persona.rollback targets must be known, unique, and in CR-14 order".to_string(),
            ));
        }
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let mut changes = Vec::with_capacity(input.targets.len());
            for target in &input.targets {
                let role = target_role_tx(&tx, target)?.ok_or_else(|| {
                    rusqlite::Error::InvalidParameterName("invalid:unknown target".to_string())
                })?;
                let source_revision_hash = match &input.revision {
                    PersonaRollbackRevision::ActivationId(activation_id) => tx
                        .query_row(
                            "SELECT new_source_revision_hash FROM persona_activation_change
                              WHERE activation_id = ?1 AND target = ?2",
                            params![activation_id, target],
                            |row| row.get(0),
                        )
                        .optional()?
                        .ok_or_else(|| {
                            rusqlite::Error::InvalidParameterName(
                                "unknown_revision:target absent from activation".to_string(),
                            )
                        })?,
                    PersonaRollbackRevision::SourceRevisionHash(hash) => {
                        let revision_role = tx
                            .query_row(
                                "SELECT role FROM persona_source_revision WHERE source_revision_hash = ?1",
                                params![hash],
                                |row| row.get::<_, String>(0),
                            )
                            .optional()?
                            .ok_or_else(|| {
                                rusqlite::Error::InvalidParameterName(
                                    "unknown_revision:source revision absent".to_string(),
                                )
                            })?;
                        if revision_role != role {
                            return Err(rusqlite::Error::InvalidParameterName(
                                "invalid:revision role does not match target".to_string(),
                            ));
                        }
                        hash.clone()
                    }
                };
                changes.push(PersonaPointerWrite {
                    target: target.clone(),
                    role,
                    source_revision_hash,
                });
            }
            validate_expected_shape(&changes, Some(&input.expected_active)).map_err(to_sql_error)?;
            let selector = match &input.revision {
                PersonaRollbackRevision::ActivationId(id) => format!("activation:{id}"),
                PersonaRollbackRevision::SourceRevisionHash(hash) => format!("revision:{hash}"),
            };
            let event = apply_pointer_transaction(
                &tx,
                &input.actor_subject,
                &input.actor_id,
                &selector,
                &input.reason,
                input.created_at,
                &changes,
                Some(&input.expected_active),
                input.fail_after_pointer_writes,
            )?;
            tx.commit_at(input.created_at)?;
            Ok(event)
        })
        .map_err(map_transaction_error)
    }

    pub fn canonical_persona_targets(
        &self,
        targets: &[String],
    ) -> Result<Vec<String>, PersonaLedgerError> {
        let mut agents = Vec::new();
        let mut roles = Vec::new();
        for target in targets {
            if let Some(agent_id) = target.strip_prefix("agent:") {
                if self.persona_target(target)?.is_none() || agents.iter().any(|id| id == agent_id)
                {
                    return Ok(Vec::new());
                }
                agents.push(agent_id.to_string());
            } else if let Some(role) = target.strip_prefix("role:") {
                if !SINGLETON_ROLE_ORDER.contains(&role) || roles.iter().any(|id| id == role) {
                    return Ok(Vec::new());
                }
                roles.push(role.to_string());
            } else {
                return Ok(Vec::new());
            }
        }
        agents.sort();
        roles.sort_by_key(|role| {
            SINGLETON_ROLE_ORDER
                .iter()
                .position(|candidate| candidate == role)
                .unwrap_or(usize::MAX)
        });
        Ok(agents
            .into_iter()
            .map(|id| format!("agent:{id}"))
            .chain(roles.into_iter().map(|role| format!("role:{role}")))
            .collect())
    }

    /// Prune at most 2,048 rows per table per pass, releasing the writer every
    /// 128 rows. Candidate scans use the read pool, not the writer connection.
    pub fn run_persona_retention(
        &self,
        config: PersonaRetentionConfig,
        now_ms: i64,
    ) -> Result<PersonaRetentionReport, PersonaLedgerError> {
        if !config.enabled {
            return Ok(PersonaRetentionReport::default());
        }
        let mut report = PersonaRetentionReport::default();
        let served_cutoff = config
            .served_material_days
            .map(|days| now_ms.saturating_sub(days.saturating_mul(86_400_000)));
        if let Some(cutoff) = served_cutoff {
            report.served_material_deleted = self.prune_persona_rows(
                "SELECT rowid FROM persona_served_material
                  WHERE served_at < ?1 ORDER BY served_at LIMIT ?2",
                "DELETE FROM persona_served_material WHERE rowid = ?2 AND served_at < ?1",
                cutoff,
                PERSONA_RETENTION_BATCH_SIZE,
            )?;
            report.assembly_records_deleted = self.prune_persona_rows(
                "SELECT rowid FROM persona_assembly_record
                  WHERE assembled_at < ?1 ORDER BY assembled_at LIMIT ?2",
                "DELETE FROM persona_assembly_record WHERE rowid = ?2 AND assembled_at < ?1",
                cutoff,
                PERSONA_RETENTION_BATCH_SIZE,
            )?;
        }
        if let Some(days) = config.revision_days {
            let cutoff = now_ms.saturating_sub(days.saturating_mul(86_400_000));
            let eligible = unreferenced_revision_predicate("r");
            report.render_cache_deleted = self.prune_persona_rows(
                &format!(
                    "SELECT c.rowid FROM persona_source_revision r
                       JOIN persona_render_cache c ON c.source_revision_hash = r.source_revision_hash
                      WHERE r.created_at < ?1 AND {eligible}
                      ORDER BY r.created_at LIMIT ?2"
                ),
                &format!(
                    "DELETE FROM persona_render_cache WHERE rowid = ?2
                        AND EXISTS (
                            SELECT 1 FROM persona_source_revision r
                             WHERE r.source_revision_hash = persona_render_cache.source_revision_hash
                               AND r.created_at < ?1 AND {eligible}
                        )"
                ),
                cutoff,
                PERSONA_RETENTION_BATCH_SIZE,
            )?;
            let revision_filter = format!(
                "r.created_at < ?1 AND {eligible}
                 AND NOT EXISTS (SELECT 1 FROM persona_render_cache c
                                  WHERE c.source_revision_hash = r.source_revision_hash)"
            );
            report.revisions_deleted = self.prune_persona_rows(
                &format!(
                    "SELECT r.rowid FROM persona_source_revision r
                      WHERE {revision_filter} ORDER BY r.created_at LIMIT ?2"
                ),
                &format!(
                    "DELETE FROM persona_source_revision AS r
                      WHERE r.rowid = ?2 AND {revision_filter}"
                ),
                cutoff,
                PERSONA_RETENTION_BATCH_SIZE,
            )?;
        }
        if let Some(cutoff) = served_cutoff {
            // A serve pins its exact render until the served-material row is removed.
            // Recheck the pin on the writer in case a serve appeared after selection.
            report.render_cache_deleted += self.prune_persona_rows(
                &render_age_candidates_sql(),
                &format!("DELETE FROM persona_render_cache AS c WHERE c.rowid = ?2 AND {UNSERVED_RENDER_AGE}"),
                cutoff,
                PERSONA_RETENTION_BATCH_SIZE - report.render_cache_deleted,
            )?;
        }
        Ok(report)
    }

    /// Build after the store starts serving. Retention can run without the index.
    pub fn prepare_persona_render_age_index(
        &self,
    ) -> Result<std::time::Duration, crate::CoreStoreError> {
        let present = |connection: &rusqlite::Connection| {
            connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name='persona_render_cache_by_age')",
                [],
                |row| row.get::<_, bool>(0),
            )
        };
        if self.with_read(present)? {
            return Ok(std::time::Duration::ZERO);
        }
        let elapsed = self.with_conn(|connection| {
            let started = std::time::Instant::now();
            let tx = rusqlite::Transaction::new_unchecked(
                connection,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            tx.execute_batch(include_str!(
                "persona_ledger/785_persona_render_cache_age_index.sql"
            ))?;
            tx.commit()?;
            Ok(started.elapsed())
        })?;
        tracing::info!(
            duration_seconds = elapsed.as_secs_f64(),
            "persona render age index prepared; the store writer was held during the build"
        );
        Ok(elapsed)
    }

    fn prune_persona_rows(
        &self,
        candidate_sql: &str,
        delete_sql: &str,
        cutoff: i64,
        limit: usize,
    ) -> Result<usize, PersonaLedgerError> {
        let candidates = self
            .with_read(|connection| {
                let mut statement = connection.prepare(candidate_sql)?;
                let rows = statement
                    .query_map(params![cutoff, limit as i64], |row| row.get::<_, i64>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(store_error)?;
        self.delete_persona_retention_candidates(&candidates, delete_sql, cutoff)
    }

    fn delete_persona_retention_candidates(
        &self,
        candidates: &[i64],
        delete_sql: &str,
        cutoff: i64,
    ) -> Result<usize, PersonaLedgerError> {
        let mut deleted = 0;
        for chunk in candidates.chunks(PERSONA_RETENTION_WRITE_BATCH_SIZE) {
            deleted += self
                .with_conn(|connection| {
                    let tx = connection.unchecked_transaction()?;
                    let mut count = 0;
                    {
                        let mut statement = tx.prepare(delete_sql)?;
                        for rowid in chunk {
                            // Recheck age and references: a revision may gain a
                            // durable reference after the read snapshot ends.
                            count += statement.execute(params![cutoff, rowid])?;
                        }
                    }
                    tx.commit()?;
                    Ok(count)
                })
                .map_err(store_error)?;
        }
        Ok(deleted)
    }

    pub fn persona_ledger_counts(&self) -> Result<BTreeMap<String, i64>, PersonaLedgerError> {
        self.with_conn(|connection| {
            let mut counts = BTreeMap::new();
            for table in [
                "persona_source_revision",
                "persona_render_cache",
                "persona_activation_event",
                "persona_activation_change",
                "persona_active_revision",
                "persona_served_material",
                "persona_assembly_record",
            ] {
                let count =
                    connection.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                        row.get(0)
                    })?;
                counts.insert(table.to_string(), count);
            }
            Ok(counts)
        })
        .map_err(store_error)
    }
}

fn correlation_parts(
    correlation: &PersonaServeCorrelation,
) -> (Option<&str>, Option<&str>, Option<&str>) {
    match correlation {
        PersonaServeCorrelation::Session {
            session_id,
            turn_id,
        } => (Some(session_id), Some(turn_id), None),
        PersonaServeCorrelation::Invocation { invocation_id } => (None, None, Some(invocation_id)),
    }
}

fn persona_render_conn(
    connection: &rusqlite::Connection,
    source_revision_hash: &str,
    context_hash: &str,
) -> rusqlite::Result<Option<PersonaRenderRecord>> {
    connection
        .query_row(
            "SELECT source_revision_hash, context_hash, material_hash, bytes_utf8, created_at
               FROM persona_render_cache
              WHERE source_revision_hash = ?1 AND context_hash = ?2",
            params![source_revision_hash, context_hash],
            |row| {
                Ok(PersonaRenderRecord {
                    source_revision_hash: row.get(0)?,
                    context_hash: row.get(1)?,
                    material_hash: row.get(2)?,
                    bytes_utf8: row.get(3)?,
                    created_at: row.get(4)?,
                })
            },
        )
        .optional()
}

fn served_material_tx(
    tx: &Connection,
    correlation: &PersonaServeCorrelation,
    activation_target: &str,
) -> rusqlite::Result<Option<PersonaServedMaterialRecord>> {
    let (predicate, first, second): (&str, &str, Option<&str>) = match correlation {
        PersonaServeCorrelation::Session {
            session_id,
            turn_id,
        } => (
            "s.session_id = ?1 AND s.turn_id = ?2",
            session_id,
            Some(turn_id),
        ),
        PersonaServeCorrelation::Invocation { invocation_id } => (
            "s.invocation_id = ?1 AND s.activation_target = ?2",
            invocation_id,
            Some(activation_target),
        ),
    };
    let sql = format!(
        "SELECT s.activation_target, s.source_revision_hash, s.context_hash, s.material_hash,
                c.bytes_utf8, s.model_family, s.model_family_source, s.served_at
           FROM persona_served_material s
           JOIN persona_render_cache c
             ON c.source_revision_hash = s.source_revision_hash
            AND c.context_hash = s.context_hash
          WHERE {predicate}"
    );
    let record = if let Some(second) = second {
        tx.query_row(&sql, params![first, second], served_material_row)
            .optional()?
    } else {
        tx.query_row(&sql, params![first], served_material_row)
            .optional()?
    };
    if record
        .as_ref()
        .is_some_and(|row| row.activation_target != activation_target)
    {
        return Err(correlation_target_mismatch());
    }
    Ok(record)
}

fn correlation_target_mismatch() -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        "persona_correlation_target_mismatch",
    )))
}

fn served_material_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<PersonaServedMaterialRecord> {
    Ok(PersonaServedMaterialRecord {
        activation_target: row.get(0)?,
        source_revision_hash: row.get(1)?,
        context_hash: row.get(2)?,
        material_hash: row.get(3)?,
        bytes_utf8: row.get(4)?,
        model_family: row.get(5)?,
        model_family_source: row.get(6)?,
        served_at: row.get(7)?,
    })
}

#[cfg(any(test, feature = "test-support"))]
fn assembly_record_tx(
    tx: &Transaction<'_>,
    correlation: &PersonaServeCorrelation,
    activation_target: &str,
) -> rusqlite::Result<Option<PersonaAssemblyRecord>> {
    let (predicate, first, second): (&str, &str, Option<&str>) = match correlation {
        PersonaServeCorrelation::Session {
            session_id,
            turn_id,
        } => (
            "session_id = ?1 AND turn_id = ?2",
            session_id,
            Some(turn_id),
        ),
        PersonaServeCorrelation::Invocation { invocation_id } => (
            "invocation_id = ?1 AND activation_target = ?2",
            invocation_id,
            Some(activation_target),
        ),
    };
    let sql = format!(
        "SELECT activation_target, material_hash, suffix_sha256, assembled_at
           FROM persona_assembly_record WHERE {predicate}"
    );
    let map = |row: &rusqlite::Row<'_>| {
        Ok(PersonaAssemblyRecord {
            activation_target: row.get(0)?,
            material_hash: row.get(1)?,
            suffix_sha256: row.get(2)?,
            assembled_at: row.get(3)?,
        })
    };
    let record = if let Some(second) = second {
        tx.query_row(&sql, params![first, second], map).optional()?
    } else {
        tx.query_row(&sql, params![first], map).optional()?
    };
    if record
        .as_ref()
        .is_some_and(|row| row.activation_target != activation_target)
    {
        return Err(correlation_target_mismatch());
    }
    Ok(record)
}

fn target_from_agent_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<PersonaActivationTarget> {
    let agent_id: String = row.get(0)?;
    Ok(PersonaActivationTarget {
        target: format!("agent:{agent_id}"),
        agent_id: Some(agent_id),
        agent_name: Some(row.get(1)?),
        project_id: row.get(2)?,
        workspace_id: row.get(3)?,
        role: row.get(4)?,
        persona_ref: row.get(5)?,
    })
}

fn role_target(role: &str) -> PersonaActivationTarget {
    PersonaActivationTarget {
        target: format!("role:{role}"),
        role: role.to_string(),
        agent_id: None,
        agent_name: None,
        persona_ref: None,
        project_id: None,
        workspace_id: None,
    }
}

fn validate_actor_and_changes(
    actor_subject: &str,
    actor_id: &str,
    changes: &[PersonaPointerWrite],
    expected: Option<&[ExpectedPersonaActive]>,
) -> Result<(), PersonaLedgerError> {
    if !matches!(actor_subject, "operator" | "agent_self") || actor_id.is_empty() {
        return Err(PersonaLedgerError::Invalid(
            "activation actor must be operator or agent_self with an id".to_string(),
        ));
    }
    if changes.is_empty() {
        return Err(PersonaLedgerError::Invalid(
            "activation changes must be non-empty".to_string(),
        ));
    }
    validate_expected_shape(changes, expected)
}

fn validate_expected_shape(
    changes: &[PersonaPointerWrite],
    expected: Option<&[ExpectedPersonaActive]>,
) -> Result<(), PersonaLedgerError> {
    let Some(expected) = expected else {
        return Ok(());
    };
    if expected.len() != changes.len()
        || expected
            .iter()
            .zip(changes)
            .any(|(expected, change)| expected.target != change.target)
    {
        return Err(PersonaLedgerError::Invalid(
            "expected_active must name the exact expanded target set in order".to_string(),
        ));
    }
    Ok(())
}

fn insert_revisions(
    tx: &Transaction<'_>,
    revisions: &[PersonaRevisionWrite],
) -> rusqlite::Result<()> {
    for revision in revisions {
        if !tx.query_row(
            "SELECT json_valid(?1)",
            [&revision.template_bundle_json],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CONSTRAINT_CHECK),
                Some("CHECK constraint failed: json_valid(template_bundle_json)".into()),
            ));
        }
        let digest = crate::persona_source_content::put(tx, &revision.template_bundle_json)?;
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO persona_source_revision
               (source_revision_hash, role, payload_json, template_bundle_digest, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                revision.source_revision_hash,
                revision.role,
                revision.payload_json,
                digest,
                revision.created_at,
            ],
        )?;
        if inserted == 0 {
            let identical: bool = tx.query_row(
                "SELECT role = ?2 AND payload_json = ?3 AND template_bundle_digest = ?4
                   FROM persona_source_revision WHERE source_revision_hash = ?1",
                params![
                    revision.source_revision_hash,
                    revision.role,
                    revision.payload_json,
                    digest,
                ],
                |row| row.get(0),
            )?;
            if !identical {
                return Err(rusqlite::Error::InvalidParameterName(
                    "source revision hash collision or non-canonical replay".to_string(),
                ));
            }
        }
    }
    Ok(())
}

fn insert_renders(tx: &Transaction<'_>, renders: &[PersonaRenderWrite]) -> rusqlite::Result<()> {
    for render in renders {
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO persona_render_cache
               (source_revision_hash, context_hash, material_hash, bytes_utf8, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                render.source_revision_hash,
                render.context_hash,
                render.material_hash,
                render.bytes_utf8,
                render.created_at,
            ],
        )?;
        if inserted == 0 {
            let identical: bool = tx.query_row(
                "SELECT material_hash = ?3 AND bytes_utf8 = ?4
                   FROM persona_render_cache
                  WHERE source_revision_hash = ?1 AND context_hash = ?2",
                params![
                    render.source_revision_hash,
                    render.context_hash,
                    render.material_hash,
                    render.bytes_utf8,
                ],
                |row| row.get(0),
            )?;
            if !identical {
                return Err(rusqlite::Error::InvalidParameterName(
                    "render cache key resolved to different material".to_string(),
                ));
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn activate_plan_revision(
    tx: &Transaction<'_>,
    agent: &str,
    revision: &PersonaRevisionWrite,
    now: i64,
) -> rusqlite::Result<()> {
    insert_revisions(tx, std::slice::from_ref(revision))?;
    let target = format!("agent:{agent}");
    apply_pointer_transaction(
        tx,
        "agent_self",
        agent,
        &target,
        "head plan rebuilt",
        now,
        &[PersonaPointerWrite {
            target: target.clone(),
            role: revision.role.clone(),
            source_revision_hash: revision.source_revision_hash.clone(),
        }],
        None,
        None,
    )?;
    Ok(())
}

fn apply_pointer_transaction(
    tx: &Transaction<'_>,
    actor_subject: &str,
    actor_id: &str,
    selector: &str,
    reason: &str,
    created_at: i64,
    changes: &[PersonaPointerWrite],
    expected: Option<&[ExpectedPersonaActive]>,
    fail_after_pointer_writes: Option<usize>,
) -> rusqlite::Result<PersonaActivationRecord> {
    // The failure injection below is active only with `cfg(test)` or the
    // `fault-seams` feature.
    #[cfg(not(any(test, feature = "fault-seams")))]
    let _ = fail_after_pointer_writes;
    validate_expected_shape(changes, expected).map_err(to_sql_error)?;
    let mut previous = Vec::with_capacity(changes.len());
    for change in changes {
        if let Some(agent) = change.target.strip_prefix("agent:") {
            crate::agent_move::refuse_released(tx, agent)?;
        }
        let active = tx
            .query_row(
                "SELECT source_revision_hash FROM persona_active_revision WHERE target = ?1",
                params![change.target],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        previous.push(active);
    }
    if let Some(expected) = expected {
        if expected
            .iter()
            .zip(&previous)
            .any(|(expected, active)| &expected.source_revision_hash != active)
        {
            return Err(rusqlite::Error::InvalidParameterName(
                "stale_fence:expected_active mismatch".to_string(),
            ));
        }
    }
    for change in changes {
        let revision_role = tx
            .query_row(
                "SELECT role FROM persona_source_revision WHERE source_revision_hash = ?1",
                params![change.source_revision_hash],
                |row| row.get::<_, String>(0),
            )
            .optional()?
            .ok_or_else(|| {
                rusqlite::Error::InvalidParameterName(
                    "unknown_revision:activation source absent".to_string(),
                )
            })?;
        if revision_role != change.role {
            return Err(rusqlite::Error::InvalidParameterName(
                "invalid:revision role does not match target".to_string(),
            ));
        }
    }

    let activation_id = mint_id(tx, "pact")?;
    tx.execute(
        "INSERT INTO persona_activation_event
           (activation_id, actor_subject, actor_id, selector, created_at, reason)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            activation_id,
            actor_subject,
            actor_id,
            selector,
            created_at,
            reason,
        ],
    )?;
    let mut event_changes = Vec::with_capacity(changes.len());
    for (ordinal, (change, old_hash)) in changes.iter().zip(previous).enumerate() {
        tx.execute(
            "INSERT INTO persona_active_revision
               (target, role, source_revision_hash, activation_id, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(target) DO UPDATE SET
               role = excluded.role,
               source_revision_hash = excluded.source_revision_hash,
               activation_id = excluded.activation_id,
               updated_at = excluded.updated_at",
            params![
                change.target,
                change.role,
                change.source_revision_hash,
                activation_id,
                created_at,
            ],
        )?;
        if let Some(agent_id) = change.target.strip_prefix("agent:") {
            crate::flow_instance::sync_persona_declarations_in_connection(
                tx, agent_id, created_at,
            )?;
        }
        #[cfg(any(test, feature = "fault-seams"))]
        if fail_after_pointer_writes == Some(ordinal + 1) {
            return Err(rusqlite::Error::InvalidParameterName(
                "injected failure between persona pointer writes".to_string(),
            ));
        }
        tx.execute(
            "INSERT INTO persona_activation_change
               (activation_id, ordinal, target, role, old_source_revision_hash,
                new_source_revision_hash)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                activation_id,
                ordinal as i64,
                change.target,
                change.role,
                old_hash,
                change.source_revision_hash,
            ],
        )?;
        event_changes.push(PersonaActivationChange {
            target: change.target.clone(),
            old_source_revision_hash: old_hash,
            new_source_revision_hash: change.source_revision_hash.clone(),
        });
    }
    Ok(PersonaActivationRecord {
        activation_id,
        actor: format!("{actor_subject}:{actor_id}"),
        selector: selector.to_string(),
        created_at,
        reason: reason.to_string(),
        changes: event_changes,
    })
}

fn target_role_tx(tx: &Transaction<'_>, target: &str) -> rusqlite::Result<Option<String>> {
    if let Some(role) = target.strip_prefix("role:") {
        return Ok(SINGLETON_ROLE_ORDER
            .contains(&role)
            .then(|| role.to_string()));
    }
    let Some(agent_id) = target.strip_prefix("agent:") else {
        return Ok(None);
    };
    tx.query_row(
        "SELECT 'swe-head' FROM agent WHERE agent_id = ?1 AND terminal_reason IS NULL
            AND role IN ('head', 'workspace_head', 'hiree')",
        params![agent_id],
        |row| row.get(0),
    )
    .optional()
}

#[cfg(test)]
mod render_age_tests;

const UNSERVED_RENDER_AGE: &str = "c.created_at < ?1 AND NOT EXISTS (
    SELECT 1 FROM persona_served_material s
     WHERE s.source_revision_hash = c.source_revision_hash
       AND s.context_hash = c.context_hash
)";

fn render_age_candidates_sql() -> String {
    // Ordering by age lets SQLite seek the covering index once it is built.
    // Do not name the index here: the same query must run before it exists.
    format!(
        "SELECT c.rowid FROM persona_render_cache c WHERE {UNSERVED_RENDER_AGE}
             ORDER BY c.created_at, c.rowid LIMIT ?2"
    )
}

fn unreferenced_revision_predicate(alias: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM persona_active_revision p WHERE p.source_revision_hash = {alias}.source_revision_hash)
         AND NOT EXISTS (SELECT 1 FROM persona_activation_change a WHERE a.old_source_revision_hash = {alias}.source_revision_hash OR a.new_source_revision_hash = {alias}.source_revision_hash)
         AND NOT EXISTS (SELECT 1 FROM persona_served_material s WHERE s.source_revision_hash = {alias}.source_revision_hash)"
    )
}

fn to_sql_error(error: PersonaLedgerError) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(format!("invalid:{error}"))
}

fn map_transaction_error(error: crate::CoreStoreError) -> PersonaLedgerError {
    let message = error.to_string();
    if message.contains("stale_fence:") {
        PersonaLedgerError::StaleFence
    } else if message.contains("unknown_revision:") {
        PersonaLedgerError::UnknownRevision
    } else if message.contains("invalid:") {
        PersonaLedgerError::Invalid(message)
    } else {
        PersonaLedgerError::Store(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests};

    fn store(label: &str) -> AlfonsoCoreStore {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!("persona-ledger-{label}-{nonce}.db"));
        let module_id = format!("persona-ledger-{label}-{nonce}");
        open_migrated_for_tests(&dev_descriptor(&module_id, path.to_string_lossy())).unwrap()
    }

    fn insert_agent_role(store: &AlfonsoCoreStore, agent_id: &str, project_id: &str, role: &str) {
        store
            .with_board_write_for_test(|connection| {
                connection.execute(
                    "INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES (?1,?2,?3,?3,?4,1,1)",
                    params![agent_id, agent_id, role, project_id],
                )?;
                Ok(())
            })
            .unwrap();
    }

    fn insert_head(store: &AlfonsoCoreStore, agent_id: &str, project_id: &str) {
        insert_agent_role(store, agent_id, project_id, "head");
    }

    fn revision(hash: &str, role: &str, at: i64) -> PersonaRevisionWrite {
        PersonaRevisionWrite {
            source_revision_hash: hash.to_string(),
            role: role.to_string(),
            payload_json: format!(r#"{{"hash":"{hash}"}}"#),
            template_bundle_json: r#"{"entry":"main","sources":{}}"#.to_string(),
            created_at: at,
        }
    }

    fn changes(hash: &str) -> Vec<PersonaPointerWrite> {
        vec![
            PersonaPointerWrite {
                target: "role:mason".to_string(),
                role: "mason".to_string(),
                source_revision_hash: hash.to_string(),
            },
            PersonaPointerWrite {
                target: "role:gather".to_string(),
                role: "gather".to_string(),
                source_revision_hash: hash.replace('a', "b"),
            },
        ]
    }

    fn activation(
        revisions: Vec<PersonaRevisionWrite>,
        changes: Vec<PersonaPointerWrite>,
    ) -> PersonaActivationInput {
        PersonaActivationInput {
            actor_subject: "operator".to_string(),
            actor_id: "ses-primary".to_string(),
            selector: "global".to_string(),
            reason: "publish reviewed catalog".to_string(),
            created_at: 1_000,
            changes,
            expected_active: None,
            revisions,
            renders: Vec::new(),
            fail_after_pointer_writes: None,
        }
    }

    #[test]
    fn active_revision_batch_preserves_order_missing_and_duplicates() {
        let store = store("active-batch");
        let hash = "a".repeat(64);
        let event = store
            .commit_persona_activation(&activation(
                vec![revision(&hash, "alfonso", 1)],
                vec![PersonaPointerWrite {
                    target: "agent:one".into(),
                    role: "alfonso".into(),
                    source_revision_hash: hash.clone(),
                }],
            ))
            .unwrap();
        let targets = vec![
            "agent:missing".into(),
            "agent:one".into(),
            "agent:one".into(),
        ];
        let result = store.active_persona_revisions(&targets).unwrap();
        assert_eq!(
            result,
            vec![
                PersonaActiveRevision {
                    target: targets[0].clone(),
                    source_revision_hash: None,
                    activation_id: None
                },
                PersonaActiveRevision {
                    target: targets[1].clone(),
                    source_revision_hash: Some(hash.clone()),
                    activation_id: Some(event.activation_id.clone())
                },
                PersonaActiveRevision {
                    target: targets[2].clone(),
                    source_revision_hash: Some(hash),
                    activation_id: Some(event.activation_id)
                },
            ]
        );
    }

    #[test]
    fn boot_payload_distinguishes_shared_revision_from_broken_links() {
        let store = store("boot-payload");
        let hash = "a".repeat(64);
        let revision = revision(&hash, "alfonso", 1);
        store
            .commit_persona_activation(&activation(
                vec![revision.clone()],
                ["agent:one", "agent:two"]
                    .into_iter()
                    .map(|target| PersonaPointerWrite {
                        target: target.into(),
                        role: "alfonso".into(),
                        source_revision_hash: hash.clone(),
                    })
                    .collect(),
            ))
            .unwrap();
        assert_eq!(
            store.active_persona_boot_payload("agent:missing").unwrap(),
            None
        );
        for target in ["agent:one", "agent:two"] {
            assert_eq!(
                store.active_persona_boot_payload(target).unwrap(),
                Some((hash.clone(), Some(revision.payload_json.clone())))
            );
        }
        store
            .with_conn(|conn| {
                conn.pragma_update(None, "foreign_keys", false)?;
                conn.execute("DELETE FROM persona_source_content", [])?;
                conn.pragma_update(None, "foreign_keys", true)
            })
            .unwrap();
        assert!(store
            .active_persona_boot_payload("agent:one")
            .unwrap_err()
            .to_string()
            .contains("missing persona source digest"));
        store
            .with_conn(|conn| {
                conn.pragma_update(None, "foreign_keys", false)?;
                conn.execute("DELETE FROM persona_source_revision", [])?;
                conn.pragma_update(None, "foreign_keys", true)
            })
            .unwrap();
        assert_eq!(
            store.active_persona_boot_payload("agent:two").unwrap(),
            Some((hash, None))
        );
    }

    #[test]
    fn catalog_revisions_share_byte_exact_templates_and_refuse_missing_digest() {
        let store = store("source-content");
        let mut first = revision("first", "mason", 1);
        first.template_bundle_json =
            "{\r\n \"entry\":\"main\", \"sources\":{\"main\":\"é\\u0000\"}\r\n}\n".into();
        let mut second = first.clone();
        second.source_revision_hash = "second".into();
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                insert_revisions(&tx, &[first.clone(), second.clone()])?;
                tx.commit()
            })
            .unwrap();
        for hash in ["first", "second"] {
            assert_eq!(
                store
                    .persona_revision(hash)
                    .unwrap()
                    .unwrap()
                    .template_bundle_json
                    .as_bytes(),
                first.template_bundle_json.as_bytes()
            );
        }
        store
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM persona_source_content", [], |row| row
                        .get::<_, i64>(0))?,
                    1
                );
                conn.pragma_update(None, "foreign_keys", false)?;
                conn.execute("DELETE FROM persona_source_content", [])?;
                conn.pragma_update(None, "foreign_keys", true)
            })
            .unwrap();
        assert!(store
            .persona_revision("first")
            .unwrap_err()
            .to_string()
            .contains("missing persona source digest"));
    }

    #[test]
    fn template_bundle_validation_keeps_sqlite_json_semantics() {
        let store = store("source-json-validation");
        let mut valid = revision("sqlite-json", "mason", 1);
        valid.template_bundle_json = r#"{"large":1e1000,"escaped":"\ud800"}"#.into();
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                insert_revisions(&tx, &[valid.clone()])?;
                tx.commit()
            })
            .unwrap();
        assert_eq!(
            store
                .persona_revision("sqlite-json")
                .unwrap()
                .unwrap()
                .template_bundle_json,
            valid.template_bundle_json
        );
        valid.source_revision_hash = "invalid-json".into();
        valid.template_bundle_json = "not JSON".into();
        let error = store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                insert_revisions(&tx, &[valid])?;
                tx.commit()
            })
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("CHECK constraint failed: json_valid(template_bundle_json)"));
        assert!(store.persona_revision("invalid-json").unwrap().is_none());
    }

    #[test]
    fn global_scope_contains_agents_with_and_without_active_revision() {
        let store = store("global-fleet");
        insert_head(&store, "agent-active", "project-active");
        insert_head(&store, "agent-fresh", "project-fresh");
        let hash = "a".repeat(64);
        store
            .commit_persona_activation(&activation(
                vec![revision(&hash, "alfonso", 1)],
                vec![PersonaPointerWrite {
                    target: "agent:agent-active".into(),
                    role: "alfonso".into(),
                    source_revision_hash: hash,
                }],
            ))
            .unwrap();

        let targets = store
            .expand_persona_targets(&PersonaLedgerScope::Global)
            .unwrap();
        assert_eq!(
            targets
                .iter()
                .map(|target| target.target.as_str())
                .collect::<Vec<_>>(),
            ["agent:agent-active", "agent:agent-fresh"]
        );
    }

    #[test]
    fn global_expansion_includes_hirees_as_builtin_persona_targets() {
        let store = store("global-hiree-expansion");
        insert_head(&store, "agent-head", "project-one");
        insert_agent_role(&store, "agent-hiree", "project-one", "hiree");

        let expansion = store
            .expand_persona_targets_with_report(&PersonaLedgerScope::Global)
            .unwrap();
        assert_eq!(expansion.excluded_hirees, 0);
        assert_eq!(expansion.targets.len(), 2);
        assert_eq!(expansion.targets[0].target, "agent:agent-head");
        assert_eq!(expansion.targets[0].role, "swe-head");
        assert_eq!(expansion.targets[1].target, "agent:agent-hiree");
        assert_eq!(expansion.targets[1].role, "swe-head");
    }

    #[test]
    fn flush_is_one_transaction_across_pointers_and_history() {
        let store = store("atomic");
        let hash_a = "a".repeat(64);
        let hash_b = "b".repeat(64);
        let writes = vec![
            revision(&hash_a, "mason", 1),
            revision(&hash_b, "gather", 1),
        ];
        let changes = changes(&hash_a);
        let first = store
            .commit_persona_activation(&activation(writes.clone(), changes.clone()))
            .unwrap();
        assert_eq!(first.changes[0].old_source_revision_hash, None);
        assert_eq!(
            first
                .changes
                .iter()
                .map(|c| c.target.as_str())
                .collect::<Vec<_>>(),
            ["role:mason", "role:gather"]
        );

        let next_a = "c".repeat(64);
        let next_b = "d".repeat(64);
        let next_changes = vec![
            PersonaPointerWrite {
                target: "role:mason".into(),
                role: "mason".into(),
                source_revision_hash: next_a.clone(),
            },
            PersonaPointerWrite {
                target: "role:gather".into(),
                role: "gather".into(),
                source_revision_hash: next_b.clone(),
            },
        ];
        let mut failed = activation(
            vec![
                revision(&next_a, "mason", 2),
                revision(&next_b, "gather", 2),
            ],
            next_changes,
        );
        failed.fail_after_pointer_writes = Some(1);
        assert!(store.commit_persona_activation(&failed).is_err());
        assert_eq!(
            store.active_persona_revision("role:mason").unwrap(),
            Some(hash_a)
        );
        assert_eq!(
            store.active_persona_revision("role:gather").unwrap(),
            Some(hash_b)
        );
        let counts = store.persona_ledger_counts().unwrap();
        assert_eq!(counts["persona_activation_event"], 1);
        assert_eq!(counts["persona_activation_change"], 2);
        assert_eq!(counts["persona_source_revision"], 2);
    }

    #[test]
    fn exact_set_fence_distinguishes_malformed_from_stale_without_moving_pointers() {
        let store = store("fence");
        let hash = "a".repeat(64);
        let change = vec![PersonaPointerWrite {
            target: "role:mason".into(),
            role: "mason".into(),
            source_revision_hash: hash.clone(),
        }];
        let base = activation(vec![revision(&hash, "mason", 1)], change.clone());
        store.commit_persona_activation(&base).unwrap();

        let next = "b".repeat(64);
        let mut malformed = activation(
            vec![revision(&next, "mason", 2)],
            vec![PersonaPointerWrite {
                source_revision_hash: next.clone(),
                ..change[0].clone()
            }],
        );
        malformed.expected_active = Some(Vec::new());
        assert!(matches!(
            store.commit_persona_activation(&malformed),
            Err(PersonaLedgerError::Invalid(_))
        ));
        malformed.expected_active = Some(vec![ExpectedPersonaActive {
            target: "role:mason".into(),
            source_revision_hash: Some("f".repeat(64)),
        }]);
        assert_eq!(
            store.commit_persona_activation(&malformed),
            Err(PersonaLedgerError::StaleFence)
        );
        assert_eq!(
            store.active_persona_revision("role:mason").unwrap(),
            Some(hash)
        );
        let counts = store.persona_ledger_counts().unwrap();
        assert_eq!(counts["persona_activation_event"], 1);
        assert_eq!(counts["persona_source_revision"], 1);
    }

    #[test]
    fn rollback_appends_an_event_without_rewriting_history() {
        let store = store("rollback");
        let old = "a".repeat(64);
        let new = "b".repeat(64);
        let one = store
            .commit_persona_activation(&activation(
                vec![revision(&old, "mason", 1)],
                vec![PersonaPointerWrite {
                    target: "role:mason".into(),
                    role: "mason".into(),
                    source_revision_hash: old.clone(),
                }],
            ))
            .unwrap();
        store
            .commit_persona_activation(&activation(
                vec![revision(&new, "mason", 2)],
                vec![PersonaPointerWrite {
                    target: "role:mason".into(),
                    role: "mason".into(),
                    source_revision_hash: new.clone(),
                }],
            ))
            .unwrap();
        let rolled = store
            .rollback_persona_activation(&PersonaRollbackInput {
                actor_subject: "operator".into(),
                actor_id: "ses-primary".into(),
                targets: vec!["role:mason".into()],
                revision: PersonaRollbackRevision::ActivationId(one.activation_id.clone()),
                expected_active: vec![ExpectedPersonaActive {
                    target: "role:mason".into(),
                    source_revision_hash: Some(new),
                }],
                reason: "restore reviewed revision".into(),
                created_at: 3,
                fail_after_pointer_writes: None,
            })
            .unwrap();
        assert_ne!(rolled.activation_id, one.activation_id);
        assert_eq!(
            rolled.changes[0].old_source_revision_hash,
            Some("b".repeat(64))
        );
        assert_eq!(
            store.persona_ledger_counts().unwrap()["persona_activation_event"],
            3
        );
        assert_eq!(
            store
                .persona_activation_event(&one.activation_id)
                .unwrap()
                .unwrap(),
            one
        );
    }

    #[test]
    fn hiree_rollback_uses_swe_head_for_every_builtin_reference() {
        for reference in [None, Some("base"), Some("swe-head")] {
            let store = store("hiree-rollback");
            insert_agent_role(&store, "agent-hiree", "project-one", "hiree");
            store
                .set_agent_persona_ref("agent-hiree", reference, 1)
                .unwrap();
            let target = "agent:agent-hiree";
            let old = "a".repeat(64);
            let current = "b".repeat(64);
            for (at, hash) in [(1, &old), (2, &current)] {
                store
                    .commit_persona_activation(&activation(
                        vec![revision(hash, "swe-head", at)],
                        vec![PersonaPointerWrite {
                            target: target.into(),
                            role: "swe-head".into(),
                            source_revision_hash: hash.clone(),
                        }],
                    ))
                    .unwrap();
            }
            store
                .rollback_persona_activation(&PersonaRollbackInput {
                    actor_subject: "operator".into(),
                    actor_id: "ses-primary".into(),
                    targets: vec![target.into()],
                    revision: PersonaRollbackRevision::SourceRevisionHash(old.clone()),
                    expected_active: vec![ExpectedPersonaActive {
                        target: target.into(),
                        source_revision_hash: Some(current),
                    }],
                    reason: "restore reviewed revision".into(),
                    created_at: 3,
                    fail_after_pointer_writes: None,
                })
                .unwrap();
            assert_eq!(store.active_persona_revision(target).unwrap(), Some(old));
        }
    }

    #[test]
    fn empty_project_and_fresh_global_scopes_have_no_agent_targets() {
        let store = store("empty");
        assert!(store
            .expand_persona_targets(&PersonaLedgerScope::Project(
                "project-without-agents".into()
            ))
            .unwrap()
            .is_empty());
        assert!(store
            .expand_persona_targets(&PersonaLedgerScope::Global)
            .unwrap()
            .is_empty());
    }

    fn insert_turn_ledgers(store: &AlfonsoCoreStore, timestamps: &[i64]) {
        store
            .with_conn(|connection| {
                let tx = connection.unchecked_transaction()?;
                let hash = "a".repeat(64);
                insert_revisions(&tx, &[revision(&hash, "mason", 0)])?;
                for (index, at) in timestamps.iter().enumerate() {
                    tx.execute(
                        "INSERT INTO persona_served_material (
                            served_material_id, session_id, turn_id, activation_target,
                            source_revision_hash, context_hash, material_hash, served_at
                         ) VALUES (?1, 'session', ?2, 'role:mason', ?3, 'ctx', 'mat', ?4)",
                        params![format!("served-{index}"), format!("turn-{index}"), hash, at],
                    )?;
                    tx.execute(
                        "INSERT INTO persona_assembly_record (
                            assembly_record_id, session_id, turn_id, activation_target,
                            material_hash, suffix_sha256, assembled_at
                         ) VALUES (?1, 'session', ?2, 'role:mason', 'mat', 'suffix', ?3)",
                        params![format!("assembly-{index}"), format!("turn-{index}"), at],
                    )?;
                }
                tx.commit()
            })
            .unwrap();
    }

    #[test]
    fn retention_expires_per_turn_ledgers_after_fourteen_days() {
        let store = store("fourteen-days");
        let now = 200 * 86_400_000;
        let cutoff = now - 14 * 86_400_000;
        insert_turn_ledgers(&store, &[cutoff - 1, cutoff, now]);
        let report = store
            .run_persona_retention(PersonaRetentionConfig::default(), now)
            .unwrap();
        assert_eq!(report.served_material_deleted, 1);
        assert_eq!(report.assembly_records_deleted, 1);
        let counts = store.persona_ledger_counts().unwrap();
        assert_eq!(counts["persona_served_material"], 2);
        assert_eq!(counts["persona_assembly_record"], 2);
    }

    #[test]
    fn retention_drains_each_ledger_in_bounded_passes() {
        let store = store("bounded-retention");
        let now = 200 * 86_400_000;
        insert_turn_ledgers(
            &store,
            &vec![now - 31 * 86_400_000; PERSONA_RETENTION_BATCH_SIZE + 1],
        );
        let report = store
            .run_persona_retention(PersonaRetentionConfig::default(), now)
            .unwrap();
        assert_eq!(report.served_material_deleted, PERSONA_RETENTION_BATCH_SIZE);
        assert_eq!(
            report.assembly_records_deleted,
            PERSONA_RETENTION_BATCH_SIZE
        );
        let report = store
            .run_persona_retention(PersonaRetentionConfig::default(), now)
            .unwrap();
        assert_eq!(report.served_material_deleted, 1);
        assert_eq!(report.assembly_records_deleted, 1);
    }

    #[test]
    fn retention_bounds_revision_and_render_cache_cleanup() {
        let store = store("bounded-revisions");
        store
            .with_conn(|connection| {
                let tx = connection.unchecked_transaction()?;
                let digest = crate::persona_source_content::put(&tx, "{}")?;
                for index in 0..=PERSONA_RETENTION_BATCH_SIZE {
                    let hash = format!("{index:064x}");
                    tx.execute(
                        "INSERT INTO persona_source_revision VALUES (?1, 'mason', '{}', ?2, 0)",
                        params![hash, digest],
                    )?;
                    tx.execute(
                        "INSERT INTO persona_render_cache VALUES (?1, 'ctx', 'mat', 'bytes', 0)",
                        params![hash],
                    )?;
                }
                tx.commit()
            })
            .unwrap();
        let config = PersonaRetentionConfig::default();
        let now = 200 * 86_400_000;
        let report = store.run_persona_retention(config, now).unwrap();
        assert_eq!(report.render_cache_deleted, PERSONA_RETENTION_BATCH_SIZE);
        assert_eq!(report.revisions_deleted, PERSONA_RETENTION_BATCH_SIZE);
        let report = store.run_persona_retention(config, now).unwrap();
        assert_eq!(report.render_cache_deleted, 1);
        assert_eq!(report.revisions_deleted, 1);
    }

    #[test]
    fn retention_prunes_old_unserved_renders_of_an_active_revision_in_bounded_passes() {
        let store = store("bounded-active-renders");
        let day = 86_400_000;
        let now = 120 * day;
        let revision = "a".repeat(64);
        store.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let digest = crate::persona_source_content::put(&tx, "{}")?;
            tx.execute("INSERT INTO persona_source_revision VALUES (?1, 'mason', '{}', ?2, 0)", params![revision, digest])?;
            tx.execute("INSERT INTO persona_activation_event VALUES ('activation', 'operator', 'session', 'global', 1, 'activate')", [])?;
            tx.execute("INSERT INTO persona_activation_change VALUES ('activation', 0, 'role:mason', 'mason', NULL, ?1)", params![revision])?;
            tx.execute("INSERT INTO persona_active_revision VALUES ('role:mason', 'mason', ?1, 'activation', 1)", params![revision])?;
            for index in 0..=PERSONA_RETENTION_BATCH_SIZE {
                tx.execute("INSERT INTO persona_render_cache VALUES (?1, ?2, 'mat', 'old', 0)", params![revision, format!("ctx-{index}")])?;
            }
            tx.execute("INSERT INTO persona_render_cache VALUES (?1, 'served', 'mat', 'served bytes', 0)", params![revision])?;
            tx.execute("INSERT INTO persona_render_cache VALUES (?1, 'new', 'mat', 'new bytes', ?2)", params![revision, now - 13 * day])?;
            tx.execute("INSERT INTO persona_served_material (served_material_id, invocation_id, activation_target, source_revision_hash, context_hash, material_hash, served_at) VALUES ('serve', 'call', 'role:mason', ?1, 'served', 'mat', ?2)", params![revision, now - day])?;
            tx.commit()
        }).unwrap();

        let config = PersonaRetentionConfig::default();
        let first = store.run_persona_retention(config, now).unwrap();
        assert_eq!(first.render_cache_deleted, PERSONA_RETENTION_BATCH_SIZE);
        let second = store.run_persona_retention(config, now).unwrap();
        assert_eq!(second.render_cache_deleted, 1);
        assert_eq!(first.revisions_deleted + second.revisions_deleted, 0);
        assert!(store.persona_render(&revision, "new").unwrap().is_some());
        let correlation = PersonaServeCorrelation::Invocation {
            invocation_id: "call".into(),
        };
        let served = store
            .persona_served_material(&correlation, "role:mason")
            .unwrap()
            .unwrap();
        assert_eq!(served.bytes_utf8, "served bytes");
    }

    #[test]
    fn retention_never_deletes_referenced_revisions_and_honors_config() {
        let store = store("retention");
        let now = 200 * 86_400_000;
        let old_at = now - 100 * 86_400_000;
        let hashes = ["a", "b", "d", "e", "f", "0", "1", "2"].map(|letter| letter.repeat(64));
        store.with_conn(|connection| {
            let digest = crate::persona_source_content::put(connection, "{}")?;
            for (index, hash) in hashes.iter().enumerate() {
                let created_at = if index == 5 {
                    now - 10 * 86_400_000
                } else {
                    old_at
                };
                connection.execute(
                    "INSERT INTO persona_source_revision (source_revision_hash, role, payload_json, template_bundle_digest, created_at) VALUES (?1, 'mason', '{}', ?3, ?2)",
                    params![hash, created_at, digest],
                )?;
                connection.execute(
                    "INSERT INTO persona_render_cache VALUES (?1, 'ctx', 'mat', 'bytes', ?2)",
                    params![hash, created_at],
                )?;
            }
            connection.execute("INSERT INTO persona_activation_event VALUES ('event-retained', 'operator', 'session', 'global', 1, 'retain')", [])?;
            connection.execute("INSERT INTO persona_activation_change VALUES ('event-retained', 0, 'role:mason', 'mason', ?1, ?2)", params![hashes[7], hashes[2]])?;
            connection.execute("INSERT INTO persona_active_revision VALUES ('role:active', 'mason', ?1, 'event-retained', 1)", params![hashes[6]])?;
            connection.execute("INSERT INTO persona_served_material (served_material_id, session_id, turn_id, invocation_id, activation_target, source_revision_hash, context_hash, material_hash, served_at) VALUES ('served-retained', 'session', 'turn', NULL, 'role:mason', ?1, 'ctx', 'mat', ?2)", params![hashes[3], now - 86_400_000])?;
            connection.execute("INSERT INTO persona_served_material (served_material_id, session_id, turn_id, invocation_id, activation_target, source_revision_hash, context_hash, material_hash, served_at) VALUES ('served-expired', 'session', 'turn-2', NULL, 'role:mason', ?1, 'ctx', 'mat', ?2)", params![hashes[0], now - 31 * 86_400_000])?;
            Ok(())
        }).unwrap();
        let report = store
            .run_persona_retention(PersonaRetentionConfig::default(), now)
            .unwrap();
        assert_eq!(report.served_material_deleted, 1);
        assert_eq!(report.render_cache_deleted, 6);
        assert_eq!(report.revisions_deleted, 3);
        for hash in hashes[2..=3].iter().chain(hashes[6..=7].iter()) {
            assert!(store.with_conn(|connection| connection.query_row("SELECT EXISTS(SELECT 1 FROM persona_source_revision WHERE source_revision_hash = ?1)", params![hash], |row| row.get::<_, bool>(0))).unwrap());
        }
        assert!(!store.with_conn(|connection| connection.query_row("SELECT EXISTS(SELECT 1 FROM persona_source_revision WHERE source_revision_hash = ?1)", params![hashes[0]], |row| row.get::<_, bool>(0))).unwrap());
        assert!(!store.with_conn(|connection| connection.query_row("SELECT EXISTS(SELECT 1 FROM persona_source_revision WHERE source_revision_hash = ?1)", params![hashes[4]], |row| row.get::<_, bool>(0))).unwrap());
        assert!(store.with_conn(|connection| connection.query_row("SELECT EXISTS(SELECT 1 FROM persona_source_revision WHERE source_revision_hash = ?1)", params![hashes[5]], |row| row.get::<_, bool>(0))).unwrap());

        let clamped = PersonaRetentionConfig::from_json(
            &serde_json::json!({"retention": {"persona_revision_days": 1}}),
        )
        .unwrap();
        assert_eq!(clamped.revision_days, Some(3));
        let before = store.persona_ledger_counts().unwrap();
        let disabled = PersonaRetentionConfig {
            enabled: false,
            ..Default::default()
        };
        assert_eq!(
            store.run_persona_retention(disabled, now).unwrap(),
            PersonaRetentionReport::default()
        );
        assert_eq!(store.persona_ledger_counts().unwrap(), before);
    }
}

#[cfg(test)]
mod assembly_tests {
    use super::*;
    use crate::dev_descriptor;

    fn store(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
        let dir = crate::ScratchDir::new(&format!("persona-assembly-{label}"));
        let store = crate::open_migrated_for_tests(&dev_descriptor(
            &format!("persona-assembly-{label}"),
            dir.join("assembly.sqlite").to_string_lossy(),
        ))
        .unwrap();
        (dir, store)
    }

    #[test]
    fn recording_assembly_leaves_expiration_to_bounded_maintenance() {
        let (_dir, store) = store("maintenance-only");
        for (index, at) in [0, 31 * 86_400_000].into_iter().enumerate() {
            store
                .record_persona_assembly(&PersonaAssemblyInput {
                    correlation: PersonaServeCorrelation::Session {
                        session_id: "session".into(),
                        turn_id: format!("turn-{index}"),
                    },
                    activation_target: "role:mason".into(),
                    material_hash: "a".repeat(64),
                    suffix_sha256: "b".repeat(64),
                    assembled_at: at,
                })
                .unwrap();
        }
        assert_eq!(
            store.persona_ledger_counts().unwrap()["persona_assembly_record"],
            2
        );
        let report = store
            .run_persona_retention(PersonaRetentionConfig::default(), 31 * 86_400_000)
            .unwrap();
        assert_eq!(report.assembly_records_deleted, 1);
    }

    #[test]
    fn repeated_assembly_correlations_return_the_original_without_a_second_row() {
        let (_dir, store) = store("idempotency");
        for (index, correlation) in [
            PersonaServeCorrelation::Session {
                session_id: "session-1".into(),
                turn_id: "turn-1".into(),
            },
            PersonaServeCorrelation::Invocation {
                invocation_id: "invocation-1".into(),
            },
        ]
        .into_iter()
        .enumerate()
        {
            let first = store
                .record_persona_assembly(&PersonaAssemblyInput {
                    correlation: correlation.clone(),
                    activation_target: format!("role:mason-{index}"),
                    material_hash: "a".repeat(64),
                    suffix_sha256: "b".repeat(64),
                    assembled_at: 100,
                })
                .unwrap();
            let repeated = store
                .record_persona_assembly(&PersonaAssemblyInput {
                    correlation: correlation.clone(),
                    activation_target: format!("role:mason-{index}"),
                    material_hash: "a".repeat(64),
                    suffix_sha256: "b".repeat(64),
                    assembled_at: 200,
                })
                .unwrap();
            assert_eq!(repeated, first);
            assert!(store
                .record_persona_assembly(&PersonaAssemblyInput {
                    correlation,
                    activation_target: format!("role:mason-{index}"),
                    material_hash: "c".repeat(64),
                    suffix_sha256: "d".repeat(64),
                    assembled_at: 200,
                })
                .unwrap_err()
                .to_string()
                .contains("persona_assembly_identity_conflict"));
        }
        assert_eq!(
            store.persona_ledger_counts().unwrap()["persona_assembly_record"],
            2
        );
    }
}

#[cfg(test)]
mod serve_boundary_tests {
    use super::*;
    use crate::dev_descriptor;

    fn store() -> AlfonsoCoreStore {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!("persona-serve-boundary-{nonce}.sqlite"));
        crate::open_migrated_for_tests(&dev_descriptor(
            &format!("persona-serve-boundary-{nonce}"),
            path.to_string_lossy(),
        ))
        .unwrap()
    }

    fn activate(store: &AlfonsoCoreStore, hash: &str, bytes: &str, at: i64) {
        store
            .commit_persona_activation(&PersonaActivationInput {
                actor_subject: "operator".into(),
                actor_id: "operator-session".into(),
                selector: "role:mason".into(),
                reason: "publish reviewed revision".into(),
                created_at: at,
                changes: vec![PersonaPointerWrite {
                    target: "role:mason".into(),
                    role: "mason".into(),
                    source_revision_hash: hash.into(),
                }],
                expected_active: None,
                revisions: vec![PersonaRevisionWrite {
                    source_revision_hash: hash.into(),
                    role: "mason".into(),
                    payload_json: r#"{"schema":"persona-source-revision/v1"}"#.into(),
                    template_bundle_json: r#"{"entry":"main","sources":{"main":"body"},"allowed_includes":[],"allowed_extends":[]}"#.into(),
                    created_at: at,
                }],
                renders: vec![PersonaRenderWrite {
                    source_revision_hash: hash.into(),
                    context_hash: "c".repeat(64),
                    material_hash: format!("{bytes}-material"),
                    bytes_utf8: bytes.into(),
                    created_at: at,
                }],
                fail_after_pointer_writes: None,
            })
            .unwrap();
    }

    #[test]
    fn serve_restores_a_render_pruned_between_read_and_publication() {
        let store = store();
        let hash = "a".repeat(64);
        activate(&store, &hash, "original", 1);
        let prepared = store
            .persona_render(&hash, &"c".repeat(64))
            .unwrap()
            .unwrap();
        let now = 15 * 86_400_000;
        assert_eq!(
            store
                .run_persona_retention(PersonaRetentionConfig::default(), now)
                .unwrap()
                .render_cache_deleted,
            1
        );
        let correlation = PersonaServeCorrelation::Invocation {
            invocation_id: "call".into(),
        };
        let served = store
            .record_persona_serve_with_family(&correlation, "role:mason", prepared, None, None, now)
            .unwrap();
        assert_eq!(served.material_hash, "original-material");
        assert_eq!(served.bytes_utf8, "original");
        assert_eq!(
            store
                .persona_served_material(&correlation, "role:mason")
                .unwrap(),
            Some(served)
        );
    }

    #[test]
    fn correlation_target_mismatch_refuses_replay_publication_and_assembly() {
        let store = store();
        let hash = "a".repeat(64);
        activate(&store, &hash, "original", 1);
        let correlation = PersonaServeCorrelation::Session {
            session_id: "session".into(),
            turn_id: "turn".into(),
        };
        let first = store
            .record_persona_serve_with_family(
                &correlation,
                "role:mason",
                store
                    .persona_render(&hash, &"c".repeat(64))
                    .unwrap()
                    .unwrap(),
                Some("claude"),
                Some("rule"),
                2,
            )
            .unwrap();
        assert_eq!(first.model_family.as_deref(), Some("claude"));
        assert_eq!(first.model_family_source.as_deref(), Some("rule"));
        let expected = PersonaLedgerError::Invalid("persona_correlation_target_mismatch".into());
        assert_eq!(
            store
                .persona_served_material(&correlation, "role:other")
                .unwrap_err(),
            expected
        );
        assert_eq!(
            store
                .record_persona_serve(&correlation, "role:other", &hash, &"c".repeat(64), 3)
                .unwrap_err(),
            expected
        );
        assert_eq!(
            store
                .persona_served_material(&correlation, "role:mason")
                .unwrap(),
            Some(first)
        );
        let mut assembly = PersonaAssemblyInput {
            correlation,
            activation_target: "role:mason".into(),
            material_hash: "material".into(),
            suffix_sha256: "d".repeat(64),
            assembled_at: 3,
        };
        let original = store.record_persona_assembly(&assembly).unwrap();
        assembly.activation_target = "role:other".into();
        assert_eq!(
            store.record_persona_assembly(&assembly).unwrap_err(),
            expected
        );
        assembly.activation_target = "role:mason".into();
        assert_eq!(store.record_persona_assembly(&assembly).unwrap(), original);
        assert_eq!(
            store.persona_ledger_counts().unwrap()["persona_served_material"],
            1
        );
        assert_eq!(
            store.persona_ledger_counts().unwrap()["persona_assembly_record"],
            1
        );
    }

    #[test]
    fn flush_changes_material_exactly_at_the_next_turn_boundary() {
        let store = store();
        let first_hash = "a".repeat(64);
        let second_hash = "b".repeat(64);
        activate(&store, &first_hash, "first", 100);
        let first_turn = PersonaServeCorrelation::Session {
            session_id: "session-1".into(),
            turn_id: "turn-1".into(),
        };
        let first = store
            .record_persona_serve(&first_turn, "role:mason", &first_hash, &"c".repeat(64), 101)
            .unwrap();
        activate(&store, &second_hash, "second", 200);
        let repeated = store
            .record_persona_serve(
                &first_turn,
                "role:mason",
                &second_hash,
                &"c".repeat(64),
                201,
            )
            .unwrap();
        let next = store
            .record_persona_serve(
                &PersonaServeCorrelation::Session {
                    session_id: "session-1".into(),
                    turn_id: "turn-2".into(),
                },
                "role:mason",
                &second_hash,
                &"c".repeat(64),
                202,
            )
            .unwrap();
        assert_eq!(repeated.source_revision_hash, first.source_revision_hash);
        assert_eq!(repeated.bytes_utf8, "first");
        assert_eq!(next.source_revision_hash, second_hash);
        assert_eq!(next.bytes_utf8, "second");
    }

    #[test]
    fn an_already_recorded_serve_is_answered_without_entering_the_writer() {
        let store = store();
        let hash = "a".repeat(64);
        activate(&store, &hash, "first", 100);
        let fetch = PersonaServeCorrelation::Invocation {
            invocation_id: "system-text:scope:1:model:material".into(),
        };
        let first = store
            .record_persona_serve(&fetch, "role:mason", &hash, &"c".repeat(64), 101)
            .unwrap();
        let writers = store.writer_access_call_count();
        let again = store
            .record_persona_serve(&fetch, "role:mason", &hash, &"c".repeat(64), 102)
            .unwrap();
        assert_eq!(store.writer_access_call_count() - writers, 0);
        assert_eq!(again, first);
        assert_eq!(
            store.persona_ledger_counts().unwrap()["persona_served_material"],
            1
        );
    }

    #[test]
    fn served_material_records_the_workspace_prompt_digest_once() {
        let store = store();
        let hash = "a".repeat(64);
        activate(&store, &hash, "material", 100);
        let turn = |turn_id: &str| PersonaServeCorrelation::Session {
            session_id: "session-1".into(),
            turn_id: turn_id.into(),
        };
        for turn_id in ["turn-1", "turn-2"] {
            store
                .record_persona_serve(&turn(turn_id), "role:mason", &hash, &"c".repeat(64), 101)
                .unwrap();
        }
        assert_eq!(
            store
                .persona_served_workspace_digest(&turn("turn-1"), "role:mason")
                .unwrap(),
            None
        );
        let digest = "d".repeat(64);
        store
            .record_persona_served_workspace_digest(&turn("turn-1"), "role:mason", &digest)
            .unwrap();
        // The first stamp wins; a replayed turn cannot rewrite it.
        store
            .record_persona_served_workspace_digest(&turn("turn-1"), "role:mason", &"e".repeat(64))
            .unwrap();
        assert_eq!(
            store
                .persona_served_workspace_digest(&turn("turn-1"), "role:mason")
                .unwrap(),
            Some(digest)
        );
        assert_eq!(
            store
                .persona_served_workspace_digest(&turn("turn-2"), "role:mason")
                .unwrap(),
            None
        );
    }
}

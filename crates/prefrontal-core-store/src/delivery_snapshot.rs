//! Frozen review inputs for the latest accepted delivery of each execution generation.
//!
//! Snapshots are deliberately separate from mutable task lifecycle rows. A renderer can
//! therefore read the stored row without consulting a live worktree or worker session.

use rusqlite::{params, OptionalExtension, Row};
use std::collections::BTreeSet;

use crate::AlfonsoCoreStore;
use crate::{CoreConnection, CoreStoreError};

mod capture;
pub use capture::*;

pub const HYDRATION_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const HYDRATION_RETENTION_BATCH_MAX: usize = 128;

const HYDRATION_RETENTION_SQL: &str = include_str!("delivery_snapshot_hydration_retention.sql");
const HYDRATION_RETENTION_UPDATE_SQL: &str =
    "UPDATE delivery_snapshot SET hydration_manifest_json=NULL
     WHERE work_item_id=?1 AND execution_generation=?2 AND hydration_manifest_json IS NOT NULL
       AND EXISTS (SELECT 1 FROM work_items wi WHERE wi.id=?1
         AND wi.status IN ('done','cancelled')
         AND MAX(wi.updated_at,COALESCE(wi.completed_at,wi.updated_at)) < ?3)";

/// Keep hydration metadata only for changed paths, with a summary of the full sidecar.
/// The digest covers the original sidecar bytes, before filtering the manifest.
pub fn compact_hydration_manifest(
    mut manifest: serde_json::Value,
    full_bytes: &[u8],
    changed_paths: &BTreeSet<&str>,
) -> Option<serde_json::Value> {
    use sha2::{Digest, Sha256};
    let object = manifest.as_object_mut()?;
    if object.get("version")?.as_u64()? != 1 || object.contains_key("fullManifest") {
        return None;
    }
    object.get("roots")?.as_array()?;
    object.get("files")?.as_object()?;
    let arrays = [
        "roots",
        "ignoredLeaves",
        "fallbackIgnoredDirectories",
        "fallbackHiddenFiles",
    ];
    let maps = [
        "files",
        "contentDigests",
        "fileStamps",
        "linkTargets",
        "comparedStamps",
        "ignoredTreeIdentities",
    ];
    let mut counts = serde_json::Map::new();
    for field in arrays {
        let count = match object.get_mut(field) {
            Some(value) => {
                let paths = value.as_array_mut()?;
                let unique = paths
                    .iter()
                    .map(serde_json::Value::as_str)
                    .collect::<Option<BTreeSet<_>>>()?;
                *paths = unique.into_iter().map(|path| path.into()).collect();
                paths.len()
            }
            None => 0,
        };
        counts.insert(field.into(), count.into());
    }
    for field in maps {
        let count = match object.get(field) {
            Some(value) => value.as_object()?.len(),
            None => 0,
        };
        counts.insert(field.into(), count.into());
    }
    let contains_descendant = |root: &str| {
        changed_paths.iter().any(|path| {
            *path == root
                || path
                    .strip_prefix(root)
                    .is_some_and(|tail| tail.starts_with('/'))
        })
    };
    // Match the typed sidecar's serialization: omit empty optional collections
    // and cache-restoration metadata, retaining only delivery-scoped provenance.
    object.retain(|field, _| {
        field == "version" || arrays.contains(&field.as_str()) || maps.contains(&field.as_str())
    });
    for field in arrays {
        if let Some(value) = object.get_mut(field) {
            let paths = value.as_array_mut()?;
            paths.retain(|path| {
                let path = path.as_str().unwrap();
                if matches!(field, "roots" | "fallbackIgnoredDirectories") {
                    contains_descendant(path)
                } else {
                    changed_paths.contains(path)
                }
            });
            if paths.is_empty() && field != "roots" {
                object.remove(field);
            }
        }
    }
    for field in maps {
        if let Some(value) = object.get_mut(field) {
            let paths = value.as_object_mut()?;
            paths.retain(|path, _| {
                if field == "ignoredTreeIdentities" {
                    contains_descendant(path)
                } else {
                    changed_paths.contains(path.as_str())
                }
            });
            if paths.is_empty() && field != "files" {
                object.remove(field);
            }
        }
    }
    object.insert(
        "fullManifest".into(),
        serde_json::json!({
            "sha256": format!("{:x}", Sha256::digest(full_bytes)),
            "bytes": full_bytes.len(),
            "counts": counts,
        }),
    );
    Some(manifest)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliverySnapshotRow {
    pub work_item_id: String,
    pub execution_generation: i64,
    pub base_sha: String,
    pub head_sha: String,
    pub changed_paths_json: String,
    pub gate_entries_json: String,
    pub skip_reasons_json: String,
    pub hydration_manifest_json: Option<String>,
    pub internal_docs_json: String,
    pub file_fence_json: String,
    pub acceptance_criteria_text: String,
    pub symbol_outline_json: Option<String>,
    pub policy_digest: String,
    pub built_at_ms: i64,
}

/// Values frozen by a snapshot insert or an accepted-delivery refresh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewDeliverySnapshot {
    pub work_item_id: String,
    pub execution_generation: i64,
    pub base_sha: String,
    pub head_sha: String,
    pub changed_paths_json: String,
    pub gate_entries_json: String,
    pub skip_reasons_json: String,
    pub hydration_manifest_json: Option<String>,
    pub internal_docs_json: String,
    pub file_fence_json: String,
    pub acceptance_criteria_text: String,
    pub symbol_outline_json: Option<String>,
    pub policy_digest: String,
    pub built_at_ms: i64,
}

/// The launch and delivery records that supply one snapshot builder invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliverySnapshotBuildContext {
    pub work_item_id: String,
    pub execution_generation: i64,
    pub background_task_id: String,
    pub worktree_json: String,
    pub delivery_result_text: Option<String>,
    pub acceptance_criteria_text: String,
    pub file_fence_json: Option<String>,
    pub caps_json: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliverySnapshotStoreError {
    AlreadyExists {
        work_item_id: String,
        execution_generation: i64,
    },
    Store(String),
}

impl std::fmt::Display for DeliverySnapshotStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyExists {
                work_item_id,
                execution_generation,
            } => write!(
                f,
                "delivery snapshot already exists for {work_item_id} generation {execution_generation}"
            ),
            Self::Store(message) => write!(f, "delivery snapshot store: {message}"),
        }
    }
}

impl std::error::Error for DeliverySnapshotStoreError {}

fn store_err(error: impl std::fmt::Display) -> DeliverySnapshotStoreError {
    DeliverySnapshotStoreError::Store(error.to_string())
}

fn row_to_snapshot(
    connection: &rusqlite::Connection,
    row: &Row<'_>,
) -> rusqlite::Result<DeliverySnapshotRow> {
    Ok(DeliverySnapshotRow {
        work_item_id: row.get("work_item_id")?,
        execution_generation: row.get("execution_generation")?,
        base_sha: row.get("base_sha")?,
        head_sha: row.get("head_sha")?,
        changed_paths_json: row.get("changed_paths_json")?,
        gate_entries_json: row.get("gate_entries_json")?,
        skip_reasons_json: row.get("skip_reasons_json")?,
        hydration_manifest_json: row.get("hydration_manifest_json")?,
        internal_docs_json: crate::payload_archive::resolve_docs(
            connection,
            row.get("internal_docs_json")?,
            crate::payload_archive::optional_column(row, "internal_docs_archive_json")?,
            &format!(
                "snapshot={} generation={}",
                row.get::<_, String>("work_item_id")?,
                row.get::<_, i64>("execution_generation")?
            ),
        )?,
        file_fence_json: row.get("file_fence_json")?,
        acceptance_criteria_text: row.get("acceptance_criteria_text")?,
        symbol_outline_json: row.get("symbol_outline_json")?,
        policy_digest: row.get("policy_digest")?,
        built_at_ms: row.get("built_at_ms")?,
    })
}

fn same_frozen_inputs(
    connection: &rusqlite::Connection,
    input: &NewDeliverySnapshot,
) -> rusqlite::Result<bool> {
    let existing = connection.query_row(
        "SELECT internal_docs_json, internal_docs_archive_json FROM delivery_snapshot
         WHERE work_item_id=?1 AND execution_generation=?2
           AND base_sha=?3 AND head_sha=?4 AND changed_paths_json=?5
           AND gate_entries_json=?6 AND skip_reasons_json=?7 AND hydration_manifest_json IS ?8
           AND file_fence_json=?9 AND acceptance_criteria_text=?10 AND symbol_outline_json IS ?11
           AND policy_digest=?12 AND (internal_docs_archive_json IS NOT NULL OR internal_docs_json=?13)",
        params![input.work_item_id, input.execution_generation, input.base_sha, input.head_sha,
                input.changed_paths_json, input.gate_entries_json, input.skip_reasons_json,
                input.hydration_manifest_json, input.file_fence_json, input.acceptance_criteria_text,
                input.symbol_outline_json, input.policy_digest, input.internal_docs_json],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
    ).optional()?;
    match existing {
        None => Ok(false),
        Some((_, None)) => Ok(true),
        Some((inline, archive)) => {
            // Archive resolution can reorder JSON object keys. Compare document
            // values, including their contents, rather than the encoded strings.
            let docs = crate::payload_archive::resolve_docs(
                connection,
                inline,
                archive,
                &format!(
                    "snapshot={} generation={}",
                    input.work_item_id, input.execution_generation
                ),
            );
            // An unreadable archive is not a match; the refresh can replace it.
            Ok(docs
                .ok()
                .and_then(|raw| serde_json::from_str::<serde_json::Value>(&raw).ok())
                .is_some_and(|saved| {
                    serde_json::from_str(&input.internal_docs_json)
                        .is_ok_and(|new: serde_json::Value| saved == new)
                }))
        }
    }
}

impl AlfonsoCoreStore {
    /// Release old terminal hydration blobs in one bounded batch. Busy writers
    /// defer maintenance to the next tick instead of blocking review requests.
    /// The remaining frozen snapshot fields are never modified.
    pub fn prune_delivery_snapshot_hydration(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Option<usize>, CoreStoreError> {
        if self.is_read_only() || self.write_ledger_gate.try_lock().is_err() {
            return Ok(None);
        }
        let cutoff = now.saturating_sub(HYDRATION_RETENTION_MS);
        let candidates = self.with_read(|conn| {
            conn.prepare(HYDRATION_RETENTION_SQL)?
                .query_map(
                    params![cutoff, limit.clamp(1, HYDRATION_RETENTION_BATCH_MAX) as i64],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        if candidates.is_empty() {
            return Ok(Some(0));
        }
        let mut timing = self.access_timing.start_connection_named(
            "maintenance.delivery_snapshot_retention",
            crate::access_timing::AccessKind::Write,
        );
        let Ok(_writer) = self.write_ledger_gate.try_lock() else {
            return Ok(None);
        };
        let CoreConnection::ReadWrite(store) = &self.store else {
            return Ok(None);
        };
        store
            .with_conn(|conn| {
                crate::write_ledger::with_named_site(
                    "delivery_snapshot::prune_delivery_snapshot_hydration",
                    || {
                        let _held = timing.connection_acquired();
                        crate::request::writer_entered();
                        conn.busy_timeout(std::time::Duration::ZERO)?;
                        let result = (|| {
                            let tx = conn.unchecked_transaction()?;
                            let mut count = 0;
                            {
                                let mut update = tx.prepare(HYDRATION_RETENTION_UPDATE_SQL)?;
                                for (id, generation) in candidates {
                                    // A delivery can reopen or be re-cancelled after candidate discovery.
                                    // Recheck its current lifecycle before releasing review inputs.
                                    count += update.execute(params![id, generation, cutoff])?;
                                }
                            }
                            tx.commit()?;
                            Ok(count)
                        })();
                        let restore = conn.busy_timeout(std::time::Duration::from_secs(5));
                        if let Some(state) = &self.write_ledger_connection {
                            crate::write_ledger::sample(conn, state);
                        }
                        self.change_feed().publish_committed(conn);
                        restore?;
                        match result {
                            Ok(count) => Ok(Some(count)),
                            Err(rusqlite::Error::SqliteFailure(error, _))
                                if matches!(
                                    error.code,
                                    rusqlite::ErrorCode::DatabaseBusy
                                        | rusqlite::ErrorCode::DatabaseLocked
                                ) =>
                            {
                                Ok(None)
                            }
                            Err(error) => Err(error),
                        }
                    },
                )
            })
            .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Insert a frozen delivery snapshot without replacing an existing capture.
    /// Only a newly accepted delivery should use `refresh_delivery_snapshot` instead.
    pub fn insert_delivery_snapshot(
        &self,
        input: &NewDeliverySnapshot,
    ) -> Result<DeliverySnapshotRow, DeliverySnapshotStoreError> {
        self.write_delivery_snapshot(input, false, None)
    }

    /// Freeze the latest accepted delivery, replacing the previous capture for the
    /// same execution generation. Follow-up runs reuse that generation and may
    /// change ignored documents even when the branch head stays the same.
    pub fn refresh_delivery_snapshot(
        &self,
        input: &NewDeliverySnapshot,
    ) -> Result<DeliverySnapshotRow, DeliverySnapshotStoreError> {
        self.write_delivery_snapshot(input, true, None)
    }

    fn write_delivery_snapshot(
        &self,
        input: &NewDeliverySnapshot,
        replace: bool,
        capture: Option<&CaptureRequest>,
    ) -> Result<DeliverySnapshotRow, DeliverySnapshotStoreError> {
        let conflict = if replace {
            " ON CONFLICT(work_item_id, execution_generation) DO UPDATE SET
                base_sha=excluded.base_sha, head_sha=excluded.head_sha,
                changed_paths_json=excluded.changed_paths_json,
                gate_entries_json=excluded.gate_entries_json,
                skip_reasons_json=excluded.skip_reasons_json,
                hydration_manifest_json=excluded.hydration_manifest_json,
                file_fence_json=excluded.file_fence_json,
                acceptance_criteria_text=excluded.acceptance_criteria_text,
                symbol_outline_json=excluded.symbol_outline_json,
                policy_digest=excluded.policy_digest,
                built_at_ms=excluded.built_at_ms,
                internal_docs_json=excluded.internal_docs_json,
                internal_docs_archive_json=NULL"
        } else {
            ""
        };
        let write = self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            if let Some(request) = capture {
                request.publish(&tx, input)?;
            }
            if replace && same_frozen_inputs(&tx, input)? {
                return tx.commit();
            }
            tx.execute(
                &format!(
                    "INSERT INTO delivery_snapshot (
                    work_item_id, execution_generation, base_sha, head_sha,
                    changed_paths_json, gate_entries_json, skip_reasons_json,
                    hydration_manifest_json, file_fence_json, acceptance_criteria_text,
                    symbol_outline_json, policy_digest, built_at_ms, internal_docs_json
                 ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14
                 ){conflict}"
                ),
                params![
                    input.work_item_id,
                    input.execution_generation,
                    input.base_sha,
                    input.head_sha,
                    input.changed_paths_json,
                    input.gate_entries_json,
                    input.skip_reasons_json,
                    input.hydration_manifest_json,
                    input.file_fence_json,
                    input.acceptance_criteria_text,
                    input.symbol_outline_json,
                    input.policy_digest,
                    input.built_at_ms,
                    input.internal_docs_json,
                ],
            )?;
            if replace {
                crate::payload_archive::orphan_sweep::clear_doc_refs(
                    &tx,
                    &input.work_item_id,
                    input.execution_generation,
                )?;
            }
            tx.commit()
        });
        if let Err(error) = write {
            let message = error.to_string();
            if message.contains("UNIQUE constraint failed: delivery_snapshot.work_item_id, delivery_snapshot.execution_generation")
                || message.contains("PRIMARY KEY")
            {
                return Err(DeliverySnapshotStoreError::AlreadyExists {
                    work_item_id: input.work_item_id.clone(),
                    execution_generation: input.execution_generation,
                });
            }
            return Err(store_err(error));
        }
        self.get_delivery_snapshot(&input.work_item_id, input.execution_generation)?
            .ok_or_else(|| {
                DeliverySnapshotStoreError::Store(
                    "inserted delivery snapshot was not readable".into(),
                )
            })
    }

    pub fn get_delivery_snapshot(
        &self,
        work_item_id: &str,
        execution_generation: i64,
    ) -> Result<Option<DeliverySnapshotRow>, DeliverySnapshotStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT * FROM delivery_snapshot
                     WHERE work_item_id=?1 AND execution_generation=?2",
                    params![work_item_id, execution_generation],
                    |row| row_to_snapshot(connection, row),
                )
                .optional()
        })
        .map_err(store_err)
    }

    /// Read the launch and latest terminal-result records for a builder invocation.
    /// Dispatch rows provide the generation when available; directly linked legacy work
    /// executions use the supplied generation while still preserving one frozen key.
    pub fn delivery_snapshot_build_context(
        &self,
        work_item_id: &str,
        execution_generation: i64,
    ) -> Result<Option<DeliverySnapshotBuildContext>, DeliverySnapshotStoreError> {
        self.with_conn(|connection| {
            connection
                .query_row(
                    "SELECT wi.id,
                            COALESCE(
                              (SELECT bg_task_id FROM work_dispatch_intent
                               WHERE item_id=wi.id AND ordinal=?2
                               ORDER BY campaign_revision DESC, created_at DESC LIMIT 1),
                              (SELECT background_task_id FROM work_item_executions
                               WHERE work_item_id=wi.id ORDER BY created_at DESC LIMIT 1)
                            ) AS background_task_id,
                            t.worktree_json,
                            r.result_text,
                            COALESCE(wi.acceptance_criteria, ''),
                            wi.file_fence_json,
                            wi.caps_json
                     FROM work_items wi
                     LEFT JOIN manager_task t ON t.background_task_id=COALESCE(
                              (SELECT bg_task_id FROM work_dispatch_intent
                               WHERE item_id=wi.id AND ordinal=?2
                               ORDER BY campaign_revision DESC, created_at DESC LIMIT 1),
                              (SELECT background_task_id FROM work_item_executions
                               WHERE work_item_id=wi.id ORDER BY created_at DESC LIMIT 1)
                     )
                     LEFT JOIN manager_task_result r ON r.background_task_id=t.background_task_id
                       AND r.declaration_ordinal=(SELECT MAX(declaration_ordinal) FROM manager_task_result WHERE background_task_id=t.background_task_id)
                     WHERE wi.id=?1",
                    params![work_item_id, execution_generation],
                    |row| {
                        Ok(DeliverySnapshotBuildContext {
                            work_item_id: row.get(0)?,
                            execution_generation,
                            background_task_id: row.get(1)?,
                            worktree_json: row.get(2)?,
                            delivery_result_text: row.get(3)?,
                            acceptance_criteria_text: row.get(4)?,
                            file_fence_json: row.get(5)?,
                            caps_json: row.get(6)?,
                        })
                    },
                )
                .optional()
        })
        .map_err(store_err)
    }

    /// Old rows predate the execution binding. Don't borrow a slot that has
    /// since been assigned to a different execution.
    pub fn delivery_snapshot_key_for_execution(
        &self,
        background_task_id: &str,
    ) -> Result<Option<(String, i64)>, DeliverySnapshotStoreError> {
        self.with_read(|connection| {
            let binding = connection
                .query_row(
                    "SELECT work_item_id,execution_generation,state='captured' AND run_start=(
                         SELECT COALESCE(started_at,time_created) FROM manager_task WHERE background_task_id=?1
                     ) FROM delivery_capture WHERE background_task_id=?1",
                    params![background_task_id],
                    |row| Ok(((row.get(0)?, row.get(1)?), row.get::<_, bool>(2)?)),
                )
                .optional()?;
            if let Some((key, captured)) = binding {
                return Ok(captured.then_some(key));
            }
            let Some((item, slot)) = capture::execution_slot(connection, background_task_id)? else {
                return Ok(None);
            };
            let assigned: bool = connection.query_row(
                "SELECT EXISTS (SELECT 1 FROM delivery_capture WHERE work_item_id=?1 AND execution_generation=?2)",
                params![item, slot], |r| r.get(0),
            )?;
            Ok((!assigned && !capture::legacy_slot_ambiguous(connection, &item, slot, background_task_id)?)
                .then_some((item, slot)))
        })
        .map_err(store_err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dev_descriptor, open_migrated_for_tests};

    fn fresh_store(name: &str) -> AlfonsoCoreStore {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = crate::scratch_root().join(format!(
            "delivery-snapshot-{}-{nanos}-{name}.db",
            std::process::id()
        ));
        let module_id = format!("delivery-snapshot-test-{}-{nanos}", std::process::id());
        open_migrated_for_tests(&dev_descriptor(&module_id, path.to_string_lossy())).unwrap()
    }

    fn snapshot(head_sha: &str, hydration_manifest_json: Option<&str>) -> NewDeliverySnapshot {
        NewDeliverySnapshot {
            work_item_id: "wi_snapshot".into(),
            execution_generation: 2,
            base_sha: "base".into(),
            head_sha: head_sha.into(),
            changed_paths_json:
                r#"[{"path":"src/lib.rs","additions":1,"deletions":0,"binary":false}]"#.into(),
            gate_entries_json: r#"[{"name":"test","command":"cargo test","raw_output":[0,255]}]"#
                .into(),
            skip_reasons_json: "[]".into(),
            hydration_manifest_json: hydration_manifest_json.map(str::to_string),
            internal_docs_json: "[]".into(),
            file_fence_json: r#"["src/**"]"#.into(),
            acceptance_criteria_text: "tests pass".into(),
            symbol_outline_json: None,
            policy_digest: "digest".into(),
            built_at_ms: 123,
        }
    }

    #[test]
    fn delivery_snapshot_refuses_an_overwrite_and_preserves_the_first_row() {
        let store = fresh_store("immutable");
        store
            .insert_delivery_snapshot(&snapshot("head-first", None))
            .unwrap();

        let refusal = store
            .insert_delivery_snapshot(&snapshot("head-replaced", Some("{}")))
            .unwrap_err();
        assert_eq!(
            refusal,
            DeliverySnapshotStoreError::AlreadyExists {
                work_item_id: "wi_snapshot".into(),
                execution_generation: 2,
            }
        );
        let saved = store
            .get_delivery_snapshot("wi_snapshot", 2)
            .unwrap()
            .unwrap();
        assert_eq!(saved.head_sha, "head-first");
        assert_eq!(saved.hydration_manifest_json, None);
    }

    #[test]
    fn delivery_snapshot_refresh_replaces_all_fields_and_can_repeat_unchanged() {
        let store = fresh_store("refresh");
        store
            .refresh_delivery_snapshot(&snapshot("head-first", Some("{}")))
            .unwrap();
        let replacement = NewDeliverySnapshot {
            base_sha: "new-base".into(),
            changed_paths_json: "[]".into(),
            gate_entries_json: "[]".into(),
            skip_reasons_json: r#"["new skip"]"#.into(),
            internal_docs_json: r#"[{"path":"audits/new.md","size":3,"content_base64":"bmV3"}]"#
                .into(),
            file_fence_json: "null".into(),
            acceptance_criteria_text: "new acceptance".into(),
            symbol_outline_json: Some("{}".into()),
            policy_digest: "new-policy".into(),
            built_at_ms: 456,
            ..snapshot("head-second", None)
        };
        let saved = store.refresh_delivery_snapshot(&replacement).unwrap();
        assert_eq!(saved.base_sha, "new-base");
        assert_eq!(saved.head_sha, "head-second");
        assert_eq!(saved.changed_paths_json, "[]");
        assert_eq!(saved.gate_entries_json, "[]");
        assert_eq!(saved.skip_reasons_json, r#"["new skip"]"#);
        assert_eq!(saved.hydration_manifest_json, None);
        assert_eq!(saved.internal_docs_json, replacement.internal_docs_json);
        assert_eq!(saved.file_fence_json, "null");
        assert_eq!(saved.acceptance_criteria_text, "new acceptance");
        assert_eq!(saved.symbol_outline_json.as_deref(), Some("{}"));
        assert_eq!(saved.policy_digest, "new-policy");
        assert_eq!(saved.built_at_ms, 456);
        assert_eq!(
            store.refresh_delivery_snapshot(&replacement).unwrap(),
            saved
        );
        assert_eq!(
            store
                .get_delivery_snapshot("wi_snapshot", 2)
                .unwrap()
                .unwrap(),
            saved
        );
    }

    #[test]
    fn delivery_snapshot_refresh_skips_equal_inputs_but_not_hydration_changes() {
        let store = fresh_store("refresh-equality");
        let mut input = snapshot("same-head", Some("{}"));
        let first = store.refresh_delivery_snapshot(&input).unwrap();
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TABLE snapshot_updates (built_at_ms INTEGER NOT NULL);
             CREATE TRIGGER count_snapshot_update AFTER UPDATE ON delivery_snapshot
             BEGIN INSERT INTO snapshot_updates VALUES (NEW.built_at_ms); END;",
                )
            })
            .unwrap();
        let writes = || {
            store
                .with_read(|conn| {
                    conn.query_row("SELECT count(*) FROM snapshot_updates", [], |row| {
                        row.get::<_, i64>(0)
                    })
                })
                .unwrap()
        };
        input.built_at_ms += 1;
        assert_eq!(store.refresh_delivery_snapshot(&input).unwrap(), first);
        assert_eq!(writes(), 0);

        input.hydration_manifest_json = None;
        let updated = store.refresh_delivery_snapshot(&input).unwrap();
        assert_eq!(updated.built_at_ms, input.built_at_ms);
        assert_eq!(updated.hydration_manifest_json, None);
        assert_eq!(writes(), 1);
        input.built_at_ms += 1;
        assert_eq!(store.refresh_delivery_snapshot(&input).unwrap(), updated);
        assert_eq!(writes(), 1);
    }

    #[test]
    fn delivery_snapshot_keeps_absent_manifest_as_sql_null() {
        let store = fresh_store("manifest-null");
        store
            .insert_delivery_snapshot(&snapshot("head", None))
            .unwrap();
        let saved = store
            .get_delivery_snapshot("wi_snapshot", 2)
            .unwrap()
            .unwrap();
        assert_eq!(saved.hydration_manifest_json, None);
    }

    #[test]
    fn delivery_snapshot_reads_legacy_full_manifest_unchanged() {
        let store = fresh_store("legacy-full");
        let manifest = r#"{"version":1,"roots":["context"],"files":{"context/copied.txt":"copied","context/unrelated.txt":"unrelated"},"contentDigests":{"context/copied.txt":"digest"}}"#;
        store
            .insert_delivery_snapshot(&snapshot("head", Some(manifest)))
            .unwrap();
        let saved = store
            .get_delivery_snapshot("wi_snapshot", 2)
            .unwrap()
            .unwrap();
        assert_eq!(saved.hydration_manifest_json.as_deref(), Some(manifest));
    }

    #[test]
    fn hydration_retention_uses_the_present_manifest_index() {
        let store = fresh_store("retention-present-index");
        let plan = store
            .with_read(|conn| {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {}", HYDRATION_RETENTION_SQL))?
                    .query_map(params![1, 128], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert!(
            plan.iter()
                .any(|line| line.contains("USING INDEX delivery_snapshot_hydration_present_idx")),
            "{plan:?}"
        );
    }

    #[test]
    fn hydration_retention_seeks_terminal_age_without_reading_item_payloads() {
        let store = fresh_store("retention-age-index");
        store
            .with_read(|conn| {
                let plan = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {HYDRATION_RETENTION_SQL}"))?
                    .query_map(params![1, 128], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                // SQLite 3.54.1 reports the terminal-age seek as covering.
                println!("SQLite {} hydration retention:\n{}", rusqlite::version(), plan.join("\n"));
                assert!(
                    plan.iter().any(|line| line.contains(
                        "SEARCH wi USING COVERING INDEX work_items_hydration_retention_idx (<expr><?)"
                    )),
                    "{plan:?}"
                );
                assert!(plan.iter().all(|line| !line.contains("TEMP B-TREE")), "{plan:?}");
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn hydration_retention_discovers_candidates_without_writer_access() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let store = Arc::new(fresh_store("retention-reader"));
        let (ready, acquired) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let held_store = Arc::clone(&store);
        let holder = std::thread::spawn(move || {
            let CoreConnection::ReadWrite(backend) = &held_store.store else {
                panic!("expected writable fixture");
            };
            // Hold the connection without the maintenance gate: a gate-only check
            // would defer immediately and could hide discovery using the writer.
            backend
                .with_conn(|_| {
                    ready.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(30)).unwrap();
                    Ok(())
                })
                .unwrap();
        });
        acquired.recv_timeout(Duration::from_secs(30)).unwrap();
        let (finished, result) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            finished
                .send(store.prune_delivery_snapshot_hydration(i64::MAX, 128))
                .unwrap();
        });
        let completed = result.recv_timeout(Duration::from_secs(5));
        release.send(()).unwrap();
        holder.join().unwrap();
        worker.join().unwrap();
        assert_eq!(
            completed
                .expect("candidate discovery waited behind the writer")
                .unwrap(),
            Some(0)
        );
    }

    #[test]
    fn hydration_retention_caps_the_batch_and_rechecks_reopened_items() {
        let store = fresh_store("retention-cap");
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                          VALUES ('wi_snapshot','task','retention fixture','done',0,0)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        for generation in 0..=HYDRATION_RETENTION_BATCH_MAX {
            let mut row = snapshot("head", Some("{}"));
            row.execution_generation = generation as i64;
            store.insert_delivery_snapshot(&row).unwrap();
        }
        assert_eq!(
            store
                .prune_delivery_snapshot_hydration(i64::MAX, usize::MAX)
                .unwrap(),
            Some(HYDRATION_RETENTION_BATCH_MAX)
        );
        let candidates = store
            .with_read(|conn| {
                conn.prepare(HYDRATION_RETENTION_SQL)?
                    .query_map(params![i64::MAX, 128], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap();
        assert_eq!(candidates.len(), 1);
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE work_items SET status='open' WHERE id='wi_snapshot'",
                    [],
                )?;
                let (id, generation) = &candidates[0];
                assert_eq!(
                    conn.execute(
                        HYDRATION_RETENTION_UPDATE_SQL,
                        params![id, generation, i64::MAX]
                    )?,
                    0
                );
                Ok(())
            })
            .unwrap();
        assert!(store
            .get_delivery_snapshot(&candidates[0].0, candidates[0].1)
            .unwrap()
            .unwrap()
            .hydration_manifest_json
            .is_some());
    }

    #[test]
    fn hydration_retention_only_ages_old_closed_items_in_bounded_batches() {
        let store = fresh_store("retention");
        let now = 20 * HYDRATION_RETENTION_MS;
        let cutoff = now - HYDRATION_RETENTION_MS;
        let cases = [
            ("settled", "done", cutoff - 1, Some(cutoff - 1), true),
            ("discarded", "cancelled", cutoff - 1, None, true),
            ("rejected", "cancelled", cutoff - 2, None, true),
            (
                "recent-settled",
                "done",
                cutoff + 1,
                Some(cutoff + 1),
                false,
            ),
            ("recent-discarded", "cancelled", cutoff + 1, None, false),
            ("exact-cutoff", "done", cutoff, Some(cutoff), false),
            ("open", "open", cutoff - 1, None, false),
            ("running", "in_progress", cutoff - 1, None, false),
            (
                "rejected-reopened",
                "blocked",
                cutoff - 1,
                Some(cutoff - 1),
                false,
            ),
            (
                "recent-recancel",
                "cancelled",
                cutoff + 1,
                Some(cutoff - 1),
                false,
            ),
        ];
        for (id, status, updated, completed, _) in cases {
            store
                .with_conn(|conn| {
                    conn.execute(
                "INSERT INTO work_items(id,type,title,status,created_at,updated_at,completed_at)
                 VALUES (?1,'task','retention fixture',?2,0,?3,?4)",
                params![id, status, updated, completed],
            )
                })
                .unwrap();
            let mut row = snapshot(
                "head",
                Some(r#"{"version":1,"roots":[],"files":{"copied.txt":"fp"}}"#),
            );
            row.work_item_id = id.into();
            // Snapshot age alone cannot justify releasing hydration data: its work may be open.
            row.built_at_ms = 0;
            store.insert_delivery_snapshot(&row).unwrap();
        }
        // A missing work item does not establish that its snapshot is safe to prune.
        store
            .insert_delivery_snapshot(&snapshot("head", Some("{}")))
            .unwrap();
        assert_eq!(
            store.prune_delivery_snapshot_hydration(now, 2).unwrap(),
            Some(2)
        );
        assert_eq!(
            store.prune_delivery_snapshot_hydration(now, 2).unwrap(),
            Some(1)
        );
        assert_eq!(
            store.prune_delivery_snapshot_hydration(now, 2).unwrap(),
            Some(0)
        );
        for (id, _, _, _, pruned) in cases {
            let saved = store.get_delivery_snapshot(id, 2).unwrap().unwrap();
            assert_eq!(saved.hydration_manifest_json.is_none(), pruned, "{id}");
            assert_eq!(saved.head_sha, "head");
            assert_eq!(
                saved.changed_paths_json,
                snapshot("head", None).changed_paths_json
            );
        }
        assert!(store
            .get_delivery_snapshot("wi_snapshot", 2)
            .unwrap()
            .unwrap()
            .hydration_manifest_json
            .is_some());
    }

    #[test]
    fn hydration_retention_defers_busy_writers_and_restores_timeout() {
        let store = fresh_store("busy-retention");
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                          VALUES ('wi_snapshot','task','retention fixture','done',0,0)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        store
            .insert_delivery_snapshot(&snapshot("head", Some("{}")))
            .unwrap();
        {
            let _writer = store.write_ledger_gate.lock().unwrap();
            assert_eq!(
                store
                    .prune_delivery_snapshot_hydration(i64::MAX, 128)
                    .unwrap(),
                None
            );
        }
        let path: String = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT file FROM pragma_database_list WHERE name='main'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        let writer = rusqlite::Connection::open(path).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert_eq!(
            store
                .prune_delivery_snapshot_hydration(i64::MAX, 128)
                .unwrap(),
            None
        );
        let timeout: i64 = store
            .with_conn(|conn| conn.query_row("PRAGMA busy_timeout", [], |row| row.get(0)))
            .unwrap();
        assert_eq!(timeout, 5000);
        writer.execute_batch("ROLLBACK").unwrap();
        assert_eq!(
            store
                .prune_delivery_snapshot_hydration(i64::MAX, 128)
                .unwrap(),
            Some(1)
        );
    }
}

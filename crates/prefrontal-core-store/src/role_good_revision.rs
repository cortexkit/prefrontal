//! SQLite persistence for role good revision history and newest-good pointers.
//!
//! Good rows are keyed `(role id, resolution scope, composed source revision hash)`
//! with a newest-good pointer per `(role id, resolution scope)`.
//! Eviction removes oldest-serve-first for that scope only; the newest-good
//! pointer stays valid.

use prefrontal_core::store::role_good_revision::{
    RoleGoodRevisionRecord, RoleGoodRevisionStore, GOOD_REVISION_SERVED_AT_REFRESH_MS,
};
use rusqlite::{params, OptionalExtension};

use crate::AlfonsoCoreStore;

impl AlfonsoCoreStore {
    /// Persist the revision and return the durable serve time, which may be older
    /// than the incoming serve when an unchanged revision is not due for refresh.
    pub fn persist_role_good_revision_with_served_at(
        &self,
        record: &RoleGoodRevisionRecord,
    ) -> Result<i64, String> {
        let tier_hashes_json = serde_json::to_string(&record.tier_hashes)
            .map_err(|e| format!("failed to serialize tier_hashes: {e}"))?;

        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let digest = crate::persona_source_content::put(&tx, &record.composed_source_snapshot)?;
            tx.execute(
                "DELETE FROM role_good_revision_legacy
                 WHERE role_id=?1 AND resolution_scope=?2 AND source_revision_hash=?3",
                params![
                    record.role_id,
                    record.resolution_scope,
                    record.source_revision_hash
                ],
            )?;
            // Even a guarded INSERT on the history can advance its AUTOINCREMENT
            // sequence. Check for an unchanged publication before trying the upsert.
            let unchanged_at: Option<i64> = tx
                .query_row(
                    "SELECT g.served_at FROM role_good_revision g
                 JOIN role_newest_good n USING (role_id, resolution_scope, source_revision_hash)
                 WHERE g.role_id=?1 AND g.resolution_scope=?2 AND g.source_revision_hash=?3
                   AND g.tier_hashes_json=?4 AND g.contract_hash=?5 AND g.rendered_digest=?6
                   AND g.composed_source_digest=?7",
                    params![
                        record.role_id,
                        record.resolution_scope,
                        record.source_revision_hash,
                        tier_hashes_json,
                        record.contract_hash,
                        record.rendered_digest,
                        digest
                    ],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(previous) = unchanged_at {
                let mut served_at = previous;
                if record.served_at.saturating_sub(previous) >= GOOD_REVISION_SERVED_AT_REFRESH_MS {
                    // Retired-role fallback ranks scopes by served_at. Neither the
                    // publication tie-break nor the newest-in-scope pointer changed.
                    tx.execute(
                        "UPDATE role_good_revision SET served_at=?4
                         WHERE role_id=?1 AND resolution_scope=?2 AND source_revision_hash=?3",
                        params![
                            record.role_id,
                            record.resolution_scope,
                            record.source_revision_hash,
                            record.served_at
                        ],
                    )?;
                    served_at = record.served_at;
                }
                tx.commit()?;
                return Ok(served_at);
            }
            tx.execute(
                "INSERT INTO role_good_revision (
                    role_id, resolution_scope, source_revision_hash,
                    tier_hashes_json, contract_hash, rendered_digest,
                    composed_source_digest, served_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                ON CONFLICT(role_id, resolution_scope, source_revision_hash) DO UPDATE SET
                    publication_order = excluded.publication_order,
                    tier_hashes_json = excluded.tier_hashes_json,
                    contract_hash = excluded.contract_hash,
                    rendered_digest = excluded.rendered_digest,
                    composed_source_digest = excluded.composed_source_digest,
                    served_at = excluded.served_at",
                params![
                    record.role_id,
                    record.resolution_scope,
                    record.source_revision_hash,
                    tier_hashes_json,
                    record.contract_hash,
                    record.rendered_digest,
                    digest,
                    record.served_at,
                ],
            )?;

            tx.execute(
                "INSERT INTO role_newest_good (
                    role_id, resolution_scope, source_revision_hash, updated_at
                ) VALUES (?1, ?2, ?3, ?4)
                ON CONFLICT(role_id, resolution_scope) DO UPDATE SET
                    source_revision_hash = excluded.source_revision_hash,
                    updated_at = excluded.updated_at",
                params![
                    record.role_id,
                    record.resolution_scope,
                    record.source_revision_hash,
                    record.served_at,
                ],
            )?;

            tx.commit()?;
            prefrontal_core::write_ledger::credit(
                prefrontal_core::write_ledger::Domain::LastGoodCaches,
                "",
                (tier_hashes_json.len() + record.composed_source_snapshot.len()) as u64,
                0,
            );
            Ok(record.served_at)
        })
        .map_err(|e| e.to_string())
    }
}

impl RoleGoodRevisionStore for AlfonsoCoreStore {
    fn persist_role_good_revision(&self, record: &RoleGoodRevisionRecord) -> Result<(), String> {
        self.persist_role_good_revision_with_served_at(record)
            .map(|_| ())
    }

    fn get_role_good_revision(
        &self,
        role_id: &str,
        resolution_scope: &str,
        source_revision_hash: &str,
    ) -> Result<Option<RoleGoodRevisionRecord>, String> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT role_id, resolution_scope, source_revision_hash,
                        tier_hashes_json, contract_hash, rendered_digest,
                        composed_source_snapshot, served_at
                 FROM role_good_revision_resolved
                 WHERE role_id = ?1 AND resolution_scope = ?2 AND source_revision_hash = ?3",
                params![role_id, resolution_scope, source_revision_hash],
                |row| {
                    let tier_hashes_json: String = row.get(3)?;
                    let tier_hashes: Vec<(String, String)> =
                        serde_json::from_str(&tier_hashes_json).unwrap_or_default();
                    Ok(RoleGoodRevisionRecord {
                        role_id: row.get(0)?,
                        resolution_scope: row.get(1)?,
                        source_revision_hash: row.get(2)?,
                        tier_hashes,
                        contract_hash: row.get(4)?,
                        rendered_digest: row.get(5)?,
                        composed_source_snapshot: crate::persona_source_content::required_source(
                            row, 6,
                        )?,
                        served_at: row.get(7)?,
                    })
                },
            )
            .optional()
        })
        .map_err(|e| e.to_string())
    }

    fn list_role_good_revisions(
        &self,
        role_id: &str,
        resolution_scope: &str,
    ) -> Result<Vec<RoleGoodRevisionRecord>, String> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare(
                "SELECT role_id, resolution_scope, source_revision_hash,
                        tier_hashes_json, contract_hash, rendered_digest,
                        composed_source_snapshot, served_at
                 FROM role_good_revision_resolved
                 WHERE role_id = ?1 AND resolution_scope = ?2
                 ORDER BY served_at DESC, publication_order DESC",
            )?;
            let rows = stmt.query_map(params![role_id, resolution_scope], |row| {
                let tier_hashes_json: String = row.get(3)?;
                let tier_hashes: Vec<(String, String)> =
                    serde_json::from_str(&tier_hashes_json).unwrap_or_default();
                Ok(RoleGoodRevisionRecord {
                    role_id: row.get(0)?,
                    resolution_scope: row.get(1)?,
                    source_revision_hash: row.get(2)?,
                    tier_hashes,
                    contract_hash: row.get(4)?,
                    rendered_digest: row.get(5)?,
                    composed_source_snapshot: crate::persona_source_content::required_source(
                        row, 6,
                    )?,
                    served_at: row.get(7)?,
                })
            })?;
            let mut result = Vec::new();
            for r in rows {
                result.push(r?);
            }
            Ok(result)
        })
        .map_err(|e| e.to_string())
    }

    fn newest_role_good_any_scope(
        &self,
        role_id: &str,
    ) -> Result<Option<RoleGoodRevisionRecord>, String> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT role_id, resolution_scope, source_revision_hash,
                        tier_hashes_json, contract_hash, rendered_digest,
                        composed_source_snapshot, served_at
                 FROM role_good_revision_resolved
                 WHERE role_id = ?1
                 ORDER BY served_at DESC, publication_order DESC
                 LIMIT 1",
                params![role_id],
                |row| {
                    let tier_hashes_json: String = row.get(3)?;
                    let tier_hashes: Vec<(String, String)> =
                        serde_json::from_str(&tier_hashes_json).unwrap_or_default();
                    Ok(RoleGoodRevisionRecord {
                        role_id: row.get(0)?,
                        resolution_scope: row.get(1)?,
                        source_revision_hash: row.get(2)?,
                        tier_hashes,
                        contract_hash: row.get(4)?,
                        rendered_digest: row.get(5)?,
                        composed_source_snapshot: crate::persona_source_content::required_source(
                            row, 6,
                        )?,
                        served_at: row.get(7)?,
                    })
                },
            )
            .optional()
        })
        .map_err(|e| e.to_string())
    }

    fn get_newest_role_good(
        &self,
        role_id: &str,
        resolution_scope: &str,
    ) -> Result<Option<RoleGoodRevisionRecord>, String> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT g.role_id, g.resolution_scope, g.source_revision_hash,
                        g.tier_hashes_json, g.contract_hash, g.rendered_digest,
                        g.composed_source_snapshot, g.served_at
                 FROM role_newest_good n
                 JOIN role_good_revision_resolved g
                   ON n.role_id = g.role_id
                  AND n.resolution_scope = g.resolution_scope
                  AND n.source_revision_hash = g.source_revision_hash
                 WHERE n.role_id = ?1 AND n.resolution_scope = ?2",
                params![role_id, resolution_scope],
                |row| {
                    let tier_hashes_json: String = row.get(3)?;
                    let tier_hashes: Vec<(String, String)> =
                        serde_json::from_str(&tier_hashes_json).unwrap_or_default();
                    Ok(RoleGoodRevisionRecord {
                        role_id: row.get(0)?,
                        resolution_scope: row.get(1)?,
                        source_revision_hash: row.get(2)?,
                        tier_hashes,
                        contract_hash: row.get(4)?,
                        rendered_digest: row.get(5)?,
                        composed_source_snapshot: crate::persona_source_content::required_source(
                            row, 6,
                        )?,
                        served_at: row.get(7)?,
                    })
                },
            )
            .optional()
        })
        .map_err(|e| e.to_string())
    }

    fn evict_oldest_good_revisions(
        &self,
        role_id: &str,
        resolution_scope: &str,
        cap: usize,
    ) -> Result<Vec<String>, String> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            // A zero cap still retains the published newest-good row. Selection and
            // deletion share a transaction so the pointer cannot move between them.
            let evicted = {
                let mut stmt = tx.prepare(
                    "SELECT source_revision_hash FROM role_good_revision_resolved g
                     WHERE role_id = ?1 AND resolution_scope = ?2
                       AND NOT EXISTS (
                           SELECT 1 FROM role_newest_good n
                           WHERE n.role_id = g.role_id AND n.resolution_scope = g.resolution_scope
                             AND n.source_revision_hash = g.source_revision_hash
                       )
                     ORDER BY served_at ASC, publication_order ASC
                     LIMIT MAX(0, (SELECT COUNT(*) FROM role_good_revision_resolved
                                   WHERE role_id = ?1 AND resolution_scope = ?2) - ?3)",
                )?;
                let rows = stmt.query_map(
                    params![role_id, resolution_scope, cap.max(1) as i64],
                    |row| row.get::<_, String>(0),
                )?;
                rows.collect::<Result<Vec<_>, _>>()?
            };
            for source_hash in &evicted {
                tx.execute(
                    "DELETE FROM role_good_revision_legacy
                     WHERE role_id = ?1 AND resolution_scope = ?2 AND source_revision_hash = ?3",
                    params![role_id, resolution_scope, source_hash],
                )?;
                tx.execute(
                    "DELETE FROM role_good_revision
                     WHERE role_id = ?1 AND resolution_scope = ?2 AND source_revision_hash = ?3",
                    params![role_id, resolution_scope, source_hash],
                )?;
            }
            tx.commit()?;
            Ok(evicted)
        })
        .map_err(|e| e.to_string())
    }

    fn clear_role_good_revisions(&self) -> Result<(), String> {
        self.with_conn(|conn| {
            conn.execute("DELETE FROM role_good_revision_legacy", [])?;
            conn.execute("DELETE FROM role_good_revision", [])?;
            conn.execute("DELETE FROM role_newest_good", [])?;
            Ok(())
        })
        .map_err(|e| e.to_string())
    }
}

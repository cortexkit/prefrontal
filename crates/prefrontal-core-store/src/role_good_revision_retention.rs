//! Reclaim history keyed by a managed worker checkout rather than a project.

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::time::Instant;

use crate::retention_writer_budget::{apply_prefix, WRITE_BUDGET};
use crate::startup_indexes::{
    CHECKOUT_ROLE_LEGACY, CHECKOUT_ROLE_POINTERS, CHECKOUT_ROLE_REVISIONS,
};
use crate::{AlfonsoCoreStore, CoreStoreError};

// Normal resolution scopes are tuples. Only the retired-role fallback, which
// searches across scopes, should see a row saved under this name.
const ARCHIVED_SCOPE: &str = "retired-role-fallback";
const REVISION_TABLES: [&str; 2] = ["role_good_revision", "role_good_revision_legacy"];

const REVISION_PAGE: &str = "
    SELECT publication_order, role_id, resolution_scope, 1
    FROM role_good_revision INDEXED BY role_good_revision_checkout_retention_idx
    WHERE publication_order > ?1
      AND resolution_scope GLOB '(base, *, project:*/cortexkit/alfonso/worktrees/*)'
    UNION ALL
    SELECT publication_order, role_id, resolution_scope, 1
    FROM role_good_revision_legacy INDEXED BY role_good_revision_legacy_checkout_retention_idx
    WHERE publication_order > ?1
      AND resolution_scope GLOB '(base, *, project:*/cortexkit/alfonso/worktrees/*)'
    ORDER BY publication_order LIMIT ?2";

macro_rules! orphan_pointer {
    () => {
        "NOT EXISTS (SELECT 1 FROM role_good_revision r
                     WHERE (r.role_id, r.resolution_scope, r.source_revision_hash) =
                           (n.role_id, n.resolution_scope, n.source_revision_hash))
         AND NOT EXISTS (SELECT 1 FROM role_good_revision_legacy r
                         WHERE (r.role_id, r.resolution_scope, r.source_revision_hash) =
                               (n.role_id, n.resolution_scope, n.source_revision_hash))"
    };
}

pub(crate) const POINTER_PAGE: &str = concat!(
    "SELECT rowid, role_id, resolution_scope, ",
    orphan_pointer!(),
    " FROM role_newest_good n INDEXED BY role_newest_good_checkout_retention_idx
      WHERE (resolution_scope, role_id) > (?1, ?2)
        AND resolution_scope GLOB '(base, *, project:*/cortexkit/alfonso/worktrees/*)'
      ORDER BY resolution_scope, role_id LIMIT ?3"
);

const DELETE_ORPHAN_POINTER: &str = concat!(
    "DELETE FROM role_newest_good AS n
     WHERE rowid = ?1 AND role_id = ?2 AND resolution_scope = ?3 AND ",
    orphan_pointer!(),
);

pub(crate) struct Cursor {
    revision_after: Option<i64>,
    pointer_after: Option<(String, String)>,
    revisions_next: bool,
}

impl Default for Cursor {
    fn default() -> Self {
        Self {
            revision_after: Some(0),
            pointer_after: Some((String::new(), String::new())),
            revisions_next: false,
        }
    }
}

fn is_checkout_scope(scope: &str) -> bool {
    scope
        .strip_prefix("(base, ")
        .and_then(|scope| scope.rsplit_once(", project:"))
        .and_then(|(_, root)| root.strip_suffix(')'))
        .is_some_and(|root| {
            root.trim_end_matches('/')
                .contains("/cortexkit/alfonso/worktrees/")
        })
}

struct Candidate {
    row: i64,
    role: String,
    scope: String,
    reclaim: bool,
}

impl AlfonsoCoreStore {
    /// Scan one keyset page outside the writer and reclaim a prefix within the
    /// shared writer budget. Finished batches stay reclaimed across restarts;
    /// the in-memory scan resumes after the last committed candidate each tick.
    pub fn prune_checkout_role_good_revisions(
        &self,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        let limit = limit.clamp(1, 512);
        let mut cursor = self
            .role_good_revision_retention
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let revisions = cursor.revisions_next;
        let Some(page) = self.with_read(|conn| {
            // Until the post-startup indexes are ready, skip this maintenance
            // rather than walking retained project history on every tick.
            if !CHECKOUT_ROLE_POINTERS.present(conn)?
                || !CHECKOUT_ROLE_REVISIONS.present(conn)?
                || !CHECKOUT_ROLE_LEGACY.present(conn)?
            {
                return Ok(None);
            }
            let sql = if revisions {
                REVISION_PAGE
            } else {
                POINTER_PAGE
            };
            let mut stmt = conn.prepare_cached(sql)?;
            let after = cursor.revision_after.unwrap_or_default();
            let (scope_after, role_after) = cursor
                .pointer_after
                .as_ref()
                .map_or(("", ""), |(scope, role)| (scope.as_str(), role.as_str()));
            let candidate = |row: &rusqlite::Row<'_>| {
                let scope: String = row.get(2)?;
                Ok(Candidate {
                    row: row.get(0)?,
                    role: row.get(1)?,
                    // The partial index is a prefilter. A worktree path in a
                    // different part of a scope tuple does not make it obsolete.
                    reclaim: row.get::<_, bool>(3)? && is_checkout_scope(&scope),
                    scope,
                })
            };
            let rows = if revisions {
                stmt.query_map(params![after, limit as i64], candidate)?
            } else {
                stmt.query_map(params![scope_after, role_after, limit as i64], candidate)?
            };
            rows.collect::<Result<Vec<_>, _>>().map(Some)
        })?
        else {
            return Ok(0);
        };
        let (changed, consumed) = if page.iter().any(|entry| entry.reclaim) {
            self.with_conn(|conn| {
                let deadline = Instant::now() + WRITE_BUDGET;
                let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                let result = apply_prefix(&page, deadline, |entry| {
                    if !entry.reclaim {
                        return Ok(0);
                    }
                    if revisions {
                        reclaim_revision(&tx, entry)
                    } else {
                        tx.prepare_cached(DELETE_ORPHAN_POINTER)?.execute(params![
                            entry.row,
                            entry.role,
                            entry.scope
                        ])
                    }
                })?;
                tx.commit()?;
                Ok(result)
            })?
        } else {
            (0, page.len())
        };
        let resume = (consumed < page.len() || page.len() == limit).then(|| &page[consumed - 1]);
        if revisions {
            cursor.revision_after = resume.map(|entry| entry.row);
        } else {
            cursor.pointer_after = resume.map(|entry| (entry.scope.clone(), entry.role.clone()));
        }
        // Start with pointers and alternate pages until one scan is exhausted.
        // Then finish the other scan without spending ticks on empty pages.
        if cursor.pointer_after.is_none() && cursor.revision_after.is_none() {
            *cursor = Cursor::default();
        } else {
            cursor.revisions_next =
                cursor.pointer_after.is_none() || (!revisions && cursor.revision_after.is_some());
        }
        Ok(changed)
    }
}

fn reclaim_revision(conn: &Connection, entry: &Candidate) -> rusqlite::Result<usize> {
    // Source backfill can move a row between the read page and this transaction.
    // Its publication order stays the same, so look for it in both tables.
    let revision: Option<(i64, String)> = conn
        .prepare_cached(
            "SELECT served_at, source_revision_hash FROM role_good_revision
             WHERE publication_order = ?1 AND role_id = ?2 AND resolution_scope = ?3
             UNION ALL
             SELECT served_at, source_revision_hash FROM role_good_revision_legacy
             WHERE publication_order = ?1 AND role_id = ?2 AND resolution_scope = ?3",
        )?
        .query_row(params![entry.row, entry.role, entry.scope], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?;
    let Some((served_at, hash)) = revision else {
        return Ok(0);
    };

    let archived: Option<(i64, i64)> = conn
        .prepare_cached(
            "SELECT served_at, publication_order FROM role_good_revision
             WHERE role_id = ?1 AND resolution_scope = ?2
             UNION ALL
             SELECT served_at, publication_order FROM role_good_revision_legacy
             WHERE role_id = ?1 AND resolution_scope = ?2
             ORDER BY served_at DESC, publication_order DESC LIMIT 1",
        )?
        .query_row(params![entry.role, ARCHIVED_SCOPE], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?;

    // Keep only the newest of the removed revisions per role. Updating the scope
    // in place preserves the exact ordering used by newest_role_good_any_scope.
    let keep = archived.is_none_or(|old| (served_at, entry.row) > old);
    let mut changed = 0;
    for table in REVISION_TABLES {
        if keep {
            if let Some((_, order)) = archived {
                conn.prepare_cached(&format!("DELETE FROM {table} WHERE publication_order = ?1"))?
                    .execute([order])?;
            }
            changed += conn
                .prepare_cached(&format!(
                    "UPDATE {table} SET resolution_scope = ?2 WHERE publication_order = ?1"
                ))?
                .execute(params![entry.row, ARCHIVED_SCOPE])?;
        } else {
            changed += conn
                .prepare_cached(&format!("DELETE FROM {table} WHERE publication_order = ?1"))?
                .execute([entry.row])?;
        }
    }
    // A newer publication can point to a different hash in the same scope.
    // Clear only the pointer that named the retired revision.
    changed += conn
        .prepare_cached(
            "DELETE FROM role_newest_good
             WHERE role_id = ?1 AND resolution_scope = ?2 AND source_revision_hash = ?3",
        )?
        .execute(params![entry.role, entry.scope, hash])?;
    Ok(changed)
}

#[cfg(test)]
mod tests;

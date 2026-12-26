//! Durable vectors for pieces of local skills.
//!
//! The caller uses its directory scans to discard stale provider replies and prune missing pieces.

use std::path::Path;

use rusqlite::{params, types::FromSql, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

/// One stored row: directory key, skill id, piece kind and model identity.
pub(crate) type UseKey = (Vec<u8>, String, PieceKind, String);

/// Per row, when this process last recorded a use, so a vector read on every
/// search costs at most one write a day.
pub(crate) type UseStamps = std::sync::Mutex<std::collections::HashMap<UseKey, i64>>;

const USE_STAMPS_LIMIT: usize = 4096;

/// The stored vectors that one search read. They are marked as used together.
#[derive(Default)]
pub struct VectorUses(Vec<UseKey>);

impl VectorUses {
    pub fn add(&mut self, piece: Piece<'_>, model_identity: &str) {
        self.0.push(use_key(piece, model_identity));
    }
}

prefrontal_core::held_bytes!(none: PieceKind);

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum PieceKind {
    TitleAndSummary,
    WholeSkill,
}

impl PieceKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::TitleAndSummary => "title-and-summary",
            Self::WholeSkill => "whole-skill",
        }
    }
}

impl FromSql for PieceKind {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        match value.as_str()? {
            "title-and-summary" => Ok(Self::TitleAndSummary),
            "whole-skill" => Ok(Self::WholeSkill),
            _ => Err(rusqlite::types::FromSqlError::InvalidType),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Piece<'a> {
    /// The resolved source directory, not the skill's source label.
    pub directory: &'a Path,
    pub skill_id: &'a str,
    pub kind: PieceKind,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct StoredPiece {
    pub skill_id: String,
    pub kind: PieceKind,
}

fn directory_key(directory: &Path) -> &[u8] {
    // Lossy UTF-8 would conflate different filesystem paths.
    directory.as_os_str().as_encoded_bytes()
}

fn use_key(piece: Piece<'_>, model_identity: &str) -> UseKey {
    (
        directory_key(piece.directory).to_vec(),
        piece.skill_id.to_owned(),
        piece.kind,
        model_identity.to_owned(),
    )
}

/// The smallest byte string greater than every string that starts with `prefix`.
fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    while let Some(last) = upper.pop() {
        if last < u8::MAX {
            upper.push(last + 1);
            return Some(upper);
        }
    }
    None
}

impl AlfonsoCoreStore {
    /// Replace the vector and hash for this piece and identity in one write.
    /// The caller must confirm that the piece's current text still has the sent hash.
    pub fn knowhow_save_vector(
        &self,
        piece: Piece<'_>,
        model_identity: &str,
        text_sha256: &[u8; 32],
        vector: &[f32],
    ) -> Result<(), CoreStoreError> {
        let vector = vector
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect::<Vec<_>>();
        let now = crate::now_ms();
        self.with_conn(|conn| {
            conn.prepare_cached(
                "INSERT INTO knowhow_vector (directory, skill_id, piece_kind, model_identity, text_sha256, vector, last_used_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT (directory, skill_id, piece_kind, model_identity) DO UPDATE SET
                     text_sha256 = excluded.text_sha256, vector = excluded.vector,
                     last_used_at = excluded.last_used_at",
            )?.execute(params![
                directory_key(piece.directory),
                piece.skill_id,
                piece.kind.as_str(),
                model_identity,
                text_sha256.as_slice(),
                vector,
                now,
            ])?;
            Ok(())
        })?;
        self.remember_knowhow_use(use_key(piece, model_identity), now);
        Ok(())
    }

    /// Record in one transaction that these stored vectors were used, at most
    /// once a day per row while this process runs, so a vector still in use is
    /// never swept.
    pub fn knowhow_mark_used(&self, uses: VectorUses, now: i64) -> Result<(), CoreStoreError> {
        let mut due = uses.0;
        {
            let stamps = self
                .knowhow_use_stamps
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            due.retain(|key| {
                stamps
                    .get(key)
                    .is_none_or(|stamped| now.saturating_sub(*stamped) >= DAY_MS)
            });
        }
        if due.is_empty() {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            {
                let mut mark = tx.prepare_cached(
                    "UPDATE knowhow_vector SET last_used_at = ?5
                     WHERE directory = ?1 AND skill_id = ?2 AND piece_kind = ?3 AND model_identity = ?4",
                )?;
                for (directory, skill_id, kind, model_identity) in &due {
                    mark.execute(params![
                        directory,
                        skill_id,
                        kind.as_str(),
                        model_identity,
                        now,
                    ])?;
                }
            }
            tx.commit()
        })?;
        for key in due {
            self.remember_knowhow_use(key, now);
        }
        Ok(())
    }

    fn remember_knowhow_use(&self, key: UseKey, now: i64) {
        let mut stamps = self
            .knowhow_use_stamps
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if stamps.len() >= USE_STAMPS_LIMIT && !stamps.contains_key(&key) {
            stamps.clear();
        }
        stamps.insert(key, now);
    }

    /// Delete up to `limit` vectors stored under `root` whose last use is older
    /// than `cutoff`. A row never stamped counts as used when the last-used
    /// column was added. Returns how many rows it deleted.
    pub fn knowhow_sweep_unused(
        &self,
        root: &Path,
        cutoff: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        // Every key under `root` starts with its bytes followed by a separator, so
        // the primary key's range between the root and the root with its last byte
        // raised holds exactly those keys.
        let lower = directory_key(root).to_vec();
        let Some(upper) = prefix_upper_bound(&lower) else {
            return Ok(0);
        };
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let stale = self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT directory, skill_id, piece_kind, model_identity FROM knowhow_vector
                 WHERE directory > ?1 AND directory < ?2
                   AND COALESCE(last_used_at, (SELECT migrated_at FROM knowhow_vector_use_epoch)) < ?3
                 LIMIT +?4",
            )?
            .query_map(params![lower, upper, cutoff, limit], |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        if stale.is_empty() {
            return Ok(0);
        }
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let mut deleted = 0;
            {
                // Check the age again: a search may have used the row since the read.
                let mut delete = tx.prepare_cached(
                    "DELETE FROM knowhow_vector
                     WHERE directory = ?1 AND skill_id = ?2 AND piece_kind = ?3 AND model_identity = ?4
                       AND COALESCE(last_used_at, (SELECT migrated_at FROM knowhow_vector_use_epoch)) < ?5",
                )?;
                for (directory, skill_id, kind, model) in &stale {
                    deleted += delete.execute(params![directory, skill_id, kind, model, cutoff])?;
                }
            }
            tx.commit()?;
            Ok(deleted)
        })
    }

    pub fn knowhow_read_vector(
        &self,
        piece: Piece<'_>,
        model_identity: &str,
        text_sha256: &[u8; 32],
    ) -> Result<Option<Vec<f32>>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT vector FROM knowhow_vector
                 WHERE directory = ?1 AND skill_id = ?2 AND piece_kind = ?3
                   AND model_identity = ?4 AND text_sha256 = ?5",
            )?
            .query_row(
                params![
                    directory_key(piece.directory),
                    piece.skill_id,
                    piece.kind.as_str(),
                    model_identity,
                    text_sha256.as_slice(),
                ],
                |row| {
                    let value = row.get_ref(0)?;
                    let conversion_error =
                        |err| rusqlite::Error::FromSqlConversionFailure(0, value.data_type(), err);
                    let bytes = value
                        .as_blob()
                        .map_err(|err| conversion_error(Box::new(err)))?;
                    bytes
                        .chunks(4)
                        .map(|chunk| {
                            chunk
                                .try_into()
                                .map(f32::from_le_bytes)
                                .map_err(|err| conversion_error(Box::new(err)))
                        })
                        .collect()
                },
            )
            .optional()
        })
    }

    /// Remove one piece in its own directory, including every model identity.
    pub fn knowhow_delete_piece(&self, piece: Piece<'_>) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            conn.prepare_cached(
                "DELETE FROM knowhow_vector WHERE directory = ?1 AND skill_id = ?2 AND piece_kind = ?3",
            )?.execute(params![directory_key(piece.directory), piece.skill_id, piece.kind.as_str()])
        })
    }

    /// List each stored piece once, regardless of how many identities it has.
    pub fn knowhow_list_pieces(
        &self,
        directory: &Path,
    ) -> Result<Vec<StoredPiece>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT DISTINCT skill_id, piece_kind FROM knowhow_vector WHERE directory = ?1
                 ORDER BY skill_id, piece_kind",
            )?
            .query_map([directory_key(directory)], |row| {
                Ok(StoredPiece {
                    skill_id: row.get(0)?,
                    kind: row.get(1)?,
                })
            })?
            .collect()
        })
    }
}

#[cfg(test)]
mod tests;

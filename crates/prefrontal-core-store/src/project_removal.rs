use rusqlite::{params, Connection, OptionalExtension};

use crate::quick_sessions::{self, StoredSession};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const REVIEW_LIFETIME_MS: i64 = 30 * 24 * 60 * 60 * 1000;

fn quick_session_for_chat_sql() -> String {
    format!(
        "{} WHERE runner=?1 AND harness=?2 AND session=?3 AND opened=1
         AND delete_request_key IS NULL",
        quick_sessions::SELECT,
    )
}

#[test]
fn quick_session_for_chat_uses_the_unique_session_index() {
    let scratch = prefrontal_test_support::ScratchDir::new("quick-session-chat-index");
    let store = AlfonsoCoreStore::open(&crate::dev_descriptor(
        "prefrontal",
        scratch.path().join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let plan: String = store
        .with_read(|conn| {
            conn.query_row(
                &format!("EXPLAIN QUERY PLAN {}", quick_session_for_chat_sql()),
                ["broca", "broca", "quick-session-example"],
                |row| row.get(3),
            )
        })
        .unwrap();
    assert!(
        plan.contains("USING INDEX") && plan.contains("(session=?)"),
        "{plan}"
    );
}

/// A receipt's `review_digest` as this computer knows it.
#[derive(Debug, PartialEq, Eq)]
pub enum ReviewState {
    /// The review is kept and unexpired, with its stored items.
    Kept {
        project_id: String,
        review_json: String,
    },
    /// The review expired; only its marker is left.
    Expired { project_id: String },
    /// No review or marker with this digest is kept here.
    Unknown,
}

pub struct WorkerChat {
    pub runner: String,
    pub harness: String,
    pub session: String,
    pub workdir: String,
    pub finished: bool,
}

impl AlfonsoCoreStore {
    pub fn project_removal_chats(
        &self,
        project_id: &str,
    ) -> Result<(Vec<StoredSession>, Vec<WorkerChat>), CoreStoreError> {
        // `with_read` already reads one committed snapshot, so both lists agree.
        self.with_read(|conn| {
            let quick = conn
                .prepare_cached(&format!(
                    "{} WHERE opened=1 AND delete_step=0 AND delete_request_key IS NULL AND project_id=?1",
                    quick_sessions::SELECT,
                ))?
                .query_map([project_id], quick_sessions::decode)?
                .collect::<rusqlite::Result<_>>()?;
            let workers = conn
                .prepare_cached(include_str!("project_removal_chats.sql"))?
                .query_map([project_id], |row| {
                    let raw: String = row.get(2)?;
                    Ok(WorkerChat {
                        runner: row.get(0)?,
                        harness: row.get(1)?,
                        session: crate::attribution::wrap_broca_session(&raw),
                        workdir: row.get(3)?,
                        finished: row.get(4)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?;
            Ok((quick, workers))
        })
    }

    pub fn keep_project_removal_review(
        &self,
        digest: &str,
        project_id: &str,
        created_at_ms: i64,
        now_ms: i64,
        review_json: &str,
    ) -> Result<(), CoreStoreError> {
        let expires_at_ms = created_at_ms.saturating_add(REVIEW_LIFETIME_MS);
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO project_removal_reviews(review_digest, project_id, expires_at_ms, review_json)
                 VALUES (?1, ?2, ?3, ?4)",
                params![digest, project_id, expires_at_ms, review_json],
            )?;
            expire_reviews(&tx, now_ms)?;
            tx.commit()
        })
    }

    pub fn expire_project_removal_reviews(&self, now_ms: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            expire_reviews(&tx, now_ms)?;
            tx.commit()
        })
    }

    /// What this computer knows about a reviewed digest when a receipt names it.
    /// Reviews past their expiry are moved to the expired markers first, so the
    /// answer never depends on whether the hourly expiry pass has run yet.
    pub fn project_removal_review_state(
        &self,
        digest: &str,
        now_ms: i64,
    ) -> Result<ReviewState, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            expire_reviews(&tx, now_ms)?;
            let kept = tx
                .query_row(
                    "SELECT project_id, review_json FROM project_removal_reviews WHERE review_digest=?1",
                    [digest],
                    |row| Ok(ReviewState::Kept { project_id: row.get(0)?, review_json: row.get(1)? }),
                )
                .optional()?;
            let state = match kept {
                Some(kept) => kept,
                None => tx
                    .query_row(
                        "SELECT project_id FROM project_removal_expired_reviews WHERE review_digest=?1",
                        [digest],
                        |row| Ok(ReviewState::Expired { project_id: row.get(0)? }),
                    )
                    .optional()?
                    .unwrap_or(ReviewState::Unknown),
            };
            tx.commit()?;
            Ok(state)
        })
    }

    /// Records what this computer decided for a removal receipt. Only the first
    /// record for a `removal_id` is kept, so a receipt read again later is never
    /// acted on twice. Returns whether this call wrote the record.
    pub fn record_project_removal(
        &self,
        removal_id: &str,
        outcome_json: &str,
        pending: bool,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "INSERT INTO project_removal_outcomes(removal_id, pending, outcome_json)
                 VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING",
                params![removal_id, pending, outcome_json],
            )? == 1)
        })
    }

    pub fn project_removal_outcome(
        &self,
        removal_id: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT outcome_json FROM project_removal_outcomes WHERE removal_id=?1",
                [removal_id],
                |row| row.get(0),
            )
            .optional()
        })
    }

    /// Removals with chats still to delete, in `removal_id` order.
    pub fn pending_project_removals(&self) -> Result<Vec<(String, String)>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT removal_id, outcome_json FROM project_removal_outcomes
                 WHERE pending=1 ORDER BY removal_id",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
    }

    pub fn update_project_removal(
        &self,
        removal_id: &str,
        outcome_json: &str,
        pending: bool,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE project_removal_outcomes SET outcome_json=?2, pending=?3 WHERE removal_id=?1",
                params![removal_id, outcome_json, pending],
            )?;
            Ok(())
        })
    }

    /// The open quick session behind a reviewed chat, unless a delete has
    /// already started for it.
    pub fn quick_session_for_chat(
        &self,
        runner: &str,
        harness: &str,
        session: &str,
    ) -> Result<Option<StoredSession>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &quick_session_for_chat_sql(),
                [runner, harness, session],
                quick_sessions::decode,
            )
            .optional()
        })
    }

    /// After the runner released a quick session's chat for a project removal,
    /// hand the session to the ordinary `session.delete` steps at the context
    /// erase step, and save the removal's progress in the same commit. Returns
    /// the quick-session list version when this call started the delete.
    pub fn remove_released_quick_session(
        &self,
        removal_id: &str,
        outcome_json: &str,
        pending: bool,
        session_id: &str,
        request_key: &str,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = quick_sessions::transaction(conn)?;
            let started = tx.execute(
                "UPDATE quick_sessions SET delete_request_key=?1, delete_step=1
                 WHERE id=?2 AND opened=1 AND delete_request_key IS NULL",
                params![request_key, session_id],
            )? == 1;
            let version = started.then(|| quick_sessions::next_version(&tx)).transpose()?;
            tx.execute(
                "UPDATE project_removal_outcomes SET outcome_json=?2, pending=?3 WHERE removal_id=?1",
                params![removal_id, outcome_json, pending],
            )?;
            tx.commit()?;
            Ok(version)
        })
    }

    pub fn kept_project_removal_review(
        &self,
        digest: &str,
        project_id: &str,
        now_ms: i64,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT review_json FROM project_removal_reviews
                 WHERE review_digest=?1 AND project_id=?2 AND expires_at_ms>?3",
                params![digest, project_id, now_ms],
                |row| row.get(0),
            )
            .optional()
        })
    }
}

fn expire_reviews(conn: &Connection, now_ms: i64) -> rusqlite::Result<()> {
    let cutoff = now_ms.saturating_sub(REVIEW_LIFETIME_MS);
    conn.execute(
        "INSERT INTO project_removal_expired_reviews(review_digest, project_id, expired_at_ms)
         SELECT review_digest, project_id, expires_at_ms FROM project_removal_reviews
         WHERE expires_at_ms <= ?1 AND expires_at_ms > ?2",
        params![now_ms, cutoff],
    )?;
    conn.execute(
        "DELETE FROM project_removal_reviews WHERE expires_at_ms <= ?1",
        [now_ms],
    )?;
    conn.execute(
        "DELETE FROM project_removal_expired_reviews WHERE expired_at_ms <= ?1",
        [cutoff],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;

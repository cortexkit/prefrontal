use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::Serialize;

use crate::{
    sidekick_progress::{put_progress_json, SidekickSessionProgress},
    AlfonsoCoreStore, CoreStoreError,
};

const PAGE_SIZE: usize = 128;
const CHUNK_SIZE: usize = 16;
const PASS_BUDGET: Duration = Duration::from_millis(40);

pub(crate) struct SessionKey {
    session: String,
    request: String,
}

// NULL means no matching release has been seen; 1 is queued, 2 is complete.
// Only queued lanes occupy the candidate index, even after a restart.
const INDEX_SQL: &str = "
    CREATE INDEX IF NOT EXISTS sidekick_journal_pending
        ON agent_sidekick_task_session(session_id, request_id) WHERE journal_retention=1;
    CREATE INDEX IF NOT EXISTS sidekick_journal_releases
        ON runner_session_release(project_root, session_id)
        WHERE run_id='' AND reason='request_finished' AND finished_at_ms IS NOT NULL
          AND outcome IN ('deleted','absent');";

const PAGE_SQL: &str = "SELECT session_id, request_id
    FROM agent_sidekick_task_session INDEXED BY sidekick_journal_pending
    WHERE journal_retention=1 AND (session_id, request_id) > (?1, ?2)
    ORDER BY session_id, request_id LIMIT +?3";

/// Called in the same writer transaction that records the session release.
pub(crate) fn queue_released_journals(
    conn: &Connection,
    root: &str,
    session: &str,
) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "UPDATE agent_sidekick_task_session AS s SET journal_retention=1
         WHERE s.session_id=?2 AND s.journal_retention IS NULL AND EXISTS (
             SELECT 1 FROM runner_session_release r JOIN agent_sidekick_work w
                ON w.request_id=s.request_id
             WHERE r.project_root=?1 AND r.session_id=?2 AND r.run_id=''
               AND r.reason='request_finished' AND r.finished_at_ms IS NOT NULL
               AND r.outcome IN ('deleted','absent') AND r.requested_at_ms >= w.started_at_ms
               AND r.project_root=COALESCE(NULLIF(json_extract(
                   CASE WHEN json_valid(s.resume_json) THEN s.resume_json END, '$.root'), ''),
                   r.project_root)
         )",
    )?
    .execute(params![root, session])?;
    Ok(())
}

const PROJECTION_SQL: &str = include_str!("sidekick_journal_retention.sql");

#[derive(Serialize)]
struct DisplayProgress {
    #[serde(skip_serializing_if = "Option::is_none")]
    steps_finished: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_tool: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_tool_at_ms: Option<i64>,
}

fn compact_progress(raw: Option<&str>) -> Option<String> {
    let progress = serde_json::from_str::<SidekickSessionProgress>(raw?).ok()?;
    if progress.steps_finished.is_none()
        && progress.last_tool.is_none()
        && progress.last_tool_at_ms.is_none()
    {
        return None;
    }
    Some(
        serde_json::to_string(&DisplayProgress {
            steps_finished: progress.steps_finished,
            last_tool: progress.last_tool,
            last_tool_at_ms: progress.last_tool_at_ms,
        })
        .expect("display progress serializes"),
    )
}

struct Projection {
    resume: Option<String>,
    progress: Option<String>,
    had_progress: bool,
    changed: bool,
}

fn project(conn: &Connection, key: &SessionKey) -> rusqlite::Result<Option<Projection>> {
    let row = conn
        .prepare_cached(PROJECTION_SQL)?
        .query_row(params![key.request, key.session], |r| {
            Ok((
                r.get(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, bool>(2)?,
            ))
        })
        .optional()?;
    Ok(row.map(|(resume, raw_progress, same_resume)| {
        let progress = compact_progress(raw_progress.as_deref());
        Projection {
            changed: !same_resume || progress != raw_progress,
            resume,
            progress,
            had_progress: raw_progress.is_some(),
        }
    }))
}

impl AlfonsoCoreStore {
    /// Build the retention indexes only after the store is serving.
    pub fn prepare_sidekick_journal_retention_indexes(&self) -> Result<(), CoreStoreError> {
        if self.sidekick_journal_indexes_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            tx.execute_batch(INDEX_SQL)?;
            tx.commit()
        })?;
        self.sidekick_journal_indexes_ready
            .store(true, Ordering::Release);
        Ok(())
    }

    /// Keep terminal display and placement facts, but discard journals that
    /// crash recovery no longer needs.
    pub fn compact_released_sidekick_journals(&self) -> Result<usize, CoreStoreError> {
        self.compact_released_sidekick_journals_with_budget(PASS_BUDGET)
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn compact_released_sidekick_journals_without_deadline_for_test(
        &self,
    ) -> Result<usize, CoreStoreError> {
        self.compact_released_sidekick_journals_with_budget(Duration::MAX)
    }

    fn compact_released_sidekick_journals_with_budget(
        &self,
        pass_budget: Duration,
    ) -> Result<usize, CoreStoreError> {
        if !self.sidekick_journal_indexes_ready.load(Ordering::Acquire) {
            return Ok(0);
        }
        let started = Instant::now();
        let Ok(mut cursor) = self.sidekick_journal_cursor.try_lock() else {
            return Ok(0);
        };
        let mut changed = 0;
        for _ in 0..PAGE_SIZE / CHUNK_SIZE {
            if started.elapsed() >= pass_budget {
                break;
            }
            let keys = self.with_read(|conn| candidate_chunk(conn, cursor.as_ref()))?;
            let (processed, count) = if keys.iter().any(|(_, due)| *due) {
                self.compact_sidekick_journal_chunk(&keys, started, pass_budget)?
            } else {
                (keys.len(), 0)
            };
            changed += count;
            if processed == keys.len() && keys.len() < CHUNK_SIZE {
                // Revisit only candidates that were pinned or queued behind the cursor.
                *cursor = None;
                break;
            }
            if processed == 0 {
                break;
            }
            let exhausted = processed < keys.len();
            *cursor = keys.into_iter().nth(processed - 1).map(|(key, _)| key);
            if exhausted {
                break;
            }
        }
        Ok(changed)
    }

    fn compact_sidekick_journal_chunk(
        &self,
        keys: &[(SessionKey, bool)],
        started: Instant,
        pass_budget: Duration,
    ) -> Result<(usize, usize), CoreStoreError> {
        self.with_conn(|conn| {
            // Do not start a transaction if waiting for the writer exhausted the budget.
            if started.elapsed() >= pass_budget {
                return Ok((0, 0));
            }
            let tx = rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let (mut processed, mut changed) = (0, 0);
            for (key, due) in keys {
                if started.elapsed() >= pass_budget {
                    break;
                }
                if *due {
                    // The lane or any of its pins may have changed since discovery.
                    if let Some(stub) = project(&tx, key)? {
                        if started.elapsed() >= pass_budget {
                            break;
                        }
                        tx.prepare_cached(
                            "UPDATE agent_sidekick_task_session
                             SET resume_json=?3, progress_json=NULL, journal_retention=2
                             WHERE request_id=?1 AND session_id=?2",
                        )?
                        .execute(params![
                            key.request,
                            key.session,
                            stub.resume
                        ])?;
                        if stub.had_progress {
                            put_progress_json(
                                &tx,
                                &key.request,
                                &key.session,
                                stub.progress.as_deref(),
                            )?;
                        }
                        changed += usize::from(stub.changed);
                    }
                }
                processed += 1;
            }
            tx.commit()?;
            Ok((processed, changed))
        })
    }
}

fn candidate_chunk(
    conn: &Connection,
    after: Option<&SessionKey>,
) -> rusqlite::Result<Vec<(SessionKey, bool)>> {
    let (session, request) =
        after.map_or(("", ""), |key| (key.session.as_str(), key.request.as_str()));
    let mut statement = conn.prepare_cached(PAGE_SQL)?;
    let rows = statement.query_map(params![session, request, CHUNK_SIZE as i64], |row| {
        Ok(SessionKey {
            session: row.get(0)?,
            request: row.get(1)?,
        })
    })?;
    rows.map(|row| {
        let key = row?;
        let due = project(conn, &key)?.is_some();
        Ok((key, due))
    })
    .collect()
}

#[cfg(test)]
mod tests;

use std::borrow::Cow;

use rusqlite::{params, Connection};

use super::reason;
use crate::{
    agent_identity_replica::terminal_residence::session_has_live_residence,
    startup_indexes::LIVE_RUNNERS, AlfonsoCoreStore, CoreStoreError,
};

const BATCH_KEYS: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(PartialOrd, Ord))]
enum Owner {
    Worker,
    Sidekick,
}

impl Owner {
    // Match the terminal views used by the transition triggers, but start at
    // the live runners so startup never has to scan owner history.
    fn discovery_sql(self, conn: &Connection) -> rusqlite::Result<Cow<'static, str>> {
        let sql = match self {
            Self::Worker => include_str!("startup_workers.sql"),
            Self::Sidekick => include_str!("startup_lanes.sql"),
        };
        LIVE_RUNNERS.sql(conn, sql)
    }

    fn reason(self) -> &'static str {
        match self {
            Self::Worker => reason::TASK_ENDED,
            Self::Sidekick => reason::REQUEST_FINISHED,
        }
    }

    fn insert_sql(self, conn: &Connection) -> rusqlite::Result<String> {
        // Seek by session and recheck the run, owner and route: they can change
        // after the read snapshot.
        Ok(format!(
            "INSERT OR IGNORE INTO runner_session_release
               (project_root, session_id, run_id, reason, requested_at_ms, next_attempt_at_ms, runner, harness)
             SELECT project_root, session_id, run_id, ?1, ?2, ?2, runner, harness
             FROM ({})
             WHERE session_id=?3 AND run_id=?4 AND owner_id IS ?5
               AND project_root=?6 AND runner=?7 AND harness=?8
             LIMIT 1",
            self.discovery_sql(conn)?
        ))
    }
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(PartialOrd, Ord))]
struct Candidate {
    owner: Owner,
    owner_id: Option<String>,
    session_id: String,
    run_id: String,
    project_root: String,
    runner: String,
    harness: String,
}

fn collect_candidates(
    conn: &Connection,
    owner: Owner,
    sql: &str,
) -> rusqlite::Result<Vec<Candidate>> {
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map([], |row| {
        Ok(Candidate {
            owner,
            owner_id: row.get("owner_id")?,
            session_id: row.get("session_id")?,
            run_id: row.get("run_id")?,
            project_root: row.get("project_root")?,
            runner: row.get("runner")?,
            harness: row.get("harness")?,
        })
    })?;
    rows.collect()
}

impl AlfonsoCoreStore {
    /// Seed the release ledger once at startup from worker tasks and sidekick
    /// lanes that have explicitly ended.
    pub fn enqueue_terminal_runner_cleanup(&self, now_ms: i64) -> Result<usize, CoreStoreError> {
        let candidates = self.terminal_cleanup_candidates()?;
        self.write_terminal_cleanup_candidates(&candidates, now_ms)
    }

    /// Queue the releases of retired agents' chats again that earlier versions gave up on
    /// because of their age. A runner keeps such a chat until it's told to release it, so
    /// the age settles nothing. A chat that a living agent uses stays. These releases no
    /// longer expire, so each row is found only once.
    pub fn requeue_expired_agent_releases(&self, now_ms: i64) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let expired = tx
                .prepare(
                    "SELECT project_root, session_id, harness FROM runner_session_release
                     WHERE reason=?1 AND outcome='expired' AND run_id=''",
                )?
                .query_map([reason::AGENT_TERMINAL], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?
                .collect::<rusqlite::Result<Vec<(String, String, String)>>>()?;
            let mut queued = 0;
            for (root, session, harness) in expired {
                if session_has_live_residence(&tx, &harness, &session)? {
                    continue;
                }
                queued += tx.execute(
                    "UPDATE runner_session_release SET finished_at_ms=NULL, outcome=NULL,
                         attempts=0, next_attempt_at_ms=?3
                     WHERE project_root=?1 AND session_id=?2 AND run_id=''",
                    params![root, session, now_ms],
                )?;
            }
            tx.commit()?;
            Ok(queued)
        })
    }

    fn terminal_cleanup_candidates(&self) -> Result<Vec<Candidate>, CoreStoreError> {
        self.with_read(|conn| {
            let workers = Owner::Worker;
            let lanes = Owner::Sidekick;
            let mut candidates = collect_candidates(conn, workers, &workers.discovery_sql(conn)?)?;
            candidates.extend(collect_candidates(
                conn,
                lanes,
                &lanes.discovery_sql(conn)?,
            )?);
            Ok(candidates)
        })
    }

    fn write_terminal_cleanup_candidates(
        &self,
        candidates: &[Candidate],
        now_ms: i64,
    ) -> Result<usize, CoreStoreError> {
        let mut count = 0;
        for batch in candidates.chunks(BATCH_KEYS) {
            count += self.with_conn(|conn| {
                let workers = Owner::Worker.insert_sql(conn)?;
                let lanes = Owner::Sidekick.insert_sql(conn)?;
                let tx = conn.unchecked_transaction()?;
                let mut inserted = 0;
                for row in batch {
                    let sql = match row.owner {
                        Owner::Worker => &workers,
                        Owner::Sidekick => &lanes,
                    };
                    inserted += tx.prepare_cached(sql)?.execute(params![
                        row.owner.reason(),
                        now_ms,
                        row.session_id,
                        row.run_id,
                        row.owner_id,
                        row.project_root,
                        row.runner,
                        row.harness,
                    ])?;
                }
                tx.commit()?;
                Ok(inserted)
            })?;
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests;

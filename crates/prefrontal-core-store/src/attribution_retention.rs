use super::{key, Fact, Subject};
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
const BATCH: i64 = 256;
const BATCHES_PER_PASS: usize = 8;

pub(super) fn validate_supersedes(
    conn: &Connection,
    subject_key: &str,
    previous: &str,
) -> rusqlite::Result<()> {
    // Retention deletes whole subjects. A correction cannot reference a fact
    // from another subject, because the two can be pruned independently.
    let same_subject = conn
        .prepare_cached("SELECT subject_key=?2 FROM attribution_fact WHERE fact_id=?1")?
        .query_row(params![previous, subject_key], |r| r.get::<_, bool>(0))
        .optional()?;
    if same_subject != Some(true) {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(())
}

pub(super) fn record_activity(
    conn: &Connection,
    subject_key: &str,
    fact: &Fact,
) -> rusqlite::Result<()> {
    update_activity(
        conn,
        subject_key,
        fact.seq,
        fact.recorded_at_ms,
        fact.parent.as_ref(),
    )
}

// Some facts name a parent whose own fact is not present yet. When it
// arrives, initialize its activity from its descendants. A descendant with an
// activity row already represents everything below it, so stop there.
const DESCENDANT_ACTIVITY_SQL: &str = "WITH RECURSIVE descendants(key) AS (
    SELECT subject_key FROM attribution_subject_parent WHERE parent_key=?1
    UNION
    SELECT edge.subject_key FROM descendants d
    JOIN attribution_subject_parent edge ON edge.parent_key=d.key
    WHERE NOT EXISTS (SELECT 1 FROM attribution_subject_activity WHERE subject_key=d.key)
) SELECT MAX(a.last_activity_ms) FROM descendants d
JOIN attribution_subject_activity a ON a.subject_key=d.key";

const PROPAGATE_ACTIVITY_SQL: &str = "WITH RECURSIVE ancestors(key) AS (
    SELECT parent_key FROM attribution_subject_parent WHERE subject_key=?1
    UNION
    SELECT edge.parent_key FROM ancestors a
    JOIN attribution_subject_parent edge ON edge.subject_key=a.key
) UPDATE attribution_subject_activity SET last_activity_ms=?2
  WHERE subject_key IN (SELECT key FROM ancestors) AND last_activity_ms<?2";

fn update_activity(
    conn: &Connection,
    subject_key: &str,
    seq: i64,
    recorded_at_ms: i64,
    parent: Option<&Subject>,
) -> rusqlite::Result<()> {
    let existing = conn
        .prepare_cached(
            "UPDATE attribution_subject_activity SET
                last_activity_ms=MAX(last_activity_ms, ?2), latest_seq=MAX(latest_seq, ?3)
            WHERE subject_key=?1 RETURNING last_activity_ms",
        )?
        .query_row(params![subject_key, recorded_at_ms, seq], |r| {
            r.get::<_, i64>(0)
        })
        .optional()?;
    let last_activity_ms = match existing {
        Some(existing) => existing,
        None => {
            let descendant_activity: Option<i64> = conn
                .prepare_cached(DESCENDANT_ACTIVITY_SQL)?
                .query_row([subject_key], |r| r.get(0))?;
            let newest = descendant_activity.map_or(recorded_at_ms, |ms| ms.max(recorded_at_ms));
            conn.prepare_cached("INSERT INTO attribution_subject_activity VALUES (?1,?2,?3)")?
                .execute(params![subject_key, newest, seq])?;
            newest
        }
    };
    if let Some(parent) = parent {
        let parent_key = key(parent)?;
        if parent_key != subject_key {
            conn.prepare_cached("INSERT OR IGNORE INTO attribution_subject_parent VALUES (?1,?2)")?
                .execute(params![subject_key, parent_key])?;
        }
    }
    // A link discovered after its child activity (including during backfill)
    // forwards the child's accumulated time, not just this fact's timestamp.
    conn.prepare_cached(PROPAGATE_ACTIVITY_SQL)?
        .execute(params![subject_key, last_activity_ms])?;
    Ok(())
}

const BACKFILL_SQL: &str = "SELECT seq,subject_key,body_json FROM attribution_fact
    WHERE seq>?1 AND seq<=?2 ORDER BY seq LIMIT ?3";

#[derive(serde::Deserialize)]
struct FactActivity {
    recorded_at_ms: i64,
    parent: Option<Subject>,
}

fn backfill_batch(conn: &Connection, batch: i64) -> rusqlite::Result<(usize, bool)> {
    let (after, through): (i64, i64) = conn.query_row(
        "SELECT backfill_after,backfill_through FROM attribution_retention WHERE singleton=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if after == through {
        return Ok((0, true));
    }
    let rows = conn
        .prepare_cached(BACKFILL_SQL)?
        .query_map(params![after, through, batch], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (seq, subject, body) in &rows {
        let activity: FactActivity = serde_json::from_str(body).map_err(super::json_error)?;
        update_activity(
            conn,
            subject,
            *seq,
            activity.recorded_at_ms,
            activity.parent.as_ref(),
        )?;
    }
    let after = rows.last().map_or(through, |(seq, _, _)| *seq);
    conn.execute(
        "UPDATE attribution_retention SET backfill_after=?1 WHERE singleton=1",
        [after],
    )?;
    Ok((rows.len(), after == through))
}

const CANDIDATES_SQL: &str = "SELECT subject_key,latest_seq,last_activity_ms
    FROM attribution_subject_activity INDEXED BY attribution_subject_activity_seq
    WHERE latest_seq>?1 AND latest_seq<=?2 ORDER BY latest_seq LIMIT ?3";

const DELETE_SUBJECT_SQL: &str = "DELETE FROM attribution_fact
    WHERE subject_key=?1";

fn prune_batch(conn: &Connection, cutoff: i64) -> rusqlite::Result<(usize, bool)> {
    let (after, acknowledged, ready): (i64, Option<i64>, bool) = conn.query_row(
        "SELECT prune_after,acknowledged_seq,backfill_after=backfill_through
         FROM attribution_retention WHERE singleton=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    if !ready {
        return Ok((0, true));
    }
    let max_seq: i64 = conn.query_row(
        "SELECT COALESCE(MAX(seq),0) FROM attribution_fact",
        [],
        |r| r.get(0),
    )?;
    // Exclude the subject containing MAX(seq): the next insert uses MAX(seq)+1,
    // and a reader with a saved cursor would skip any reused sequence.
    let through = acknowledged.unwrap_or(max_seq).min(max_seq - 1);
    let candidates = conn
        .prepare_cached(CANDIDATES_SQL)?
        .query_map(params![after, through, BATCH], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut deleted = 0;
    let mut visited = 0;
    let mut last = after;
    for (subject, seq, activity) in &candidates {
        visited += 1;
        last = *seq;
        if *activity < cutoff {
            deleted += conn
                .prepare_cached(DELETE_SUBJECT_SQL)?
                .execute([subject])?;
            conn.prepare_cached("DELETE FROM attribution_subject_activity WHERE subject_key=?1")?
                .execute([subject])?;
            trim_parent_links(conn, subject)?;
            if deleted >= BATCH as usize {
                break;
            }
        }
    }
    let done = visited == candidates.len() && (visited < BATCH as usize || last == through);
    let next = if done { 0 } else { last };
    if next != after {
        // Revisit retained subjects on the next sweep once they can age out.
        conn.execute(
            "UPDATE attribution_retention SET prune_after=?1 WHERE singleton=1",
            [next],
        )?;
    }
    Ok((deleted, done))
}

fn trim_parent_links(conn: &Connection, subject: &str) -> rusqlite::Result<()> {
    let mut pending = vec![subject.to_owned()];
    while let Some(subject) = pending.pop() {
        // A missing session can still connect retained descendants to their
        // ancestors. Only drop its outgoing links once it is a dead end.
        let parents = conn
            .prepare_cached(
                "DELETE FROM attribution_subject_parent WHERE subject_key=?1
               AND NOT EXISTS (SELECT 1 FROM attribution_subject_activity WHERE subject_key=?1)
               AND NOT EXISTS (SELECT 1 FROM attribution_subject_parent WHERE parent_key=?1)
             RETURNING parent_key",
            )?
            .query_map([subject], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        pending.extend(parents);
    }
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn acknowledge_attribution_cursor(&self, after: i64) -> Result<(), CoreStoreError> {
        // Replays, snapshot restores and empty polls often repeat a previous
        // cursor. They don't need the writer. Recheck on the writer for races.
        if self.with_read(|conn| {
            conn.query_row(
            "SELECT COALESCE(acknowledged_seq>=?1,0) FROM attribution_retention WHERE singleton=1",
            [after], |r| r.get::<_, bool>(0),
        )
        })? {
            return Ok(());
        }
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE attribution_retention SET acknowledged_seq=?1 WHERE singleton=1
                 AND (acknowledged_seq IS NULL OR acknowledged_seq<?1)",
                [after],
            )?;
            Ok(())
        })
    }

    /// Return the number of legacy facts indexed in this pass and whether the
    /// migration's sequence range is complete. New writes index themselves.
    pub fn backfill_attribution_activity(&self) -> Result<(usize, bool), CoreStoreError> {
        let mut indexed = 0;
        for _ in 0..BATCHES_PER_PASS {
            let (count, done) = self.with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let progress = backfill_batch(&tx, BATCH)?;
                tx.commit()?;
                Ok(progress)
            })?;
            indexed += count;
            if done {
                return Ok((indexed, true));
            }
        }
        Ok((indexed, false))
    }

    pub fn prune_attribution_facts(&self, now: i64) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(30 * DAY_MS);
        let mut deleted = 0;
        for _ in 0..BATCHES_PER_PASS {
            let (count, done) = self.with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let progress = prune_batch(&tx, cutoff)?;
                tx.commit()?;
                Ok(progress)
            })?;
            deleted += count;
            if done {
                break;
            }
        }
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn migrated_attribution_only() -> Connection {
        let conn = crate::baseline::test_connection();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        conn
    }

    #[test]
    fn attribution_retention_backfill_resumes_and_protects_late_linked_ancestors() {
        let conn = migrated_attribution_only();
        let subject = |id| super::super::session_subject("broca", "claude-code", id);
        let now = 40 * DAY_MS;
        for (seq, subject, parent, recorded_at_ms) in [
            (
                1,
                Subject::Run {
                    harness: "claude-code".into(),
                    run_id: "run".into(),
                },
                Some(subject("consult")),
                now - 2 * DAY_MS,
            ),
            (2, subject("consult"), Some(subject("head")), 0),
            (3, subject("head"), None, 0),
            (4, subject("expired"), None, 0),
            (5, subject("tail"), None, 0),
        ] {
            let body = serde_json::json!({"parent": parent, "recorded_at_ms": recorded_at_ms});
            conn.execute(
                "INSERT INTO attribution_fact VALUES(?1,?2,?3,NULL,?4)",
                params![
                    seq,
                    format!("attr:{seq}"),
                    key(&subject).unwrap(),
                    body.to_string()
                ],
            )
            .unwrap();
        }
        // A store that had these facts when retention arrived backfills their
        // activity: its backfill range runs through the newest fact.
        conn.execute(
            "UPDATE attribution_retention SET acknowledged_seq=5, backfill_through=5",
            [],
        )
        .unwrap();
        let cutoff = now - 30 * DAY_MS;
        assert_eq!(backfill_batch(&conn, 2).unwrap(), (2, false));
        assert_eq!(prune_batch(&conn, cutoff).unwrap(), (0, true));
        assert_eq!(backfill_batch(&conn, 2).unwrap(), (2, false));
        assert_eq!(prune_batch(&conn, cutoff).unwrap(), (0, true));
        assert_eq!(backfill_batch(&conn, 2).unwrap(), (1, true));
        assert_eq!(prune_batch(&conn, cutoff).unwrap(), (1, true));
        let remaining = conn
            .prepare("SELECT seq FROM attribution_fact ORDER BY seq")
            .unwrap()
            .query_map([], |r| r.get::<_, i64>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(remaining, [1, 2, 3, 5]);
    }

    #[test]
    fn attribution_retention_sql_seeks_sequence_ranges_and_subject_keys() {
        let conn = migrated_attribution_only();
        for (sql, params, search) in [
            (BACKFILL_SQL, vec![1, 12, 4], "SEARCH attribution_fact USING INTEGER PRIMARY KEY (rowid>? AND rowid<?)"),
            (CANDIDATES_SQL, vec![1, 12, 4], "SEARCH attribution_subject_activity USING INDEX attribution_subject_activity_seq (latest_seq>? AND latest_seq<?)"),
            (DELETE_SUBJECT_SQL, vec![1], "SEARCH attribution_fact USING COVERING INDEX attribution_fact_current (subject_key=?)"),
        ] {
            let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap()
                .query_map(rusqlite::params_from_iter(params), |r| r.get::<_, String>(3)).unwrap()
                .collect::<rusqlite::Result<Vec<_>>>().unwrap();
            assert!(plan.iter().any(|step| step.contains(search)), "plan for {sql}: {plan:?}");
            if sql == DELETE_SUBJECT_SQL {
                assert!(plan.iter().any(|step| step.contains(
                    "SEARCH attribution_fact USING COVERING INDEX attribution_fact_supersedes (supersedes=?)"
                )), "foreign-key probe must seek supersedes: {plan:?}");
            }
            assert!(plan.iter().all(|step| !step.starts_with("SCAN") && !step.contains("TEMP B-TREE")), "plan for {sql}: {plan:?}");
            println!("{sql}: {plan:?}");
        }
    }
}

use super::{key, Fact, Subject};
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;
const BATCH: i64 = 256;
const BATCHES_PER_PASS: usize = 8;
/// Subjects one read of the retention walk returns.
const WALK_PAGE: i64 = 2048;
const WALK_INTERVAL_MS: i64 = DAY_MS;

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
    // A link discovered after its child activity forwards the child's
    // accumulated time, not just this fact's timestamp.
    conn.prepare_cached(PROPAGATE_ACTIVITY_SQL)?
        .execute(params![subject_key, last_activity_ms])?;
    Ok(())
}

/// One page of all subjects in key order, each with whether it can go: it has been
/// idle since before `?3`, and none of its facts is newer than `?2`. The table is
/// stored in key order, so the pages of a walk are read one after another.
const WALK_SQL: &str = "SELECT subject_key, last_activity_ms<?3 AND latest_seq<=?2
    FROM attribution_subject_activity WHERE subject_key>?1 ORDER BY subject_key LIMIT ?4";

/// Check again in the writer: a fact written since the page was read keeps its subject.
const DELETE_ACTIVITY_SQL: &str = "DELETE FROM attribution_subject_activity
    WHERE subject_key=?1 AND last_activity_ms<?2 AND latest_seq<=?3";

const DELETE_SUBJECT_SQL: &str = "DELETE FROM attribution_fact
    WHERE subject_key=?1";

/// Where the current walk over all subjects stands. It is kept in memory only: after
/// a restart a walk starts from the first subject, which costs reads but no writes.
#[derive(Debug, Default)]
pub(crate) struct RetentionWalk {
    after: String,
    finished_at: Option<i64>,
}

impl RetentionWalk {
    /// A subject expires after 30 days, so finding it up to a day later is early
    /// enough. A finish time in the future means the clock was set back; walk then too.
    pub(super) fn is_due(&self, now: i64) -> bool {
        self.finished_at
            .is_none_or(|at| !(0..WALK_INTERVAL_MS).contains(&now.saturating_sub(at)))
    }
}

#[derive(Debug, Default)]
pub(super) struct WalkPage {
    pub(super) due: Vec<String>,
    /// The last subject read, or `None` when no subject is left.
    last: Option<String>,
}

/// The newest fact retention may delete, bounded by the acknowledged sequence.
fn prunable_through(conn: &Connection) -> rusqlite::Result<i64> {
    let acknowledged: Option<i64> = conn.query_row(
        "SELECT acknowledged_seq FROM attribution_retention WHERE singleton=1",
        [],
        |r| r.get(0),
    )?;
    let max_seq: i64 = conn.query_row(
        "SELECT COALESCE(MAX(seq),0) FROM attribution_fact",
        [],
        |r| r.get(0),
    )?;
    // Exclude the subject containing MAX(seq): the next insert counts on from it,
    // and a reader with a saved cursor would skip any reused sequence.
    Ok(acknowledged.unwrap_or(max_seq).min(max_seq - 1))
}

pub(super) fn walk_page(
    conn: &Connection,
    after: &str,
    cutoff: i64,
    limit: i64,
) -> rusqlite::Result<WalkPage> {
    let through = prunable_through(conn)?;
    let mut page = WalkPage::default();
    let mut statement = conn.prepare_cached(WALK_SQL)?;
    let mut rows = statement.query(params![after, through, cutoff, limit])?;
    while let Some(row) = rows.next()? {
        let subject: String = row.get(0)?;
        if row.get(1)? {
            page.due.push(subject.clone());
        }
        page.last = Some(subject);
    }
    Ok(page)
}

/// Delete subjects from the front of `due` until `BATCH` facts are gone. Returns the
/// facts deleted and how many subjects were judged.
pub(super) fn delete_due(
    conn: &Connection,
    due: &[String],
    cutoff: i64,
) -> rusqlite::Result<(usize, usize)> {
    let through = prunable_through(conn)?;
    let mut deleted = 0;
    for (index, subject) in due.iter().enumerate() {
        let idle = conn
            .prepare_cached(DELETE_ACTIVITY_SQL)?
            .execute(params![subject, cutoff, through])?
            == 1;
        if idle {
            deleted += conn
                .prepare_cached(DELETE_SUBJECT_SQL)?
                .execute([subject])?;
            trim_parent_links(conn, subject)?;
        }
        if deleted >= BATCH as usize {
            return Ok((deleted, index + 1));
        }
    }
    Ok((deleted, due.len()))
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
    /// Note how far the Spending Tracker has read. A position beyond the last
    /// fact counts as nothing read: the store was restored from a backup, and the
    /// tracker then reads its facts again from the first one.
    pub fn acknowledge_attribution_cursor(&self, after: i64) -> Result<(), CoreStoreError> {
        // Replays, snapshot restores and empty polls often repeat a previous
        // cursor. They don't need the writer. Recheck on the writer for races.
        let (last, known) = self.with_read(|conn| {
            conn.query_row(
                "SELECT (SELECT COALESCE(MAX(seq),0) FROM attribution_fact), acknowledged_seq
                 FROM attribution_retention WHERE singleton=1",
                [],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?)),
            )
        })?;
        let after = if after > last { 0 } else { after };
        if known.is_some_and(|known| known >= after) {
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

    /// Continue the walk that deletes subjects idle for 30 days, one bounded part per
    /// call. After a complete walk, calls do nothing until the next one is due.
    pub fn prune_scheduled_attribution_facts(&self, now: i64) -> Result<usize, CoreStoreError> {
        let mut walk = self
            .attribution_walk
            .lock()
            .expect("attribution walk poisoned");
        if !walk.is_due(now) {
            return Ok(0);
        }
        self.walk_attribution_subjects(&mut walk, now, WALK_PAGE)
    }

    /// Walk from the first subject at once, whenever the last walk was.
    #[cfg(test)]
    pub(crate) fn prune_attribution_facts(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.walk_attribution_subjects(&mut RetentionWalk::default(), now, WALK_PAGE)
    }

    /// Read pages on a reader connection and take the writer only for subjects that
    /// can go, so a walk that finds none writes nothing.
    pub(super) fn walk_attribution_subjects(
        &self,
        walk: &mut RetentionWalk,
        now: i64,
        page_size: i64,
    ) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(30 * DAY_MS);
        let mut deleted = 0;
        let mut writes_left = BATCHES_PER_PASS;
        for _ in 0..BATCHES_PER_PASS {
            let page = self.with_read(|conn| walk_page(conn, &walk.after, cutoff, page_size))?;
            let Some(last) = page.last else {
                *walk = RetentionWalk {
                    after: String::new(),
                    finished_at: Some(now),
                };
                return Ok(deleted);
            };
            let mut due = page.due.as_slice();
            while !due.is_empty() {
                if writes_left == 0 {
                    return Ok(deleted);
                }
                let (count, judged) = self.with_conn(|conn| {
                    let tx = conn.unchecked_transaction()?;
                    let progress = delete_due(&tx, due, cutoff)?;
                    tx.commit()?;
                    Ok(progress)
                })?;
                deleted += count;
                writes_left -= 1;
                walk.after.clone_from(&due[judged - 1]);
                due = &due[judged..];
            }
            walk.after = last;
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
    fn attribution_retention_protects_late_linked_ancestors() {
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
            update_activity(
                &conn,
                &key(&subject).unwrap(),
                seq,
                recorded_at_ms,
                parent.as_ref(),
            )
            .unwrap();
        }
        let cutoff = now - 30 * DAY_MS;
        let due = walk_page(&conn, "", cutoff, WALK_PAGE).unwrap().due;
        assert_eq!(delete_due(&conn, &due, cutoff).unwrap(), (1, 1));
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
    fn attribution_retention_sql_seeks_subject_keys() {
        let conn = migrated_attribution_only();
        for (sql, params, search) in [
            (WALK_SQL, vec![1, 12, 4, 5], "SEARCH attribution_subject_activity USING PRIMARY KEY (subject_key>?)"),
            (DELETE_ACTIVITY_SQL, vec![1, 12, 4], "SEARCH attribution_subject_activity USING PRIMARY KEY (subject_key=?)"),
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

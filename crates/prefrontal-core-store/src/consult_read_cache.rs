//! Revision-validated retained consult reads. Phase drivers still run on their
//! normal clocks: task completions, routing availability and deadlines can move
//! without changing a consult snapshot.

use super::*;
use prefrontal_core::campaign::CampaignRecord;

#[cfg(test)]
thread_local! {
    pub(super) static CONSULT_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static SNAPSHOT_LOADS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    pub(crate) static CAMPAIGN_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static FULL_READS: std::cell::Cell<[usize; 2]> = const { std::cell::Cell::new([0; 2]) };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consult_revisions_cover_every_snapshot_source_and_rollback_and_id_reuse() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(
            "PRAGMA foreign_keys=ON;
            CREATE TABLE consult(consult_id TEXT PRIMARY KEY);
            CREATE TABLE campaign(campaign_id TEXT PRIMARY KEY);
            CREATE TABLE panel_round(consult_id TEXT);
            CREATE TABLE llm_attempt(consult_id TEXT);
            CREATE TABLE member_verdict(consult_id TEXT);
            CREATE TABLE synthesis_result(consult_id TEXT);
            CREATE TABLE classify_attempt(consult_id TEXT);
            CREATE TABLE seeded_plan_envelope(child_consult_id TEXT);",
        )
        .unwrap();
        c.execute_batch(&crate::baseline::objects_sql(&[
            "consult_read_revision",
            "consult_read_revision_insert",
            "consult_read_revision_update",
            "campaign_read_revision_insert",
            "campaign_read_revision_update",
            "campaign_read_revision_delete",
            "consult_read_panel_insert",
            "consult_read_panel_update",
            "consult_read_panel_delete",
            "consult_read_attempt_insert",
            "consult_read_attempt_update",
            "consult_read_attempt_delete",
            "consult_read_verdict_insert",
            "consult_read_verdict_update",
            "consult_read_verdict_delete",
            "consult_read_synthesis_insert",
            "consult_read_synthesis_update",
            "consult_read_synthesis_delete",
            "consult_read_classify_insert",
            "consult_read_classify_update",
            "consult_read_classify_delete",
            "consult_read_seed_insert",
            "consult_read_seed_update",
            "consult_read_seed_delete",
        ]))
        .unwrap();
        // Inserted after the triggers, so each consult gets its revision row.
        c.execute_batch("INSERT INTO consult VALUES('cached'),('other');")
            .unwrap();
        let other = revision(&c, "other").unwrap();
        for (table, column) in [
            ("panel_round", "consult_id"),
            ("llm_attempt", "consult_id"),
            ("member_verdict", "consult_id"),
            ("synthesis_result", "consult_id"),
            ("classify_attempt", "consult_id"),
            ("seeded_plan_envelope", "child_consult_id"),
        ] {
            let mut previous = revision(&c, "cached").unwrap();
            for sql in [
                format!("INSERT INTO {table} VALUES('cached')"),
                format!("UPDATE {table} SET {column}={column}"),
                format!("DELETE FROM {table}"),
            ] {
                c.execute(&sql, []).unwrap();
                let next = revision(&c, "cached").unwrap();
                assert_ne!(next, previous, "{sql}");
                assert_eq!(revision(&c, "other").unwrap(), other);
                previous = next;
            }
        }
        let previous = revision(&c, "cached").unwrap();
        c.execute_batch(
            "BEGIN; UPDATE consult SET consult_id=consult_id WHERE consult_id='cached';",
        )
        .unwrap();
        assert_ne!(revision(&c, "cached").unwrap(), previous);
        c.execute_batch("ROLLBACK;").unwrap();
        assert_eq!(revision(&c, "cached").unwrap(), previous);
        c.execute_batch(
            "DELETE FROM consult WHERE consult_id='cached'; INSERT INTO consult VALUES('cached');",
        )
        .unwrap();
        assert_ne!(revision(&c, "cached").unwrap(), previous);
        // A consult id can be rewritten in place; the token follows it to the new id
        // and changes, so a reader keyed on either id rereads.
        let before = revision(&c, "other").unwrap().unwrap();
        c.execute(
            "UPDATE consult SET consult_id='renamed' WHERE consult_id='other'",
            [],
        )
        .unwrap();
        assert_eq!(revision(&c, "other").unwrap(), None);
        assert_ne!(revision(&c, "renamed").unwrap().unwrap(), before);
    }
}

#[derive(Default)]
pub(crate) struct ConsultReadCache {
    records: HashMap<String, (Vec<u8>, ConsultRecord)>,
    snapshots: HashMap<(String, bool), (Vec<u8>, ConsultSnapshot)>,
    campaigns: HashMap<String, (Vec<u8>, Option<CampaignRecord>)>,
}
prefrontal_core::held_bytes!(entries(records, snapshots, campaigns) ConsultReadCache {
    records,
    snapshots,
    campaigns,
});

fn revision(conn: &Connection, id: &str) -> rusqlite::Result<Option<Vec<u8>>> {
    conn.query_row(
        "SELECT revision FROM consult_read_revision WHERE consult_id=?1",
        [id],
        |row| row.get(0),
    )
    .optional()
}

fn campaign_revision(conn: &Connection, id: &str) -> rusqlite::Result<Option<Vec<u8>>> {
    conn.query_row(
        "SELECT campaign_revision FROM consult_read_revision WHERE consult_id=?1",
        [id],
        |row| row.get(0),
    )
    .optional()
}

struct ReadRevisions {
    snapshot: Vec<u8>,
    consult: Vec<u8>,
}

pub(super) struct AttemptClockPatch {
    consult_id: String,
    before: ReadRevisions,
    after: ReadRevisions,
}

fn read_revisions(conn: &Connection, id: &str) -> rusqlite::Result<Option<ReadRevisions>> {
    conn.query_row(
        "SELECT revision,campaign_revision FROM consult_read_revision WHERE consult_id=?1",
        [id],
        |row| {
            Ok(ReadRevisions {
                snapshot: row.get(0)?,
                consult: row.get(1)?,
            })
        },
    )
    .optional()
}

pub(super) fn refresh_attempt_after_preflight(
    conn: &Connection,
    attempt_id: &str,
    next_action_at: i64,
    (state, previous_next, previous_probes): &(String, i64, i64),
) -> rusqlite::Result<bool> {
    Ok(conn.prepare_cached(REFRESH_ATTEMPT_SQL)?.execute(params![
        attempt_id,
        next_action_at,
        state,
        previous_next,
        previous_probes
    ])? == 1)
}

pub(super) fn write_attempt_clock(
    conn: &Connection,
    id: &str,
    next_action_at: i64,
    clock: &(String, i64, i64),
) -> rusqlite::Result<(bool, Option<AttemptClockPatch>)> {
    let tx = rusqlite::Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)?;
    let consult_id: Option<String> = tx
        .query_row(
            "SELECT consult_id FROM llm_attempt WHERE attempt_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(consult_id) = consult_id else {
        return Ok((false, None));
    };
    let before = read_revisions(&tx, &consult_id)?;
    let changes = tx.total_changes();
    if !refresh_attempt_after_preflight(&tx, id, next_action_at, clock)? {
        return Ok((false, None));
    }
    let after = read_revisions(&tx, &consult_id)?;
    // The attempt and its revision change. Moving the earliest clock may also
    // update consult.recovery_order_at (not part of ConsultRecord) and its revision.
    // Do not repair cache entries if any additional row changed in this write.
    let patch = before.zip(after).and_then(|(before, after)| {
        let expected = if before.consult == after.consult {
            2
        } else {
            4
        };
        (before.snapshot != after.snapshot && tx.total_changes() - changes == expected).then_some(
            AttemptClockPatch {
                consult_id,
                before,
                after,
            },
        )
    });
    tx.commit()?;
    Ok((true, patch))
}

impl AlfonsoCoreStore {
    pub(super) fn patch_attempt_clock(
        &self,
        attempt_id: &str,
        next_action_at: i64,
        patch: AttemptClockPatch,
    ) {
        let mut cache = self
            .consult_read_cache
            .lock()
            .expect("consult read cache poisoned");
        // A different writer or an older SQLite reader may have published in
        // the meantime. Only a cache at this write's exact predecessor can be patched.
        if let Some((revision, _)) = cache.records.get_mut(&patch.consult_id) {
            if *revision == patch.before.consult {
                revision.clone_from(&patch.after.consult);
            }
        }
        for phase_only in [false, true] {
            let key = (patch.consult_id.clone(), phase_only);
            if let Some((revision, snapshot)) = cache.snapshots.get_mut(&key) {
                if *revision != patch.before.snapshot {
                    continue;
                }
                if let Some(attempt) = snapshot
                    .attempts
                    .iter_mut()
                    .find(|row| row.attempt_id == attempt_id)
                {
                    attempt.next_action_at = next_action_at;
                    attempt.probe_attempts = 0;
                    revision.clone_from(&patch.after.snapshot);
                } else {
                    cache.snapshots.remove(&key);
                }
            }
        }
    }

    /// Full campaign and consult snapshot requests, including retained-cache hits.
    #[cfg(any(test, feature = "test-support"))]
    pub fn full_campaign_and_snapshot_reads_for_test(&self) -> [usize; 2] {
        FULL_READS.with(std::cell::Cell::get)
    }

    pub(crate) fn cached_campaign_conn(
        &self,
        conn: &Connection,
        id: &str,
    ) -> rusqlite::Result<Option<CampaignRecord>> {
        #[cfg(any(test, feature = "test-support"))]
        FULL_READS.with(|count| {
            let [campaign, snapshot] = count.get();
            count.set([campaign + 1, snapshot]);
        });
        let token = campaign_revision(conn, id)?;
        let mut cache = self
            .consult_read_cache
            .lock()
            .expect("consult read cache poisoned");
        let Some(token) = token else {
            cache.campaigns.remove(id);
            return Ok(None);
        };
        if let Some((previous, campaign)) = cache.campaigns.get(id) {
            if previous == &token {
                return Ok(campaign.clone());
            }
        }
        let campaign = crate::campaign::get_campaign_conn(conn, id)?;
        if cache.campaigns.len() >= 64 {
            cache.campaigns.clear();
        }
        cache
            .campaigns
            .insert(id.to_owned(), (token, campaign.clone()));
        Ok(campaign)
    }

    pub(super) fn cached_consult_conn(
        &self,
        conn: &Connection,
        id: &str,
    ) -> rusqlite::Result<Option<ConsultRecord>> {
        // A consult row write invalidates this token, but changes to panel
        // children do not unless they also move the consult's recovery order.
        let token = campaign_revision(conn, id)?;
        let mut cache = self
            .consult_read_cache
            .lock()
            .expect("consult read cache poisoned");
        let Some(token) = token else {
            cache.records.remove(id);
            return Ok(None);
        };
        if let Some((previous, record)) = cache.records.get(id) {
            if previous == &token {
                return Ok(Some(record.clone()));
            }
        }
        let record = get_consult_conn(conn, id)?;
        if let Some(record) = &record {
            // Bound retained documents even when callers inspect many ended consults.
            if cache.records.len() >= 64 {
                cache.records.clear();
            }
            cache.records.insert(id.to_owned(), (token, record.clone()));
        }
        Ok(record)
    }

    pub(super) fn cached_consult_snapshot_conn(
        &self,
        conn: &Connection,
        id: &str,
        current_phase_only: bool,
    ) -> rusqlite::Result<Option<ConsultSnapshot>> {
        #[cfg(any(test, feature = "test-support"))]
        FULL_READS.with(|count| {
            let [campaign, snapshot] = count.get();
            count.set([campaign, snapshot + 1]);
        });
        // Like task_read_if_changed, validate the token and load the payload in
        // the same SQLite read transaction. No wall-clock timestamp is a revision.
        let token = revision(conn, id)?;
        let key = (id.to_owned(), current_phase_only);
        let mut cache = self
            .consult_read_cache
            .lock()
            .expect("consult read cache poisoned");
        let Some(token) = token else {
            cache.snapshots.remove(&key);
            return Ok(None);
        };
        if let Some((previous, snapshot)) = cache.snapshots.get(&key) {
            if previous == &token {
                return Ok(Some(snapshot.clone()));
            }
        }
        let snapshot = consult_snapshot_conn(
            conn,
            id,
            current_phase_only,
            self.consult_snapshot_indexes_ready_conn(conn)?,
        )?;
        if let Some(snapshot) = &snapshot {
            if cache.snapshots.len() >= 64 {
                cache.snapshots.clear();
            }
            cache.snapshots.insert(key, (token, snapshot.clone()));
        }
        Ok(snapshot)
    }
}

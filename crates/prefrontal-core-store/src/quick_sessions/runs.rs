//! What the runners' run events change on a quick session's row.

use super::*;

/// Where a run event stands among its session's events.
#[derive(Debug, Clone, Copy)]
pub struct RunPosition<'a> {
    /// `seq` counts within one epoch. A runner without epochs always sends "".
    pub epoch: &'a str,
    pub seq: i64,
    /// When the runner's event was published.
    pub at_ms: i64,
}

/// A run event that was newer than what its session's row had.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedRun {
    pub id: String,
    /// The version of the change for `session.watch`. `None` if no list shows
    /// a change, also while the session is still opening: the end of the open
    /// sends its own notice.
    pub version: Option<i64>,
}

const FOR_RUN: &str = "SELECT id FROM quick_sessions WHERE runner_ref=?1 AND delete_step=0";

impl AlfonsoCoreStore {
    /// The quick session whose runner names it `runner_ref`. Most run events
    /// belong to other sessions, so this must stay an indexed read.
    pub fn quick_session_for_run(
        &self,
        runner_ref: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(FOR_RUN)?
                .query_row([runner_ref], |row| row.get(0))
                .optional()
        })
    }

    /// Apply one run event to its session, unless the row already has this
    /// event or a later one. `moved` says that a run started or ended, which
    /// is what `last_activity_at_ms` tells. `shown` says that a list shows the
    /// change. Without it only the row's position moves on, so that an older
    /// event delivered later still counts as late.
    pub fn record_quick_session_run(
        &self,
        runner_ref: &str,
        position: RunPosition<'_>,
        moved: bool,
        shown: bool,
    ) -> Result<Option<RecordedRun>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            // Numbers of two epochs can't be compared, so there the time decides.
            // An event that only says that the runner dropped some events doesn't
            // move that time, so a late start of the epoch before it still passes.
            // An epoch only changes when the runner restarts, and the session's next
            // event corrects the row.
            let recorded: Option<(String, bool)> = tx
                .query_row(
                    "UPDATE quick_sessions SET run_epoch=?2, run_seq=?3,
                         last_activity_at_ms=CASE WHEN ?5 THEN ?4 ELSE last_activity_at_ms END
                     WHERE runner_ref=?1 AND delete_step=0 AND CASE
                         WHEN run_epoch IS NULL THEN 1
                         WHEN run_epoch=?2 THEN run_seq<?3
                         ELSE coalesce(last_activity_at_ms,0)<=?4 END
                     RETURNING id,opened",
                    params![
                        runner_ref,
                        position.epoch,
                        position.seq,
                        position.at_ms,
                        moved
                    ],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let Some((id, opened)) = recorded else {
                return Ok(None);
            };
            let version = (opened && shown).then(|| next_version(&tx)).transpose()?;
            tx.commit()?;
            Ok(Some(RecordedRun { id, version }))
        })
    }

    /// Give the sessions opened before the reference was stored theirs.
    pub fn fill_quick_session_runner_refs(
        &self,
        derive: impl Fn(&StoredSession) -> String,
    ) -> Result<(), CoreStoreError> {
        let missing: Vec<StoredSession> = self.with_read(|conn| {
            conn.prepare(&format!("{SELECT} WHERE runner_ref IS NULL"))?
                .query_map([], decode)?
                .collect()
        })?;
        for row in missing {
            let runner_ref = derive(&row);
            self.with_conn(|conn| {
                conn.execute(
                    "UPDATE quick_sessions SET runner_ref=?2 WHERE id=?1 AND runner_ref IS NULL",
                    params![row.id, runner_ref],
                )
            })?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_session_of_a_run_is_found_by_an_index() {
        let (_scratch, store) = super::super::tests::fixture();
        let plan: String = store
            .with_read(|conn| {
                conn.query_row(
                    &format!("EXPLAIN QUERY PLAN {FOR_RUN}"),
                    ["reference"],
                    |row| row.get(3),
                )
            })
            .unwrap();
        assert!(plan.contains("quick_sessions_runner_ref"), "{plan}");
    }

    #[test]
    fn a_session_opened_before_the_reference_was_stored_gets_its_own() {
        let (_scratch, store) = super::super::tests::fixture();
        for name in ["old", "new"] {
            let row = super::super::tests::session(&format!("qs_{name}"), name, 1);
            store.reserve_quick_session(&row, "stored").unwrap();
        }
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE quick_sessions SET runner_ref=NULL WHERE id='qs_old'",
                    [],
                )
            })
            .unwrap();
        store
            .fill_quick_session_runner_refs(|row| format!("ref-{}", row.session))
            .unwrap();
        for (runner_ref, id) in [
            ("ref-old", Some("qs_old")),
            ("stored", Some("qs_new")),
            ("ref-new", None),
        ] {
            assert_eq!(
                store.quick_session_for_run(runner_ref).unwrap().as_deref(),
                id
            );
        }
    }
}

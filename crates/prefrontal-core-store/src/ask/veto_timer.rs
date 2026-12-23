use prefrontal_core::ask::{store::AskStoreError, AskSilencePolicy, SilencePolicyMode};
use rusqlite::{Connection, OptionalExtension};

use super::{err, parse_json, AskThreadEntry};
use crate::{startup_indexes::USER_VETO_DEADLINE, AlfonsoCoreStore};

const DUE_USER_VETOES_SQL: &str = "
    SELECT request_id, silence_policy_json
    FROM ask_requests INDEXED BY ask_user_veto_deadline_idx
    WHERE recipient_kind = 'user' AND answered_at IS NULL AND canceled_at IS NULL
      AND auto_proceeded_at IS NULL AND silence_policy_json IS NOT NULL
      AND CASE WHEN json_valid(silence_policy_json) THEN
            CASE WHEN json_extract(silence_policy_json, '$.mode') = 'veto_window'
                       AND json_type(silence_policy_json, '$.waitUntil') = 'integer'
                 THEN json_extract(silence_policy_json, '$.waitUntil') END
          END <= ?1
    ORDER BY asked_at, rowid";

fn timer_suspended(conn: &Connection, request_id: &str) -> rusqlite::Result<bool> {
    let thread = conn
        .prepare_cached("SELECT thread_json FROM ask_requests WHERE request_id = ?1")?
        .query_row([request_id], |row| row.get::<_, Option<String>>(0))
        .optional()?
        .flatten();
    Ok(parse_json::<Vec<AskThreadEntry>>(thread)
        .and_then(|entries| entries.last().map(|entry| entry.who == "user"))
        .unwrap_or(false))
}

impl AlfonsoCoreStore {
    pub fn ask_timer_suspended(&self, request_id: &str) -> Result<bool, AskStoreError> {
        self.with_read(|conn| timer_suspended(conn, request_id))
            .map_err(err)
    }

    /// Oldest open vetoes with elapsed deadlines and no pending user clarification.
    pub fn due_user_veto_request_ids(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<String>, AskStoreError> {
        self.with_read(|conn| {
            let sql = USER_VETO_DEADLINE.sql(conn, DUE_USER_VETOES_SQL)?;
            let mut statement = conn.prepare_cached(&sql)?;
            let mut rows = statement.query([now])?;
            let mut due = Vec::new();
            while due.len() < limit {
                let Some(row) = rows.next()? else { break };
                // SQLite narrows the search by deadline; a policy still has to decode as
                // the typed veto policy before it can enter the timer's batch.
                if !parse_json::<AskSilencePolicy>(row.get(1)?).is_some_and(|policy| {
                    policy.mode == SilencePolicyMode::VetoWindow
                        && policy.wait_until.is_some_and(|deadline| deadline <= now)
                }) {
                    continue;
                }
                let id: String = row.get(0)?;
                if !timer_suspended(conn, &id).unwrap_or(true) {
                    due.push(id);
                }
            }
            Ok(due)
        })
        .map_err(err)
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn ask_body_reads_for_test() -> usize {
        ASK_BODY_READS.get()
    }
}

#[cfg(feature = "test-support")]
thread_local! {
    static ASK_BODY_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "test-support")]
pub(super) fn count_ask_body_read() {
    ASK_BODY_READS.set(ASK_BODY_READS.get() + 1);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::tests::{fresh_store, refs_input};
    use prefrontal_core::ask::store::AskStore;

    #[test]
    fn veto_timer_seeks_by_deadline_after_the_deferred_index_build() {
        let store = fresh_store("veto-timer-plan");
        store
            .with_read(|conn| {
                assert!(!USER_VETO_DEADLINE.present(conn)?);
                Ok(())
            })
            .unwrap();
        assert!(store.due_user_veto_request_ids(100, 1).unwrap().is_empty());

        store.prepare_deferred_migration_indexes().unwrap();
        store
            .with_read(|conn| {
                let sql = USER_VETO_DEADLINE.sql(conn, DUE_USER_VETOES_SQL)?;
                let plan = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map([100], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    plan.iter().any(|line| line.contains(
                        "SEARCH ask_requests USING INDEX ask_user_veto_deadline_idx (<expr><?)"
                    )),
                    "{plan:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn veto_timer_limits_only_eligible_requests_in_asked_order() {
        let store = fresh_store("veto-timer-candidates");
        let now = 2_000;
        for (i, (id, deadline)) in [
            ("suspended-1", now - 100),
            ("suspended-2", now - 100),
            ("future", now + 1),
            ("malformed", now - 10),
            ("not-a-typed-policy", now - 10),
            ("at-deadline", now),
            ("asked-later", now - 1),
        ]
        .into_iter()
        .enumerate()
        {
            let mut input = refs_input(id);
            input.asked_at = Some(i as i64 + 1_000);
            input.silence_policy = Some(AskSilencePolicy {
                mode: SilencePolicyMode::VetoWindow,
                wait_until: Some(deadline),
                effective_autonomy: 0.5,
            });
            store.record(&input).unwrap();
            if id.starts_with("suspended") {
                store
                    .request_ask_clarification(id, "Which one?", now)
                    .unwrap();
            }
        }
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE ask_requests SET silence_policy_json=?1 WHERE request_id=?2",
                    ["{", "malformed"],
                )?;
                conn.execute(
                    "UPDATE ask_requests SET silence_policy_json=?1 WHERE request_id=?2",
                    [
                        r#"{"mode":"veto_window","waitUntil":1990}"#,
                        "not-a-typed-policy",
                    ],
                )?;
                Ok(())
            })
            .unwrap();

        let assert_candidates = || {
            assert_eq!(
                store.due_user_veto_request_ids(now, 1).unwrap(),
                ["at-deadline"]
            );
            assert_eq!(
                store.due_user_veto_request_ids(now, 2).unwrap(),
                ["at-deadline", "asked-later"]
            );
        };
        assert_candidates();
        store.prepare_deferred_migration_indexes().unwrap();
        assert_candidates();
    }
}

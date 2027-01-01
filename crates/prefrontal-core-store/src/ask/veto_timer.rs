use prefrontal_core::ask::{store::AskStoreError, AskSilencePolicy, SilencePolicyMode};
use rusqlite::{params, Connection, OptionalExtension};
use std::sync::atomic::Ordering;

use super::{
    err, parse_json, row_to_ask, stored_policy::StoredPolicy, AskThreadEntry, CountdownClock,
    MissingAskPush,
};
use crate::{startup_indexes::USER_VETO_DEADLINE, AlfonsoCoreStore};

pub(super) const DUE_USER_VETOES_SQL: &str = "
    SELECT request_id, silence_policy_json, asked_at, rowid
    FROM ask_requests INDEXED BY ask_user_veto_deadline_idx
    WHERE recipient_kind = 'user' AND answered_at IS NULL AND canceled_at IS NULL
      AND auto_proceeded_at IS NULL AND silence_policy_json IS NOT NULL
      AND CASE WHEN json_valid(silence_policy_json) THEN
            CASE WHEN json_extract(silence_policy_json, '$.mode') = 'veto_window'
                       AND json_type(silence_policy_json, '$.waitUntil') = 'integer'
                 THEN json_extract(silence_policy_json, '$.waitUntil') END
          END <= ?1
      AND (?2 IS NULL OR (asked_at, rowid) > (?2, ?3))
    ORDER BY asked_at, rowid";

/// What a countdown that rested has at least left once it goes on, so that the person can read
/// the reply, or see the question at all, before its default applies.
pub(super) const MIN_COUNTDOWN_AFTER_REST_MS: i64 = 15 * 60_000;

/// Whether the person asked for a clarification in the current round and has no reply yet. One
/// from an earlier round holds nothing: the person has answered that round since.
pub(super) fn timer_suspended(conn: &Connection, request_id: &str) -> rusqlite::Result<bool> {
    Ok(resting_since(conn, request_id)?.is_some())
}

/// Since when the countdown rests because the person waits for a reply, if it does.
pub(super) fn resting_since(conn: &Connection, request_id: &str) -> rusqlite::Result<Option<i64>> {
    #[cfg(test)]
    tests::THREAD_READS.set(tests::THREAD_READS.get() + 1);
    let thread = conn
        .prepare_cached("SELECT thread_json FROM ask_requests WHERE request_id = ?1")?
        .query_row([request_id], |row| row.get::<_, Option<String>>(0))
        .optional()?
        .flatten();
    let entries = parse_json::<Vec<AskThreadEntry>>(thread).unwrap_or_default();
    if entries.last().is_none_or(|entry| entry.who != "user") {
        return Ok(None);
    }
    let earlier = StoredPolicy::read(conn, request_id)?.earlier_entries();
    // The person can write more than once before the reply. The first of it stopped the countdown.
    Ok(entries
        .get(earlier..)
        .unwrap_or_default()
        .iter()
        .rev()
        .take_while(|entry| entry.who == "user")
        .last()
        .map(|entry| entry.at_ms))
}

/// Let the countdown that rested since the person asked back go on at `at`, with the time that
/// was left then and at least [`MIN_COUNTDOWN_AFTER_REST_MS`]. Call it before the reply is
/// stored: afterwards nothing says that the countdown rested. A question kept for later gets
/// the same minimum without starting its countdown.
pub(super) fn resume_after_reply(
    conn: &Connection,
    request_id: &str,
    at: i64,
    clock: &CountdownClock<'_>,
) -> rusqlite::Result<()> {
    let Some(since) = resting_since(conn, request_id)? else {
        return Ok(());
    };
    let mut policy = StoredPolicy::read(conn, request_id)?;
    if let Some(deadline) = policy.take_deadline() {
        let left = (clock.left)(since, deadline).max(MIN_COUNTDOWN_AFTER_REST_MS);
        policy.set_deadline((clock.end)(at, left));
    } else {
        let mut kept = policy.kept();
        let Some((from, deadline)) = kept.countdown else {
            return Ok(());
        };
        if (clock.left)(from, deadline) >= MIN_COUNTDOWN_AFTER_REST_MS {
            return Ok(());
        }
        kept.countdown = Some((from, (clock.end)(from, MIN_COUNTDOWN_AFTER_REST_MS)));
        policy.set_kept(kept)?;
    }
    policy.write(conn, request_id)
}

#[derive(Default)]
struct VetoPage {
    due: Vec<String>,
    /// How many requests the page read, with those it left out.
    looked_at: usize,
    /// The last of them, unless the page reached the end.
    next: Option<(i64, i64)>,
}

/// A countdown starts when the question is asked, changed or passed on to the person,
/// whichever came last. A form that was reopened counts from its new round.
pub(super) fn countdown_started(conn: &Connection, id: &str) -> rusqlite::Result<i64> {
    conn.prepare_cached(
        "SELECT MAX(asked_at,COALESCE(updated_at,asked_at),COALESCE(escalated_at,asked_at))
         FROM ask_requests WHERE request_id=?1",
    )?
    .query_row([id], |row| row.get(0))
}

impl AlfonsoCoreStore {
    pub fn set_rollback_veto_reset_pending(&self, pending: bool) {
        self.rollback_veto_reset_pending
            .store(pending, Ordering::Release);
    }

    pub fn ask_timer_suspended(&self, request_id: &str) -> Result<bool, AskStoreError> {
        self.with_read(|conn| timer_suspended(conn, request_id))
            .map_err(err)
    }

    /// Look at up to `limit` open vetoes with elapsed deadlines, oldest first, and return those
    /// without a pending user clarification. Each call goes on after the last request looked at
    /// and starts again at the end, so requests the timer can't act on never hide the later ones.
    pub fn due_user_veto_request_ids(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<Vec<String>, AskStoreError> {
        if self.rollback_veto_reset_pending.load(Ordering::Acquire) {
            return Ok(Vec::new());
        }
        let mut cursor = self
            .user_veto_cursor
            .lock()
            .map_err(|_| AskStoreError("user veto cursor poisoned".into()))?;
        let mut page = self.due_user_veto_page(now, *cursor, limit)?;
        if page.looked_at == 0 && cursor.is_some() {
            page = self.due_user_veto_page(now, None, limit)?;
        }
        *cursor = page.next;
        Ok(page.due)
    }

    /// The due requests among the next `limit` after `after`.
    fn due_user_veto_page(
        &self,
        now: i64,
        after: Option<(i64, i64)>,
        limit: usize,
    ) -> Result<VetoPage, AskStoreError> {
        self.with_read(|conn| {
            let sql = USER_VETO_DEADLINE.sql(conn, DUE_USER_VETOES_SQL)?;
            let mut statement = conn.prepare_cached(&sql)?;
            let mut rows =
                statement.query(params![now, after.map(|at| at.0), after.map(|at| at.1)])?;
            let mut page = VetoPage::default();
            while page.looked_at < limit {
                let Some(row) = rows.next()? else {
                    page.next = None;
                    break;
                };
                page.looked_at += 1;
                page.next = Some((row.get(2)?, row.get(3)?));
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
                    page.due.push(id);
                }
            }
            Ok(page)
        })
        .map_err(err)
    }

    /// Give every open question with a running countdown its full time again from `now`, and
    /// return them, so that they ring again. For a store that is an older copy of itself: the
    /// person may have answered after the copy was made, and then the default must not apply
    /// only because the answer is missing.
    pub fn restart_user_veto_countdowns(
        &self,
        now: i64,
    ) -> Result<Vec<MissingAskPush>, AskStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let open = tx
                .prepare(&USER_VETO_DEADLINE.sql(&tx, DUE_USER_VETOES_SQL)?)?
                .query_map(params![i64::MAX, None::<i64>, None::<i64>], |row| {
                    row.get(0)
                })?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            let mut restarted = Vec::new();
            for id in open {
                // A question that is moving, or has moved, belongs to the other computer.
                if crate::agent_move::ask_write(&tx, &id).is_err() {
                    continue;
                }
                let mut policy = StoredPolicy::read(&tx, &id)?;
                let Some(deadline) = policy.take_deadline() else {
                    continue;
                };
                let started = countdown_started(&tx, &id)?;
                policy.set_deadline(now.saturating_add(deadline.saturating_sub(started).max(0)));
                policy.write(&tx, &id)?;
                tx.execute(
                    "UPDATE ask_requests SET updated_at=?2 WHERE request_id=?1",
                    params![id, now],
                )?;
                // A phone isn't sent the same round twice. These receipts are from before the
                // person saw or answered it, so they don't count for the new countdown.
                tx.execute(
                    "DELETE FROM ask_push_delivery WHERE ask_id=?1 AND kind='delivery'",
                    [&id],
                )?;
                restarted.push(tx.query_row(
                    "SELECT * FROM ask_requests WHERE request_id=?1",
                    [&id],
                    |row| {
                        Ok(MissingAskPush {
                            ask: row_to_ask(row)?,
                            revision: row.get("revision")?,
                            round: row.get::<_, Option<i64>>("form_round")?.unwrap_or(1),
                            event_at_ms: now,
                        })
                    },
                )?);
            }
            tx.commit()?;
            Ok(restarted)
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

    thread_local! {
        pub(super) static THREAD_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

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
                    .query_map(params![100, None::<i64>, None::<i64>], |row| {
                        row.get::<_, String>(3)
                    })?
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
    fn veto_timer_pages_over_requests_it_cannot_act_on_in_asked_order() {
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
            let all = store.due_user_veto_page(now, None, 10).unwrap().due;
            assert_eq!(all, ["at-deadline", "asked-later"]);
            // The timer goes on after the last request it looked at, also over those it can't
            // act on: two suspended ones, then one whose policy doesn't decode.
            let next = || store.due_user_veto_request_ids(now, 2).unwrap();
            assert!(next().is_empty());
            assert_eq!(next(), ["at-deadline"]);
            assert_eq!(next(), ["asked-later"]);
        };
        assert_candidates();
        store.prepare_deferred_migration_indexes().unwrap();
        assert_candidates();
    }

    #[test]
    fn an_older_store_gives_every_countdown_its_full_time_again() {
        let store = fresh_store("veto-timer-older-store");
        let mut input = refs_input("answered-after-the-copy");
        input.asked_at = Some(1_000);
        input.default_decision = Some("Delete it".into());
        input.silence_policy = Some(AskSilencePolicy {
            mode: SilencePolicyMode::VetoWindow,
            wait_until: Some(1_500),
            effective_autonomy: 0.5,
        });
        store.record(&input).unwrap();
        store
            .record_ask_push_delivery_with_key(
                &crate::ask::AskPushDelivery {
                    ask_id: "answered-after-the-copy".into(),
                    device: "fp-a".into(),
                    sent_at: 1_001,
                    kind: "delivery".into(),
                    apns_status: "200".into(),
                    device_fingerprint: Some("fp-a".into()),
                    device_name: None,
                },
                Some("answered-after-the-copy:revision:1:round:1"),
            )
            .unwrap();

        // A start that ends early is repeated. The countdown must not grow with each start.
        for now in [9_000, 9_100] {
            let restarted = store.restart_user_veto_countdowns(now).unwrap();
            assert_eq!(restarted.len(), 1);
            let policy = restarted[0].ask.silence_policy.as_ref().unwrap();
            assert_eq!(policy.wait_until, Some(now + 500));
            assert_eq!(restarted[0].event_at_ms, now);
        }
        let id = "answered-after-the-copy";
        assert!(store
            .due_user_veto_request_ids(9_599, 8)
            .unwrap()
            .is_empty());
        assert!(store
            .proceed_elapsed_veto(id, 9_599, None)
            .unwrap()
            .is_none());
        assert!(
            !store.ask_has_accepted_push(id, "delivery").unwrap(),
            "the old receipt would keep the phone silent"
        );
        assert_eq!(store.due_user_veto_request_ids(9_600, 8).unwrap(), [id]);
    }

    #[test]
    fn a_page_of_suspended_vetoes_does_not_hide_a_later_one() {
        const LIMIT: usize = 128;
        let store = fresh_store("veto-timer-suspended");
        for (id, asked_at) in [("suspended", 1), ("eligible", 2)] {
            let mut input = refs_input(id);
            input.asked_at = Some(asked_at);
            input.silence_policy = Some(AskSilencePolicy {
                mode: SilencePolicyMode::VetoWindow,
                wait_until: Some(10),
                effective_autonomy: 0.5,
            });
            store.record(&input).unwrap();
        }
        store
            .request_ask_clarification("suspended", "Which one?", 5)
            .unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?1)
                     INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,
                         asked_at,silence_policy_json,thread_json)
                     SELECT 'suspended-'||i,recipient_kind,asker_session_id,question,asked_at,
                         silence_policy_json,thread_json
                     FROM n, ask_requests WHERE request_id='suspended'",
                    [LIMIT as i64],
                )
            })
            .unwrap();

        let mut passes = Vec::new();
        for _ in 0..3 {
            THREAD_READS.set(0);
            passes.push(store.due_user_veto_request_ids(20, LIMIT).unwrap());
            assert!(THREAD_READS.get() <= LIMIT, "{}", THREAD_READS.get());
        }
        assert_eq!(passes, [vec![], vec!["eligible".to_owned()], vec![]]);
    }

    /// The timer reads settings and presence between choosing a question and going ahead.
    #[test]
    fn a_question_changed_after_the_timer_chose_it_stays_open() {
        let store = fresh_store("veto-timer-changed");
        let veto = |wait_until| AskSilencePolicy {
            mode: SilencePolicyMode::VetoWindow,
            wait_until: Some(wait_until),
            effective_autonomy: 0.5,
        };
        for (id, policy) in [
            (
                "now-blocks",
                AskSilencePolicy {
                    mode: SilencePolicyMode::Block,
                    wait_until: None,
                    effective_autonomy: 0.5,
                },
            ),
            ("waits-longer", veto(30)),
        ] {
            let mut input = refs_input(id);
            input.default_decision = Some("Delete it".into());
            input.silence_policy = Some(veto(10));
            store.record(&input).unwrap();
            assert_eq!(store.due_user_veto_request_ids(20, 8).unwrap(), [id]);
            store
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE ask_requests SET silence_policy_json=?2 WHERE request_id=?1",
                        params![id, serde_json::to_string(&policy).unwrap()],
                    )
                })
                .unwrap();
            assert!(store.proceed_elapsed_veto(id, 20, None).unwrap().is_none());
            assert!(store.get(id).unwrap().unwrap().auto_proceeded_at.is_none());
        }
        assert!(store
            .proceed_elapsed_veto("waits-longer", 30, None)
            .unwrap()
            .is_some());
    }
}

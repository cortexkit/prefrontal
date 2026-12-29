//! Countdowns of the person's questions without the time in which nobody could answer: the
//! computer slept, or core didn't run.

use prefrontal_core::ask::store::AskStoreError;
use rusqlite::{params, Connection, OptionalExtension};

use super::{
    err,
    keep_for_later::UNSETTLED_SQL,
    stored_policy::StoredPolicy,
    veto_timer::{
        countdown_started, resting_since, DUE_USER_VETOES_SQL, MIN_COUNTDOWN_AFTER_REST_MS,
    },
    CountdownClock,
};
use crate::{
    startup_indexes::USER_VETO_DEADLINE, AlfonsoCoreStore, CoreStoreErrorKind, StoreRefusal,
};

/// Up to when the sleeps are already taken off the stored deadlines, in `module_config`.
const TAKEN_OFF_UNTIL_KEY: &str = "ask_countdowns_without_sleep_until";

/// A shorter gap is no time that a person misses, for example a restart of core.
const SHORTEST_SLEEP_MS: i64 = 2 * 60_000;

/// An open question to the person whose default applies at `deadline`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunningCountdown {
    pub request_id: String,
    pub deadline: i64,
    revision: i64,
    started: i64,
    resting_since: Option<i64>,
}

impl RunningCountdown {
    /// The deadline without `sleeps`, which are in order and don't overlap, or `None` when they
    /// change nothing. After one that lasted a quarter of an hour, at least as much is left, so
    /// that the person sees the question first. A shorter one only stops the countdown: core can
    /// be restarted again and again, and the default must still apply at some time.
    pub fn without(&self, sleeps: &[(i64, i64)], clock: &CountdownClock<'_>) -> Option<i64> {
        let mut deadline = None;
        for &(from, woke) in sleeps {
            // While the person waits for a reply the countdown rests anyway, and the reply gives
            // it the time that was left when they asked.
            if woke <= self.started || self.resting_since.is_some_and(|since| woke > since) {
                continue;
            }
            let from = from.max(self.started);
            let left = (clock.left)(from, deadline.unwrap_or(self.deadline));
            let left = if woke.saturating_sub(from) >= MIN_COUNTDOWN_AFTER_REST_MS {
                left.max(MIN_COUNTDOWN_AFTER_REST_MS)
            } else if left > 0 {
                left
            } else {
                continue;
            };
            deadline = Some((clock.end)(woke, left));
        }
        deadline.filter(|deadline| *deadline != self.deadline)
    }
}

fn taken_off_until(conn: &Connection) -> rusqlite::Result<i64> {
    let stored: Option<String> = conn
        .prepare_cached("SELECT value_json FROM module_config WHERE key=?1")?
        .query_row([TAKEN_OFF_UNTIL_KEY], |row| row.get(0))
        .optional()?;
    Ok(stored.and_then(|at| at.parse().ok()).unwrap_or_default())
}

fn deferred_deadline(
    conn: &Connection,
    id: &str,
    revision: i64,
    original_deadline: i64,
) -> rusqlite::Result<Option<i64>> {
    conn.prepare_cached(
        "SELECT adjusted_deadline FROM ask_frozen_countdown
        WHERE request_id=?1 AND revision=?2 AND original_deadline=?3",
    )?
    .query_row(params![id, revision, original_deadline], |row| row.get(0))
    .optional()
}

/// Apply the accumulated sleep time after the source lets these questions be written again.
/// A successful departure drops the deferred credit when it deletes the freeze.
pub(crate) fn settle_frozen_countdowns(conn: &Connection, cut: &str) -> rusqlite::Result<()> {
    let credits = conn
        .prepare_cached(&format!(
            "SELECT a.request_id, c.original_deadline, c.adjusted_deadline
         FROM ask_frozen_countdown c JOIN ask_requests a USING(request_id)
         WHERE c.cut_id=?1 AND a.revision=c.revision AND ({UNSETTLED_SQL})"
        ))?
        .query_map([cut], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (id, original, adjusted) in credits {
        let mut policy = StoredPolicy::read(conn, &id)?;
        if policy.take_deadline() == Some(original) {
            policy.set_deadline(adjusted);
            policy.write(conn, &id)?;
        }
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// The part of `sleeps` that no stored deadline accounts for yet.
    pub fn sleeps_to_take_off_countdowns(
        &self,
        sleeps: &[(i64, i64)],
    ) -> Result<Vec<(i64, i64)>, AskStoreError> {
        if sleeps.is_empty() {
            return Ok(Vec::new());
        }
        let done = self.with_read(taken_off_until).map_err(err)?;
        // A sleep that was already taken off can have become longer since: a computer that wakes
        // for a moment and sleeps on has one sleep.
        Ok(sleeps
            .iter()
            .map(|&(from, woke)| (from.max(done), woke))
            .filter(|(from, woke)| woke.saturating_sub(*from) >= SHORTEST_SLEEP_MS)
            .collect())
    }

    /// Every open question to the person whose default applies at some time.
    pub fn running_user_countdowns(&self) -> Result<Vec<RunningCountdown>, AskStoreError> {
        self.with_read(|conn| {
            let sql = USER_VETO_DEADLINE.sql(conn, DUE_USER_VETOES_SQL)?;
            let rows = conn
                .prepare_cached(&sql)?
                .query_map(params![i64::MAX, None::<i64>, None::<i64>], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut running = Vec::with_capacity(rows.len());
            for request_id in rows {
                let Some(deadline) = StoredPolicy::read(conn, &request_id)?.take_deadline() else {
                    continue;
                };
                let revision = conn
                    .prepare_cached("SELECT revision FROM ask_requests WHERE request_id=?1")?
                    .query_row([&request_id], |row| row.get(0))?;
                running.push(RunningCountdown {
                    deadline: deferred_deadline(conn, &request_id, revision, deadline)?
                        .unwrap_or(deadline),
                    revision,
                    started: countdown_started(conn, &request_id)?,
                    resting_since: resting_since(conn, &request_id)?,
                    request_id,
                });
            }
            Ok(running)
        })
        .map_err(err)
    }

    /// Store the deadlines from which the sleeps up to `woke` are taken off. The same write notes
    /// that, so no sleep is taken off twice.
    pub fn move_user_countdowns(
        &self,
        moved: &[(RunningCountdown, i64)],
        woke: i64,
        now: i64,
    ) -> Result<(), AskStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if woke <= taken_off_until(&tx)? {
                return Ok(());
            }
            for (countdown, deadline) in moved {
                let id = &countdown.request_id;
                let frozen = match crate::agent_move::ask_write(&tx, id) {
                    Ok(()) => false,
                    Err(error) => match CoreStoreErrorKind::of_driver_error(&error) {
                        CoreStoreErrorKind::Refused(StoreRefusal::AgentMoveReleased) => continue,
                        CoreStoreErrorKind::Refused(StoreRefusal::AgentMoveFrozen) => true,
                        _ => return Err(error),
                    },
                };
                let current: Option<(bool, i64)> = tx.query_row(
                    &format!("SELECT ({UNSETTLED_SQL}), revision FROM ask_requests a WHERE a.request_id=?1"),
                    [id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                ).optional()?;
                if current != Some((true, countdown.revision)) {
                    continue;
                }
                let mut policy = StoredPolicy::read(&tx, id)?;
                let Some(original) = policy.take_deadline() else {
                    continue;
                };
                // Whoever changed the deadline meanwhile counted it from a time after the sleep.
                let current = if frozen {
                    deferred_deadline(&tx, id, countdown.revision, original)?.unwrap_or(original)
                } else {
                    original
                };
                if current != countdown.deadline {
                    continue;
                }
                if frozen {
                    tx.execute(
                        "INSERT INTO ask_frozen_countdown
                         SELECT ?1, f.cut_id, ?2, ?3, ?4
                         FROM agent_move_member m JOIN agent_move_freeze f USING(cut_id)
                         WHERE m.table_name='ask_requests' AND m.row_key=json_array(?1)
                         ON CONFLICT(request_id) DO UPDATE SET cut_id=excluded.cut_id,
                            revision=excluded.revision, original_deadline=excluded.original_deadline,
                            adjusted_deadline=excluded.adjusted_deadline",
                        params![id, countdown.revision, original, deadline],
                    )?;
                } else {
                    policy.set_deadline(*deadline);
                    policy.write(&tx, id)?;
                }
            }
            tx.execute(
                "INSERT INTO module_config (key, value_json, updated_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(key) DO UPDATE SET value_json=?2, updated_at=?3",
                params![TAKEN_OFF_UNTIL_KEY, woke.to_string(), now],
            )?;
            tx.commit()
        })
        .map_err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ask::tests::{fresh_store, refs_input};
    use prefrontal_core::ask::{store::AskStore, AskSilencePolicy, SilencePolicyMode};

    const MINUTE: i64 = 60_000;
    const HOUR: i64 = 60 * MINUTE;
    const T: i64 = 1_800_000_000_000;

    #[test]
    fn a_sleep_is_taken_off_once_and_leaves_a_quarter_of_an_hour() {
        let store = fresh_store("slept-countdown");
        // One hour passes before the computer sleeps for ten.
        let (from, woke) = (T + HOUR, T + 11 * HOUR);
        for (id, asked_at, minutes) in [
            ("long", T, 240),
            ("almost-over", T, 65),
            ("after-the-sleep", woke + MINUTE, 240),
            ("waits-for-a-reply", T, 240),
        ] {
            let mut input = refs_input(id);
            input.asked_at = Some(asked_at);
            input.silence_policy = Some(AskSilencePolicy {
                mode: SilencePolicyMode::VetoWindow,
                wait_until: Some(asked_at + minutes * MINUTE),
                effective_autonomy: 0.5,
            });
            store.record(&input).unwrap();
        }
        store
            .request_ask_clarification("waits-for-a-reply", "Which one?", T + 30 * MINUTE)
            .unwrap();
        let pass = |sleeps: &[(i64, i64)]| {
            let left = store.sleeps_to_take_off_countdowns(sleeps).unwrap();
            let Some(&(_, woke)) = left.last() else {
                return false;
            };
            let moved: Vec<_> = store
                .running_user_countdowns()
                .unwrap()
                .into_iter()
                .filter_map(|countdown| {
                    let deadline = countdown.without(&left, &CountdownClock::PLAIN)?;
                    Some((countdown, deadline))
                })
                .collect();
            store.move_user_countdowns(&moved, woke, woke).unwrap();
            true
        };
        let deadlines = || {
            [
                "long",
                "almost-over",
                "after-the-sleep",
                "waits-for-a-reply",
            ]
            .map(|id| {
                let ask = store.get(id).unwrap().unwrap();
                ask.silence_policy.unwrap().wait_until.unwrap()
            })
        };

        // A short restart is no such time.
        assert!(!pass(&[(T + 2 * MINUTE, T + 4 * MINUTE - 1)]));
        assert!(pass(&[(from, woke)]));
        let expected = [
            woke + 180 * MINUTE,
            woke + 15 * MINUTE,
            woke + 241 * MINUTE,
            T + 240 * MINUTE,
        ];
        assert_eq!(deadlines(), expected);
        // The next pass sees the same sleep, perhaps noted a little later.
        assert!(!pass(&[(from, woke + 30_000)]));
        assert_eq!(deadlines(), expected);
        // The computer slept on after a short waking, and both count as one sleep.
        assert!(pass(&[(from, woke + 3 * HOUR)]));
        assert_eq!(deadlines()[0], expected[0] + 3 * HOUR);
    }

    #[test]
    fn short_absences_stop_a_countdown_but_never_renew_it() {
        let countdown = |minutes: i64| RunningCountdown {
            request_id: "question".into(),
            revision: 1,
            deadline: T + minutes * MINUTE,
            started: T,
            resting_since: None,
        };
        let without = |minutes, sleeps: &[(i64, i64)]| {
            countdown(minutes)
                .without(sleeps, &CountdownClock::PLAIN)
                .map(|deadline| (deadline - T) / MINUTE)
        };
        // Core is restarted every ten minutes and takes four each time.
        let restarts: Vec<_> = (1..6)
            .map(|n| (T + n * 10 * MINUTE, T + (n * 10 + 4) * MINUTE))
            .collect();
        assert_eq!(without(15, &restarts[..1]), Some(19));
        assert_eq!(without(15, &restarts), Some(19));
        // Its time was over before core stopped.
        assert_eq!(without(9, &restarts), None);
        // Nobody could see it for an hour.
        assert_eq!(without(9, &[(T + 10 * MINUTE, T + 70 * MINUTE)]), Some(85));
    }
}

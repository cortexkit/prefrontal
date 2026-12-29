use std::collections::HashMap;

use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;
use serde_json::Value;

use super::{
    err, refuse, AskRefusal, AskStoreError, AskWriteError, ASK_NOT_FOUND, ASK_NOT_OPEN,
    ASK_NOT_USER_ASK,
};
use super::{
    open_again::{check_revision, reopen_in},
    stored_policy::{Kept, StoredPolicy},
    veto_timer::resting_since,
};
use crate::AlfonsoCoreStore;

pub(crate) const UNSETTLED_SQL: &str = "a.answered_at IS NULL AND a.canceled_at IS NULL
    AND a.auto_proceeded_at IS NULL AND a.resolution IS NULL AND a.resolution_at IS NULL";

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct KeptForLater {
    pub at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub by: Option<&'static str>,
}

pub enum KeepForLaterChange<'a> {
    Keep(Option<&'a str>),
    Clear,
}

enum Actor<'a> {
    Person,
    Asker {
        session: &'a str,
        agent: Option<&'a str>,
    },
}

/// What a question has at least left once it's no longer kept for later, so that its default
/// doesn't apply right after the person took it up again.
const MIN_COUNTDOWN_AFTER_KEEPING_MS: i64 = 5 * 60_000;

/// How a countdown runs, because it can stand still at times that only the settings know.
pub struct CountdownClock<'a> {
    /// What is left at the first time of a countdown that ends at the second.
    pub left: &'a dyn Fn(i64, i64) -> i64,
    /// When a countdown that starts at the first time ends, with this much of it left.
    pub end: &'a dyn Fn(i64, i64) -> i64,
}

impl CountdownClock<'static> {
    /// A countdown that never stands still.
    pub const PLAIN: Self = Self {
        left: &|from: i64, until: i64| until.saturating_sub(from).max(0),
        end: &|from: i64, left: i64| from.saturating_add(left),
    };
}

mod notice;

pub(crate) use notice::notice_current;

/// Inbox family of the notice that tells the asker the person kept its question for later.
pub const ASK_KEPT_FOR_LATER_FAMILY: &str = "ask_kept_for_later";

pub(super) fn is_kept(conn: &Connection, id: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM ask_kept_for_later WHERE request_id=?1)")?
        .query_row([id], |row| row.get(0))
}

impl AlfonsoCoreStore {
    #[cfg(test)]
    pub(crate) fn set_ask_keep_for_later(
        &self,
        id: &str,
        change: KeepForLaterChange<'_>,
        at_ms: i64,
    ) -> Result<Option<KeptForLater>, AskWriteError> {
        self.set_ask_keep_for_later_at(id, change, at_ms, &CountdownClock::PLAIN)
    }

    /// Keep an open question for later, or stop keeping it. While it's kept its countdown
    /// stands still and its default doesn't apply. Afterwards it has the time that was left,
    /// and at least five minutes.
    pub fn set_ask_keep_for_later_at(
        &self,
        id: &str,
        change: KeepForLaterChange<'_>,
        at_ms: i64,
        clock: &CountdownClock<'_>,
    ) -> Result<Option<KeptForLater>, AskWriteError> {
        self.set_ask_keep_for_later_checked(id, change, None, at_ms, clock)
    }

    pub fn set_ask_keep_for_later_checked(
        &self,
        id: &str,
        change: KeepForLaterChange<'_>,
        revision: Option<i64>,
        at_ms: i64,
        clock: &CountdownClock<'_>,
    ) -> Result<Option<KeptForLater>, AskWriteError> {
        self.change_kept(id, change, revision, Actor::Person, at_ms, clock)
    }

    pub fn set_ask_parked_by_asker(
        &self,
        id: &str,
        change: KeepForLaterChange<'_>,
        session: &str,
        agent: Option<&str>,
        at_ms: i64,
        clock: &CountdownClock<'_>,
    ) -> Result<Option<KeptForLater>, AskWriteError> {
        self.change_kept(
            id,
            change,
            None,
            Actor::Asker { session, agent },
            at_ms,
            clock,
        )
    }

    fn change_kept(
        &self,
        id: &str,
        change: KeepForLaterChange<'_>,
        revision: Option<i64>,
        actor: Actor<'_>,
        at_ms: i64,
        clock: &CountdownClock<'_>,
    ) -> Result<Option<KeptForLater>, AskWriteError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            crate::agent_move::ask_write(&tx, id)?;
            let Some((is_user, is_open, current_revision, asker, asker_agent)) = tx
                .query_row(
                    &format!("SELECT a.recipient_kind = 'user', ({UNSETTLED_SQL}), revision, asker_session_id, asker_agent_id
                        FROM ask_requests a WHERE a.request_id=?1"),
                    [id],
                    |row| Ok((row.get::<_, bool>(0)?, row.get::<_, bool>(1)?, row.get(2)?, row.get::<_, String>(3)?, row.get::<_, Option<String>>(4)?)),
                )
                .optional()?
            else {
                return Err(refuse(AskRefusal::new(ASK_NOT_FOUND, "No question with this id exists.")));
            };
            let by_asker = match actor {
                Actor::Person => false,
                Actor::Asker { session, agent } => {
                    if asker != session && (agent.is_none() || asker_agent.as_deref() != agent) {
                        return Err(refuse(AskRefusal::new(ASK_NOT_FOUND, "You have no question with this id. You can park only your own.")));
                    }
                    true
                }
            };
            if !is_user {
                let words = if by_asker {
                    "Only a question to the user can be parked."
                } else {
                    "Only a question to the person can be kept for later."
                };
                return Err(refuse(AskRefusal::new(ASK_NOT_USER_ASK, words)));
            }
            // Legacy callers without a revision cannot inadvertently reopen a closed ask.
            if !is_open && !by_asker && revision.is_none() {
                return Err(refuse(AskRefusal::new(ASK_NOT_OPEN, "This question is already answered or closed, so it can't be kept for later.")));
            }
            check_revision(current_revision, revision)?;
            let reopened_target = if !is_open {
                let KeepForLaterChange::Keep(note) = change else {
                    return Err(refuse(AskRefusal::new(ASK_NOT_OPEN, "This question is already answered or closed, so it can't be kept for later.")));
                };
                let (reopened, target) = reopen_in(&tx, id, revision, note, at_ms, by_asker)?;
                Some((target, reopened.previous))
            } else {
                None
            };
            let previous_mark: Option<(Option<String>, bool)> = tx
                .query_row(
                    "SELECT note, by='asker' FROM ask_kept_for_later WHERE request_id=?1",
                    [id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let was_kept = previous_mark.is_some();
            let (previous_note, was_by_asker) = previous_mark.unwrap_or_default();
            if by_asker && was_kept && !was_by_asker {
                return Err(refuse(AskRefusal::new("ask_parked_by_person", "The user parked this question, so only the user brings it back. You can add to its thread with append.")));
            }
            let stored = StoredPolicy::read(&tx, id)?;
            let mut policy = stored.clone();
            let mut stands_still = policy.kept();
            let mut notice_to_post: Option<Option<&str>> = None;
            let kept = match change {
                KeepForLaterChange::Keep(note) => {
                    // Pressing keep again with the same note tells the asker nothing new.
                    if !by_asker && (!was_kept || was_by_asker || previous_note.as_deref() != note) {
                        notice_to_post = Some(note);
                    }
                    if !was_kept {
                        if let Some(deadline) = policy.take_deadline() {
                            let from = resting_since(&tx, id)?.map_or(at_ms, |since| since.min(at_ms));
                            stands_still.countdown = Some((from, deadline));
                        }
                    }
                    // The schema deletes the mark when the question closes; the copy stays.
                    stands_still.note = note.map(str::to_owned);
                    tx.execute(
                        "INSERT INTO ask_kept_for_later(request_id,at_ms,note,by) VALUES (?1,?2,?3,?4)
                         ON CONFLICT(request_id) DO UPDATE SET at_ms=excluded.at_ms,note=excluded.note,by=excluded.by",
                        params![id, at_ms, note, if by_asker { "asker" } else { "person" }],
                    )?;
                    Some(KeptForLater { at_ms, note: note.map(str::to_owned), by: by_asker.then_some("asker") })
                }
                KeepForLaterChange::Clear => {
                    if was_kept {
                        if let Some((from, deadline)) = stands_still.countdown {
                            let left = (clock.left)(from, deadline);
                            // If the person still needs a reply, leave the balance relative
                            // to when they began waiting. The reply resumes from that time.
                            let from = resting_since(&tx, id)?.unwrap_or(at_ms);
                            policy.set_deadline((clock.end)(
                                from,
                                left.max(MIN_COUNTDOWN_AFTER_KEEPING_MS),
                            ));
                        }
                        stands_still = Kept::default();
                    }
                    tx.execute("DELETE FROM ask_kept_for_later WHERE request_id=?1", [id])?;
                    None
                }
            };
            policy.set_kept(stands_still)?;
            if policy != stored {
                policy.write(&tx, id)?;
            }
            if let Some(note) = notice_to_post {
                notice::record_notice(&tx, id, note, at_ms, reopened_target)?;
            }
            tx.commit()?;
            Ok(kept)
        })
    }

    /// Stop the countdowns of the questions that were kept for later while those still ran
    /// on, and save their notes. What was done already isn't done again.
    pub fn stop_countdowns_of_kept_asks(&self) -> Result<(), AskStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let marks = tx
                .prepare("SELECT request_id,at_ms,note FROM ask_kept_for_later")?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                .collect::<rusqlite::Result<Vec<(String, i64, Option<String>)>>>()?;
            for (id, at_ms, note) in marks {
                // A question that is moving, or has moved, belongs to the other computer.
                if crate::agent_move::ask_write(&tx, &id).is_err() {
                    continue;
                }
                let stored = StoredPolicy::read(&tx, &id)?;
                let mut policy = stored.clone();
                let mut kept = policy.kept();
                if let Some(deadline) = policy.take_deadline() {
                    let from = resting_since(&tx, &id)?.map_or(at_ms, |since| since.min(at_ms));
                    kept.countdown = Some((from, deadline));
                }
                kept.note = note;
                policy.set_kept(kept)?;
                if policy != stored {
                    policy.write(&tx, &id)?;
                }
            }
            tx.commit()
        })
        .map_err(err)
    }
}

pub(super) fn add_to_projections_in(
    conn: &Connection,
    ids: &str,
    projections: &mut [Value],
) -> rusqlite::Result<()> {
    let mut statement = conn.prepare(
        "SELECT request_id,at_ms,note,by='asker' FROM ask_kept_for_later
         WHERE request_id IN (SELECT value FROM json_each(?1))",
    )?;
    let marks = statement
        .query_map([ids], |row| {
            Ok((
                row.get::<_, String>(0)?,
                KeptForLater {
                    at_ms: row.get(1)?,
                    note: row.get(2)?,
                    by: row.get::<_, bool>(3)?.then_some("asker"),
                },
            ))
        })?
        .collect::<rusqlite::Result<HashMap<_, _>>>()?;
    let mut statement = conn.prepare(
        "SELECT request_id,json_extract(silence_policy_json,'$.kept.note') FROM ask_requests
         WHERE request_id IN (SELECT value FROM json_each(?1))
           AND CASE WHEN json_valid(silence_policy_json)
               THEN json_type(silence_policy_json,'$.kept.note')='text' END",
    )?;
    let notes = statement
        .query_map([ids], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<HashMap<String, String>>>()?;
    for projection in projections {
        let Some(id) = projection["requestID"].as_str() else {
            continue;
        };
        if let Some(mark) = marks.get(id) {
            projection["kept_for_later"] = serde_json::to_value(mark).map_err(super::json_err)?;
        } else if let Some(note) = notes.get(id) {
            projection["kept_note"] = note.as_str().into();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;

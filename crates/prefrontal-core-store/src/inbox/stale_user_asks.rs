use std::collections::{btree_map::Entry, BTreeMap};
use std::ops::ControlFlow;

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::Serialize;
use serde_json::json;

use super::{
    adopt_b, claim, resolve_session_target_tx, target_parts, CoreNoticeOutcome, InboxTarget,
};
use crate::ask::{keep_for_later::UNSETTLED_SQL, row_to_ask};
use crate::{AlfonsoCoreStore, CoreStoreError};

const DAY_MS: i64 = 24 * 60 * 60_000;
const FAMILY: &str = "stale_user_ask";

#[derive(Serialize)]
struct StaleAsk {
    id: String,
    question: String,
    age_ms: i64,
}

impl AlfonsoCoreStore {
    pub fn enqueue_stale_user_ask_nudges(&self, now: i64) -> Result<usize, CoreStoreError> {
        if !self.with_read(|conn| has_due(conn, now))? {
            return Ok(0);
        }
        self.write_stale_user_ask_nudges(now)
    }

    fn write_stale_user_ask_nudges(&self, now: i64) -> Result<usize, CoreStoreError> {
        self.with_inbox_writer("stale_user_asks", |conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            // An ask or its destination can change after the preflight.
            let count = enqueue_due(&tx, now)?;
            tx.commit()?;
            Ok(count)
        })
    }
}

fn has_due(conn: &Connection, now: i64) -> rusqlite::Result<bool> {
    Ok(visit_due(conn, now, |_, _| ControlFlow::Break(()))?.is_break())
}

fn visit_due(
    conn: &Connection,
    now: i64,
    mut visit: impl FnMut(InboxTarget, StaleAsk) -> ControlFlow<()>,
) -> rusqlite::Result<ControlFlow<()>> {
    let unchanged_by = now.saturating_sub(3 * DAY_MS);
    let last_nudge_by = now.saturating_sub(DAY_MS);
    let mut statement = conn.prepare_cached(&format!(
        "SELECT a.* FROM ask_requests a
         LEFT JOIN ask_stale_nudge n ON a.request_id=n.request_id
         WHERE a.recipient_kind='user' AND {UNSETTLED_SQL}
           AND a.asked_at <= ?1 AND COALESCE(a.updated_at,a.asked_at) <= ?1
           AND (n.at_ms IS NULL OR n.at_ms <= ?2)
           AND NOT EXISTS (SELECT 1 FROM ask_kept_for_later k WHERE k.request_id=a.request_id)
           AND NOT EXISTS (
               SELECT 1 FROM agent_move_freeze f JOIN agent_move_member m USING(cut_id)
               WHERE m.table_name='ask_requests' AND m.row_key=json_array(a.request_id)
           )
           AND NOT EXISTS (
               SELECT 1 FROM json_each(CASE WHEN json_valid(a.thread_json) THEN a.thread_json ELSE '[]' END) t
               WHERE CASE WHEN t.type='object' THEN CAST(json_extract(t.value,'$.atMs') AS INTEGER) END > ?1
           )
         ORDER BY a.asked_at,a.request_id"
    ))?;
    let mut cooled_down = BTreeMap::new();
    for candidate in statement.query_map(params![unchanged_by, last_nudge_by], row_to_ask)? {
        let ask = candidate?;
        let Some(target) = adopt_b::target(conn, &ask, false)? else {
            continue;
        };
        let target = reminder_target(conn, target)?;
        let (kind, id) = target_parts(&target);
        let ready = match cooled_down.entry((kind.to_owned(), id.to_owned())) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => {
                // A newly stale question joins the next digest rather than sending a
                // second notice to the same asker within the day.
                let sent_recently: bool = conn
                    .prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM ask_stale_nudge
                     WHERE target_kind=?1 AND target_id=?2 AND at_ms>?3)",
                    )?
                    .query_row(params![kind, id, last_nudge_by], |row| row.get(0))?;
                *entry.insert(!sent_recently)
            }
        };
        if !ready {
            continue;
        }
        if visit(
            target,
            StaleAsk {
                id: ask.request_id,
                question: ask.question,
                age_ms: now.saturating_sub(ask.asked_at),
            },
        )
        .is_break()
        {
            return Ok(ControlFlow::Break(()));
        }
    }
    Ok(ControlFlow::Continue(()))
}

fn reminder_target(conn: &Connection, target: InboxTarget) -> rusqlite::Result<InboxTarget> {
    if let InboxTarget::Worker(task) = &target {
        if claim::terminal_for(conn, &target, FAMILY)? {
            let parent: Option<String> = conn
                .prepare_cached(
                    "SELECT parent_session_id FROM manager_task WHERE background_task_id=?1",
                )?
                .query_row([task], |row| row.get::<_, Option<String>>(0))
                .optional()?
                .flatten();
            if let Some(parent) = parent {
                if let Ok(head @ InboxTarget::Head(_)) =
                    resolve_session_target_tx(conn, Some(task), &parent)?
                {
                    return Ok(head);
                }
            }
        }
    }
    Ok(target)
}

pub(crate) fn finished_worker_parent_can_act(
    conn: &Connection,
    asker: &str,
    caller: &str,
) -> rusqlite::Result<bool> {
    let Ok(worker @ InboxTarget::Worker(_)) = resolve_session_target_tx(conn, None, asker)? else {
        return Ok(false);
    };
    let parent = reminder_target(conn, worker)?;
    if !matches!(parent, InboxTarget::Head(_)) {
        return Ok(false);
    }
    Ok(
        matches!(resolve_session_target_tx(conn, None, caller)?, Ok(head @ InboxTarget::Head(_)) if head == parent),
    )
}

fn enqueue_due(conn: &Connection, now: i64) -> rusqlite::Result<usize> {
    let mut groups = BTreeMap::<_, (InboxTarget, Vec<StaleAsk>)>::new();
    let _ = visit_due(conn, now, |target, ask| {
        let (kind, id) = target_parts(&target);
        groups
            .entry((kind.to_owned(), id.to_owned()))
            .or_insert_with(|| (target, Vec::new()))
            .1
            .push(ask);
        ControlFlow::Continue(())
    })?;
    let mut count = 0;
    for ((kind, id), (target, asks)) in groups {
        let key = format!("{FAMILY}:{kind}:{id}");
        let data = json!(asks);
        let queued = adopt_b::insert_notice(
            conn,
            FAMILY,
            format!("{key}:{now}"),
            &target,
            stale_notice_text(&asks),
            json!({"asks": data}),
            Some(key),
            now,
        )?;
        let inserted = matches!(queued, CoreNoticeOutcome::Inserted { .. });
        if inserted
            || matches!(queued, CoreNoticeOutcome::Refused { code } if code == "target_terminal")
        {
            // Commit the clock with the enqueue or terminal refusal, so a finished
            // target doesn't open a writer and add an alarm on every pass.
            for ask in &asks {
                conn.execute(
                    "INSERT INTO ask_stale_nudge(request_id,target_kind,target_id,at_ms) VALUES (?1,?2,?3,?4)
                     ON CONFLICT(request_id) DO UPDATE SET target_kind=excluded.target_kind,
                       target_id=excluded.target_id,at_ms=excluded.at_ms",
                    params![ask.id, kind, id, now],
                )?;
            }
        }
        count += usize::from(inserted);
    }
    Ok(count)
}

#[cfg(test)]
mod tests;

/// The daily reminder to an asker. The person often keeps a question open on purpose,
/// so the text rules out closing one for its age.
fn stale_notice_text(asks: &[StaleAsk]) -> String {
    const DAY_MS: i64 = 24 * 60 * 60 * 1000;
    let mut text = String::from(
        "These questions to the person have had no change for 3 days or more. \
         Don't close a question because it is old: the person often keeps one open on purpose. \
         Close it only if it no longer applies (it was decided elsewhere, so record what was \
         decided, or the work stopped). If the facts changed, update it in place. Otherwise \
         leave it open, and make sure any board item that waits on it says what it waits for.\n",
    );
    for ask in asks {
        let question = prefrontal_core::wakes::render::sanitize_wake_value(
            &prefrontal_core::wakes::render::truncate_wake_question(&ask.question),
        );
        text.push_str(&format!(
            "\n- {} ({} days): \"{question}\"",
            ask.id,
            ask.age_ms / DAY_MS
        ));
    }
    text
}

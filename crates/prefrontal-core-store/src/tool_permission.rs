//! Receipt and delivery records for tool-permission notices from Cingulate,
//! the permission provider. A parent agent can restart a worker without deciding
//! its permission ask. Cingulate sends `settled` when it resolves the permission
//! decision or `withdrawn` when it removes the request; both close the core wait.
//! The same table holds `consent_answered` notices: late outcomes of generic
//! consent cards whose asking tool call had already returned.

use prefrontal_core::ask::types::{AskPurpose, RecordAskInput};
use rusqlite::{params, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

const SEAT_OPEN: &str = "seat_permission_open/";
const SEAT_WITHDRAW: &str = "seat_permission_withdraw/";
const SEAT_BACKFILL: &str = "seat_permission_backfill/v1";
const ENDED_SEAT_PERMISSIONS_SQL: &str = "SELECT substr(c.key,length(?1)+1),c.value_json FROM module_config c
    CROSS JOIN session_scope s ON s.scope_ref=json_extract(c.value_json,'$.asker.scope_ref')
    WHERE c.key>=?1 AND c.key<'seat_permission_open0' AND s.kind='worker' AND s.task_id IS NULL
      AND (s.removed_at IS NOT NULL OR s.scope_epoch<>json_extract(c.value_json,'$.asker.scope_epoch'))
    ORDER BY c.key LIMIT 64";

fn track_seat_permission_conn(
    conn: &rusqlite::Connection,
    id: &str,
    body: &str,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO module_config(key,value_json,updated_at)
         SELECT ?1,?2,?3 WHERE EXISTS(SELECT 1 FROM session_scope s
           WHERE s.scope_ref=json_extract(?2,'$.asker.scope_ref') AND s.kind='worker' AND s.task_id IS NULL)
         AND NOT EXISTS(SELECT 1 FROM tool_permission_notice n WHERE n.elicitation_id=?4 AND n.purpose IN ('settled','withdrawn')
           AND n.round=COALESCE(json_extract(?2,'$.round'),0))",
        params![format!("{SEAT_OPEN}{id}"),body,now,id],
    )?;
    Ok(())
}

fn retire_seat_permission_conn(
    conn: &rusqlite::Connection,
    id: &str,
    body: &str,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE ask_requests SET parent_session_id=NULL,blocking=0,
        canceled_at=COALESCE(canceled_at,?2),resolution_at=COALESCE(resolution_at,?2)
        WHERE request_id=?1 AND task_id IS NULL AND purpose='tool_permission'",
        params![id, now],
    )?;
    // Some old seats have only a notice receipt, not an ask row. Their queued
    // inbox items must still be retired rather than reconstructed later.
    conn.execute(
        "UPDATE inbox_item SET state='retired',retired_reason='obsolete',terminal_at_ms=?2
        WHERE state='pending' AND family IN ('ask_wake','parent_question_reminder')
        AND json_extract(source_json,'$.key')=?1",
        params![id, now],
    )?;
    crate::effects::retire_ask_reminders_for_resolved_ask_conn(conn, id, now)?;
    conn.execute("INSERT OR IGNORE INTO tool_permission_notice(elicitation_id,purpose,body_json,delivered,created_at,round)
        VALUES(?1,'withdrawn',json_set(?2,'$.purpose','withdrawn'),1,?3,COALESCE(json_extract(?2,'$.round'),0))",params![id,body,now])?;
    conn.execute(
        "INSERT OR IGNORE INTO module_config(key,value_json,updated_at) VALUES(?1,?2,?3)",
        params![format!("{SEAT_WITHDRAW}{id}"), body, now],
    )?;
    conn.execute(
        "DELETE FROM module_config WHERE key=?1",
        [format!("{SEAT_OPEN}{id}")],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;

// Pinned to the live-wait index: the task-history index on the same `task_id`
// looks equally good to the planner but walks every answered and cancelled ask.
macro_rules! waits_for_new_run_sql {
    ($head:literal, $change:literal) => {
        concat!(
            $head,
            " ask_requests INDEXED BY ask_requests_tool_permission_wait_idx ",
            $change,
            " WHERE task_id=?1 AND purpose='tool_permission'
     AND blocking=1 AND answered_at IS NULL AND canceled_at IS NULL
     AND EXISTS(SELECT 1 FROM manager_task t,json_each(t.progress_json,'$.toolPermissionWaitRuns') r
       WHERE t.background_task_id=?1 AND r.key=ask_requests.request_id
       AND r.type='text' AND r.value<>?2)"
        )
    };
}
const TOOL_PERMISSION_WAITS_FOR_NEW_RUN_SQL: &str = waits_for_new_run_sql!("SELECT 1 FROM", "");
const RELEASE_TOOL_PERMISSION_WAITS_FOR_NEW_RUN_SQL: &str =
    waits_for_new_run_sql!("UPDATE", "SET blocking=0");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolPermissionNoticeReceipt {
    Recorded,
    AlreadyRecorded,
    SessionNotLive,
}

/// How many cards one search gives. The next one goes on after them.
const CARD_PAGE: usize = 64;

/// The first opening notice of a higher round takes back where the card was
/// announced before. Nobody was told about the new round yet, and a stop before
/// its own decision must leave it as a card without one. A second opening notice
/// of the round, or a late one of an earlier round, takes nothing back.
const FORGET_EARLIER_ROUNDS_DECISION_SQL: &str = "DELETE FROM push_presence_delivery
     WHERE kind='card' AND item_id=?1 AND COALESCE(json_extract(?3,'$.round'),0)>0
       AND NOT EXISTS (SELECT 1 FROM tool_permission_notice AS other
         WHERE other.elicitation_id=?1 AND other.purpose IN ('head_ask','user_ask','escalated')
           AND (other.round>json_extract(?3,'$.round')
             OR other.round=json_extract(?3,'$.round') AND other.purpose!=?2))";

/// The end of both card searches: only cards that still wait, one page of them.
/// A card that opened again counts by its newest round.
macro_rules! still_open_page_sql {
    () => {
        "NOT EXISTS (SELECT 1 FROM tool_permission_notice AS later
         WHERE later.elicitation_id=opened.elicitation_id
           AND later.purpose IN ('escalated','user_ask','settled','withdrawn')
           AND (later.round>opened.round
             OR later.round=opened.round AND later.purpose IN ('settled','withdrawn')))
       AND (:after_at IS NULL OR (opened.created_at,opened.rowid)>(:after_at,:after_row))
     ORDER BY opened.created_at,opened.rowid LIMIT :page"
    };
}

/// The decisions are few, so they are read first, and each card's notices are
/// found by its id.
///
/// A decision for the phones is also the record that their first alert is owed:
/// it stays owed until a receipt exists under the delivery key of the card's
/// current round, whatever the attempt's outcome was. The key is spelled as
/// `elicitation_push_key_in_round` in the core module spells it.
const OPEN_CARDS_OWED_A_PUSH_SQL: &str = concat!(
    "SELECT opened.body_json,opened.created_at,opened.rowid
     FROM push_presence_delivery AS decision
     CROSS JOIN tool_permission_notice AS opened
       ON opened.elicitation_id=decision.item_id AND opened.purpose IN ('escalated','user_ask')
     WHERE decision.kind='card'
       AND CASE WHEN decision.deliver!='phone'
         THEN opened.created_at>:off_phone_since AND decision.decided_at_ms<=:off_phone_before
         ELSE opened.created_at>:owed_since AND opened.created_at<=:owed_before
           AND decision.decided_at_ms<=:owed_before
           AND NOT EXISTS (SELECT 1 FROM ask_push_delivery AS receipt
             WHERE receipt.ask_id=opened.elicitation_id
               AND receipt.delivery_key=opened.elicitation_id || ':elicitation:delivery' ||
                 CASE opened.round WHEN 0 THEN '' ELSE ':round:' || opened.round END) END
       AND ",
    still_open_page_sql!()
);

/// Cards whose place was never decided, because Prefrontal stopped between
/// storing the notice and deciding. An opening notice is stored as delivered, so
/// the index on `(delivered, created_at)` finds those of the window.
const OPEN_CARDS_WITHOUT_A_DECISION_SQL: &str = concat!(
    "SELECT opened.body_json,opened.created_at,opened.rowid
     FROM tool_permission_notice AS opened
     WHERE opened.delivered=1 AND opened.created_at>:owed_since AND opened.created_at<=:owed_before
       AND opened.purpose IN ('escalated','user_ask')
       AND NOT EXISTS (SELECT 1 FROM push_presence_delivery AS decision
         WHERE decision.kind='card' AND decision.item_id=opened.elicitation_id)
       AND ",
    still_open_page_sql!()
);

/// The page of cards after `cursor`, or the first one if none follows.
fn next_card_page(
    conn: &rusqlite::Connection,
    sql: &str,
    bounds: &[(&str, &dyn rusqlite::ToSql)],
    cursor: &mut Option<(i64, i64)>,
) -> rusqlite::Result<Vec<(String, i64)>> {
    let mut statement = conn.prepare_cached(sql)?;
    let size = CARD_PAGE as i64;
    let mut page = |after: Option<(i64, i64)>| {
        let (at, row) = (after.map(|after| after.0), after.map(|after| after.1));
        let mut values = bounds.to_vec();
        values.push((":after_at", &at));
        values.push((":after_row", &row));
        values.push((":page", &size));
        statement
            .query_map(values.as_slice(), |row| {
                Ok((row.get(0)?, (row.get(1)?, row.get(2)?)))
            })?
            .collect::<rusqlite::Result<Vec<(String, (i64, i64))>>>()
    };
    let mut cards = page(*cursor)?;
    if cards.is_empty() && cursor.is_some() {
        cards = page(None)?;
    }
    *cursor = cards
        .last()
        .filter(|_| cards.len() == CARD_PAGE)
        .map(|(_, position)| *position);
    Ok(cards
        .into_iter()
        .map(|(body, (opened_at, _))| (body, opened_at))
        .collect())
}

impl AlfonsoCoreStore {
    /// Repair old receipts in indexed pages once, then inspect only tracked open
    /// seat asks. Each pass retires at most 64 asks, including receipts left by
    /// seats that ended before this cleanup was installed.
    pub fn retire_ended_seat_tool_permissions(&self, now: i64) -> Result<usize, CoreStoreError> {
        // Scope sync calls this on every pass. Check on a reader first so an
        // unchanged pass never takes the store's single writer.
        let pending = self.with_read(|conn| {
            let cursor: Option<String> = conn
                .query_row(
                    "SELECT json_extract(value_json,'$.after') FROM module_config WHERE key=?1",
                    [SEAT_BACKFILL],
                    |r| r.get(0),
                )
                .optional()?;
            if cursor.as_deref() != Some("done") {
                return Ok(true);
            }
            conn.query_row(
                &format!("SELECT EXISTS({ENDED_SEAT_PERMISSIONS_SQL})"),
                [SEAT_OPEN],
                |r| r.get::<_, bool>(0),
            )
        })?;
        if !pending {
            return Ok(0);
        }
        self.with_conn(|conn| {
            let tx=crate::board_generations::transaction(conn)?;
            let cursor: Option<String> = tx.query_row("SELECT json_extract(value_json,'$.after') FROM module_config WHERE key=?1",[SEAT_BACKFILL],|r|r.get(0)).optional()?;
            if cursor.as_deref()!=Some("done") {
                let page:Vec<(String,String)>=tx.prepare("SELECT elicitation_id,body_json FROM tool_permission_notice
                    WHERE elicitation_id>?1 AND purpose='head_ask'
                      AND round=(SELECT MAX(latest.round) FROM tool_permission_notice latest
                        WHERE latest.elicitation_id=tool_permission_notice.elicitation_id)
                    ORDER BY elicitation_id LIMIT 64")?
                    .query_map([cursor.as_deref().unwrap_or("")],|r|Ok((r.get(0)?,r.get(1)?)))?.collect::<Result<_,_>>()?;
                for (id,body) in &page { track_seat_permission_conn(&tx,id,body,now)?; }
                let after=if page.len()<64 { "done" } else { &page.last().unwrap().0 };
                tx.execute("INSERT INTO module_config(key,value_json,updated_at) VALUES(?1,json_object('after',?2),?3)
                    ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at",params![SEAT_BACKFILL,after,now])?;
            }
            let ended:Vec<(String,String)>=tx.prepare(ENDED_SEAT_PERMISSIONS_SQL)?.query_map([SEAT_OPEN],|r|Ok((r.get(0)?,r.get(1)?)))?.collect::<Result<_,_>>()?;
            for (id,body) in &ended { retire_seat_permission_conn(&tx,id,body,now)?; }
            tx.commit_input()?;
            Ok(ended.len())
        })
    }

    /// Recheck the persisted notice epoch, not the worker's current session. A
    /// replacement seat must never receive an answer meant for its predecessor.
    pub fn retire_ended_seat_tool_permission(
        &self,
        id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx=crate::board_generations::transaction(conn)?;
            let body:Option<String>=tx.query_row("SELECT n.body_json FROM tool_permission_notice n
                JOIN session_scope s ON s.scope_ref=json_extract(n.body_json,'$.asker.scope_ref')
                WHERE n.elicitation_id=?1 AND n.purpose='head_ask' AND s.kind='worker' AND s.task_id IS NULL
                  AND n.round=(SELECT MAX(round) FROM tool_permission_notice WHERE elicitation_id=?1)
                  AND (s.removed_at IS NOT NULL OR s.scope_epoch<>json_extract(n.body_json,'$.asker.scope_epoch'))",
                [id],|r|r.get(0)).optional()?;
            let Some(body)=body else { return Ok(false); };
            let closed:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM tool_permission_notice WHERE elicitation_id=?1 AND purpose IN ('settled','withdrawn') AND round=COALESCE(json_extract(?2,'$.round'),0))",params![id,body],|r|r.get(0))?;
            if !closed { retire_seat_permission_conn(&tx,id,&body,now)?; }
            tx.commit_input()?;
            Ok(true)
        })
    }

    pub fn pending_seat_permission_withdrawals(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT substr(key,length(?1)+1) FROM module_config
            WHERE key>=?1 AND key<'seat_permission_withdraw0' ORDER BY key LIMIT 64",
            )?
            .query_map([SEAT_WITHDRAW], |r| r.get(0))?
            .collect()
        })
    }

    /// Old outbox rows have no retry fields and are immediately due.
    pub fn due_seat_permission_withdrawals(
        &self,
        now: i64,
        limit: u32,
    ) -> Result<Vec<(String, u32)>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT substr(key,length(?1)+1),COALESCE(json_extract(value_json,'$.withdraw_retry.failures'),0)
                 FROM module_config WHERE key>=?1 AND key<'seat_permission_withdraw0'
                   AND COALESCE(json_extract(value_json,'$.withdraw_retry.next_at'),0)<=?2
                 ORDER BY key LIMIT ?3",
            )?
            .query_map(params![SEAT_WITHDRAW, now, limit], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect()
        })
    }

    /// Update only a still-due row, without recreating a finished withdrawal.
    pub fn defer_seat_permission_withdrawal(
        &self,
        id: &str,
        failures: u32,
        next_at: i64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE module_config
                 SET value_json=json_set(value_json,'$.withdraw_retry',json_object('failures',?2,'next_at',?3)),updated_at=?4
                 WHERE key=?1 AND COALESCE(json_extract(value_json,'$.withdraw_retry.next_at'),0)<=?4",
                params![format!("{SEAT_WITHDRAW}{id}"), failures, next_at, now],
            )? == 1)
        })
    }

    pub fn finish_seat_permission_withdrawal(&self, id: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM module_config WHERE key=?1",
                [format!("{SEAT_WITHDRAW}{id}")],
            )?;
            Ok(())
        })
    }

    /// Include asks whose worker resumed or whose answer was escalated to the
    /// user: neither resolves the permission. Select only permission asks that
    /// arrived as a worker's request for its head to answer (`head_ask` notice).
    pub fn open_worker_tool_permissions(
        &self,
        task_id: &str,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_conn(|conn| {
            conn.prepare(
                "SELECT a.request_id FROM ask_requests a
                 JOIN tool_permission_notice n ON n.elicitation_id=a.request_id AND n.purpose='head_ask'
                  WHERE a.task_id=?1 AND a.purpose='tool_permission'
                    AND n.round=(SELECT MAX(round) FROM tool_permission_notice WHERE elicitation_id=a.request_id)
                   AND a.answered_at IS NULL AND a.canceled_at IS NULL
                   AND NOT EXISTS(SELECT 1 FROM tool_permission_notice closed
                      WHERE closed.elicitation_id=a.request_id AND closed.purpose IN ('settled','withdrawn') AND closed.round=n.round)
                 ORDER BY a.request_id",
            )?.query_map(params![task_id], |row| row.get(0))?.collect()
        })
    }

    /// The notice that opened a permission ask, in its newest round.
    pub fn tool_permission_opening(&self, id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT body_json FROM tool_permission_notice
                 WHERE elicitation_id=?1 AND purpose IN ('head_ask','user_ask')
                 ORDER BY round DESC LIMIT 1",
            )?
            .query_row([id], |row| row.get(0))
            .optional()
        })
    }

    /// The id and title under which a worker's head knows it.
    pub fn worker_ask_name(
        &self,
        task_id: &str,
    ) -> Result<Option<(String, Option<String>)>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT COALESCE(w.id,t.background_task_id),COALESCE(w.title,t.description)
                 FROM manager_task t
                 LEFT JOIN work_items w ON w.id=(SELECT x.work_item_id FROM work_item_executions x
                   WHERE x.background_task_id=t.background_task_id
                   ORDER BY x.created_at DESC LIMIT 1)
                 WHERE t.background_task_id=?1",
            )?
            .query_row([task_id], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()
        })
    }

    pub fn close_tool_permission_wait(&self, id: &str, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            tx.execute(
                "UPDATE ask_requests SET parent_session_id=NULL,blocking=0,
                 canceled_at=COALESCE(canceled_at,?2),resolution_at=COALESCE(resolution_at,?2)
                 WHERE request_id=?1 AND purpose='tool_permission'",
                params![id, now],
            )?;
            crate::effects::retire_ask_reminders_for_resolved_ask_conn(&tx, id, now)?;
            tx.commit_input()?;
            Ok(())
        })
    }

    /// Release a worker's parked state after observed work, without resolving the
    /// permission decision or changing any prose ask.
    pub fn release_tool_permission_wait(
        &self,
        task_id: &str,
        id: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_board_input(|conn| {
            Ok(conn.execute(
                "UPDATE ask_requests SET blocking=0 WHERE task_id=?1 AND request_id=?2
                 AND purpose='tool_permission' AND blocking=1
                 AND answered_at IS NULL AND canceled_at IS NULL",
                params![task_id, id],
            )? > 0)
        })
    }

    /// A newly observed Broca run supersedes permission waits raised in an older
    /// run. Re-observing the original run does not release a genuinely parked worker.
    /// Every poll of an active worker asks this and almost none finds a wait, so
    /// look on a reader first and take the store's writer only to release one.
    pub fn release_tool_permission_waits_for_new_run(
        &self,
        task_id: &str,
        run_id: &str,
    ) -> Result<bool, CoreStoreError> {
        let waiting = self.with_read(|conn| {
            conn.prepare_cached(TOOL_PERMISSION_WAITS_FOR_NEW_RUN_SQL)?
                .exists(params![task_id, run_id])
        })?;
        if !waiting {
            return Ok(false);
        }
        self.with_board_input(|conn| {
            Ok(conn.execute(
                RELEASE_TOOL_PERMISSION_WAITS_FOR_NEW_RUN_SQL,
                params![task_id, run_id],
            )? > 0)
        })
    }

    /// The head's acknowledged next-turn instruction for an unresolved permission
    /// ask. This is permission to continue working, not permission to retry the tool.
    pub fn resumed_tool_permission_steer(
        &self,
        task_id: &str,
    ) -> Result<Option<(String, String)>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT a.request_id,json_extract(e.payload_json,'$.parts[0].text')
                 FROM ask_requests a JOIN effect_intent e ON e.task_id=a.task_id
                 WHERE a.task_id=?1 AND a.purpose='tool_permission' AND a.blocking=0
                   AND a.answered_at IS NULL AND a.canceled_at IS NULL
                   AND e.effect_type='prompt_session' AND e.target_session=a.asker_session_id
                   AND e.status='completed'
                   AND json_extract(e.payload_json,'$.tool_permission_steer_id')=a.request_id
                   AND json_extract(CASE WHEN json_valid(e.result_json) THEN e.result_json ELSE '{}' END,
                       '$.tool_permission_steer_admitted')=1
                 ORDER BY e.created_at DESC,e.effect_id DESC LIMIT 1",
                params![task_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional()
        })
    }

    /// Read a purpose only in the card's newest recorded round.
    pub fn tool_permission_notice(
        &self,
        id: &str,
        purpose: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "SELECT body_json FROM tool_permission_notice WHERE elicitation_id=?1 AND purpose=?2
                 AND round=(SELECT MAX(round) FROM tool_permission_notice WHERE elicitation_id=?1)",
                params![id, purpose],
                |row| row.get(0),
            ).optional()
        })
    }

    pub fn tool_permission_notice_in_round(
        &self,
        id: &str,
        purpose: &str,
        round: u32,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT body_json FROM tool_permission_notice WHERE elicitation_id=?1 AND purpose=?2 AND round=?3",
                params![id, purpose, round],
                |row| row.get(0),
            ).optional()
        })
    }

    /// Whether the card's `round` no longer waits for the person: it was closed,
    /// or the card opened again in a higher round.
    pub fn tool_permission_round_is_over(
        &self,
        id: &str,
        round: u32,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM tool_permission_notice WHERE elicitation_id=?1
                   AND (round>?2 OR round=?2 AND purpose IN ('settled','withdrawn')))",
                params![id, round],
                |row| row.get(0),
            )
        })
    }

    /// The opening notices, each with its time, of the cards that still wait for
    /// the person and that the phones should be tried for:
    /// - those kept off the phones, last before `off_phone_before`, and opened
    ///   after `off_phone_since`;
    /// - those whose first alert is owed, because they were meant for the phones
    ///   before `owed_before` without any attempt since, or were stored before it
    ///   and no destination was decided yet, and opened after `owed_since`.
    ///
    /// Each call goes on after the last cards of the call before and starts again
    /// at the end, so cards that stay due, like those for a phone that is gone,
    /// never hide the later ones.
    pub fn open_cards_owed_a_push(
        &self,
        off_phone_since: i64,
        off_phone_before: i64,
        owed_since: i64,
        owed_before: i64,
    ) -> Result<Vec<(String, i64)>, CoreStoreError> {
        let mut cursors = self
            .card_push_cursors
            .lock()
            .expect("card push cursors poisoned");
        let [decided, undecided] = &mut *cursors;
        self.with_read(|conn| {
            let mut cards = next_card_page(
                conn,
                OPEN_CARDS_OWED_A_PUSH_SQL,
                &[
                    (":off_phone_since", &off_phone_since),
                    (":off_phone_before", &off_phone_before),
                    (":owed_since", &owed_since),
                    (":owed_before", &owed_before),
                ],
                decided,
            )?;
            cards.extend(next_card_page(
                conn,
                OPEN_CARDS_WITHOUT_A_DECISION_SQL,
                &[(":owed_since", &owed_since), (":owed_before", &owed_before)],
                undecided,
            )?);
            Ok(cards)
        })
    }

    /// Commit the notice receipt with the matching ask's wait or completion state.
    /// Escalation removes the parent session as a reminder recipient, but leaves
    /// the worker waiting for the user's answer.
    pub fn record_tool_permission_notice(
        &self,
        id: &str,
        purpose: &str,
        body: &str,
        park: Option<&RecordAskInput>,
        park_run_id: Option<&str>,
        live_scopes: &[(&str, u64)],
        now: i64,
    ) -> Result<ToolPermissionNoticeReceipt, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            // Recheck the scope when recording the notice receipt and wait.
            // A task can finish, or a head can move to a new session, after
            // the notice handler's lookup; the old session must not be parked.
            // For scopes without a manager task, the binding, epoch and
            // removal state determine whether the scope is live.
            for (scope_ref, epoch) in live_scopes {
                let live: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM session_scope s WHERE s.scope_ref=?1
                     AND s.scope_epoch=?2 AND s.removed_at IS NULL AND s.bound_session IS NOT NULL
                     AND (s.task_id IS NULL OR EXISTS(SELECT 1 FROM manager_task t
                       WHERE t.background_task_id=s.task_id AND t.finalized_at IS NULL
                       AND COALESCE(t.task_state,t.status_snapshot) IN ('running','starting','detached_running','detached_pending'))))",
                    params![scope_ref,crate::sql_int::bind(*epoch)?],|row| row.get(0),
                )?;
                if !live { return Ok(ToolPermissionNoticeReceipt::SessionNotLive); }
            }
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO tool_permission_notice
                 (elicitation_id,purpose,body_json,delivered,created_at,round)
                 VALUES (?1,?2,?3,?4,?5,COALESCE(json_extract(?3,'$.round'),0))",
                // Only notices that carry a result for the agent wait in the
                // delivery outbox; the others only record receipt and wait state.
                params![id,purpose,body, !matches!(purpose, "settled" | "consent_answered"), now],
            )?;
            if inserted == 0 {
                // A module may file its card again while the first notice is on its way.
                // Then only the card's end has moved, and a push that is still owed
                // must not take the card for expired.
                tx.execute(
                    "UPDATE tool_permission_notice
                     SET body_json=json_set(body_json,'$.fields.expires_at_ms',
                         json_extract(?3,'$.fields.expires_at_ms'))
                     WHERE elicitation_id=?1 AND purpose=?2
                       AND round=COALESCE(json_extract(?3,'$.round'),0)
                       AND json_extract(body_json,'$.fields.expires_at_ms')
                           <json_extract(?3,'$.fields.expires_at_ms')",
                    params![id, purpose, body],
                )?;
                tx.commit_input()?;
                return Ok(ToolPermissionNoticeReceipt::AlreadyRecorded);
            }
            if matches!(purpose, "head_ask" | "user_ask" | "escalated") {
                tx.execute(FORGET_EARLIER_ROUNDS_DECISION_SQL, params![id,purpose,body])?;
            }
            let closed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM tool_permission_notice
                 WHERE elicitation_id=?1 AND purpose IN ('settled','withdrawn')
                 AND round=COALESCE(json_extract(?2,'$.round'),0))",
                 params![id,body], |row| row.get(0),
            )?;
            if let Some(input) = park.filter(|_| !closed) {
                if purpose == "head_ask" && input.task_id.is_none() {
                    track_seat_permission_conn(&tx,id,body,now)?;
                }
                let exists: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1)",params![id],|row| row.get(0))?;
                    if !exists {
                        crate::ask::record_ask_conn_with_purpose_and_attachments(
                            &tx, AskPurpose::ToolPermission, input, &[],
                        )?;
                        // Use the caller's live run observation, never a cached run
                        // from a queued send. A missing observation stays unknown.
                        if let (Some(task_id), Some(run_id)) = (input.task_id.as_deref(), park_run_id) {
                            tx.execute("UPDATE manager_task SET progress_json=json_set(
                                COALESCE(progress_json,'{}'),'$.toolPermissionWaitRuns.' || ?2,
                                ?3),row_version=row_version+1
                                WHERE background_task_id=?1", params![task_id,id,run_id])?;
                        }
                }
                // Cingulate may retry the worker's opening notice after the
                // head has escalated it to the user. Keep its reminder target
                // empty: the head is no longer the answerer.
                tx.execute("UPDATE ask_requests SET parent_session_id=NULL WHERE request_id=?1 AND purpose='tool_permission' AND EXISTS(SELECT 1 FROM tool_permission_notice WHERE elicitation_id=?1 AND purpose='escalated' AND round=COALESCE(json_extract(?2,'$.round'),0))", params![id,body])?;
            }
            if purpose == "escalated" || closed {
                tx.execute("UPDATE ask_requests SET parent_session_id=NULL WHERE request_id=?1 AND purpose='tool_permission'", params![id])?;
                if closed {
                    tx.execute("DELETE FROM module_config WHERE key=?1",[format!("{SEAT_OPEN}{id}")])?;
                    tx.execute("UPDATE ask_requests SET canceled_at=COALESCE(canceled_at,?2),resolution_at=COALESCE(resolution_at,?2) WHERE request_id=?1 AND purpose='tool_permission'", params![id,now])?;
                }
                crate::effects::retire_ask_reminders_for_resolved_ask_conn(&tx,id,now)?;
            }
            crate::inbox::record_permission_result_conn(&tx,id,purpose,body,now,false)?;
            tx.commit_input()?;
            Ok(ToolPermissionNoticeReceipt::Recorded)
        })
    }

    pub fn pending_tool_permission_notices(&self) -> Result<Vec<(String, String)>, CoreStoreError> {
        self.with_conn(|conn| {
            conn.prepare("SELECT elicitation_id,body_json FROM tool_permission_notice WHERE delivered=0 ORDER BY created_at LIMIT 64")?
                .query_map([],|row| Ok((row.get(0)?,row.get(1)?)))?.collect()
        })
    }
}

/// Called inside effect settlement's transaction, after its CAS succeeds. An
/// admitted new turn releases only the worker wait, leaving consent undecided.
pub(crate) fn release_tool_permission_wait_for_admitted_prompt_conn(
    conn: &rusqlite::Connection,
    effect_id: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE ask_requests SET blocking=0
         WHERE purpose='tool_permission' AND blocking=1
           AND answered_at IS NULL AND canceled_at IS NULL
           AND EXISTS(SELECT 1 FROM effect_intent e
             WHERE e.effect_id=?1 AND e.effect_type='prompt_session' AND e.status='completed'
               AND e.task_id=ask_requests.task_id AND e.target_session=ask_requests.asker_session_id
               AND json_extract(e.payload_json,'$.tool_permission_steer_id')=ask_requests.request_id
               AND json_extract(CASE WHEN json_valid(e.result_json) THEN e.result_json ELSE '{}' END,
                   '$.tool_permission_steer_admitted')=1)",
        params![effect_id],
    )?;
    Ok(())
}

use rusqlite::Transaction;
use serde_json::Value;

use super::{PutToRest, Restored};

#[derive(Debug, PartialEq, Eq)]
pub(in crate::restored) struct Fonso {
    pub id: String,
    pub has_project: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::restored) struct RetiredItem {
    pub agent_id: String,
    pub what: String,
    /// The beginning of the text, if the notice has one of its own.
    pub excerpt: String,
    /// The call that still shows the whole of it.
    pub read: Option<String>,
    pub at_ms: i64,
}

/// Reminders and notices about a state that ended with the restore.
const OUTDATED: &str = "'stale_user_ask','parent_question_reminder','board_correction_nudge',
    'reasoning_stop_nudge','worker_finalize_nudge','runner_head_account_wait','runner_head_refresh'";
const USER_EXCERPT_CHARS: usize = 200;
const EXCERPT_CHARS: usize = 120;

impl RetiredItem {
    pub(in crate::restored) fn new(
        agent_id: String,
        family: &str,
        source: &Value,
        text: &str,
        room: Option<String>,
        at_ms: i64,
    ) -> Self {
        // `notice_title` speaks to the person ("Your answer"); this text goes to the Fonso.
        let (what, excerpt, read) = match family {
            "user_message" => ("the user".into(), USER_EXCERPT_CHARS, None),
            "user_answer" | "user_clarification" => {
                let ask = source["key"].as_str().unwrap_or_default();
                let what = if family == "user_answer" {
                    format!("the user's answer to {ask}")
                } else {
                    format!("the user's question about {ask}")
                };
                let read = format!("ask(action=\"read\", id=\"{ask}\")");
                (what, 0, (!ask.is_empty()).then_some(read))
            }
            "room_post" => {
                let id = source["room_id"].as_str().unwrap_or_default();
                let title = room.as_deref().unwrap_or(id);
                let read = format!("room_wait(room_id=\"{id}\", budget_ms=0)");
                (
                    format!("posts in the room \"{title}\""),
                    0,
                    (!id.is_empty()).then_some(read),
                )
            }
            "worker_completion" => {
                let id = source["task_id"].as_str().unwrap_or_default();
                let read = format!("work(action=\"show\", id=\"{id}\")");
                (format!("your worker {id} ended"), 0, Some(read))
            }
            "consult_completion" => {
                let id = source["consult_id"].as_str().unwrap_or_default();
                let read = format!("athena(action=\"show\", consult_id=\"{id}\")");
                (format!("your consult {id} ended"), 0, Some(read))
            }
            "review" => {
                let id = source["review"].as_str().unwrap_or_default();
                let read = format!("review(action=\"read\", review=\"{id}\")");
                ("the user's notes on a review".into(), 0, Some(read))
            }
            _ => (
                crate::inbox::item::notice_title(family, source),
                EXCERPT_CHARS,
                None,
            ),
        };
        Self {
            agent_id,
            what,
            excerpt: super::notices::excerpt(text.trim_start_matches("<system-reminder>"), excerpt),
            read,
            at_ms,
        }
    }
}

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    report.fonsos = tx
        .prepare(concat!(
            "SELECT a.agent_id,a.project_id IS NOT NULL FROM agent a
         LEFT JOIN entorhinal_residence e USING(agent_id)
         WHERE a.terminal_reason IS NULL AND a.role IN ",
            crate::agent_registry::fonso_roles_sql!(),
            " AND coalesce(e.status,'') NOT IN ('held_elsewhere','archived')
          AND NOT EXISTS(SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=a.agent_id)
          AND (e.status='held_here' OR a.residence_machine_id=(
              SELECT machine_id FROM machine_binding WHERE binding_kind='local'))
         ORDER BY a.agent_id"
        ))?
        .query_map([], |row| {
            Ok(Fonso {
                id: row.get(0)?,
                has_project: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    report.retired_items = tx
        .prepare(&format!(
            "SELECT i.target_id,i.family,i.source_json,
                substr(coalesce(json_extract(i.source_json,'$.full_text'),
                                json_extract(i.notice_json,'$.content.text'),
                                json_extract(i.source_json,'$.payload.parts[0].text'),''),1,400),
                r.title,i.created_at_ms
         FROM inbox_item i LEFT JOIN rooms r
           ON i.family='room_post' AND r.room_id=json_extract(i.source_json,'$.room_id')
         WHERE i.state IN ('pending','in_flight','unconfirmed') AND i.target_kind='head'
           AND i.family NOT IN ('peer_message',?1,{OUTDATED}) ORDER BY i.insert_seq"
        ))?
        // A Mail reference belongs to its source computer, not the restore.
        .query_map([crate::mail_notice::FAMILY], |row| {
            let family: String = row.get(1)?;
            let source: String = row.get(2)?;
            let text: String = row.get(3)?;
            Ok(RetiredItem::new(
                row.get(0)?,
                &family,
                &serde_json::from_str(&source).unwrap_or_default(),
                &text,
                row.get(4)?,
                row.get(5)?,
            ))
        })?
        .collect::<rusqlite::Result<_>>()?;
    let retired = tx.execute(
        "UPDATE inbox_item SET state='retired',retired_reason='obsolete',terminal_at_ms=?1
         WHERE state IN ('pending','in_flight','unconfirmed')",
        [restored.now],
    )?;
    tx.execute(
        "UPDATE inbox_attempt SET phase='abandoned',settled_at_ms=?1
         WHERE phase IN ('claimed','ready','sending')",
        [restored.now],
    )?;
    tx.execute(
        "UPDATE room_members AS m SET inbox_claimed_attempt_id=NULL,inbox_claimed_through_seq=0
         WHERE EXISTS(SELECT 1 FROM inbox_attempt a
                      WHERE a.attempt_id=m.inbox_claimed_attempt_id AND a.phase='abandoned')",
        [],
    )?;
    tx.execute(
        "UPDATE inbox_release SET state='closed',closed_at_ms=?1,block_kind=NULL,block_boot_id=NULL,
             block_activity_seq=NULL,block_residence_epoch=NULL,block_capabilities_json=NULL,retry_at_ms=NULL
         WHERE state IN ('pending','in_flight','unconfirmed')", [restored.now],
    )?;
    tx.execute("DELETE FROM head_catalog_hold", [])?;
    tx.execute("DELETE FROM wake_pending_plan", [])?;
    tx.execute(
        "UPDATE wake_fire SET superseded_at=?1 WHERE superseded_at IS NULL
                     AND delivered_at IS NULL AND acked_at IS NULL",
        [restored.now],
    )?;
    tx.execute(
        "UPDATE inbox_fold_post SET state='free',attempt_id=NULL
                      WHERE state IN ('reserved','unconfirmed')",
        [],
    )?;
    crate::inbox::dnd::restored_sleep(
        tx,
        report.fonsos.iter().map(|head| head.id.as_str()),
        restored.now,
    )?;
    crate::runner_head_session_hold::mark_live_holds_unknown(tx)?;
    // Closed attempt history stays readable. There is no live claim to retry.
    tx.execute("DELETE FROM runner_head_item_refusals WHERE item_id IN (
                    SELECT item_id FROM inbox_item WHERE state='retired' AND retired_reason='obsolete'
                      AND terminal_at_ms=?1)", [restored.now])?;
    Ok(retired as u64)
}

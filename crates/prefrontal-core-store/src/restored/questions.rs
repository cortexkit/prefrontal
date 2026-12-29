use rusqlite::{params, Transaction};

use super::{PutToRest, Restored};

pub(super) const RESOLUTION: &str = "closed: this computer was brought back from a backup";

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ClosedQuestion {
    pub agent_id: Option<String>,
    pub id: String,
    pub question: String,
    pub at_ms: i64,
}

const OPEN: &str = "answered_at IS NULL AND canceled_at IS NULL
                    AND consumed_at IS NULL AND auto_proceeded_at IS NULL";

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    report.closed_questions = tx
        .prepare(&format!(
            "SELECT coalesce(asker_agent_id,head_agent_id,(SELECT a.agent_id FROM agent a
                        WHERE json_extract(a.residence_address_json,'$.session')=q.asker_session_id
                          AND a.terminal_reason IS NULL LIMIT 1)),request_id,question,asked_at
             FROM ask_requests q WHERE recipient_kind='user' AND {OPEN}"
        ))?
        .query_map([], |row| {
            Ok(ClosedQuestion {
                agent_id: row.get(0)?,
                id: row.get(1)?,
                question: row.get(2)?,
                at_ms: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    let closed = tx.execute(
        &format!(
            "UPDATE ask_requests SET canceled_at=?1,resolution_at=?1,updated_at=?1,resolution=?2,
                 blocking=CASE WHEN purpose='campaign_approval' THEN blocking ELSE 0 END,
                 silence_policy_json=CASE WHEN purpose='campaign_approval' THEN silence_policy_json END,
                 claimed_by=NULL,claimed_at=NULL
             WHERE {OPEN} AND (recipient_kind IN ('user','supervisor') OR purpose='tool_permission')"
        ),
        params![restored.now, RESOLUTION],
    )?;
    // The old answer and resolution stay visible, but cannot create fresh inbox items.
    tx.execute(
        "UPDATE ask_requests SET inbox_answer_retired_reason='target_missing',
             inbox_answer_retired_at_ms=?1,claimed_by=NULL,claimed_at=NULL
         WHERE answered_at IS NOT NULL AND (consumed_at IS NULL OR claimed_at IS NOT NULL) AND delivered_at IS NULL
           AND inbox_answer_retired_reason IS NULL",
        [restored.now],
    )?;
    tx.execute(
        "UPDATE ask_requests SET inbox_resolution_retired_reason='target_missing',
             inbox_resolution_retired_at_ms=?1
         WHERE (canceled_at IS NOT NULL OR auto_proceeded_at IS NOT NULL)
           AND consumed_at IS NULL AND delivered_at IS NULL AND inbox_resolution_retired_reason IS NULL",
        [restored.now],
    )?;
    tx.execute("DELETE FROM ask_kept_for_later", [])?;
    tx.execute("DELETE FROM ask_previous_outcome", [])?;
    tx.execute("DELETE FROM ask_stale_nudge", [])?;
    tx.execute("DELETE FROM policy_parked_ask", [])?;
    // Other modules own these cards. A local withdrawal receipt stops them
    // from appearing open here without sending the provider a decision.
    let cards = tx.execute(
        "INSERT OR IGNORE INTO tool_permission_notice(elicitation_id,purpose,round,body_json,delivered,created_at)
         SELECT opened.elicitation_id,'withdrawn',opened.round,
                json_set(opened.body_json,'$.purpose','withdrawn','$.resolution',?2),1,?1
         FROM tool_permission_notice opened
         WHERE opened.purpose IN ('head_ask','user_ask','escalated')
           AND NOT EXISTS(SELECT 1 FROM tool_permission_notice ended
               WHERE ended.elicitation_id=opened.elicitation_id
                 AND ended.round=opened.round AND ended.purpose IN ('settled','withdrawn'))",
        params![restored.now, RESOLUTION],
    )?;
    tx.execute(
        "UPDATE tool_permission_notice SET delivered=1 WHERE delivered=0",
        [],
    )?;
    Ok((closed + cards) as u64)
}

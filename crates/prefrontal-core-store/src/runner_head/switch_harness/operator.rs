use super::*;

const STALL_MS: i64 = 60 * 60 * 1000;

pub(super) fn stall_deadline(now: i64) -> i64 {
    now.saturating_add(STALL_MS)
}

pub struct OperatorHarnessSwitchStall {
    pub switch_id: String,
    pub agent_id: String,
    pub started_at_ms: i64,
    pub notice_due_at_ms: i64,
}

// For operator rows, until_ms ends the quiet period after the last progress,
// while retry_deadline_ms spaces the notices. A notice doesn't count as progress.
// Older rows lack both deadlines: use the move hold and recorded milestones.
const STALLED: &str = "
    WITH open_switches AS (
        SELECT s.switch_id, s.agent_id, s.until_ms, s.retry_deadline_ms, s.held_at_ms,
               s.destination_binding_json,
               COALESCE(s.started_at_ms, s.held_at_ms, h.created_at_ms) AS started_at_ms
        FROM runner_head_harness_switch s
        LEFT JOIN inbox_move_hold_claim h ON h.agent_id=s.agent_id AND h.claim='move'
        WHERE s.origin='operator' AND s.phase='open' AND (?3 IS NULL OR s.switch_id=?3)
    ), deadlines AS (
        SELECT switch_id, agent_id, started_at_ms, retry_deadline_ms,
               COALESCE(until_ms, MAX(started_at_ms, COALESCE(held_at_ms, started_at_ms),
                 COALESCE(json_extract(destination_binding_json,'$.host_started_at_ms'), started_at_ms),
                 COALESCE(json_extract(destination_binding_json,'$.adopted_at_ms'), started_at_ms)) + ?1)
                 AS stall_at_ms
        FROM open_switches
    )
    SELECT switch_id, agent_id, started_at_ms,
           MAX(stall_at_ms, COALESCE(retry_deadline_ms, stall_at_ms)) AS notice_due_at_ms
    FROM deadlines WHERE stall_at_ms<=?2 ORDER BY started_at_ms, switch_id";

fn read_stall(row: &Row<'_>) -> rusqlite::Result<OperatorHarnessSwitchStall> {
    Ok(OperatorHarnessSwitchStall {
        switch_id: row.get(0)?,
        agent_id: row.get(1)?,
        started_at_ms: row.get(2)?,
        notice_due_at_ms: row.get(3)?,
    })
}

impl AlfonsoCoreStore {
    pub fn stalled_operator_harness_switches(
        &self,
        now: i64,
    ) -> Result<Vec<OperatorHarnessSwitchStall>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare_cached(STALLED)?
                .query_map(params![STALL_MS, now, None::<&str>], read_stall)?
                .collect()
        })
    }

    pub fn send_operator_harness_switch_stall_notice(
        &self,
        id: &str,
        text: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(
                c,
                TransactionBehavior::Immediate,
            )?;
            // Commit, abort, or progress may have landed since the scan. Check
            // again and insert the notice and its episode in the same writer.
            let Some(row) = tx
                .query_row(STALLED, params![STALL_MS, now, id], read_stall)
                .optional()?
                .filter(|row| row.notice_due_at_ms <= now)
            else {
                return Ok(());
            };
            let episode: i64 = tx.query_row(
                "UPDATE runner_head_harness_switch SET stuck_episode=stuck_episode+1,
                 stuck_notice_sent_through=stuck_episode+1, retry_deadline_ms=?2
                 WHERE switch_id=?1 RETURNING stuck_episode",
                params![id, stall_deadline(now)],
                |r| r.get(0),
            )?;
            let key = format!("{id}:stuck:{episode}");
            crate::user_notice::send_system_attention_notice_conn(
                &tx,
                &row.agent_id,
                &key,
                text,
                || now,
            )?;
            tx.commit_at(now)?;
            Ok(())
        })
    }
}

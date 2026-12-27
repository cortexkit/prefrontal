use rusqlite::Transaction;

use super::{CutOffKind, PutToRest, Restored};

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    // Same lost end as lose_agent_sidekick_work_on_boot, without keeping any
    // requests for sidekick recovery. The saved task sessions route ordinary releases.
    report.collect(
        tx,
        CutOffKind::Sidekick,
        "UPDATE agent_sidekick_work INDEXED BY ownership_live_sidekicks
         SET status='lost', ended_at_ms=?1
         WHERE status NOT IN ('answered','failed','lost','cancelled','timed_out')
         RETURNING agent_id, request_id, title, started_at_ms",
        [restored.now],
    )
}

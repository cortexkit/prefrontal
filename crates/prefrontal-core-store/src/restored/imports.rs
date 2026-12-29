use rusqlite::{params, Transaction};

use super::{CutOffKind, PutToRest, Restored, MESSAGE, REASON};

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    report.collect(
        tx,
        CutOffKind::Import,
        "SELECT coalesce(r.agent_id,r.supervisor_agent_id), r.row_id,
                coalesce(r.name_override,
                    (SELECT json_extract(p.value,'$.head.name') FROM json_each(i.frozen_projects_json) p
                     WHERE json_extract(p.value,'$.head.row_id')=r.row_id),
                    (SELECT json_extract(h.value,'$.name') FROM json_each(i.frozen_projects_json) p,
                         json_each(p.value,'$.hires') h WHERE json_extract(h.value,'$.row_id')=r.row_id),
                    r.chat_session,r.project_id), i.started_at_ms
         FROM import_run i CROSS JOIN import_run_row r ON r.import_id=i.import_id
         WHERE i.state='running' AND r.state IN ('waiting','pending','running')",
        [],
    )?;
    // A failed check releases an uncreated chat for a new import. A created
    // agent still owns its chat. Retry history on that same session and key;
    // do not retry steps that would use the frozen paths from the old computer.
    let rows = tx.execute(
        "UPDATE import_run_row SET state='failed', waiting_on=NULL, revision=revision+1,
             step=CASE WHEN agent_id IS NULL AND chat_session IS NOT NULL THEN 'check' ELSE step END,
              failure_json=json_object('code',?1,'message',?2,'detail',NULL,'failed_call',
                  CASE WHEN agent_id IS NOT NULL AND step='history' THEN 'history' END,
                 'retryable',json(CASE WHEN agent_id IS NOT NULL AND step='history' THEN 'true' ELSE 'false' END),
                 'retry_keeps_attempt',json(CASE WHEN agent_id IS NOT NULL AND step='history' THEN 'true' ELSE 'false' END))
         WHERE import_id IN (SELECT import_id FROM import_run WHERE state='running')
           AND state IN ('waiting','pending','running')",
        params![REASON, MESSAGE],
    )?;
    // Same terminal checkpoint as finish_import_run, without its end notice.
    let runs = tx.execute(
        "UPDATE import_run SET state=CASE WHEN EXISTS (
            SELECT 1 FROM import_run_row r WHERE r.import_id=import_run.import_id AND r.state='failed'
         ) THEN 'stopped' ELSE 'done' END, ended_at_ms=?1, terminal_count=terminal_count+1
         WHERE state='running'",
        [restored.now],
    )?;
    let enrollments = tx.execute(
        "UPDATE agent_identity_import_enrollment SET in_flight=0, outcome_kind='refusal',
              outcome_json=json_object('code',?1,'message',?2)
         WHERE retired_at_ms IS NULL AND outcome_kind IS NULL",
        params![REASON, MESSAGE],
    )?;
    Ok((rows + runs + enrollments) as u64)
}

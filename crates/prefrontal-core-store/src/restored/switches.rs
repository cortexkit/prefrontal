use rusqlite::{params, Transaction};

use super::{CutOffKind, PutToRest, Restored, MESSAGE, REASON};

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    // Record the same abort fields as an app cancel. Even an irreversible
    // switch keeps its phase and all the evidence needed to reconcile it.
    let switches = report.collect(
        tx,
        CutOffKind::Switch,
        "UPDATE runner_head_harness_switch INDEXED BY runner_head_harness_switch_open
         SET state=CASE WHEN origin='app' THEN 'running' ELSE state END,
             cancellable=0, cancel_at_ms=?1, abort_code='cancelled', abort_message=?2,
             abort_step=step, abort_detail_json=json_object('reason',?3),
             stopped_code='cancelled', stopped_message=?2, until_ms=NULL,
             progress_json=nullif(json_remove(progress_json,'$._freeze_blocker'),'{}'),
             step_states_json=json_set(step_states_json,'$.'||step,'failed'), retry_deadline_ms=?4
         WHERE phase='open' AND json_extract(abort_detail_json,'$.reason') IS NOT ?3
         RETURNING agent_id, switch_id, coalesce(destination_name,target_harness), coalesce(started_at_ms,0)",
        params![restored.now, MESSAGE, REASON, restored.now.saturating_add(3_600_000)],
    )?;

    let prior = report.cut_off.len();
    let count = report.collect(
        tx,
        CutOffKind::Switch,
        "SELECT agent_id, flip_id, coalesce((SELECT name FROM core_agent a WHERE a.agent_id=f.agent_id),f.agent_id),
                updated_at_ms FROM residence_flip f INDEXED BY uq_live_flip
         WHERE phase NOT IN ('completed','quarantined','failed')
           AND NOT EXISTS (SELECT 1 FROM runner_head_harness_switch s WHERE s.agent_id=f.agent_id AND s.phase='open')",
        [],
    )?;
    // Match either the still-current source or the destination that this flip
    // minted. Never overwrite a residence that changed independently of it.
    tx.execute(
        "UPDATE agent_residence AS d SET residence_state=CASE WHEN f.source_machine_id IS NOT NULL THEN 'live' END,
               residence_machine_id=f.source_machine_id, residence_harness=f.source_harness,
               residence_address_json=f.source_address_json,
               residence_epoch=CASE WHEN f.source_machine_id IS NOT NULL THEN f.starting_epoch END,
               updated_at_ms=?1
         FROM residence_flip f INDEXED BY uq_live_flip
         WHERE d.agent_id=f.agent_id AND f.phase NOT IN ('completed','quarantined','failed')
           AND NOT EXISTS (SELECT 1 FROM runner_head_harness_switch s WHERE s.agent_id=f.agent_id AND s.phase='open')
           AND EXISTS (SELECT 1 FROM core_agent a WHERE a.agent_id=d.agent_id AND a.terminal_reason IS NULL)
           AND NOT EXISTS (SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=d.agent_id)
           AND d.residence_state IN ('migrating','forced_flip_pending')
           AND ((d.residence_machine_id=f.source_machine_id AND d.residence_harness=f.source_harness
                 AND d.residence_address_json=f.source_address_json AND d.residence_epoch=f.starting_epoch)
                OR (f.phase IN ('destination_minted','destination_materialized')
                    AND d.residence_machine_id=f.destination_machine_id AND d.residence_harness=f.destination_harness
                    AND d.residence_address_json=f.destination_address_json AND d.residence_epoch=f.starting_epoch+1))",
        [restored.now],
    )?;
    for agent in report.cut_off[prior..]
        .iter()
        .filter_map(|row| row.agent_id.as_deref())
    {
        crate::released_here::clear_on_local_live(tx, agent)?;
    }
    tx.execute(
        "UPDATE residence_flip AS f INDEXED BY uq_live_flip SET phase='failed', terminal_status=?2,
               terminal_payload_json=json_object('agent_id',agent_id), updated_at_ms=?1
         WHERE phase NOT IN ('completed','quarantined','failed')
           AND NOT EXISTS (SELECT 1 FROM runner_head_harness_switch s WHERE s.agent_id=f.agent_id AND s.phase='open')",
        params![restored.now, REASON],
    )?;
    Ok(switches + count)
}

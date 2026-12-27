use rusqlite::Transaction;

use super::{PutToRest, Restored};

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    _report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    if restored.this_computer {
        return Ok(0);
    }
    // An unbound residence is represented by five NULLs, not an empty machine ID.
    let rested = tx.execute(
        "WITH remote AS (SELECT machine_id FROM machine_binding WHERE binding_kind='remote'),
         resting AS MATERIALIZED (
           SELECT d.agent_id,1 AS unbind FROM agent_residence d WHERE d.residence_machine_id IN remote
           UNION
           SELECT d.agent_id,0 FROM residence_flip f JOIN agent_residence d USING(agent_id)
           WHERE f.destination_machine_id IN remote AND f.phase NOT IN ('completed','failed','quarantined')
             AND d.residence_machine_id=(SELECT machine_id FROM machine_binding WHERE binding_kind='local')
             AND d.residence_machine_id=f.source_machine_id AND d.residence_harness=f.source_harness
             AND d.residence_address_json=f.source_address_json AND d.residence_epoch=f.starting_epoch
             AND d.residence_state IN ('migrating','forced_flip_pending')
         )
         UPDATE agent_residence AS d SET
           residence_machine_id=CASE resting.unbind WHEN 0 THEN d.residence_machine_id END,
           residence_harness=CASE resting.unbind WHEN 0 THEN d.residence_harness END,
           residence_address_json=CASE resting.unbind WHEN 0 THEN d.residence_address_json END,
           residence_epoch=CASE resting.unbind WHEN 0 THEN d.residence_epoch END,
           residence_state=CASE resting.unbind WHEN 0 THEN 'live' END, updated_at_ms=?1
         FROM resting WHERE d.agent_id=resting.agent_id",
        [restored.now],
    )?;
    let flipped = tx.execute(
        "WITH remote AS (SELECT machine_id FROM machine_binding WHERE binding_kind='remote')
         DELETE FROM residence_flip
         WHERE source_machine_id IN remote OR destination_machine_id IN remote",
        [],
    )?;
    let removed = tx.execute(
        "DELETE FROM machine_binding WHERE binding_kind='remote'",
        [],
    )?;
    Ok((flipped + rested + removed) as u64)
}

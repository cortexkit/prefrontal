use rusqlite::{params, Transaction};

use super::{marker, CutOffKind, PutToRest, RestoreAbortAnswer, Restored};
use crate::{fonso_admission::FonsoWait, AlfonsoCoreStore, CoreStoreError};

impl AlfonsoCoreStore {
    pub fn restored_adopting_moves(&self) -> Result<Vec<(String, String)>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(marker) = marker::read(conn)? else { return Ok(Vec::new()) };
            if marker.arrivals.is_empty() {
                return Ok(Vec::new());
            }
            let rows = conn.prepare("SELECT cut_id,agent_id FROM agent_move_incoming WHERE phase='adopting' ORDER BY cut_id")?
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows.into_iter().filter(|(cut, _)| marker.arrivals.contains(cut)).collect())
        })
    }

    pub fn discard_restored_adopting_move(
        &self,
        cut: &str,
        agent: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let Some(marker) = marker::read(&tx)? else { return Ok(()) };
            if marker::adopting_cut(&tx, &marker, agent)?.as_deref() != Some(cut)
                || marker::home_wait(&tx, &marker, agent)? != Some(FonsoWait::NotHere)
            {
                return Ok(());
            }
            tx.execute("UPDATE agent_residence SET residence_machine_id=NULL,residence_harness=NULL,
                        residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL,updated_at_ms=?2
                        WHERE agent_id=?1 AND residence_state='migrating'
                          AND EXISTS(SELECT 1 FROM agent_move_incoming_fence f WHERE f.agent_id=?1 AND f.cut_id=?3
                            AND f.machine_id=agent_residence.residence_machine_id AND f.residence_epoch=agent_residence.residence_epoch)",
                        params![agent,now,cut])?;
            tx.execute("DELETE FROM agent_move_incoming_fence WHERE cut_id=?1", [cut])?;
            tx.execute("DELETE FROM agent_move_incoming WHERE cut_id=?1", [cut])?;
            super::folders::forget_head_folder(&tx, agent)?;
            crate::session_scope::refresh_agent_scope_tx(&tx, agent, now)?;
            tx.commit_at(now)
        })
    }

    pub fn record_restored_move_chat_missing(
        &self,
        cut: &str,
        agent: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let Some(mut marker) = marker::read(&tx)? else {
                return Ok(());
            };
            if marker::adopting_cut(&tx, &marker, agent)?.as_deref() == Some(cut)
                && marker
                    .chats
                    .agents
                    .insert(agent.into(), RestoreAbortAnswer::SessionUnknown)
                    != Some(RestoreAbortAnswer::SessionUnknown)
            {
                marker::write(&tx, &marker, now)?;
            }
            tx.commit()
        })
    }
}

pub(super) fn settle(
    tx: &Transaction<'_>,
    restored: &Restored<'_>,
    report: &mut PutToRest,
) -> rusqlite::Result<u64> {
    let prior = report.cut_off.len();
    let outgoing = report.collect(
        tx,
        CutOffKind::Move,
        "SELECT f.agent_id,c.cut_id,coalesce(a.name,f.agent_id),c.last_request_at_ms
         FROM agent_move_freeze f CROSS JOIN agent_move_cut c USING(cut_id)
         LEFT JOIN core_agent a ON a.agent_id=f.agent_id
         WHERE NOT EXISTS (SELECT 1 FROM agent_move_release r WHERE r.cut_id=c.cut_id)
           AND NOT EXISTS (SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=f.agent_id)",
        [],
    )?;
    // At adopting the claim and data have already arrived. Only the staged
    // half, which still belongs to the source computer, can be discarded.
    let incoming = report.collect(
        tx,
        CutOffKind::Move,
        "SELECT i.agent_id,c.cut_id,coalesce(a.name,i.agent_id),c.last_request_at_ms
         FROM agent_move_incoming i INDEXED BY agent_move_one_incoming
         CROSS JOIN agent_move_cut c USING(cut_id) LEFT JOIN core_agent a ON a.agent_id=i.agent_id
         WHERE i.phase<>'done' AND i.phase='staged'",
        [],
    )?;
    let cuts = &report.cut_off[prior..];
    let ids =
        serde_json::json!(cuts.iter().map(|row| row.id.as_str()).collect::<Vec<_>>()).to_string();
    let sources = serde_json::json!(cuts[..outgoing as usize]
        .iter()
        .map(|row| row.agent_id.as_deref())
        .collect::<Vec<_>>())
    .to_string();
    tx.execute(
        "INSERT OR IGNORE INTO agent_move_stage_garbage(staged_name)
         SELECT staged_name FROM agent_move_incoming WHERE cut_id IN (SELECT value FROM json_each(?1)) AND phase='staged'",
        [&ids],
    )?;
    tx.execute(
        "DELETE FROM agent_move_incoming WHERE cut_id IN (SELECT value FROM json_each(?1)) AND phase='staged'",
        [&ids],
    )?;
    // Clear the same source staging as abandon. The ordinary inbox writer
    // would build an inbox release; the restore pass retires those items instead.
    for table in [
        "catalog_use_freezing",
        "agent_move_prepare_checkpoint",
        "agent_move_member",
        "agent_move_source_scope",
        "agent_move_freeze",
    ] {
        tx.execute(
            &format!("DELETE FROM {table} WHERE cut_id IN (SELECT value FROM json_each(?1))"),
            [&ids],
        )?;
    }
    tx.execute(
        "UPDATE agent_move_cut SET step='aborted',header_json=json_remove(header_json,'$.peer_messages')
         WHERE cut_id IN (SELECT value FROM json_each(?1))",
        [&ids],
    )?;
    tx.execute(
        "DELETE FROM inbox_move_hold_claim WHERE claim='move' AND agent_id IN (SELECT value FROM json_each(?1))",
        [&sources],
    )?;
    tx.execute(
        "DELETE FROM inbox_dnd_layer WHERE layer='move_hold' AND agent_id IN (SELECT value FROM json_each(?1))
         AND NOT EXISTS (SELECT 1 FROM inbox_move_hold_claim c WHERE c.agent_id=inbox_dnd_layer.agent_id)",
        [&sources],
    )?;
    for agent in cuts[..outgoing as usize]
        .iter()
        .filter_map(|row| row.agent_id.as_deref())
    {
        // Export may have removed the source scope. Refresh advances its
        // epoch, and startup publishes it through the ordinary full sync.
        crate::session_scope::refresh_agent_scope_tx(tx, agent, restored.now)?;
    }
    Ok(outgoing + incoming)
}

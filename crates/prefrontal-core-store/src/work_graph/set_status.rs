use rusqlite::{params, OptionalExtension};

use super::{err, now_ms, SetStatusOutcome, WorkGraphRefusal, WorkGraphStoreError, WorkItemStatus};
use crate::manager::attempt_finalization::finish_item_attempts_tx;
use crate::AlfonsoCoreStore;

pub(super) fn set_status(
    store: &AlfonsoCoreStore,
    item_id: &str,
    status: WorkItemStatus,
) -> Result<(), WorkGraphStoreError> {
    store.with_conn(|c| {
        let tx = crate::board_generations::transaction(c)?;
        let owner = tx.query_row(
            "SELECT campaign_id FROM work_items WHERE id=?1", [item_id],
            |row| row.get::<_, Option<String>>(0),
        ).optional()?;
        match owner {
            None => return Ok(SetStatusOutcome::NotFound),
            Some(Some(campaign_id)) => return Err(WorkGraphRefusal::campaign_owned_status(&campaign_id).error()),
            Some(None) => {}
        }
        let now = now_ms();
        if status == WorkItemStatus::Cancelled {
            let root_cancelled = tx.execute(
                "UPDATE work_items SET state_version=state_version+1,status='cancelled',updated_at=?2
                 WHERE id=?1 AND status NOT IN ('done','cancelled')",
                params![item_id, now],
            )? != 0;
            let cancelled = tx.prepare(
                "WITH RECURSIVE descendants(id) AS (
                     SELECT id FROM work_items WHERE parent_id=?1
                     UNION
                     SELECT wi.id FROM descendants d JOIN work_items wi ON wi.parent_id=d.id
                 ) UPDATE work_items SET state_version=state_version+1,status='cancelled',updated_at=?2
                 WHERE id IN (SELECT id FROM descendants) AND status NOT IN ('done','cancelled')
                 RETURNING id",
            )?.query_map(params![item_id, now], |row| row.get::<_, String>(0))?
              .collect::<rusqlite::Result<Vec<_>>>()?;
            for item in cancelled {
                finish_item_attempts_tx(&tx, &item, now)?;
            }
            if root_cancelled {
                finish_item_attempts_tx(&tx, item_id, now)?;
            }
            tx.commit()?;
            return Ok(SetStatusOutcome::Ok);
        }
        let completed_at = (status == WorkItemStatus::Done).then_some(now);
        let changes = tx.execute(
            "UPDATE work_items SET state_version=state_version+1,status=?1,updated_at=?2,
                completed_at=COALESCE(?3,completed_at) WHERE id=?4 AND status NOT IN ('done','cancelled')",
            params![status.as_str(), now, completed_at, item_id],
        )?;
        if changes > 0 && completed_at.is_some() {
            finish_item_attempts_tx(&tx, item_id, now)?;
        }
        tx.commit()?;
        Ok(if changes == 0 { SetStatusOutcome::NotFound } else { SetStatusOutcome::Ok })
    }).map_err(err).and_then(|outcome| match outcome {
        SetStatusOutcome::NotFound => Err(WorkGraphRefusal::UnknownWorkItem(item_id.to_owned()).direct()),
        SetStatusOutcome::Ok => Ok(()),
    })
}

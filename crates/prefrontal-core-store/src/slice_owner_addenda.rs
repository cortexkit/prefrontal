//! Owner-written amendments retained on campaign slices across dispatches.

use crate::AlfonsoCoreStore;
use prefrontal_core::work_graph::types::{
    ClaimDispatchSuccessorInput, SliceWorkerDemand, WorkDispatchIntent,
};
use rusqlite::params;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SliceOwnerAddendum {
    pub ordinal: i64,
    pub owner_session: String,
    pub text: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SliceOwnerDemand {
    pub iq: Option<i64>,
    pub eq: Option<i64>,
    pub model: Option<String>,
    pub owner_session: String,
    pub updated_at: i64,
    pub revision: i64,
}

impl AlfonsoCoreStore {
    /// Whether a prompt to this slice must steer or follow up a live worker
    /// instead of becoming an owner addendum: a running execution, a
    /// delivered execution awaiting review, or a live dispatch claim that has
    /// not launched, is running, or settled a delivery. A resultless terminal
    /// execution (a failed launch, a poisoned session) and a superseded or
    /// failed intent are history, never a prompt target. Slice ids are
    /// revision-scoped, so intents of older revisions cannot leak in.
    pub fn slice_has_live_worker(&self, item: &str) -> Result<bool, String> {
        self.with_read(|connection| {
            let live_intent: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_dispatch_intent
                   WHERE item_id=?1 AND superseded_at IS NULL
                     AND state IN ('launched','settled','pending'))",
                [item],
                |row| row.get(0),
            )?;
            if live_intent {
                return Ok(true);
            }
            connection.query_row(
                "SELECT EXISTS(
                       SELECT 1 FROM work_item_executions x
                       LEFT JOIN manager_task t ON t.background_task_id=x.background_task_id
                       WHERE x.work_item_id=?1 AND x.adoption_state IS NULL
                         AND (t.background_task_id IS NULL
                              OR COALESCE(t.task_state,t.status_snapshot,'')
                                 NOT IN ('completed','error','cancelled','interrupt')
                              OR EXISTS(SELECT 1 FROM manager_task_result r
                                         WHERE r.background_task_id=x.background_task_id)))",
                [item],
                |row| row.get(0),
            )
        })
        .map_err(|error| error.to_string())
    }

    /// Return false when the caller cannot amend this still-unclaimed slice.
    /// Amendments and dispatch claims take the same database write lock. The
    /// eligibility check therefore cannot accept new text after a claim freezes
    /// the launch payload.
    pub fn append_slice_owner_addendum(
        &self,
        item: &str,
        caller: &str,
        text: &str,
        now: i64,
    ) -> Result<bool, String> {
        self.amend_slice_owner(item, caller, text, None, None, None, now)
    }

    pub fn amend_slice_owner(
        &self,
        item: &str,
        caller: &str,
        text: &str,
        iq: Option<i64>,
        eq: Option<i64>,
        model: Option<&str>,
        now: i64,
    ) -> Result<bool, String> {
        if caller.is_empty()
            || (text.trim().is_empty() && iq.is_none() && eq.is_none() && model.is_none())
        {
            return Ok(false);
        }
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let eligible: bool = tx.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM work_items wi JOIN consult c ON c.consult_id=wi.campaign_id
                    WHERE wi.id=?1 AND wi.type='task'
                      AND wi.campaign_role GLOB 's[0-9]*' AND wi.campaign_role NOT LIKE '%v'
                      AND wi.status IN ('open','blocked') AND c.caller_session=?2
                      AND NOT EXISTS(SELECT 1 FROM work_dispatch_intent
                                      WHERE item_id=wi.id AND superseded_at IS NULL
                                        AND state IN ('launched','settled','pending'))
                      AND NOT EXISTS(SELECT 1 FROM work_item_executions x
                                      LEFT JOIN manager_task t ON t.background_task_id=x.background_task_id
                                      WHERE x.work_item_id=wi.id AND x.adoption_state IS NULL
                                        AND (t.background_task_id IS NULL
                                             OR COALESCE(t.task_state,t.status_snapshot,'')
                                                NOT IN ('completed','error','cancelled','interrupt')
                                             OR EXISTS(SELECT 1 FROM manager_task_result r
                                                        WHERE r.background_task_id=x.background_task_id)))
                 )",
                params![item, caller],
                |row| row.get(0),
            )?;
            if !eligible {
                return Ok(false);
            }
            if !text.trim().is_empty() {
                tx.execute(
                "INSERT INTO work_slice_owner_addendum(item_id,ordinal,owner_session,text,created_at)
                 SELECT ?1,COALESCE(MAX(ordinal),0)+1,?2,?3,?4
                 FROM work_slice_owner_addendum WHERE item_id=?1",
                params![item, caller, text, now],
                )?;
            }
            if iq.is_some() || eq.is_some() || model.is_some() {
                upsert_slice_owner_demand_tx(&tx, item, caller, &SliceWorkerDemand { iq, eq, model: model.map(str::to_owned) }, now)?;
            }
            tx.execute(
                "UPDATE work_items SET state_version=state_version+1,updated_at=?2 WHERE id=?1",
                params![item, now],
            )?;
            tx.commit()?;
            Ok(true)
        })
        .map_err(|error| error.to_string())
    }

    pub fn slice_owner_demand(&self, item: &str) -> Result<Option<SliceOwnerDemand>, String> {
        self.with_read(|connection| slice_owner_demand_conn(connection, item))
            .map_err(|error| error.to_string())
    }

    pub fn slice_owner_addenda(&self, item: &str) -> Result<Vec<SliceOwnerAddendum>, String> {
        self.with_conn(|connection| {
            let mut statement = connection.prepare(
                "SELECT ordinal,owner_session,text,created_at FROM work_slice_owner_addendum
                 WHERE item_id=?1 ORDER BY ordinal",
            )?;
            let rows = statement
                .query_map([item], |row| {
                    Ok(SliceOwnerAddendum {
                        ordinal: row.get(0)?,
                        owner_session: row.get(1)?,
                        text: row.get(2)?,
                        created_at: row.get(3)?,
                    })
                })?
                .collect();
            rows
        })
        .map_err(|error| error.to_string())
    }

    /// Retry composition when an amendment arrived while routing the worker.
    pub fn claim_dispatch_with_owner_addenda(
        &self,
        input: &ClaimDispatchSuccessorInput,
        expected_addenda: usize,
        expected_demand: Option<&SliceOwnerDemand>,
    ) -> Result<Option<WorkDispatchIntent>, String> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM work_slice_owner_addendum WHERE item_id=?1",
                [&input.item_id],
                |row| row.get(0),
            )?;
            if count != expected_addenda as i64
                || slice_owner_demand_conn(&tx, &input.item_id)?.as_ref() != expected_demand
            {
                return Ok(None);
            }
            let intent = crate::work_graph::claim_dispatch_tx(
                &tx,
                &input.item_id,
                input.revision,
                input.ordinal,
                &input.launch_payload_json,
            )?;
            tx.commit()?;
            Ok(Some(intent))
        })
        .map_err(|error| error.to_string())
    }
}

pub(crate) fn upsert_slice_owner_demand_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &str,
    caller: &str,
    demand: &SliceWorkerDemand,
    now: i64,
) -> rusqlite::Result<()> {
    if !demand.is_empty() {
        tx.execute(
            "INSERT INTO work_slice_owner_demand(item_id,iq,eq,model,owner_session,updated_at,revision)
             VALUES (?1,?2,?3,?4,?5,?6,1)
             ON CONFLICT(item_id) DO UPDATE SET
               iq=COALESCE(excluded.iq,iq), eq=COALESCE(excluded.eq,eq),
               model=COALESCE(excluded.model,model), owner_session=excluded.owner_session,
               updated_at=excluded.updated_at, revision=revision+1",
            params![item, demand.iq, demand.eq, demand.model, caller, now],
        )?;
    }
    Ok(())
}

fn slice_owner_demand_conn(
    connection: &rusqlite::Connection,
    item: &str,
) -> rusqlite::Result<Option<SliceOwnerDemand>> {
    use rusqlite::OptionalExtension;
    connection.query_row(
        "SELECT iq,eq,model,owner_session,updated_at,revision FROM work_slice_owner_demand WHERE item_id=?1",
        [item],
        |row| Ok(SliceOwnerDemand { iq: row.get(0)?, eq: row.get(1)?, model: row.get(2)?, owner_session: row.get(3)?, updated_at: row.get(4)?, revision: row.get(5)? }),
    ).optional()
}

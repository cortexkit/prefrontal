//! Owner-written amendments retained on campaign slices across dispatches.

use crate::work_graph::dispatch_discard::dispatch_budget_offsets_tx;
use crate::work_graph::record_campaign_delivery_rejection_tx;
use crate::AlfonsoCoreStore;
use prefrontal_core::work_graph::types::{
    CampaignDeliveryRejectionOutcome, ClaimDispatchSuccessorInput, SliceWorkerDemand,
    WorkDispatchIntent, MAX_DISPATCH_ATTEMPTS, SPEC_SLICE_WORKER_IQ,
};
use rusqlite::{params, OptionalExtension};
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

/// How much more reasoning demand (`iq`, 0-100) the run after a rejected one asks
/// for, unless the owner names a value. The same demand would route the slice to the same model again.
const REJECTED_SLICE_IQ_STEP: i64 = 15;

/// The campaign slice that an execution or a dispatch belongs to. The tasks that
/// verify a slice aren't slices themselves.
const SLICE_OF_TASK_SQL: &str = "SELECT wi.id FROM work_items wi
     WHERE wi.id IN (
             SELECT work_item_id FROM work_item_executions
              WHERE background_task_id=?1 AND adoption_state IS NULL
             UNION SELECT item_id FROM work_dispatch_intent WHERE bg_task_id=?1)
       AND wi.campaign_id IS NOT NULL AND wi.type='task'
       AND wi.campaign_role GLOB 's[0-9]*' AND wi.campaign_role NOT LIKE '%v'
     ORDER BY wi.id LIMIT 1";

impl AlfonsoCoreStore {
    pub fn is_campaign_slice_task(&self, task: &str) -> Result<bool, String> {
        self.with_read(|connection| {
            connection
                .query_row(SLICE_OF_TASK_SQL, [task], |_| Ok(()))
                .optional()
        })
        .map(|slice| slice.is_some())
        .map_err(|error| error.to_string())
    }

    /// Record an owner's rejection of a delivery whose task is already finalized.
    /// Also returns the `iq` of the slice's next run when this call reopened it and
    /// its attempt limit allows another run.
    pub fn reject_campaign_delivery(
        &self,
        task: &str,
        notes: &str,
        demand: &SliceWorkerDemand,
        now: i64,
    ) -> Result<(CampaignDeliveryRejectionOutcome, Option<i64>), String> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let rejected = reject_campaign_delivery_tx(&tx, task, notes, Some(demand), now)?;
            tx.commit()?;
            Ok(rejected)
        })
        .map_err(|error| error.to_string())
    }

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

    /// Claim nothing when an amendment arrived while the launch was composed, or when
    /// the campaign's branch is no longer the one that the launch's commit was read
    /// from. The next pass composes the launch anew.
    pub fn claim_dispatch_with_owner_addenda(
        &self,
        input: &ClaimDispatchSuccessorInput,
        expected_addenda: usize,
        expected_demand: Option<&SliceOwnerDemand>,
        expected_branch: Option<&str>,
    ) -> Result<Option<WorkDispatchIntent>, String> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM work_slice_owner_addendum WHERE item_id=?1",
                [&input.item_id],
                |row| row.get(0),
            )?;
            let branch_changed: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM work_items item
                    JOIN campaign ON campaign.campaign_id=item.campaign_id
                    WHERE item.id=?1 AND campaign.integration_ref IS NOT ?2)",
                rusqlite::params![input.item_id, expected_branch],
                |row| row.get(0),
            )?;
            if branch_changed
                || count != expected_addenda as i64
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

/// Reopen the slice of a rejected delivery and store what its next run asks for, in
/// one commit. `demand` is `None` when core repeats a rejection it finds recorded.
pub(crate) fn reject_campaign_delivery_tx(
    tx: &rusqlite::Transaction<'_>,
    task: &str,
    notes: &str,
    demand: Option<&SliceWorkerDemand>,
    now: i64,
) -> rusqlite::Result<(CampaignDeliveryRejectionOutcome, Option<i64>)> {
    let outcome = record_campaign_delivery_rejection_tx(tx, task, notes, now)?;
    let next_iq = match &outcome {
        CampaignDeliveryRejectionOutcome::Reopened {
            item_id,
            next_ordinal,
        } => {
            let iq = store_rejected_slice_demand_tx(tx, item_id, task, demand, now)?;
            can_dispatch_tx(tx, item_id, next_ordinal + 1)?.then_some(iq)
        }
        // Nothing runs again by itself. If the owner starts the slice again later,
        // it must not use the demand that was rejected.
        CampaignDeliveryRejectionOutcome::SliceExhausted { item_id } => {
            store_rejected_slice_demand_tx(tx, item_id, task, demand, now)?;
            None
        }
        _ => None,
    };
    Ok((outcome, next_iq))
}

/// Store the next run's demand for a rejected task that ended without completing.
/// The campaign's next pass reopens such a slice, so this returns the `iq` of its
/// next run only when the slice still has an attempt left.
pub(crate) fn reject_unfinished_slice_tx(
    tx: &rusqlite::Transaction<'_>,
    task: &str,
    demand: &SliceWorkerDemand,
    now: i64,
) -> rusqlite::Result<Option<i64>> {
    let Some(item) = tx
        .query_row(SLICE_OF_TASK_SQL, [task], |row| row.get::<_, String>(0))
        .optional()?
    else {
        return Ok(None);
    };
    let next_iq = store_rejected_slice_demand_tx(tx, &item, task, Some(demand), now)?;
    tx.execute(
        "UPDATE work_items SET state_version=state_version+1,updated_at=?2 WHERE id=?1",
        params![item, now],
    )?;
    let ordinal: Option<i64> = tx
        .query_row(
            "SELECT i.ordinal FROM work_dispatch_intent i JOIN work_items wi ON wi.id=i.item_id
             WHERE i.item_id=?1 AND i.bg_task_id=?2 AND wi.status NOT IN ('done','cancelled')",
            params![item, task],
            |row| row.get(0),
        )
        .optional()?;
    match ordinal {
        Some(ordinal) => Ok(can_dispatch_tx(tx, &item, ordinal + 2)?.then_some(next_iq)),
        None => Ok(None),
    }
}

/// Whether the slice's attempt limit still allows a dispatch with this ordinal. A
/// rejection takes an ordinal of its own, so the next dispatch comes two after the
/// rejected one.
fn can_dispatch_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &str,
    ordinal: i64,
) -> rusqlite::Result<bool> {
    let revision = tx.query_row(
        "SELECT campaign_revision FROM work_items WHERE id=?1",
        [item],
        |row| row.get(0),
    )?;
    let uncharged = dispatch_budget_offsets_tx(tx, item, revision, ordinal)?;
    Ok(ordinal - uncharged <= MAX_DISPATCH_ATTEMPTS)
}

fn store_rejected_slice_demand_tx(
    tx: &rusqlite::Transaction<'_>,
    item: &str,
    task: &str,
    demand: Option<&SliceWorkerDemand>,
    now: i64,
) -> rusqlite::Result<i64> {
    let stored = slice_owner_demand_conn(tx, item)?;
    let stored_iq = stored.as_ref().and_then(|stored| stored.iq);
    if demand.is_none() {
        // The rejection being repeated may already have stored its demand, or the
        // owner may have named one since. Raising it again would replace that.
        let finalized_at: Option<i64> = tx.query_row(
            "SELECT finalized_at FROM manager_task WHERE background_task_id=?1",
            [task],
            |row| row.get(0),
        )?;
        if stored
            .as_ref()
            .is_some_and(|stored| finalized_at.is_some_and(|at| stored.updated_at >= at))
        {
            return Ok(stored_iq.unwrap_or(SPEC_SLICE_WORKER_IQ));
        }
    }
    let launch: Option<String> = tx
        .query_row(
            "SELECT launch_payload_json FROM work_dispatch_intent
             WHERE item_id=?1 AND bg_task_id=?2 ORDER BY ordinal DESC LIMIT 1",
            params![item, task],
            |row| row.get(0),
        )
        .optional()?;
    let rejected_iq = launch
        .and_then(|launch| serde_json::from_str::<serde_json::Value>(&launch).ok())
        .and_then(|launch| launch["routing"]["requirements"]["iq"].as_i64())
        .or(stored_iq)
        .unwrap_or(SPEC_SLICE_WORKER_IQ);
    let next = SliceWorkerDemand {
        model: None,
        iq: Some(
            demand
                .and_then(|demand| demand.iq)
                .unwrap_or_else(|| (rejected_iq + REJECTED_SLICE_IQ_STEP).min(100)),
        ),
        eq: demand.and_then(|demand| demand.eq),
    };
    let owner: String = tx.query_row(
        "SELECT COALESCE((SELECT c.caller_session FROM work_items wi
                            JOIN consult c ON c.consult_id=wi.campaign_id WHERE wi.id=?1),'')",
        [item],
        |row| row.get(0),
    )?;
    upsert_slice_owner_demand_tx(tx, item, &owner, &next, now)?;
    Ok(next.iq.expect("the next run's iq is always set"))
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
    connection.query_row(
        "SELECT iq,eq,model,owner_session,updated_at,revision FROM work_slice_owner_demand WHERE item_id=?1",
        [item],
        |row| Ok(SliceOwnerDemand { iq: row.get(0)?, eq: row.get(1)?, model: row.get(2)?, owner_session: row.get(3)?, updated_at: row.get(4)?, revision: row.get(5)? }),
    ).optional()
}

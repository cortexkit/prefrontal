use super::{
    complete_spec_graph_tx, ensure_spec_owner_notice_tx, err,
    graph_slices_awaiting_owner_rearm_conn, is_campaign_slice_role, payload_hash,
    spec_owner_notice_exists, system_reminder_text, AlfonsoCoreStore, SettledSpecGraph,
    WorkGraphStoreError, SPEC_PARTIAL_CLOSE_GRACE_MS,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};

use super::cancellation_restore::{cancel_stranded_pending, STRANDED_PENDING};

/// Identifies the graph for which the runtime may check saved work. Item
/// versions distinguish a re-arm and re-cancel even within one clock tick.
#[derive(Debug, PartialEq, Eq)]
pub struct SpecPartialClosePlan {
    campaign_id: String,
    revision: i64,
    last_change: i64,
    cancelled: Vec<(String, i64)>,
}

pub(super) type CheckedSavedWork<'a> = (&'a SpecPartialClosePlan, &'a [(String, Vec<String>)]);

enum CloseDecision {
    Complete,
    AwaitingOwner {
        slices: Vec<String>,
    },
    GraceHeld {
        cancelled: Vec<String>,
        closes_at: i64,
    },
    Partial {
        epic: String,
        plan: SpecPartialClosePlan,
        run_remedy_slices: Vec<String>,
    },
}

fn close_decision(
    conn: &Connection,
    campaign_id: &str,
    revision: i64,
    now: i64,
) -> rusqlite::Result<Option<CloseDecision>> {
    let epic: Option<String> = conn
        .query_row(
            "SELECT mint.epic_id FROM work_graph_mint mint
             JOIN campaign p ON p.campaign_id=mint.campaign_id AND p.spec_rounds_used=mint.revision
             JOIN consult c ON c.consult_id=p.campaign_id
             JOIN work_items epic ON epic.id=mint.epic_id
             WHERE mint.campaign_id=?1 AND mint.revision=?2
               AND c.consult_kind='spec' AND c.phase IN ('dispatch','close') AND p.phase=c.phase
               AND epic.status NOT IN ('done','cancelled')",
            params![campaign_id, revision],
            |row| row.get(0),
        )
        .optional()?;
    let Some(epic) = epic else { return Ok(None) };
    let children = {
        let mut statement = conn.prepare_cached(
            "SELECT id,status,campaign_role,state_version FROM work_items
             WHERE parent_id=?1 AND campaign_id=?2 ORDER BY id",
        )?;
        let rows = statement
            .query_map(params![epic, campaign_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows
    };
    if children.is_empty()
        || children
            .iter()
            .any(|(_, status, _, _)| status != "done" && status != "cancelled")
    {
        return Ok(None);
    }
    if children.iter().all(|(_, status, _, _)| status == "done") {
        return Ok(Some(CloseDecision::Complete));
    }
    let slices = graph_slices_awaiting_owner_rearm_conn(conn, campaign_id, revision)?;
    if !slices.is_empty() {
        return Ok(Some(CloseDecision::AwaitingOwner { slices }));
    }
    // Include the epic: a re-arm or new owner decision can restart grace.
    let last_change: i64 = conn.query_row(
        "SELECT COALESCE(MAX(updated_at),0) FROM work_items WHERE campaign_id=?1 AND campaign_revision=?2",
        params![campaign_id, revision],
        |row| row.get(0),
    )?;
    let closes_at = last_change.saturating_add(SPEC_PARTIAL_CLOSE_GRACE_MS);
    let cancelled = children
        .into_iter()
        .filter(|(_, status, _, _)| status == "cancelled");
    if now < closes_at {
        return Ok(Some(CloseDecision::GraceHeld {
            cancelled: cancelled.map(|(id, ..)| id).collect(),
            closes_at,
        }));
    }
    let mut run_remedy_slices = Vec::new();
    let cancelled = cancelled
        .map(|(id, _, role, version)| {
            if is_campaign_slice_role(role.as_deref()) {
                run_remedy_slices.push(id.clone());
            }
            (id, version)
        })
        .collect();
    Ok(Some(CloseDecision::Partial {
        epic,
        plan: SpecPartialClosePlan {
            campaign_id: campaign_id.to_owned(),
            revision,
            last_change,
            cancelled,
        },
        run_remedy_slices,
    }))
}

impl AlfonsoCoreStore {
    /// Find dispatch graphs with no live leaves, and graphs where an old
    /// restore left an idle dependent waiting on an owner-cancelled blocker.
    pub fn list_closable_spec_graph_campaigns(
        &self,
        limit: usize,
    ) -> Result<Vec<(String, i64)>, WorkGraphStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(&format!(
                "SELECT c.consult_id,p.spec_rounds_used
                 FROM consult c
                 JOIN campaign p ON p.campaign_id=c.consult_id
                 JOIN work_graph_mint m ON m.campaign_id=c.consult_id AND m.revision=p.spec_rounds_used
                 JOIN work_items epic ON epic.id=m.epic_id
                 WHERE c.phase='dispatch' AND c.consult_kind='spec' AND p.phase='dispatch'
                   AND epic.status NOT IN ('done','cancelled')
                   AND EXISTS (SELECT 1 FROM work_items wi
                               WHERE wi.campaign_id=c.consult_id AND wi.parent_id=epic.id)
                   AND (NOT EXISTS (SELECT 1 FROM work_items wi
                                    WHERE wi.campaign_id=c.consult_id AND wi.parent_id=epic.id
                                      AND wi.status NOT IN ('done','cancelled'))
                        OR EXISTS (SELECT 1 FROM {STRANDED_PENDING}))
                 ORDER BY c.consult_id LIMIT ?1",
            ))?;
            let rows = statement
                .query_map([limit as i64], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect();
            rows
        })
        .map_err(err)
    }

    /// Plan only a partial close already past grace and not waiting for re-arm.
    /// The writer rechecks the plan after the runtime checks saved work.
    pub fn plan_spec_partial_close(
        &self,
        campaign_id: &str,
        revision: i64,
        now: i64,
    ) -> Result<Option<SpecPartialClosePlan>, WorkGraphStoreError> {
        self.with_read(|conn| {
            Ok(match close_decision(conn, campaign_id, revision, now)? {
                Some(CloseDecision::Partial { plan, .. }) => Some(plan),
                _ => None,
            })
        })
        .map_err(err)
    }

    /// Close, hold or notify one campaign listed by `list_closable_spec_graph_campaigns`.
    /// A partial close requires saved work checked outside the writer for its current plan.
    pub fn settle_closable_spec_graph_with_saved_work(
        &self,
        campaign_id: &str,
        revision: i64,
        now: i64,
        saved_work: Option<CheckedSavedWork<'_>>,
    ) -> Result<Option<SettledSpecGraph>, WorkGraphStoreError> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            cancel_stranded_pending(&tx, campaign_id, revision, now)?;
            let settled =
                settle_closable_spec_graph_tx(&tx, campaign_id, revision, now, saved_work)?;
            tx.commit_input()?;
            Ok(settled)
        })
        .map_err(err)
    }

    #[cfg(test)]
    pub(super) fn settle_closable_spec_graph(
        &self,
        campaign_id: &str,
        revision: i64,
        now: i64,
    ) -> Result<Option<SettledSpecGraph>, WorkGraphStoreError> {
        let plan = self.plan_spec_partial_close(campaign_id, revision, now)?;
        self.settle_closable_spec_graph_with_saved_work(
            campaign_id,
            revision,
            now,
            plan.as_ref().map(|plan| (plan, [].as_slice())),
        )
    }
}

pub(super) fn settle_closable_spec_graph_tx(
    tx: &Transaction<'_>,
    campaign_id: &str,
    revision: i64,
    now: i64,
    saved_work: Option<CheckedSavedWork<'_>>,
) -> rusqlite::Result<Option<SettledSpecGraph>> {
    let Some(decision) = close_decision(tx, campaign_id, revision, now)? else {
        return Ok(None);
    };
    // If the graph changed while Git was running, leave the new decision to a
    // later pass. In particular, never close a partial graph with unchecked refs.
    let refs = match (&decision, saved_work) {
        (CloseDecision::Partial { plan, .. }, Some((checked, refs))) if plan == checked => refs,
        (CloseDecision::Partial { .. }, _) | (_, Some(_)) => return Ok(None),
        (_, None) => &[],
    };
    match decision {
        CloseDecision::Complete => Ok(complete_spec_graph_tx(tx, campaign_id, revision, now)?
            .then_some(SettledSpecGraph::Completed)),
        CloseDecision::AwaitingOwner { slices } => {
            ensure_awaiting_owner_rearm_notice_tx(tx, campaign_id, revision, &slices, now)?;
            Ok(Some(SettledSpecGraph::AwaitingOwnerRearm { slices }))
        }
        CloseDecision::GraceHeld {
            cancelled,
            closes_at,
        } => Ok(Some(SettledSpecGraph::GraceHeld {
            cancelled,
            closes_at,
        })),
        CloseDecision::Partial {
            epic,
            plan,
            run_remedy_slices,
        } => close_partial(tx, &epic, plan, run_remedy_slices, now, refs).map(Some),
    }
}

fn ensure_awaiting_owner_rearm_notice_tx(
    tx: &Transaction<'_>,
    campaign_id: &str,
    revision: i64,
    slices: &[String],
    now: i64,
) -> rusqlite::Result<()> {
    let listed = slices.join(", ");
    let stem = format!("notify-spec-awaiting-rearm-{campaign_id}-{revision}");
    let slice_stem = format!("{stem}-slices-");
    let list_key = format!("{slice_stem}{}", &payload_hash(&listed)[..16]);
    let mut read_rearm = tx.prepare_cached("SELECT rearm_at FROM work_items WHERE id=?1")?;
    let rearms = slices
        .iter()
        .map(|id| read_rearm.query_row([id], |row| row.get::<_, Option<i64>>(0)))
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let latest_rearm = rearms.iter().flatten().copied().max();
    let key = if latest_rearm.is_some() {
        // A stopped slice can have the same ID in a new series of attempts.
        let basis = serde_json::json!([slices, rearms]).to_string();
        format!("{slice_stem}{}", &payload_hash(&basis)[..16])
    } else {
        list_key.clone()
    };
    if spec_owner_notice_exists(tx, &key)? {
        return Ok(());
    }
    let text = format!(
        "Spec campaign {campaign_id} cannot progress: nothing is running, and these cancelled slices stopped on exhausted attempts or an infrastructure failure: {listed}. Re-arm each one with work(action=\"run\", id=\"<slice id>\"), or give it up with work(action=\"cancel\", id=\"<slice id>\"); once no slice is left to re-arm, the campaign closes as partial 24 hours after its last change."
    );
    // Older keys used the graph clock or just the slice list. Neither proves
    // the owner was told about a stop after a later re-arm.
    let already_notified: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_item WHERE family='spec_caller_notice'
         AND json_extract(source_json,'$.payload.kind')='spec_awaiting_owner_rearm'
         AND json_extract(source_json,'$.payload.campaign_id')=?1
         AND json_extract(source_json,'$.key')>=?2||'-'
         AND json_extract(source_json,'$.key')<?2||'.'
         AND (?4 IS NULL OR created_at_ms>?4)
         AND (json_extract(source_json,'$.key')=?5
              OR json_extract(source_json,'$.key') NOT LIKE ?6)
         AND json_extract(source_json,'$.payload.parts[0].text')=?3)",
        params![
            campaign_id,
            stem,
            system_reminder_text(&text),
            latest_rearm,
            list_key,
            format!("{slice_stem}%")
        ],
        |row| row.get(0),
    )?;
    if !already_notified {
        ensure_spec_owner_notice_tx(
            tx,
            campaign_id,
            &key,
            "spec_awaiting_owner_rearm",
            "awaiting_owner",
            &text,
            now,
        )?;
    }
    Ok(())
}

fn close_partial(
    tx: &Transaction<'_>,
    epic: &str,
    plan: SpecPartialClosePlan,
    run_remedy_slices: Vec<String>,
    now: i64,
    saved_work_refs: &[(String, Vec<String>)],
) -> rusqlite::Result<SettledSpecGraph> {
    let SpecPartialClosePlan {
        campaign_id,
        revision,
        last_change,
        cancelled,
    } = plan;
    let campaign_id = campaign_id.as_str();
    let cancelled: Vec<_> = cancelled.into_iter().map(|(id, _)| id).collect();
    tx.execute(
        "UPDATE work_items SET status='done',state_version=state_version+1,completed_at=?2,updated_at=?2
         WHERE id=?1 AND status NOT IN ('done','cancelled')",
        params![epic, now],
    )?;
    crate::manager::attempt_finalization::finish_item_attempts_tx(tx, epic, now)?;
    tx.execute(
        "UPDATE consult SET phase='done',phase_epoch=phase_epoch+1,terminal_reason='partial',updated_at=?2
         WHERE consult_id=?1 AND phase IN ('dispatch','close')",
        params![campaign_id, now],
    )?;
    tx.execute(
        "UPDATE campaign SET phase='done',phase_epoch=phase_epoch+1,terminal_outcome='partial',updated_at=?2
         WHERE campaign_id=?1 AND phase IN ('dispatch','close')",
        params![campaign_id, now],
    )?;
    crate::consult::settle_canceling_attempts_parent_terminal_tx(tx, campaign_id, now)?;
    crate::consult::finish_consult_pauses_and_asks_tx(tx, campaign_id, now)?;
    crate::consult_usage::rearm_terminal_usage_backfill(tx, campaign_id)?;
    tx.execute(
        "UPDATE effect_intent SET status='superseded',terminal_reason='graph_completed',settled_at=?2,next_reconcile_at=NULL
         WHERE task_id=?1 AND status='sent_pending'
           AND (effect_id LIKE 'notify-spec-awaiting-verification-%' OR effect_id LIKE 'notify-spec-dispatch-pending-%')",
        params![campaign_id, now],
    )?;
    let listed = cancelled.join(", ");
    let run_remedies = run_remedy_slices
        .iter()
        .map(|id| format!("work(action=\"run\", id=\"{id}\")"))
        .collect::<Vec<_>>()
        .join("; ");
    let rebuild = if run_remedies.is_empty() {
        "There are no cancelled implementation slices to re-arm.".to_string()
    } else {
        format!("The campaign owner can rebuild each cancelled slice and reopen this campaign with: {run_remedies}.")
    };
    let saved = saved_work_refs
        .iter()
        .filter(|(id, refs)| cancelled.contains(id) && !refs.is_empty())
        .map(|(id, refs)| format!("{id}: {}", refs.join(", ")))
        .collect::<Vec<_>>()
        .join("; ");
    let saved = if saved.is_empty() {
        String::new()
    } else {
        format!(" Saved work: {saved}. The re-arm starts fresh; saved work is not applied automatically. To reuse it, tell the fresh worker in a prompt to start from one of these refs.")
    };
    ensure_spec_owner_notice_tx(
        tx,
        campaign_id,
        &format!("notify-spec-closed-partial-{campaign_id}-{revision}-{last_change}"),
        "spec_campaign_closed_partial",
        "partial",
        &format!(
            "Spec campaign {campaign_id} closed as partial: every other leaf is done, and these were cancelled and not re-armed within 24 hours: {listed}. Its epic is closed. {rebuild} Settled slices stay done and the original dependencies are kept.{saved} To change the plan instead, start a new campaign from a corrected draft with work(action=\"spec\", draft=\"<path>\"): a closed campaign can't be refired."
        ),
        now,
    )?;
    Ok(SettledSpecGraph::ClosedPartial { cancelled })
}

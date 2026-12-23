use rusqlite::{params, Connection, OptionalExtension};

use super::{
    err, graph_awaits_owner_rearm_conn, payload_hash, spec_graph_projection_conn, AlfonsoCoreStore,
    SpecGraphState, WorkGraphStoreError,
};

impl AlfonsoCoreStore {
    /// Project the dispatch state without loading verifier rows or their merge refs.
    pub fn spec_graph_state(
        &self,
        campaign_id: &str,
        revision: i64,
    ) -> Result<Option<SpecGraphState>, WorkGraphStoreError> {
        self.with_read(|conn| spec_graph_state_conn(conn, campaign_id, revision))
            .map_err(err)
    }

    /// Count state queries and full projections on the calling thread.
    #[cfg(feature = "test-support")]
    pub fn spec_graph_projection_counts_for_test(&self) -> (usize, usize) {
        PROJECTIONS.get()
    }
}

#[cfg(feature = "test-support")]
thread_local! {
    static PROJECTIONS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

#[cfg(feature = "test-support")]
pub(super) fn count_full_projection() {
    PROJECTIONS.set((PROJECTIONS.get().0, PROJECTIONS.get().1 + 1));
}

pub(super) fn spec_graph_state_conn(
    connection: &Connection,
    campaign_id: &str,
    revision: i64,
) -> rusqlite::Result<Option<SpecGraphState>> {
    #[cfg(feature = "test-support")]
    PROJECTIONS.set((PROJECTIONS.get().0 + 1, PROJECTIONS.get().1));
    let minted: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM work_graph_mint WHERE campaign_id=?1 AND revision=?2)",
        params![campaign_id, revision],
        |row| row.get(0),
    )?;
    if !minted {
        return Ok(None);
    }

    // Completion is the leaf status, not its merge ref: settlement records the
    // ref on the verifier, not necessarily on the implementation row.
    let (implementation_count, completed_implementation_count, open_implementation_count, open_verify_count, open_leaf_count): (i64, i64, i64, i64, i64) = connection.query_row(
        "SELECT
           COALESCE(SUM(CASE WHEN type IN ('task','decision') AND requires_merged_ref=0 THEN 1 ELSE 0 END),0),
           COALESCE(SUM(CASE WHEN type IN ('task','decision') AND requires_merged_ref=0
                                AND status='done' THEN 1 ELSE 0 END),0),
           COALESCE(SUM(CASE WHEN type IN ('task','decision') AND requires_merged_ref=0
                               AND status NOT IN ('done','cancelled') THEN 1 ELSE 0 END),0),
           COALESCE(SUM(CASE WHEN type IN ('task','decision') AND requires_merged_ref=1
                               AND status NOT IN ('done','cancelled') THEN 1 ELSE 0 END),0),
           COALESCE(SUM(CASE WHEN type IN ('task','decision')
                               AND status NOT IN ('done','cancelled') THEN 1 ELSE 0 END),0)
         FROM work_items
          WHERE campaign_id=?1
            AND parent_id=(SELECT epic_id FROM work_graph_mint WHERE campaign_id=?1 AND revision=?2)",
        params![campaign_id, revision],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
    )?;

    Ok(Some(if open_leaf_count == 0 {
        if graph_awaits_owner_rearm_conn(connection, campaign_id, revision)? {
            SpecGraphState::AwaitingOwnerRearm
        } else {
            SpecGraphState::Closable
        }
    } else if implementation_count > 0
        && completed_implementation_count == implementation_count
        && open_implementation_count == 0
        && open_verify_count > 0
    {
        SpecGraphState::AwaitingVerification
    } else {
        SpecGraphState::DispatchPending
    }))
}

/// A slice's "dispatch is blocked" notice applies only while its dispatch
/// intent still waits on that refusal. `None` means the notice is not a
/// slice-scoped refusal (a repository-wide reminder has no intent), so the
/// caller's other checks decide.
pub(super) fn slice_refusal_notice_current(
    connection: &rusqlite::Connection,
    campaign: &str,
    revision: i64,
    payload: &serde_json::Value,
) -> rusqlite::Result<Option<bool>> {
    if payload["status"] != "dispatch_blocked" {
        return Ok(None);
    }
    let Some(intent) = payload["dispatch_intent_id"].as_str() else {
        return Ok(None);
    };
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM work_dispatch_intent i
               JOIN work_items w ON w.id=i.item_id
               WHERE i.intent_id=?1 AND i.campaign_id=?2 AND i.campaign_revision=?3
                 AND i.state='pending' AND i.superseded_at IS NULL
                 AND w.status NOT IN ('done','cancelled')
                 AND CASE WHEN json_valid(i.failure_reason)
                   THEN json_extract(i.failure_reason,'$.kind')='launch_refusal'
                    AND json_extract(i.failure_reason,'$.code')=?4 END)",
            rusqlite::params![
                intent,
                campaign,
                revision,
                payload["dispatch_refusal_code"].as_str()
            ],
            |row| row.get(0),
        )
        .map(Some)
}

/// Delayed caller notices must still describe the current graph, not a graph
/// that has since been verified, re-armed, or resumed on another revision.
pub(crate) fn operational_spec_notice_current(
    connection: &rusqlite::Connection,
    payload: &serde_json::Value,
) -> rusqlite::Result<bool> {
    let Some(campaign) = payload["campaign_id"].as_str() else {
        return Ok(true);
    };
    let current: Option<(String, i64, Option<String>)> = connection
        .query_row(
            "SELECT phase,spec_rounds_used,terminal_outcome FROM campaign WHERE campaign_id=?1",
            [campaign],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((phase, revision, outcome)) = current else {
        return Ok(false);
    };
    if payload["campaign_revision"]
        .as_i64()
        .is_some_and(|expected| expected != revision)
    {
        return Ok(false);
    }
    if let Some(current) = slice_refusal_notice_current(connection, campaign, revision, payload)? {
        return Ok(current);
    }
    match payload["kind"].as_str().unwrap_or("") {
        "spec_awaiting_verification" => {
            let Some(projection) = spec_graph_projection_conn(connection, campaign, revision)?
            else {
                return Ok(false);
            };
            if projection.state != SpecGraphState::AwaitingVerification {
                return Ok(false);
            }
            let basis = projection
                .verify_leaves
                .iter()
                .map(|leaf| format!("{}={}", leaf.id, leaf.merged_ref.as_deref().unwrap_or("")))
                .collect::<Vec<_>>()
                .join("|");
            Ok(payload["graph_fingerprint"]
                .as_str()
                .is_none_or(|expected| expected == &payload_hash(&basis)[..16]))
        }
        "spec_awaiting_owner_rearm" => {
            graph_awaits_owner_rearm_conn(connection, campaign, revision)
        }
        "spec_campaign_closed_partial" => {
            Ok(phase == "done" && outcome.as_deref() == Some("partial"))
        }
        "spec_dispatch_exhausted" => {
            let Some(item) = payload["work_item_id"]
                .as_str()
                .or_else(|| payload["slice_id"].as_str())
            else {
                return Ok(false);
            };
            connection.query_row("SELECT EXISTS(SELECT 1 FROM work_items WHERE id=?1 AND campaign_id=?2 AND campaign_revision=?3 AND status='cancelled')",params![item,campaign,revision],|r|r.get(0))
        }
        _ => Ok(true),
    }
}

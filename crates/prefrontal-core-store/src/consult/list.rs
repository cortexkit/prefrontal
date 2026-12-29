use std::borrow::Cow;

use super::{err, invariant, parse_lifecycle_phase, raw_classify_outcome_conn, ConsultStoreError};
use crate::AlfonsoCoreStore;
use prefrontal_core::consult::plan_view::{ConsultPlanView, SeededPlanEnvelope};
use prefrontal_core::consult::transitions::LifecyclePhase;
use prefrontal_core::consult::types::{ConsultKind, ConsultRole};
use rusqlite::{params, Connection, OptionalExtension};

#[cfg(test)]
mod tests;

/// Fields shared by the app list and the summary at the top of a consult's detail reply.
pub struct ConsultListRecord<'a> {
    pub ordinal: i64,
    pub consult_id: Cow<'a, str>,
    pub kind: ConsultKind,
    pub role: ConsultRole,
    pub phase: LifecyclePhase,
    pub round: i64,
    pub caller_session: Option<Cow<'a, str>>,
    pub caller_directory: Cow<'a, str>,
    pub parent_consult_id: Option<Cow<'a, str>>,
    pub partition_id: Option<u32>,
    pub terminal_reason: Option<Cow<'a, str>>,
    pub created_at: i64,
    pub updated_at: i64,
    pub question_preview: Cow<'a, str>,
    pub panel_json: Option<Cow<'a, str>>,
    pub panel_shortfall_json: Option<Cow<'a, str>>,
    pub plan_view: Option<Cow<'a, ConsultPlanView>>,
    pub synthesis_json: Option<Cow<'a, str>>,
    pub evidence_count: i64,
    pub verdict_count: i64,
}

impl ConsultListRecord<'_> {
    pub const PREVIEW_CHARS: usize = 200;
}

pub struct CampaignReviewCandidate {
    pub id: String,
    pub phase: LifecyclePhase,
    pub round: i64,
    pub started_at: i64,
    pub review_model_wait: bool,
}

// Start with the partial index so neither the owner lookup nor the newest-first
// sort has to visit the agent's finished history.
const CAMPAIGN_REVIEW_SQL: &str = "SELECT c.consult_id, c.phase, c.round, c.created_at,
    CASE WHEN json_valid(c.routing_wait_json) THEN
        json_type(c.routing_wait_json, '$.routingWait.review_hold') IS 'object'
        AND json_type(c.routing_wait_json, '$.message') IS 'text'
    ELSE 0 END
    FROM consult c INDEXED BY ownership_live_consults
    CROSS JOIN work_owner o ON o.kind = 'consult' AND o.id = c.consult_id
    WHERE c.phase NOT IN ('done','failed','superseded') AND c.consult_kind = 'spec'
      AND o.agent_id = ?1
    ORDER BY c.created_at DESC, c.rowid DESC LIMIT ?2";

// Select only ordinals for lookahead; the extra row decides pagination but
// doesn't need its prompt, panel, synthesis or plan loaded.
const PAGE_SQL: &str = "WITH page AS MATERIALIZED (
    SELECT c.rowid AS ordinal FROM consult c {scope}
    ORDER BY c.rowid DESC LIMIT (?2 + 1)
)
SELECT c.rowid, c.consult_id, c.consult_kind, c.consult_role, c.phase, c.round,
    c.caller_session, c.parent_consult_id, c.partition_id, c.terminal_reason,
    c.created_at, c.updated_at,
    (SELECT CASE WHEN type = 'text' THEN substr(CAST(value AS BLOB), 1, ?4) ELSE X'' END
        FROM json_each(c.prompt_json) WHERE key = 'prompt' ORDER BY id DESC LIMIT 1) AS preview_bytes,
    (SELECT panel_json FROM panel_round WHERE consult_id=c.consult_id ORDER BY round DESC LIMIT 1),
    (SELECT shortfall_json FROM panel_round WHERE consult_id=c.consult_id ORDER BY round DESC LIMIT 1),
    (SELECT result_json FROM synthesis_result WHERE consult_id=c.consult_id),
    (SELECT COUNT(*) FROM consult_evidence WHERE consult_id=c.consult_id),
    (SELECT COUNT(*) FROM member_verdict WHERE consult_id=c.consult_id),
    (SELECT COUNT(*) FROM page) > ?2, c.caller_directory
FROM (SELECT ordinal FROM page ORDER BY ordinal DESC LIMIT ?2) p
JOIN consult c ON c.rowid=p.ordinal ORDER BY p.ordinal DESC";

pub(crate) fn page_sql(scoped: bool) -> String {
    let scope = if scoped {
        "INDEXED BY consult_list_caller_idx
         WHERE c.caller_session = ?3 AND c.rowid < COALESCE(?1, 9223372036854775807)"
    } else {
        "WHERE c.rowid < COALESCE(?1, 9223372036854775807)"
    };
    PAGE_SQL.replace("{scope}", scope)
}

/// The rows of a list, picked before any of them is read whole: a consult holds its whole
/// prompt, hundreds of kilobytes, and the phase lies behind it. For one caller both come
/// from the index.
macro_rules! glance_sql {
    ($columns:literal, $source:literal, $phase:literal, $end:literal) => {
        concat!(
            "SELECT ",
            $columns,
            " FROM consult ",
            $source,
            " AND consult_kind='verdict' AND phase ",
            $phase,
            " ('done','failed','superseded')",
            $end
        )
    };
}
macro_rules! whole_rows {
    ($picked:expr) => {
        concat!(
            "SELECT c.* FROM (",
            $picked,
            ") picked CROSS JOIN consult c ON c.rowid=picked.id ORDER BY c.rowid DESC"
        )
    };
}
const OPEN_OF_CALLER_SQL: &str = whole_rows!(glance_sql!(
    "rowid AS id",
    "INDEXED BY board_version_consult_owner_idx WHERE caller_session=?1",
    "NOT IN",
    ""
));
const FINISHED_OF_CALLER_SQL: &str = whole_rows!(glance_sql!(
    "rowid AS id",
    "INDEXED BY board_version_consult_owner_idx WHERE caller_session=?1",
    "IN",
    " ORDER BY rowid DESC LIMIT ?2"
));
const FINISHED_COUNT_OF_CALLER_SQL: &str = glance_sql!(
    "count(*)",
    "INDEXED BY board_version_consult_owner_idx WHERE caller_session=?1",
    "IN",
    ""
);
const OPEN_SQL: &str = whole_rows!(glance_sql!("rowid AS id", "WHERE ?1 IS NULL", "NOT IN", ""));
const FINISHED_SQL: &str = whole_rows!(glance_sql!(
    "rowid AS id",
    "WHERE ?1 IS NULL",
    "IN",
    " ORDER BY rowid DESC LIMIT ?2"
));
const FINISHED_COUNT_SQL: &str = glance_sql!("count(*)", "WHERE ?1 IS NULL", "IN", "");

impl AlfonsoCoreStore {
    /// The consults the Athena list shows: every unfinished consult,
    /// the `finished_limit` newest finished ones, and how many finished consults
    /// exist in total, all newest first by creation order. Spec campaigns are left
    /// out because they are inspected through `work show`. Only
    /// the bare consult rows are read (no panel, plan or synthesis decode).
    /// `caller_session` scopes like [`Self::list_consult_observations_filtered`].
    pub fn list_consult_glance(
        &self,
        finished_limit: usize,
        caller_session: Option<&str>,
    ) -> Result<super::ConsultGlance, ConsultStoreError> {
        let [open, finished, count] = if caller_session.is_some() {
            [
                OPEN_OF_CALLER_SQL,
                FINISHED_OF_CALLER_SQL,
                FINISHED_COUNT_OF_CALLER_SQL,
            ]
        } else {
            [OPEN_SQL, FINISHED_SQL, FINISHED_COUNT_SQL]
        };
        self.with_read(|conn| {
            let open = conn
                .prepare_cached(open)?
                .query_map([caller_session], super::row_to_consult)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let finished = conn
                .prepare_cached(finished)?
                .query_map(
                    params![caller_session, finished_limit as i64],
                    super::row_to_consult,
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let finished_total = conn
                .prepare_cached(count)?
                .query_row([caller_session], |row| row.get(0))?;
            Ok(super::ConsultGlance {
                open,
                finished,
                finished_total,
            })
        })
        .map_err(err)
    }

    pub fn campaign_review_candidates(
        &self,
        agent_id: &str,
        limit: usize,
    ) -> Result<Vec<CampaignReviewCandidate>, ConsultStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(CAMPAIGN_REVIEW_SQL)?;
            let rows = statement.query_map(params![agent_id, limit as i64], |row| {
                Ok(CampaignReviewCandidate {
                    id: row.get(0)?,
                    phase: parse_lifecycle_phase(row.get(1)?)?,
                    round: row.get(2)?,
                    started_at: row.get(3)?,
                    review_model_wait: row.get(4)?,
                })
            })?;
            rows.collect()
        })
        .map_err(err)
    }

    pub fn list_consult_page(
        &self,
        before_ordinal: Option<i64>,
        limit: usize,
        caller_session: Option<&str>,
    ) -> Result<(Vec<ConsultListRecord<'static>>, bool), ConsultStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(&page_sql(caller_session.is_some()))?;
            let mut rows = statement.query(params![
                before_ordinal,
                limit as i64,
                caller_session,
                (4 * ConsultListRecord::PREVIEW_CHARS) as i64,
            ])?;
            let mut page = Vec::new();
            let mut has_more = false;
            while let Some(row) = rows.next()? {
                let consult_id: String = row.get(1)?;
                let role = ConsultRole::parse(&row.get::<_, String>(3)?)
                    .ok_or_else(|| invariant("invalid consult role"))?;
                let bytes: Option<Vec<u8>> = row.get(12)?;
                // SQLite text substr stops at NUL. A bounded byte prefix preserves
                // NUL and contains every byte of the first 200 Unicode scalars.
                let preview = String::from_utf8_lossy(bytes.as_deref().unwrap_or_default())
                    .chars()
                    .take(ConsultListRecord::PREVIEW_CHARS)
                    .collect::<String>();
                has_more = row.get(18)?;
                page.push(ConsultListRecord {
                    ordinal: row.get(0)?,
                    plan_view: consult_plan_view_for(conn, &consult_id, role)?.map(Cow::Owned),
                    consult_id: consult_id.into(),
                    kind: ConsultKind::parse(&row.get::<_, String>(2)?)
                        .ok_or_else(|| invariant("invalid consult kind"))?,
                    role,
                    phase: parse_lifecycle_phase(row.get(4)?)?,
                    round: row.get(5)?,
                    caller_session: row.get::<_, Option<String>>(6)?.map(Cow::Owned),
                    caller_directory: row.get::<_, String>(19)?.into(),
                    parent_consult_id: row.get::<_, Option<String>>(7)?.map(Cow::Owned),
                    partition_id: row.get(8)?,
                    terminal_reason: row.get::<_, Option<String>>(9)?.map(Cow::Owned),
                    created_at: row.get(10)?,
                    updated_at: row.get(11)?,
                    question_preview: preview.into(),
                    panel_json: row.get::<_, Option<String>>(13)?.map(Cow::Owned),
                    panel_shortfall_json: row.get::<_, Option<String>>(14)?.map(Cow::Owned),
                    synthesis_json: row.get::<_, Option<String>>(15)?.map(Cow::Owned),
                    evidence_count: row.get(16)?,
                    verdict_count: row.get(17)?,
                });
            }
            Ok((page, has_more))
        })
        .map_err(err)
    }
}

pub(super) fn consult_plan_view_for(
    conn: &Connection,
    consult_id: &str,
    role: ConsultRole,
) -> rusqlite::Result<Option<ConsultPlanView>> {
    let mut view = if role == ConsultRole::PartitionChild {
        let envelope_json: String = conn.query_row(
            "SELECT envelope_json FROM seeded_plan_envelope WHERE child_consult_id=?1",
            params![consult_id],
            |row| row.get(0),
        )?;
        let envelope: SeededPlanEnvelope =
            serde_json::from_str(&envelope_json).map_err(invariant)?;
        ConsultPlanView::from_seeded_envelope(&envelope)
            .map(Some)
            .map_err(invariant)?
    } else {
        let classify = raw_classify_outcome_conn(conn, consult_id)?;
        let qualified_plan_json: Option<String> = conn.query_row(
            "SELECT classified_plan_json FROM consult WHERE consult_id=?1",
            params![consult_id],
            |row| row.get(0),
        )?;
        ConsultPlanView::from_standalone_sources(
            role,
            classify
                .as_ref()
                .and_then(|outcome| outcome.plan_json.as_deref()),
            qualified_plan_json.as_deref(),
            classify
                .as_ref()
                .is_some_and(|outcome| outcome.applied_default),
        )
        .map_err(invariant)?
    };
    if let Some(view) = view.as_mut() {
        // Consult round can become -1 at completion; keep the latest saved seat policy.
        let policy_json: Option<String> = conn
            .query_row(
                "SELECT selection_meta_json FROM panel_round WHERE consult_id=?1
             AND selection_meta_json IS NOT NULL ORDER BY round DESC LIMIT 1",
                params![consult_id],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(raw) = policy_json {
            let policy = serde_json::from_str(&raw).map_err(invariant)?;
            view.apply_selection_policy(&policy);
        }
    }
    Ok(view)
}

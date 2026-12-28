use rusqlite::{
    params,
    types::{FromSql, FromSqlError, FromSqlResult, ToSqlOutput, ValueRef},
    Connection, OptionalExtension, Row, ToSql,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    content::Candidates, encode, error, json, optional_json, state, transaction, BoundHead,
    CatalogFingerprints, HeadState, PreparedPlan, PreparedText, Reservation, TextSnapshot,
    TypedHead,
};
use crate::{runner_head::RunnerHeadBinding, AlfonsoCoreStore, CoreStoreError};

macro_rules! sql_enum {
    ($name:ident { $($variant:ident => $label:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub enum $name { $(#[serde(rename = $label)] $variant),+ }

        impl $name {
            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $label),+ }
            }
        }

        impl ToSql for $name {
            fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> { Ok(self.as_str().into()) }
        }

        impl FromSql for $name {
            fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
                match value.as_str()? {
                    $($label => Ok(Self::$variant),)+
                    _ => Err(FromSqlError::InvalidType),
                }
            }
        }
    };
}

sql_enum!(Policy {
    Immediately => "immediately", NotesUntilRebuild => "notes_until_rebuild",
    OnPrefixRebuild => "on_prefix_rebuild", OnSystemRebuild => "on_system_rebuild",
    OnHistoryRebuild => "on_history_rebuild", OnNextView => "on_next_view",
});
impl Policy {
    pub fn is_free_point(self) -> bool {
        matches!(
            self,
            Self::NotesUntilRebuild
                | Self::OnPrefixRebuild
                | Self::OnSystemRebuild
                | Self::OnHistoryRebuild
        )
    }
}
sql_enum!(Outcome { Accepted => "accepted", Unknown => "unknown", Refused => "refused", Superseded => "superseded" });

pub const NEXT_VIEW_CAUSE: &str = "next_view_wait";
pub const INTERNAL_ONLY_CAUSE: &str = "internal_only";

/// Request members not already in journal columns. `None` means the member was absent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RefreshRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub option_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub urgency: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub urgency_cause: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub required: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub newly_required: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refetch: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flush: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub internal_only_fallback: Option<Policy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_basis: Option<String>,
}

/// Preserve runner replies and capability declarations, including their protocol extensions.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RefreshEffects {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refused_runner_capabilities: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub policy_outcome: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flush_outcome: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flush_complete: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournalProjection {
    pub plan_identity: Option<String>,
    pub outcome: Option<Outcome>,
    pub policy: Option<Policy>,
    pub original_send_policy: Option<Policy>,
    pub immediate: bool,
    pub requested_at_ms: Option<i64>,
    pub deferred_at_ms: Option<i64>,
    pub snapshot: TextSnapshot,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournalEntry {
    pub generation: i64,
    pub plan_identity: Option<String>,
    pub plan_key: Option<String>,
    pub request: Option<RefreshRequest>,
    pub policy: Option<Policy>,
    pub original_send_policy: Option<Policy>,
    pub previous_policy: Option<Policy>,
    pub fingerprints: Option<CatalogFingerprints>,
    pub snapshot: TextSnapshot,
    pub outcome: Option<Outcome>,
    pub effects: RefreshEffects,
    pub immediate: bool,
    pub requested_at_ms: Option<i64>,
    pub deferred_at_ms: Option<i64>,
    pub removed_tools: Option<Vec<(String, String)>>,
    pub archived: Option<JournalProjection>,
}

impl JournalEntry {
    pub(super) fn update_immediate(&mut self) {
        fn immediate(reply: &Value) -> bool {
            reply
                .get("pending")
                .and_then(|p| p.get("policy"))
                .and_then(Value::as_str)
                == Some(Policy::Immediately.as_str())
        }
        self.immediate = self.outcome == Some(Outcome::Accepted)
            && self
                .request
                .as_ref()
                .and_then(|r| r.urgency_cause.as_deref())
                != Some(NEXT_VIEW_CAUSE)
            && (self.policy == Some(Policy::Immediately)
                || self.effects.reply.as_ref().is_some_and(immediate)
                || self.effects.policy_outcome.as_ref().is_some_and(immediate));
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryEntry {
    pub generation: i64,
    pub projection: JournalProjection,
    pub body_pruned: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryPending {
    pub generation: i64,
    pub count: i64,
    pub requested_at_ms: Option<i64>,
    pub deferred_at_ms: Option<i64>,
    pub policy: Policy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservedRefresh {
    pub entry: JournalEntry,
    pub plan: Value,
}

pub struct Acknowledgement<'a> {
    pub outcome: Outcome,
    pub reply: Option<Value>,
    pub refused_runner_capabilities: Option<Value>,
    /// Acceptance needs the original plan bytes, encoded before the write transaction.
    pub accepted_plan: Option<&'a PreparedPlan>,
    /// Optional state derived during reconciliation or dispatch, such as a new
    /// baseline or evidence that refresh must wait for its session scope.
    pub head_change: Option<(&'a HeadState, &'a HeadState)>,
}

/// Amend the current reservation without allocating a generation. The caller
/// has already checked the protocol reply before making this transition.
pub enum RefreshAmendment {
    SystemNote(String),
    NextViewFallback,
    InternalOnlyFallback,
    Escalation { reply: Value, accepted: bool },
    Flush { reply: Value, complete: bool },
}

fn projection(row: &Row<'_>, start: usize) -> rusqlite::Result<JournalProjection> {
    Ok(JournalProjection {
        plan_identity: row.get(start)?,
        outcome: row.get(start + 1)?,
        policy: row.get(start + 2)?,
        original_send_policy: row.get(start + 3)?,
        immediate: row.get(start + 4)?,
        requested_at_ms: row.get(start + 5)?,
        deferred_at_ms: row.get(start + 6)?,
        snapshot: TextSnapshot::from_sql(row.get(start + 7)?),
    })
}

pub(super) fn read(
    conn: &Connection,
    agent: &str,
    generation: i64,
) -> rusqlite::Result<Option<JournalEntry>> {
    conn.query_row("SELECT generation,plan_identity,plan_key,request_json,policy,original_send_policy,previous_policy,
        fingerprints_json,snapshot_key,outcome,effects_json,immediate,requested_at_ms,deferred_at_ms,removed_tools_json,
        archived,archived_plan_identity,archived_outcome,archived_policy,archived_original_send_policy,
        archived_immediate,archived_requested_at_ms,archived_deferred_at_ms,archived_snapshot_key
        FROM runner_head_journal WHERE agent_id=?1 AND generation=?2",params![agent,generation], |r| Ok(JournalEntry {
        generation:r.get(0)?,plan_identity:r.get(1)?,plan_key:r.get(2)?,request:optional_json(r,3)?,
        policy:r.get(4)?,original_send_policy:r.get(5)?,previous_policy:r.get(6)?,fingerprints:optional_json(r,7)?,
        snapshot:TextSnapshot::from_sql(r.get(8)?),outcome:r.get(9)?,effects:json(r,10)?,immediate:r.get(11)?,
        requested_at_ms:r.get(12)?,deferred_at_ms:r.get(13)?,removed_tools:optional_json(r,14)?,
        archived:if r.get(15)? { Some(projection(r,16)?) } else { None },
    })).optional()
}

pub(super) fn plan_key(
    conn: &Connection,
    agent: &str,
    generation: i64,
) -> rusqlite::Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT plan_key FROM runner_head_journal WHERE agent_id=?1 AND generation=?2",
            params![agent, generation],
            |r| r.get(0),
        )
        .optional()?
        .flatten())
}

/// The newest plan above `applied` that the runner accepted with
/// `notes_until_rebuild`. Asking the runner to apply an accepted plan at once
/// replaces its policy, so the policy it was accepted with can be in
/// `previous_policy`. Moving it to the next view leaves both columns alone.
pub(super) fn newest_announced(
    conn: &Connection,
    agent: &str,
    applied: i64,
) -> rusqlite::Result<Option<i64>> {
    conn.prepare_cached(
        "SELECT generation FROM runner_head_journal
         WHERE agent_id=?1 AND generation>?2 AND outcome='accepted'
           AND 'notes_until_rebuild' IN (policy,previous_policy)
         ORDER BY generation DESC LIMIT 1",
    )?
    .query_row(params![agent, applied], |r| r.get(0))
    .optional()
}

pub(super) fn insert(conn: &Connection, agent: &str, row: &JournalEntry) -> rusqlite::Result<()> {
    let a = row.archived.as_ref();
    conn.execute("INSERT INTO runner_head_journal (agent_id,generation,plan_identity,plan_key,request_json,policy,
        original_send_policy,previous_policy,fingerprints_json,snapshot_key,outcome,effects_json,immediate,
        requested_at_ms,deferred_at_ms,removed_tools_json,archived,archived_plan_identity,archived_outcome,archived_policy,
        archived_original_send_policy,archived_immediate,archived_requested_at_ms,archived_deferred_at_ms,archived_snapshot_key)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25)",
        params![agent,row.generation,row.plan_identity,row.plan_key,row.request.as_ref().map(encode).transpose()?,
            row.policy,row.original_send_policy,row.previous_policy,row.fingerprints.as_ref().map(encode).transpose()?,
            row.snapshot.sql(),row.outcome,encode(&row.effects)?,row.immediate,row.requested_at_ms,row.deferred_at_ms,
            row.removed_tools.as_ref().map(encode).transpose()?,a.is_some(),a.and_then(|a|a.plan_identity.as_deref()),
            a.and_then(|a|a.outcome),a.and_then(|a|a.policy),a.and_then(|a|a.original_send_policy),a.map(|a|a.immediate),
            a.and_then(|a|a.requested_at_ms),a.and_then(|a|a.deferred_at_ms),a.and_then(|a|a.snapshot.sql())])?;
    Ok(())
}

pub(super) fn replace_zero(
    conn: &Connection,
    agent: &str,
    plan: &PreparedPlan,
) -> rusqlite::Result<()> {
    if plan_key(conn, agent, 0)?
        .as_deref()
        .is_some_and(|key| key != plan.key())
    {
        super::tool_definitions::clear(conn, agent, 0)?;
    }
    plan.insert(conn)?;
    conn.execute("INSERT INTO runner_head_journal (agent_id,generation,plan_identity,plan_key,outcome,effects_json,immediate)
        VALUES (?1,0,?2,?3,'accepted','{}',0) ON CONFLICT(agent_id,generation) DO UPDATE SET
        plan_identity=excluded.plan_identity,plan_key=excluded.plan_key",params![agent,plan.identity(),plan.key()])?;
    super::routes::stage(conn, agent, 0, plan)?;
    super::routes::mark(conn, agent, 0)?;
    if let Some(absences) = &plan.absences {
        conn.execute(
            "DELETE FROM runner_head_provider_absence WHERE agent_id=?1",
            [agent],
        )?;
        for (provider, absence) in absences {
            super::state::write_provider(conn, agent, provider, absence)?;
        }
    }
    Ok(())
}

fn archive(conn: &Connection, agent: &str, generation: i64) -> rusqlite::Result<()> {
    conn.execute("UPDATE runner_head_journal SET archived=1,archived_plan_identity=plan_identity,archived_outcome=outcome,
        archived_policy=policy,archived_original_send_policy=original_send_policy,archived_immediate=immediate,
        archived_requested_at_ms=requested_at_ms,archived_deferred_at_ms=deferred_at_ms,archived_snapshot_key=snapshot_key
        WHERE agent_id=?1 AND generation=?2 AND archived=0 AND generation>0", params![agent,generation])?;
    Ok(())
}

pub(super) fn observed_text(
    conn: &Connection,
    agent: &str,
    applied: i64,
    reserved: Option<&Reservation>,
) -> rusqlite::Result<Option<TextSnapshot>> {
    if let Some(reserved) = reserved.filter(|r| {
        r.generation <= applied && matches!(r.outcome, Outcome::Accepted | Outcome::Unknown)
    }) {
        let live = conn
            .query_row(
                "SELECT snapshot_key FROM runner_head_journal WHERE agent_id=?1 AND generation=?2
            AND snapshot_key IS NOT NULL",
                params![agent, reserved.generation],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(key) = live {
            return Ok(Some(TextSnapshot::from_sql(Some(key))));
        }
    }
    let archived = conn.query_row("SELECT archived_snapshot_key FROM runner_head_journal WHERE agent_id=?1 AND generation<=?2
        AND archived=1 AND archived_outcome IN ('accepted','unknown') AND archived_snapshot_key IS NOT NULL
        ORDER BY generation DESC LIMIT 1",params![agent,applied],|r|r.get(0)).optional()?;
    Ok(archived.map(|key| TextSnapshot::from_sql(Some(key))))
}

impl AlfonsoCoreStore {
    pub fn typed_runner_head_latest_accepted(
        &self,
        agent: &str,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT MAX(generation) FROM runner_head_journal WHERE agent_id=?1 AND outcome='accepted'",
            [agent], |r| r.get(0),
        )).map_err(error)
    }

    pub fn typed_runner_head_journal(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<JournalEntry>, CoreStoreError> {
        self.with_read(|conn| read(conn, agent, generation))
            .map_err(error)
    }

    pub fn typed_runner_head_refused_provider(
        &self,
        agent: &str,
        code: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT json_extract(j.effects_json, '$.reply.detail.provider')
                 FROM runner_head_state s JOIN runner_head_journal j
                   ON j.agent_id=s.agent_id AND j.generation=s.reserved_generation
                 WHERE s.agent_id=?1 AND s.reserved_outcome='refused'
                   AND json_extract(j.effects_json, '$.reply.code')=?2
                   AND json_type(j.effects_json, '$.reply.detail.provider')='text'",
            )?
            .query_row(params![agent, code], |r| r.get(0))
            .optional()
        })
        .map_err(error)
    }

    /// Tests the active reservation, not refusals superseded by a later attempt.
    pub fn typed_runner_head_has_refused_fetch(
        &self,
        agent: &str,
        provider: &str,
        provider_code: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT EXISTS (
                    SELECT 1 FROM runner_head_state s JOIN runner_head_journal j
                      ON j.agent_id=s.agent_id AND j.generation=s.reserved_generation
                    WHERE s.agent_id=?1 AND s.reserved_outcome='refused'
                      AND json_extract(j.effects_json, '$.reply.code')='fetch_unavailable'
                      AND json_extract(j.effects_json, '$.reply.detail.provider')=?2
                      AND json_extract(j.effects_json, '$.reply.detail.provider_code')=?3
                )",
            )?
            .query_row(params![agent, provider, provider_code], |r| r.get(0))
        })
        .map_err(error)
    }

    pub fn typed_runner_head_history(
        &self,
        agent: &str,
        before: Option<i64>,
        limit: u32,
    ) -> Result<Vec<HistoryEntry>, CoreStoreError> {
        let bound = before.map_or(i64::MAX, |generation| generation.saturating_sub(1));
        self.with_read(|conn| conn.prepare("SELECT generation,archived_plan_identity,archived_outcome,archived_policy,
            archived_original_send_policy,archived_immediate,archived_requested_at_ms,archived_deferred_at_ms,archived_snapshot_key,
            NOT EXISTS(SELECT 1 FROM runner_head_plan WHERE content_key=j.plan_key)
            FROM runner_head_journal j WHERE agent_id=?1 AND archived=1 AND generation<=?2
            ORDER BY generation DESC LIMIT ?3")?.query_map(params![agent,bound,limit],|r|Ok(HistoryEntry {
            generation:r.get(0)?,projection:projection(r,1)?,body_pruned:r.get(9)?,
        }))?.collect()).map_err(error)
    }

    pub fn typed_runner_head_history_pending(
        &self,
        agent: &str,
    ) -> Result<Option<HistoryPending>, CoreStoreError> {
        self.with_read(|conn| {
            let sql = crate::startup_indexes::RUNNER_HEAD_JOURNAL_PENDING
                .sql(conn, HISTORY_PENDING_SQL)?;
            conn.query_row(&sql, [agent], pending_projection).optional()
        })
        .map_err(error)
    }

    /// The waiting period can exclude changes superseded by a return to the applied plan.
    pub fn typed_runner_head_history_pending_after(
        &self,
        agent: &str,
        floor: i64,
    ) -> Result<Option<HistoryPending>, CoreStoreError> {
        self.with_read(|conn| history_pending_after(conn, agent, floor, true))
            .map_err(error)
    }
}

const HISTORY_PENDING_SQL: &str = "SELECT MAX(j.generation),COUNT(*),MIN(j.archived_requested_at_ms),
    MIN(j.archived_deferred_at_ms),MAX(j.archived_immediate)
    FROM runner_head_journal j INDEXED BY runner_head_journal_pending JOIN runner_head_state s USING(agent_id)
    WHERE j.agent_id=?1 AND j.archived=1 AND j.generation>COALESCE(s.baseline_applied,s.applied_ref,0)
      AND j.archived_outcome IN ('accepted','unknown') HAVING COUNT(*)>0";

const HISTORY_PENDING_AFTER_SQL: &str =
    "SELECT MAX(generation),COUNT(*),MIN(archived_requested_at_ms),
    MIN(archived_deferred_at_ms),MAX(archived_immediate)
    FROM runner_head_journal INDEXED BY runner_head_journal_pending
    WHERE agent_id=?1 AND archived=1 AND generation>?2
      AND archived_outcome IN ('accepted','unknown') HAVING COUNT(*)>0";

// The index does not cover request_json, so filtering options reads table rows.
// The index still bounds those reads to pending rows past this generation for one agent.
const HISTORY_PENDING_AFTER_WITHOUT_OPTIONS_SQL: &str =
    "SELECT MAX(pending.generation),COUNT(*),MIN(pending.archived_requested_at_ms),
    MIN(pending.archived_deferred_at_ms),MAX(pending.archived_immediate)
    FROM runner_head_journal pending INDEXED BY runner_head_journal_pending
    WHERE pending.agent_id=?1 AND pending.archived=1 AND pending.generation>?2
      AND pending.archived_outcome IN ('accepted','unknown')
      AND COALESCE(json_extract(pending.request_json, '$.option_only'), 0)=0 HAVING COUNT(*)>0";

pub(super) fn history_pending_after(
    conn: &Connection,
    agent: &str,
    floor: i64,
    include_options: bool,
) -> rusqlite::Result<Option<HistoryPending>> {
    let query = if include_options {
        HISTORY_PENDING_AFTER_SQL
    } else {
        HISTORY_PENDING_AFTER_WITHOUT_OPTIONS_SQL
    };
    let sql = crate::startup_indexes::RUNNER_HEAD_JOURNAL_PENDING.sql(conn, query)?;
    conn.query_row(&sql, params![agent, floor], pending_projection)
        .optional()
}

pub(super) fn inherited_apply_now(
    conn: &Connection,
    agent: &str,
    floor: i64,
    generation: i64,
) -> rusqlite::Result<bool> {
    // Inherited requests repeat the urgency of an earlier waiting request.
    // A newer automatic or cause-less immediate request supersedes an older Apply now.
    let query = "SELECT json_extract(request_json, '$.urgency_cause') IS 'explicit_override'
        FROM runner_head_journal INDEXED BY runner_head_journal_pending
        WHERE agent_id=?1 AND generation>?2 AND generation<?3
          AND archived=1 AND archived_outcome IN ('accepted','unknown') AND archived_immediate=1
          AND json_extract(request_json, '$.urgency_cause') IS NOT 'inherited_immediate'
        ORDER BY generation DESC LIMIT 1";
    let sql = crate::startup_indexes::RUNNER_HEAD_JOURNAL_PENDING.sql(conn, query)?;
    Ok(conn
        .prepare_cached(&sql)?
        .query_row(params![agent, floor, generation], |r| r.get(0))
        .optional()?
        .unwrap_or(false))
}

fn pending_projection(r: &rusqlite::Row<'_>) -> rusqlite::Result<HistoryPending> {
    Ok(HistoryPending {
        generation: r.get(0)?,
        count: r.get(1)?,
        requested_at_ms: r.get(2)?,
        deferred_at_ms: r.get(3)?,
        policy: if r.get(4)? {
            Policy::Immediately
        } else {
            Policy::OnPrefixRebuild
        },
    })
}

impl AlfonsoCoreStore {
    /// Reads and expands only the current unknown reservation, and only while the agent is
    /// still bound to the same runner session (runner module, harness and native session) the
    /// caller read.
    pub fn typed_runner_head_reserved_refresh(
        &self,
        binding: &RunnerHeadBinding,
        generation: i64,
    ) -> Result<Option<ReservedRefresh>, CoreStoreError> {
        self.with_read(|conn| {
            let agent = &binding.agent_id;
            if !active(conn, binding, generation, Outcome::Unknown)? {
                return Ok(None);
            }
            let Some(entry) = read(conn, agent, generation)?
                .filter(|r| r.outcome == Some(Outcome::Unknown) && r.request.is_some())
            else {
                return Ok(None);
            };
            let key = entry
                .plan_key
                .as_deref()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            let plan = self
                .expand_runner_head_plan_conn(conn, key)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            Ok(Some(ReservedRefresh { entry, plan }))
        })
        .map_err(error)
    }

    pub fn reserve_typed_runner_head_refresh(
        &self,
        binding: &RunnerHeadBinding,
        expected: &TypedHead,
        next: &HeadState,
        plan: &PreparedPlan,
        row: JournalEntry,
        text: Option<&PreparedText>,
        now_ms: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.reserve_rechecked_runner_head_refresh(
            binding, expected, next, plan, row, text, now_ms, None,
        )
    }

    pub fn reserve_rechecked_runner_head_refresh(
        &self,
        binding: &RunnerHeadBinding,
        expected: &TypedHead,
        next: &HeadState,
        plan: &PreparedPlan,
        mut row: JournalEntry,
        text: Option<&PreparedText>,
        now_ms: i64,
        guard: Option<&crate::catalog_plan::Guard>,
    ) -> Result<Option<i64>, CoreStoreError> {
        if row.request.is_none() || row.policy.is_none() || row.archived.is_some() {
            return Err(error("reservation needs an unarchived request and policy"));
        }
        self.with_conn(|conn| {
            let tx=transaction(conn)?;
            let agent=&binding.agent_id;
            let projection = self.read_catalog_projection();
            if let Some(guard) = guard {
                if !self.check_catalog_plan(&tx, agent, guard, *projection)? { return Ok(None); }
            }
            if !BoundHead::read(&tx,agent)?.is_some_and(|b|b.matches_plan(binding)&&!b.terminal&&b.generation==expected.generation)
                || state::read(&tx,agent)?.as_ref()!=Some(&expected.state) { return Ok(None); }
            let observed=next.details.observed_generation.unwrap_or_default()
                .max(next.details.baseline.as_ref().and_then(|b|b.accepted_generation).unwrap_or_default());
            let generation=expected.generation.max(observed).checked_add(1).ok_or(rusqlite::Error::InvalidQuery)?;
            let mut candidates=Candidates::default();
            if let Some(previous)=expected.state.reservation.as_ref() {
                archive(&tx,agent,previous.generation)?;
                candidates.plan(plan_key(&tx,agent,previous.generation)?);
            }
            plan.insert(&tx)?;
            row.snapshot.ensure(&tx,text)?;
            row.generation=generation;
            row.plan_key=Some(plan.key().to_owned());
            row.plan_identity=Some(plan.identity().to_owned());
            row.outcome=Some(Outcome::Unknown);
            row.immediate=false;
            insert(&tx,agent,&row)?;
            super::routes::stage(&tx, agent, generation, plan)?;
            crate::catalog_plan::reserve(&tx, agent, generation, guard)?;
            if let Some(tools) = &plan.tool_definitions {
                super::tool_definitions::write(&tx, agent, generation, tools)?;
            }
            let mut next=next.clone();
            let observe=next.details.baseline!=expected.state.details.baseline;
            next.reservation=Some(Reservation {generation,outcome:Outcome::Unknown});
            state::update(&tx,agent,&expected.state,next,observe,None,&mut candidates)?;
            tx.execute("UPDATE runner_head_binding SET refresh_generation=?2,updated_at_ms=?3 WHERE agent_id=?1",params![agent,generation,now_ms])?;
            candidates.collect(&tx)?;
            tx.commit()?;
            Ok(Some(generation))
        }).map_err(error)
    }

    pub fn catalog_refresh_current(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            let projection = self.read_catalog_projection();
            let guard = crate::catalog_plan::reserved(c, agent, generation)?;
            match guard {
                Some(guard) => self.check_catalog_plan(c, agent, &guard, *projection),
                None => Ok(true),
            }
        })
        .map_err(error)
    }

    pub fn acknowledge_typed_runner_head_refresh(
        &self,
        binding: &RunnerHeadBinding,
        generation: i64,
        ack: Acknowledgement<'_>,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.acknowledge_typed_runner_head_refresh_above(binding, generation, ack, None, now_ms)
    }

    /// Acknowledge a refresh and, when the runner refused it because it had
    /// already accepted `runner_accepted`, raise the local refresh counter to
    /// that generation in the same transaction, so the next reservation goes
    /// out above it.
    pub fn acknowledge_typed_runner_head_refresh_above(
        &self,
        binding: &RunnerHeadBinding,
        generation: i64,
        mut ack: Acknowledgement<'_>,
        runner_accepted: Option<i64>,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let tx=transaction(conn)?;
            let agent=&binding.agent_id;
            let projection = self.read_catalog_projection();
            if !active(&tx,binding,generation,Outcome::Unknown)? { return Ok(false); }
            let Some(mut row)=read(&tx,agent,generation)?.filter(|r|r.outcome==Some(Outcome::Unknown)) else {return Ok(false);};
            let previous=state::read(&tx,agent)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            let guard = crate::catalog_plan::reserved(&tx, agent, generation)?;
            let stale_catalog = if ack.outcome == Outcome::Accepted {
                match &guard {
                    Some(guard) => !self.check_catalog_plan(&tx, agent, guard, *projection)?,
                    None => false,
                }
            } else { false };
            if stale_catalog {
                ack.outcome = Outcome::Superseded;
                ack.head_change = None;
            }
            let mut next=if let Some((expected,next))=ack.head_change {
                if expected!=&previous { return Ok(false); }
                next.clone()
            } else { previous.clone() };
            if ack.outcome==Outcome::Accepted {
                let plan=ack.accepted_plan.filter(|p|row.plan_key.as_deref()==Some(p.key()) && row.plan_identity.as_deref()==Some(p.identity()))
                    .ok_or(rusqlite::Error::InvalidQuery)?;
                tx.execute("UPDATE runner_head_binding SET plan_json=?2,plan_identity=?3,updated_at_ms=?4 WHERE agent_id=?1",
                    params![agent,plan.full_json(),plan.identity(),now_ms])?;
                super::routes::mark(&tx, agent, generation)?;
                if let Some(guard) = &guard {
                    crate::catalog_plan::apply(&tx, agent, generation, next.observed_applied_generation(), guard, now_ms)?;
                }
            } else {
                tx.execute("UPDATE runner_head_binding SET updated_at_ms=?2 WHERE agent_id=?1",params![agent,now_ms])?;
                if ack.outcome != Outcome::Unknown {
                    super::tool_definitions::clear(&tx, agent, generation)?;
                }
            }
            row.outcome=Some(ack.outcome);
            row.effects.reply=ack.reply;
            row.effects.refused_runner_capabilities=ack.refused_runner_capabilities;
            row.update_immediate();
            tx.execute("UPDATE runner_head_journal SET outcome=?3,effects_json=?4,immediate=?5
                WHERE agent_id=?1 AND generation=?2 AND outcome='unknown'",params![agent,generation,row.outcome,encode(&row.effects)?,row.immediate])?;
            let observe=ack.outcome==Outcome::Accepted || next.details.baseline!=previous.details.baseline;
            next.reservation=Some(Reservation{generation,outcome:ack.outcome});
            let mut candidates=Candidates::default();
            candidates.plan(row.plan_key);
            state::update(&tx,agent,&previous,next,observe,None,&mut candidates)?;
            if ack.outcome != Outcome::Unknown {
                crate::catalog_plan::reserve(&tx, agent, generation, None)?;
            }
            if let Some(accepted) = runner_accepted.filter(|_| ack.outcome == Outcome::Refused) {
                tx.execute("UPDATE runner_head_binding SET refresh_generation=MAX(refresh_generation,?2) WHERE agent_id=?1",
                    params![agent,accepted])?;
            }
            candidates.collect(&tx)?;
            tx.commit()?;
            Ok(!stale_catalog)
        }).map_err(error)
    }

    pub fn amend_typed_runner_head_refresh(
        &self,
        binding: &RunnerHeadBinding,
        expected: &JournalEntry,
        amendment: RefreshAmendment,
    ) -> Result<bool, CoreStoreError> {
        let Some(outcome) = expected.outcome else {
            return Ok(false);
        };
        let mut next = expected.clone();
        match amendment {
            RefreshAmendment::SystemNote(note)
                if outcome == Outcome::Unknown
                    && next.policy == Some(Policy::NotesUntilRebuild) =>
            {
                let Some(request) = next
                    .request
                    .as_mut()
                    .filter(|request| request.system_note.is_none())
                else {
                    return Ok(false);
                };
                request.system_note = Some(note);
            }
            RefreshAmendment::NextViewFallback
                if outcome == Outcome::Unknown && next.policy == Some(Policy::OnNextView) =>
            {
                next.previous_policy = next.policy;
                next.policy = Some(Policy::Immediately);
            }
            RefreshAmendment::InternalOnlyFallback
                if outcome == Outcome::Unknown && next.policy == Some(Policy::Immediately) =>
            {
                let Some(request) = next.request.as_mut().filter(|request| {
                    request.urgency_cause.as_deref() == Some(INTERNAL_ONLY_CAUSE)
                }) else {
                    return Ok(false);
                };
                let Some(fallback) = request
                    .internal_only_fallback
                    .take()
                    .filter(|p| p.is_free_point())
                else {
                    return Ok(false);
                };
                request.urgency_cause = None;
                next.policy = Some(fallback);
                next.update_immediate();
            }
            RefreshAmendment::Escalation { reply, accepted } if outcome == Outcome::Accepted => {
                next.effects.policy_outcome = Some(reply);
                if accepted && next.policy != Some(Policy::Immediately) {
                    next.previous_policy = next.policy;
                    next.policy = Some(Policy::Immediately);
                }
                next.update_immediate();
            }
            RefreshAmendment::Flush { reply, complete }
                if outcome == Outcome::Accepted && next.effects.flush_complete != Some(true) =>
            {
                next.effects.flush_outcome = Some(reply);
                next.effects.flush_complete = Some(complete);
            }
            _ => return Ok(false),
        }
        if &next == expected {
            return Ok(false);
        }
        let request = next
            .request
            .as_ref()
            .map(encode)
            .transpose()
            .map_err(error)?;
        let effects = encode(&next.effects).map_err(error)?;
        self.with_conn(|conn| {
            let tx=transaction(conn)?;
            let agent=&binding.agent_id;
            if !active(&tx,binding,expected.generation,outcome)?
                || read(&tx,agent,expected.generation)?.as_ref()!=Some(expected) { return Ok(false); }
            tx.execute("UPDATE runner_head_journal SET request_json=?3,policy=?4,previous_policy=?5,effects_json=?6,immediate=?7
                WHERE agent_id=?1 AND generation=?2", params![agent,expected.generation,request,next.policy,next.previous_policy,effects,next.immediate])?;
            tx.commit()?;
            Ok(true)
        }).map_err(error)
    }
}

fn active(
    conn: &Connection,
    binding: &RunnerHeadBinding,
    generation: i64,
    outcome: Outcome,
) -> rusqlite::Result<bool> {
    let agent = &binding.agent_id;
    if !BoundHead::read(conn, agent)?.is_some_and(|head| {
        head.same_incarnation(binding) && !head.terminal && head.generation == generation
    }) {
        return Ok(false);
    }
    conn.query_row("SELECT EXISTS(SELECT 1 FROM runner_head_state WHERE agent_id=?1 AND reserved_generation=?2 AND reserved_outcome=?3)",params![agent,generation,outcome],|r|r.get(0))
}

//! Read the same unapplied generations for refresh decisions and app views.

use std::collections::BTreeSet;

use rusqlite::{params, Connection};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{
    changed_tool_definitions, content, error, internal_only, journal, sender_templates, state,
    system_text_changes, tool_definitions, CatalogFingerprints, HeadState, HistoryPending,
    JournalEntry, NextViewState, Outcome, PlanToolChanges, Policy, TextSnapshot,
};
use crate::{runner_head::RunnerHeadBinding, AlfonsoCoreStore, CoreStoreError};

pub const SENDERS_ONLY_CAUSE: &str = "senders_only";

/// Identifies the session being observed, even if its plan has since changed.
pub struct BaselineObservationBinding {
    pub agent_id: String,
    runner_module: String,
    harness: String,
    native_session: String,
    project_root: String,
    adopted_at_ms: Option<i64>,
}

impl From<&RunnerHeadBinding> for BaselineObservationBinding {
    fn from(binding: &RunnerHeadBinding) -> Self {
        Self {
            agent_id: binding.agent_id.clone(),
            runner_module: binding.runner_module.clone(),
            harness: binding.harness.clone(),
            native_session: binding.native_session.clone(),
            project_root: binding.project_root.clone(),
            adopted_at_ms: binding.adopted_at_ms,
        }
    }
}

impl BaselineObservationBinding {
    pub fn matches(&self, binding: &RunnerHeadBinding) -> bool {
        self.agent_id == binding.agent_id
            && self.runner_module == binding.runner_module
            && self.harness == binding.harness
            && self.native_session == binding.native_session
            && self.project_root == binding.project_root
            && self.adopted_at_ms == binding.adopted_at_ms
    }
}

impl AlfonsoCoreStore {
    /// Check whether a run start could have applied a newer refresh without loading plan or state JSON.
    pub fn runner_head_needs_baseline_observation(
        &self,
        binding: &BaselineObservationBinding,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT EXISTS (
                    SELECT 1 FROM runner_head_binding b JOIN runner_head_state s USING (agent_id)
                    WHERE b.agent_id=?1 AND b.runner_module=?2 AND b.harness=?3
                        AND b.native_session=?4 AND b.project_root=?5 AND b.adopted_at_ms IS ?6
                        AND NOT EXISTS (SELECT 1 FROM agent a
                            WHERE a.agent_id=b.agent_id AND a.terminal_reason IS NOT NULL)
                        AND ((s.reserved_outcome='unknown'
                            AND s.reserved_generation > COALESCE(s.baseline_applied,s.applied_ref,0))
                            OR EXISTS (SELECT 1 FROM runner_head_journal j
                                WHERE j.agent_id=b.agent_id AND j.outcome='accepted'
                                    AND j.generation > COALESCE(s.baseline_applied,s.applied_ref,0)))
                )",
            )?
            .query_row(
                params![binding.agent_id, binding.runner_module, binding.harness,
                    binding.native_session, binding.project_root, binding.adopted_at_ms],
                |row| row.get(0),
            )
        })
        .map_err(error)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ApplyTiming {
    applies: &'static str,
    apply_mode: &'static str,
}

#[derive(Clone, Debug, Serialize)]
pub struct FleetPlan {
    pending: usize,
    pending_generation: i64,
    since_ms: Option<i64>,
    // Keep the field for clients even though model changes don't produce a pending summary.
    model_change: bool,
    internal_only: bool,
    #[serde(flatten)]
    timing: ApplyTiming,
}

/// Skip loading head and journal JSON for heads without any possibly unapplied entry.
pub(crate) fn fleet_plan_candidates(conn: &Connection) -> rusqlite::Result<BTreeSet<String>> {
    let indexed = "SELECT s.agent_id FROM runner_head_state s
        JOIN runner_head_binding b USING (agent_id)
        WHERE b.adopted_at_ms IS NOT NULL AND (
            (s.reserved_generation > COALESCE(s.baseline_applied,s.applied_ref,0) AND s.reserved_outcome IN ('accepted','unknown'))
            OR EXISTS (SELECT 1 FROM runner_head_journal j INDEXED BY runner_head_journal_pending WHERE j.agent_id=s.agent_id
                AND j.archived=1 AND j.archived_outcome IN ('accepted','unknown')
                AND j.generation > COALESCE(s.baseline_applied,s.applied_ref,0)))";
    let sql = crate::startup_indexes::RUNNER_HEAD_JOURNAL_PENDING.sql(conn, indexed)?;
    let mut query = conn.prepare_cached(&sql)?;
    let rows = query.query_map([], |row| row.get(0))?;
    rows.collect()
}

pub(crate) fn fleet_plan_in(conn: &Connection, agent: &str) -> rusqlite::Result<Option<FleetPlan>> {
    let Some(head) = state::read(conn, agent)? else {
        return Ok(None);
    };
    let row = head
        .reservation
        .as_ref()
        .map(|r| journal::read(conn, agent, r.generation))
        .transpose()?
        .flatten();
    let same_text = || {
        let row = row
            .as_ref()
            .expect("only a reserved generation is compared");
        let applied = content::text_in(conn, &head.applied_system_text)?.unwrap_or(Value::Null);
        let pending = content::text_in(conn, &row.snapshot)?.unwrap_or(Value::Null);
        Ok(same_system_text(&applied, &pending))
    };
    let waiting = waiting_in(conn, agent, &head, row.as_ref(), false, same_text)?;
    let Some(generation) = waiting.newest() else {
        return Ok(None);
    };
    let archived;
    let newest = match row.as_ref().filter(|row| row.generation == generation) {
        Some(row) => Some(row),
        None => {
            archived = journal::read(conn, agent, generation)?;
            archived.as_ref()
        }
    };
    let applied_key = head
        .applied_ref
        .map(|g| journal::plan_key(conn, agent, g))
        .transpose()?
        .flatten();
    let pending_key = newest.and_then(|row| row.plan_key.as_deref());
    let plan_body = |key: Option<&str>| {
        key.map(|key| content::comparison_body_in(conn, key))
            .transpose()
            .map(Option::flatten)
    };
    let applied = plan_body(applied_key.as_deref())?;
    let pending = plan_body(pending_key)?;
    let (initial, fallback) = conn.query_row(
        "SELECT model_json, CASE WHEN ?2 THEN plan_json END FROM runner_head_binding WHERE agent_id=?1",
        rusqlite::params![agent, applied.is_none() || pending.is_none()],
        |r| Ok((super::json::<Value>(r, 0)?, super::optional_json::<Value>(r, 1)?)),
    )?;
    let comparison_fallback = fallback
        .as_ref()
        .map(content::PreparedPlan::comparison_body)
        .transpose()
        .map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))?;
    let applied = applied.as_ref().or(comparison_fallback.as_ref()).unwrap();
    let pending = pending.as_ref().or(comparison_fallback.as_ref()).unwrap();
    if changes_model(plan_model(applied, &initial), plan_model(pending, &initial)) {
        return Ok(None);
    }
    let pending_text = newest
        .and_then(|row| {
            if waiting
                .row
                .is_some_and(|active| active.generation == generation)
            {
                Some(&row.snapshot)
            } else {
                row.archived.as_ref().map(|archived| &archived.snapshot)
            }
        })
        .unwrap_or(&TextSnapshot::Absent);
    // The operator view needs rendered diffs. The fleet view only compares
    // template keys, tool names, definition hashes and per-provider text hashes.
    let internal = internal_only(
        sender_templates(applied) != sender_templates(pending),
        || PlanToolChanges::new(applied, pending).names_changed(),
        || {
            let Some(before) =
                tool_definitions::read_hashes(conn, agent, head.observed_applied_generation())?
            else {
                return Ok(false);
            };
            let after = tool_definitions::read_hashes(conn, agent, generation)?;
            Ok(after
                .is_some_and(|after| changed_tool_definitions(&before, &after).next().is_some()))
        },
        || {
            if &head.applied_system_text == pending_text
                || !matches!(pending_text, TextSnapshot::Item(_))
            {
                return Ok(false);
            }
            let before = content::text_hashes_in(conn, &head.applied_system_text)?;
            let after = content::text_hashes_in(conn, pending_text)?;
            let changed = system_text_changes(&before, &after).next().is_some();
            Ok::<_, rusqlite::Error>(changed)
        },
    )?;
    Ok(Some(FleetPlan {
        pending: waiting.count(),
        pending_generation: generation,
        since_ms: waiting.requested_since(),
        model_change: false,
        internal_only: internal,
        timing: waiting.timing(&head, generation, newest, || {
            journal::inherited_apply_now(conn, agent, waiting.floor, generation)
        })?,
    }))
}

pub fn plan_model<'a>(plan: &'a Value, initial: &'a Value) -> &'a Value {
    // Older plans pass their model at host start, not in the plan itself.
    plan.get("model").unwrap_or(initial)
}

/// [`plan_model`] of stored text. A stored plan is about 75 KB, almost all of it
/// senders and tools, so this decodes only the model and skips over the rest.
pub(crate) fn stored_plan_model(plan: &str, initial: &str) -> Value {
    #[derive(Deserialize)]
    struct Model {
        #[serde(default, deserialize_with = "present")]
        model: Option<Value>,
    }
    // A model stored as null is not a missing one.
    fn present<'de, D: Deserializer<'de>>(value: D) -> Result<Option<Value>, D::Error> {
        Value::deserialize(value).map(Some)
    }
    serde_json::from_str::<Model>(plan).map_or(Value::Null, |plan| {
        plan.model
            .unwrap_or_else(|| serde_json::from_str(initial).unwrap_or_default())
    })
}

pub fn changes_model(old: &Value, new: &Value) -> bool {
    ["provider", "model"]
        .iter()
        .all(|field| old[*field].is_string() && new[*field].is_string())
        && (["provider", "model", "variant"]
            .iter()
            .any(|field| old[*field] != new[*field])
            || old["service_tier"].as_str().unwrap_or("standard")
                != new["service_tier"].as_str().unwrap_or("standard"))
}

pub struct Waiting<'a> {
    pub row: Option<&'a JournalEntry>,
    pub history: Option<HistoryPending>,
    pub returned: Option<i64>,
    pub catalog: Option<(i64, Option<i64>)>,
    floor: i64,
}

impl Waiting<'_> {
    pub fn count(&self) -> usize {
        usize::from(self.row.is_some()) + self.history.as_ref().map_or(0, |h| h.count as usize)
    }

    pub fn newest(&self) -> Option<i64> {
        self.row
            .map(|r| r.generation)
            .into_iter()
            .chain(self.history.as_ref().map(|h| h.generation))
            .max()
    }

    pub fn requested_since(&self) -> Option<i64> {
        self.row
            .and_then(|r| r.requested_at_ms)
            .into_iter()
            .chain(self.history.as_ref().and_then(|h| h.requested_at_ms))
            .min()
    }

    pub fn since(&self) -> Option<i64> {
        self.requested_since()
            .into_iter()
            .chain(self.row.and_then(|r| r.deferred_at_ms))
            .chain(self.history.as_ref().and_then(|h| h.deferred_at_ms))
            .min()
    }

    pub fn immediate(&self) -> bool {
        self.row.is_some_and(|r| r.immediate)
            || self
                .history
                .as_ref()
                .is_some_and(|h| h.policy == Policy::Immediately)
    }

    pub fn is_empty(&self) -> bool {
        self.row.is_none() && self.history.is_none()
    }

    fn timing<E>(
        &self,
        head: &HeadState,
        generation: i64,
        newest: Option<&JournalEntry>,
        inherited_apply_now: impl FnOnce() -> Result<bool, E>,
    ) -> Result<ApplyTiming, E> {
        let scheduled = head.details.next_view_policy.filter(|change| {
            change.generation == generation && change.state == NextViewState::Accepted
        });
        let policy = scheduled
            .map(|change| change.policy.as_str())
            .or_else(|| newest.and_then(|row| pending_policy(head, row)))
            .or_else(|| self.history.as_ref().map(|h| h.policy.as_str()));
        let (applies, apply_mode) = match policy {
            Some("immediately") => {
                let cause = newest.and_then(|row| row.request.as_ref()?.urgency_cause.as_deref());
                let apply_now = scheduled.is_none()
                    && (cause == Some("explicit_override")
                        || cause == Some("inherited_immediate") && inherited_apply_now()?);
                ("next_run", if apply_now { "now" } else { "next_run" })
            }
            Some("on_next_view") => ("rebuild", "next_view"),
            _ => ("rebuild", "free_points"),
        };
        Ok(ApplyTiming {
            applies,
            apply_mode,
        })
    }
}

pub fn pending_policy<'a>(head: &'a HeadState, row: &'a JournalEntry) -> Option<&'a str> {
    head.details
        .baseline
        .as_ref()
        .and_then(|b| b.pending.as_ref())
        .filter(|pending| {
            pending.generation == row.generation
                && (row.previous_policy.is_none() || pending.policy.known().is_none())
        })
        .map(|pending| pending.policy.as_str())
        .or_else(|| {
            row.policy
                .or_else(|| row.archived.as_ref()?.policy)
                .map(Policy::as_str)
        })
}

impl AlfonsoCoreStore {
    pub fn runner_head_waiting_sent_plan_notes(
        &self,
        agent: &str,
        waiting: &Waiting<'_>,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM runner_head_journal
                    WHERE agent_id=?1 AND generation>?2
                    AND outcome IN ('accepted','unknown')
                    AND json_extract(request_json, '$.system_note') IS NOT NULL)",
                params![agent, waiting.floor],
                |row| row.get(0),
            )
        })
        .map_err(error)
    }

    pub fn runner_head_pending_timing(
        &self,
        agent: &str,
        head: &HeadState,
        waiting: &Waiting<'_>,
        generation: i64,
        row: Option<&JournalEntry>,
    ) -> Result<ApplyTiming, CoreStoreError> {
        waiting.timing(head, generation, row, || {
            self.with_read(|conn| {
                journal::inherited_apply_now(conn, agent, waiting.floor, generation)
            })
        })
    }

    pub fn runner_head_waiting<'a>(
        &self,
        agent: &str,
        head: &HeadState,
        row: Option<&'a JournalEntry>,
        applied_text: &Value,
        current_text: &Value,
        include_options: bool,
    ) -> Result<Waiting<'a>, CoreStoreError> {
        self.with_read(|conn| {
            waiting_in(conn, agent, head, row, include_options, || {
                Ok(same_system_text(applied_text, current_text))
            })
        })
        .map_err(error)
    }

    pub fn runner_head_matches_applied(
        &self,
        agent: &str,
        head: &HeadState,
        key: &str,
        identity: &str,
    ) -> Result<Option<bool>, CoreStoreError> {
        self.with_read(|conn| matches_applied_in(conn, agent, head, key, identity))
            .map_err(error)
    }
}

fn waiting_in<'a>(
    conn: &Connection,
    agent: &str,
    head: &HeadState,
    row: Option<&'a JournalEntry>,
    include_options: bool,
    same_text: impl FnOnce() -> rusqlite::Result<bool>,
) -> rusqlite::Result<Waiting<'a>> {
    let applied = head.observed_applied_generation();
    let mut returned = head.details.returned_to_applied_generation;
    let mut catalogs_only = false;
    if let Some(row) = row {
        let same_plan = match (&row.plan_key, &row.plan_identity) {
            (Some(key), Some(identity)) => {
                matches_applied_in(conn, agent, head, key, identity)? == Some(true)
            }
            _ => false,
        };
        if same_plan && row.snapshot != TextSnapshot::Unavailable && same_text()? {
            catalogs_only = head
                .details
                .applied_provider_fingerprints
                .as_ref()
                .zip(row.fingerprints.as_ref())
                .is_some_and(|(old, new)| catalog_fingerprints_changed(old, new));
            if !catalogs_only
                && row.outcome == Some(Outcome::Accepted)
                && row.generation > applied
                && row
                    .request
                    .as_ref()
                    .and_then(|r| r.urgency_cause.as_deref())
                    != Some("explicit_override")
            {
                returned = Some(row.generation);
            }
        }
    }
    let valid_catalog = |floor| {
        head.details
            .catalog_change_generation
            .filter(|g| *g > floor)
            .map(|g| (g, head.details.catalog_change_since_ms))
    };
    let floor = applied.max(returned.unwrap_or(0));
    let floor = valid_catalog(floor)
        .filter(|_| catalogs_only)
        .map_or(floor, |(g, _)| g - 1);
    Ok(Waiting {
        row: row.filter(|r| {
            r.generation > floor
                && matches!(r.outcome, Some(Outcome::Accepted | Outcome::Unknown))
                && (include_options
                    || r.request.as_ref().and_then(|request| request.option_only) != Some(true))
        }),
        history: journal::history_pending_after(conn, agent, floor, include_options)?,
        returned,
        catalog: valid_catalog(floor),
        floor,
    })
}

fn matches_applied_in(
    conn: &Connection,
    agent: &str,
    head: &HeadState,
    key: &str,
    identity: &str,
) -> rusqlite::Result<Option<bool>> {
    if head.details.applied_plan_unknown {
        return Ok(None);
    }
    let applied = head.observed_applied_generation();
    let Some(row) = journal::read(conn, agent, applied)? else {
        return Ok(None);
    };
    if head.applied_ref == Some(applied) {
        if let Some(applied_key) = row.plan_key {
            return Ok(Some(key == applied_key));
        }
    }
    // Archived rows may retain the identity but not the original plan bytes.
    Ok(row
        .archived
        .and_then(|archived| archived.plan_identity)
        .map(|archived| identity == archived))
}

pub fn catalog_fingerprints_changed(old: &CatalogFingerprints, new: &CatalogFingerprints) -> bool {
    new.iter().any(|(provider, new)| {
        old.get(provider).is_some_and(|old| {
            old.catalog_digest != new.catalog_digest
                || matches!((&old.generation, &new.generation), (Some(old), Some(new)) if old != new)
        })
    })
}

pub fn same_system_text(applied: &Value, pending: &Value) -> bool {
    same_joined_system_text(applied, pending)
        .unwrap_or_else(|| applied.is_null() && pending.is_null())
}

pub fn same_joined_system_text(applied: &Value, pending: &Value) -> Option<bool> {
    fn digest(items: &Value) -> Option<std::borrow::Cow<'_, str>> {
        let items = items.as_array()?;
        items
            .first()
            .and_then(|first| first["joined_sha256"].as_str())
            .map(std::borrow::Cow::Borrowed)
            .or_else(|| joined_system_text_digest(items).map(std::borrow::Cow::Owned))
    }
    Some(digest(applied)? == digest(pending)?)
}

/// Hash the runner's join: nonempty texts in plan order, separated by two newlines.
pub fn joined_system_text_digest(items: &[Value]) -> Option<String> {
    let mut digest = Sha256::new();
    let mut first = true;
    for entry in items {
        let text = entry["text"].as_str()?;
        if text.is_empty() {
            continue;
        }
        if !first {
            digest.update(b"\n\n");
        }
        digest.update(text.as_bytes());
        first = false;
    }
    Some(format!("{:x}", digest.finalize()))
}

#[cfg(test)]
mod stored_plan_model_tests {
    use super::*;

    #[test]
    fn a_stored_plan_gives_the_same_model_as_a_decoded_one() {
        let initial = r#"{"provider":"p","model":"first"}"#;
        for plan in [
            r#"{"model":{"provider":"p","model":"m","variant":"high"},"senders":[1,{"a":"b"}]}"#,
            r#"{"senders":["x"],"model":{"provider":"p","model":"m","service_tier":"fast"}}"#,
            r#"{"model":null,"senders":[]}"#,
            r#"{"senders":[]}"#,
            "{}",
        ] {
            let decoded: Value = serde_json::from_str(plan).unwrap();
            let first: Value = serde_json::from_str(initial).unwrap();
            assert_eq!(
                stored_plan_model(plan, initial),
                *plan_model(&decoded, &first),
                "{plan}"
            );
        }
        assert_eq!(stored_plan_model("not JSON", initial), Value::Null);
        assert_eq!(stored_plan_model("{}", "not JSON"), Value::Null);
    }
}

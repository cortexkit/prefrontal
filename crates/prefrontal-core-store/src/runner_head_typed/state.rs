use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{
    content::Candidates, encode, error, journal, json, optional_json, transaction, BoundHead,
    Outcome, Policy, PreparedText, TextSnapshot,
};
use crate::{runner_head::RunnerHeadBinding, AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogFingerprint {
    pub catalog_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<Value>,
}

pub type CatalogFingerprints = BTreeMap<String, CatalogFingerprint>;

/// Baselines report the runner's policy, which may be newer than core's send contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PendingPolicy {
    Known(Policy),
    Unknown(String),
}

impl PendingPolicy {
    pub fn known(&self) -> Option<Policy> {
        match self {
            Self::Known(policy) => Some(*policy),
            Self::Unknown(_) => None,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Known(policy) => policy.as_str(),
            Self::Unknown(policy) => policy,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub generation: i64,
    pub policy: PendingPolicy,
    #[serde(flatten)]
    pub extensions: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Baseline {
    pub applied_generation: i64,
    pub accepted_generation: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending: Option<Pending>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_failure: Option<PendingFailure>,
    #[serde(flatten)]
    pub extensions: Map<String, Value>,
}

impl Baseline {
    fn pruned_through(&self) -> i64 {
        self.accepted_generation
            .map_or(self.applied_generation, |generation| {
                generation.saturating_sub(1)
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingFailure {
    pub generation: i64,
    pub reason: String,
    pub attempts: Option<u64>,
    pub last_attempt_ms: Option<i64>,
    #[serde(flatten)]
    pub extensions: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reservation {
    pub generation: i64,
    pub outcome: Outcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixedMemberChange {
    pub old_value: Value,
    pub new_value: Value,
    pub since_ms: i64,
    pub last_seen_ms: Option<i64>,
    pub confirmed_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopePark {
    pub scope: Option<(String, u64)>,
    pub latest_started_run: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct NextViewPolicy {
    // A newer refresh can be refused while the runner still holds an older
    // accepted generation. Keep the policy change separate from the reservation.
    pub generation: i64,
    pub policy: Policy,
    pub state: NextViewState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NextViewState {
    RetryFallback,
    Accepted,
    Refused,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HeadDetails {
    pub baseline: Option<Baseline>,
    pub observed_generation: Option<i64>,
    pub pending_failure: Option<PendingFailure>,
    pub applied_provider_fingerprints: Option<CatalogFingerprints>,
    pub required_generation: Option<i64>,
    pub unapplied_since_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_view_policy: Option<NextViewPolicy>,
    pub system_text_deferred_since_ms: Option<i64>,
    pub returned_to_applied_generation: Option<i64>,
    pub catalog_change_generation: Option<i64>,
    pub catalog_change_since_ms: Option<i64>,
    pub checked_at_ms: Option<i64>,
    pub fixed_member: Option<String>,
    pub fixed_member_since_ms: Option<i64>,
    pub fixed_member_changes: Option<BTreeMap<String, FixedMemberChange>>,
    pub fixed_member_outcome: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fixed_member_notice_sent: Option<bool>,
    pub rejected_plan_identity: Option<String>,
    pub system_text_fetch_failed: Option<bool>,
    pub system_text_fetch_error: Option<Value>,
    pub system_text_fetch_micros: Option<u64>,
    /// Schema-change refresh reservations, keyed by change. Only a `reserved:`
    /// entry proves a send was reserved; older entries predate tool-definition preflight.
    pub schema_change_attempts: Option<BTreeMap<String, Option<String>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_preflight_retries: Option<BTreeMap<String, SchemaPreflightRetry>>,
    pub scope_park: Option<ScopePark>,
    pub applied_plan_unknown: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct SchemaPreflightRetry {
    pub current: String,
    pub applied_generation: i64,
    pub retry_at_ms: i64,
    pub attempts: u8,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HeadState {
    pub applied_ref: Option<i64>,
    pub reservation: Option<Reservation>,
    pub applied_system_text: TextSnapshot,
    pub details: HeadDetails,
}

impl HeadState {
    pub fn observed_applied_generation(&self) -> i64 {
        self.details
            .baseline
            .as_ref()
            .map(|baseline| baseline.applied_generation)
            .or(self.applied_ref)
            .unwrap_or(0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedHead {
    pub generation: i64,
    pub state: HeadState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderDiagnostic {
    pub action: String,
    pub stage: String,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProviderAbsence {
    pub absent_since_ms: Option<i64>,
    pub diagnostics: Option<ProviderDiagnostic>,
    /// Opaque tool item or relay descriptor supplied by the provider.
    pub last_usable: Option<Value>,
}

const LEFT_OUT: &str = "left_out";

impl ProviderAbsence {
    /// A listed provider that a session was started without, because it gave no
    /// answer or refused. The session's plan doesn't name it.
    pub fn left_out(now_ms: i64, stage: &str, reason: &str) -> Self {
        Self {
            absent_since_ms: Some(now_ms),
            diagnostics: Some(ProviderDiagnostic {
                action: LEFT_OUT.into(),
                stage: stage.into(),
                reason: reason.into(),
            }),
            last_usable: None,
        }
    }

    pub fn is_left_out(&self) -> bool {
        self.diagnostics
            .as_ref()
            .is_some_and(|diagnostic| diagnostic.action == LEFT_OUT)
    }

    pub fn removal(&self) -> Option<&ProviderDiagnostic> {
        self.diagnostics
            .as_ref()
            .filter(|diagnostic| diagnostic.action == "allow_removal")
    }
}

pub(super) fn read(conn: &Connection, agent: &str) -> rusqlite::Result<Option<HeadState>> {
    conn.query_row(
        "SELECT applied_ref,reserved_generation,reserved_outcome,applied_system_text_key,state_json
        FROM runner_head_state WHERE agent_id=?1",
        [agent],
        |r| {
            let reservation = match (r.get(1)?, r.get(2)?) {
                (Some(generation), Some(outcome)) => Some(Reservation {
                    generation,
                    outcome,
                }),
                (None, None) => None,
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            Ok(HeadState {
                applied_ref: r.get(0)?,
                reservation,
                applied_system_text: TextSnapshot::from_sql(r.get(3)?),
                details: json(r, 4)?,
            })
        },
    )
    .optional()
}

pub(super) fn has_reservation(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM runner_head_state s WHERE s.agent_id=?1
            AND s.reserved_generation IS NOT NULL AND s.reserved_outcome IS NOT NULL
            AND EXISTS(SELECT 1 FROM runner_head_binding b WHERE b.agent_id=s.agent_id)
            AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=s.agent_id AND a.terminal_reason IS NOT NULL))",
    )?
    .query_row([agent], |r| r.get(0))
}

pub(super) fn insert(conn: &Connection, agent: &str, state: &HeadState) -> rusqlite::Result<()> {
    let baseline = state.details.baseline.as_ref();
    let reservation = state.reservation.as_ref();
    conn.execute("INSERT INTO runner_head_state (agent_id,baseline_applied,baseline_accepted,applied_ref,
        reserved_generation,reserved_outcome,applied_system_text_key,state_json) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
        ON CONFLICT(agent_id) DO UPDATE SET baseline_applied=excluded.baseline_applied,baseline_accepted=excluded.baseline_accepted,
            applied_ref=excluded.applied_ref,reserved_generation=excluded.reserved_generation,
            reserved_outcome=excluded.reserved_outcome,applied_system_text_key=excluded.applied_system_text_key,
            state_json=excluded.state_json", params![agent,baseline.map(|b|b.applied_generation),baseline.and_then(|b|b.accepted_generation),
            state.applied_ref,reservation.map(|r|r.generation),reservation.map(|r|r.outcome),
            state.applied_system_text.sql(),encode(&state.details)?])?;
    Ok(())
}

fn resolve_baseline(
    conn: &Connection,
    agent: &str,
    state: &mut HeadState,
    inferred: Option<i64>,
) -> rusqlite::Result<()> {
    let Some(baseline) = &state.details.baseline else {
        return Ok(());
    };
    let applied = baseline.applied_generation;
    let fingerprints = conn
        .query_row(
            "SELECT j.fingerprints_json FROM runner_head_journal j
        JOIN runner_head_plan p ON p.content_key=j.plan_key
        WHERE j.agent_id=?1 AND j.generation=?2 AND (j.outcome='accepted' OR (j.outcome='unknown' AND j.generation=?3))",
            params![agent, applied, inferred],
            |r| optional_json(r, 0),
        )
        .optional()?;
    if let Some(fingerprints) = fingerprints {
        state.applied_ref = Some(applied);
        state.details.applied_plan_unknown = false;
        state.details.applied_provider_fingerprints = fingerprints;
    }
    // The active snapshot takes precedence over historical projections; absent
    // snapshots leave the last known text alone, even if its body has no journal root.
    if let Some(snapshot) =
        journal::observed_text(conn, agent, applied, state.reservation.as_ref())?
    {
        state.applied_system_text = snapshot;
    }
    Ok(())
}

pub(super) fn update(
    conn: &Connection,
    agent: &str,
    previous: &HeadState,
    mut next: HeadState,
    observe: bool,
    text: Option<&PreparedText>,
    candidates: &mut Candidates,
) -> rusqlite::Result<HeadState> {
    if observe {
        resolve_baseline(conn, agent, &mut next, None)?;
        if let Some(b) = &next.details.baseline {
            // The previous applied reference is handled separately below. All
            // other releases come from the interval the new baseline rules out.
            // It starts at the previously applied plan, not at the last pruned
            // one: a plan announced to the model stays stored below the newest
            // accepted plan until a newer announced plan or an applied one
            // replaces it.
            let before = previous.details.baseline.as_ref();
            if before.is_none_or(|before| {
                before.pruned_through() < b.pruned_through()
                    || before.applied_generation < b.applied_generation
            }) {
                candidates.pruned_by_baseline(
                    conn,
                    agent,
                    before.map_or(-1, |before| {
                        before.pruned_through().min(before.applied_generation)
                    }),
                    b.pruned_through(),
                )?;
            }
        }
    }
    if previous.applied_ref != next.applied_ref {
        if let Some(generation) = previous.applied_ref {
            candidates.plan(journal::plan_key(conn, agent, generation)?);
        }
    }
    if previous.applied_system_text != next.applied_system_text {
        next.applied_system_text.ensure(conn, text)?;
        candidates.snapshot(&previous.applied_system_text);
    }
    if previous != &next {
        insert(conn, agent, &next)?;
        let applied = next.observed_applied_generation();
        if applied > previous.observed_applied_generation() {
            super::tool_definitions::prune(conn, agent, applied)?;
        }
    }
    Ok(next)
}

fn compatibility_notice_eligible(
    conn: &Connection,
    binding: &RunnerHeadBinding,
) -> rusqlite::Result<bool> {
    if binding.adopted_at_ms.is_none()
        || crate::entorhinal_residence::not_held_here(conn, &binding.agent_id)?
    {
        return Ok(false);
    }
    conn.query_row(
        concat!(
            "SELECT EXISTS(SELECT 1 FROM agent a JOIN machine_binding m
               ON m.machine_id=a.residence_machine_id AND m.binding_kind='local'
             WHERE a.agent_id=?1 AND a.terminal_reason IS NULL AND a.residence_state='live'
               AND a.role IN ", crate::agent_registry::head_roles_sql!(),
            " AND a.residence_harness=?2 AND json_extract(a.residence_address_json,'$.session')=?3)"
        ),
        params![binding.agent_id, binding.harness, binding.native_session],
        |row| row.get(0),
    )
}

impl AlfonsoCoreStore {
    /// Look up the applied projections before calculating clocks for a baseline write.
    /// An equal baseline can prove the active unknown request applied in the same commit.
    pub fn project_typed_runner_head_baseline(
        &self,
        agent: &str,
        next: &mut HeadState,
        inferred: Option<i64>,
    ) -> Result<(), CoreStoreError> {
        self.with_read(|conn| resolve_baseline(conn, agent, next, inferred))
            .map_err(error)
    }

    pub fn typed_runner_head_agent_ids(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare("SELECT b.agent_id FROM runner_head_binding b
                JOIN agent a ON a.agent_id=b.agent_id WHERE a.terminal_reason IS NULL ORDER BY b.agent_id")?;
            let rows = stmt.query_map([], |row| row.get(0))?;
            rows.collect()
        }).map_err(error)
    }

    /// Check for an active reservation on a nonterminal, bound runner head without loading its state.
    pub fn typed_runner_head_has_reservation(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| has_reservation(conn, agent))
            .map_err(error)
    }

    pub fn typed_runner_head(&self, agent: &str) -> Result<Option<TypedHead>, CoreStoreError> {
        self.with_read(|conn| match BoundHead::read(conn, agent)? {
            Some(head) if !head.terminal => Ok(read(conn, agent)?.map(|state| TypedHead {
                generation: head.generation,
                state,
            })),
            _ => Ok(None),
        })
        .map_err(error)
    }

    /// Read state only if it still belongs to the plan and the runner session (runner module,
    /// harness and native session) the caller read.
    pub fn typed_runner_head_for(
        &self,
        binding: &RunnerHeadBinding,
    ) -> Result<Option<TypedHead>, CoreStoreError> {
        self.with_read(|conn| match BoundHead::read(conn, &binding.agent_id)? {
            Some(head) if !head.terminal && head.matches_plan(binding) => {
                Ok(read(conn, &binding.agent_id)?.map(|state| TypedHead {
                    generation: head.generation,
                    state,
                }))
            }
            _ => Ok(None),
        })
        .map_err(error)
    }

    /// Save state derived from a reader snapshot. A change since that read to the agent's
    /// runner session (runner module, harness or native session), its reservation or any
    /// field in that state invalidates the write.
    pub fn record_typed_runner_head_state(
        &self,
        binding: &RunnerHeadBinding,
        expected: &HeadState,
        next: &HeadState,
        system_text: Option<&PreparedText>,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.record_typed_runner_head_state_with_notice(
            binding,
            expected,
            next,
            system_text,
            None,
            now_ms,
        )
    }

    /// Persist the compatibility notice with the state that confirms the change.
    pub fn record_typed_runner_head_state_with_notice(
        &self,
        binding: &RunnerHeadBinding,
        expected: &HeadState,
        next: &HeadState,
        system_text: Option<&PreparedText>,
        owner_notice: Option<&str>,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        if expected.reservation != next.reservation {
            return Err(error("use the journal to change the active reservation"));
        }
        if expected == next && owner_notice.is_none() {
            return Ok(false);
        }
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let agent = &binding.agent_id;
            if !BoundHead::read(&tx, agent)?.is_some_and(|b| b.matches_plan(binding) && !b.terminal)
                || read(&tx, agent)?.as_ref() != Some(expected)
            {
                return Ok(false);
            }
            let mut next = next.clone();
            if let Some(notice) = owner_notice {
                if next.details.fixed_member_notice_sent != Some(true)
                    && compatibility_notice_eligible(&tx, binding)?
                {
                    use crate::user_notice::{system::SystemNoticePrefix, UserNoticeContent};
                    let key = SystemNoticePrefix::HeadPlanCompatibility.key(&format!(
                        "{agent}:{}:{}:{}",
                        binding.runner_module, binding.harness, binding.native_session,
                    ));
                    crate::user_notice::send_system_notice_content_conn(
                        &tx,
                        Some(agent),
                        &key,
                        || UserNoticeContent {
                            title: "TODO-TEXT(title for a Fonso whose chat needs to be replaced)"
                                .into(),
                            body: Some(notice.into()),
                            words_json: None,
                            severity: "attention".into(),
                            key: None,
                            attachments: None,
                        },
                        || now_ms,
                    )?;
                    next.details.fixed_member_notice_sent = Some(true);
                }
            }
            let mut candidates = Candidates::default();
            let observe = expected.details.baseline != next.details.baseline;
            let state = update(
                &tx,
                agent,
                expected,
                next,
                observe,
                system_text,
                &mut candidates,
            )?;
            candidates.collect(&tx)?;
            if state != *expected {
                tx.execute(
                    "UPDATE runner_head_binding SET updated_at_ms=?2 WHERE agent_id=?1",
                    params![agent, now_ms],
                )?;
            }
            tx.commit()?;
            Ok(state != *expected)
        })
        .map_err(error)
    }

    pub fn typed_runner_head_provider_absence(
        &self,
        agent: &str,
    ) -> Result<BTreeMap<String, ProviderAbsence>, CoreStoreError> {
        self.with_read(|conn| read_providers(conn, agent))
            .map_err(error)
    }

    /// Omit observations about a specific catalog, which are not module IDs.
    pub fn runner_head_module_absences(
        &self,
        agent: &str,
    ) -> Result<BTreeMap<String, ProviderAbsence>, CoreStoreError> {
        let mut rows = self.typed_runner_head_provider_absence(agent)?;
        rows.retain(|key, _| !key.starts_with('/'));
        Ok(rows)
    }

    /// The agents whose session was started without a provider that hasn't
    /// answered since, by provider.
    pub fn runner_heads_started_without_providers(
        &self,
    ) -> Result<BTreeMap<String, BTreeSet<String>>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT provider, agent_id FROM runner_head_provider_absence
                 WHERE json_extract(diagnostics_json, '$.action') = ?1",
            )?;
            let rows = query.query_map([LEFT_OUT], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            let mut heads: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
            for row in rows {
                let (provider, agent) = row?;
                if !provider.starts_with('/') {
                    heads.entry(provider).or_default().insert(agent);
                }
            }
            Ok(heads)
        })
        .map_err(error)
    }

    pub fn record_typed_runner_head_provider_absence(
        &self,
        binding: &RunnerHeadBinding,
        expected: &BTreeMap<String, ProviderAbsence>,
        next: &BTreeMap<String, ProviderAbsence>,
    ) -> Result<bool, CoreStoreError> {
        if expected == next {
            return Ok(false);
        }
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let agent = &binding.agent_id;
            if !BoundHead::read(&tx, agent)?.is_some_and(|b| b.matches_plan(binding) && !b.terminal)
                || read(&tx, agent)?.is_none()
                || &read_providers(&tx, agent)? != expected
            {
                return Ok(false);
            }
            for provider in expected.keys().filter(|key| !next.contains_key(*key)) {
                tx.execute(
                    "DELETE FROM runner_head_provider_absence WHERE agent_id=?1 AND provider=?2",
                    params![agent, provider],
                )?;
            }
            for (provider, value) in next
                .iter()
                .filter(|(key, value)| expected.get(*key) != Some(*value))
            {
                write_provider(&tx, agent, provider, value)?;
            }
            tx.commit()?;
            Ok(true)
        })
        .map_err(error)
    }
}

pub(super) fn write_provider(
    conn: &Connection,
    agent: &str,
    provider: &str,
    value: &ProviderAbsence,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO runner_head_provider_absence VALUES (?1,?2,?3,?4,?5)
        ON CONFLICT(agent_id,provider) DO UPDATE SET absent_since_ms=excluded.absent_since_ms,
        diagnostics_json=excluded.diagnostics_json,last_usable_json=excluded.last_usable_json",
        params![
            agent,
            provider,
            value.absent_since_ms,
            value.diagnostics.as_ref().map(encode).transpose()?,
            value.last_usable.as_ref().map(encode).transpose()?
        ],
    )?;
    Ok(())
}

fn read_providers(
    conn: &Connection,
    agent: &str,
) -> rusqlite::Result<BTreeMap<String, ProviderAbsence>> {
    conn.prepare("SELECT provider,absent_since_ms,diagnostics_json,last_usable_json FROM runner_head_provider_absence
        WHERE agent_id=?1")?.query_map([agent], |r| Ok((r.get(0)?, ProviderAbsence {
            absent_since_ms:r.get(1)?,diagnostics:optional_json(r,2)?,last_usable:optional_json(r,3)?,
        })))?.collect()
}

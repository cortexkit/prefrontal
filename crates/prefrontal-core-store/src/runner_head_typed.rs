//! Durable runner-head state. Reading state or journal metadata does not expand plans.

mod content;
mod first_send;
mod journal;
pub(crate) mod orphan_sweep;
mod pending;
mod plan_changes;
mod routes;
mod state;
mod tool_definitions;

pub(crate) use content::comparison_body_in;
pub use content::{PreparedPlan, PreparedText, TextSnapshot};
pub use first_send::{FirstSend, ImportAdoptionFilter, PreparedFirstSend};
pub use journal::{
    Acknowledgement, HistoryEntry, HistoryPending, JournalEntry, JournalProjection, Outcome,
    Policy, RefreshAmendment, RefreshEffects, RefreshRequest, ReservedRefresh, INTERNAL_ONLY_CAUSE,
    NEXT_VIEW_CAUSE,
};
pub use pending::{
    catalog_fingerprints_changed, changes_model, joined_system_text_digest, pending_policy,
    plan_model, same_joined_system_text, same_system_text, ApplyTiming, BaselineObservationBinding,
    FleetPlan, Waiting, SENDERS_ONLY_CAUSE,
};
pub(crate) use pending::{fleet_plan_candidates, fleet_plan_in, stored_plan_model};
pub use plan_changes::{
    changed_tool_definitions, internal_only, plan_tools, sender_templates, system_text_changes,
    PlanToolChanges,
};
pub use routes::{HeadProgramPlan, PlanRoutes, RouteProjection};
pub use state::{
    Baseline, CatalogFingerprint, CatalogFingerprints, FixedMemberChange, HeadDetails, HeadState,
    NextViewPolicy, NextViewState, Pending, PendingFailure, ProviderAbsence, ProviderDiagnostic,
    Reservation, SchemaPreflightRetry, ScopePark, TypedHead,
};
pub use tool_definitions::ToolDefinitions;

use rusqlite::{Connection, OptionalExtension, Row, Transaction};
use serde::{de::DeserializeOwned, Serialize};

use crate::{runner_head::RunnerHeadBinding, CoreStoreError};

fn error(error: impl std::fmt::Display) -> CoreStoreError {
    CoreStoreError::new(error.to_string())
}

fn encode<T: Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))
}

fn decode<T: DeserializeOwned>(index: usize, text: &str) -> rusqlite::Result<T> {
    serde_json::from_str(text).map_err(|err| {
        rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, Box::new(err))
    })
}

fn json<T: DeserializeOwned>(row: &Row<'_>, index: usize) -> rusqlite::Result<T> {
    decode(index, row.get_ref(index)?.as_str()?)
}

fn optional_json<T: DeserializeOwned>(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<T>> {
    row.get::<_, Option<String>>(index)?
        .map(|text| decode(index, &text))
        .transpose()
}

fn transaction(conn: &Connection) -> rusqlite::Result<Transaction<'_>> {
    Transaction::new_unchecked(conn, rusqlite::TransactionBehavior::Immediate)
}

#[derive(PartialEq, Eq)]
struct BoundHead {
    runner_module: String,
    harness: String,
    native_session: String,
    plan_identity: String,
    adopted: bool,
    probe: bool,
    terminal: bool,
    generation: i64,
}

impl BoundHead {
    fn read(conn: &Connection, agent: &str) -> rusqlite::Result<Option<Self>> {
        conn.query_row(
            "SELECT runner_module,harness,native_session,plan_identity,adopted_at_ms IS NOT NULL,
                probe,EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=b.agent_id AND a.terminal_reason IS NOT NULL),
                refresh_generation FROM runner_head_binding b WHERE agent_id=?1",
            [agent],
            |r| Ok(Self {runner_module:r.get(0)?,harness:r.get(1)?,native_session:r.get(2)?,
                plan_identity:r.get(3)?,adopted:r.get(4)?,probe:r.get(5)?,terminal:r.get(6)?,generation:r.get(7)?}),
        ).optional()
    }

    fn same_incarnation(&self, binding: &RunnerHeadBinding) -> bool {
        self.runner_module == binding.runner_module
            && self.harness == binding.harness
            && self.native_session == binding.native_session
    }

    fn matches_plan(&self, binding: &RunnerHeadBinding) -> bool {
        self.same_incarnation(binding) && self.plan_identity == binding.plan_identity
    }
}

pub(crate) fn initialize_admission_conn(
    conn: &Connection,
    agent: &str,
    previous: Option<bool>,
    plan: &PreparedPlan,
) -> rusqlite::Result<()> {
    let mut candidates = content::Candidates::default();
    if previous == Some(false) {
        candidates = content::Candidates::for_agent(conn, agent)?;
        for table in [
            "runner_head_first_send",
            "runner_head_journal",
            "runner_head_state",
            "runner_head_plan_persona",
            "runner_head_provider_absence",
            "runner_head_app_server",
        ] {
            conn.execute(&format!("DELETE FROM {table} WHERE agent_id=?1"), [agent])?;
        }
    }
    if previous == Some(true) {
        if state::read(conn, agent)?.is_none() {
            return Err(rusqlite::Error::QueryReturnedNoRows);
        }
        if let Some(zero) = journal::read(conn, agent, 0)? {
            let reserved: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_journal WHERE agent_id=?1 AND generation>0)",
                [agent], |r| r.get(0),
            )?;
            if reserved {
                return Ok(());
            }
            candidates.plan(zero.plan_key);
        } else {
            return Ok(());
        }
        journal::replace_zero(conn, agent, plan)?;
        candidates.plan(Some(plan.key().to_owned()));
    } else {
        state::insert(
            conn,
            agent,
            &HeadState {
                applied_ref: Some(0),
                ..HeadState::default()
            },
        )?;
        journal::replace_zero(conn, agent, plan)?;
    }
    candidates.collect(conn)
}

pub(crate) fn admission_incarnation_conn(
    conn: &Connection,
    binding: &RunnerHeadBinding,
) -> rusqlite::Result<Option<bool>> {
    Ok(BoundHead::read(conn, &binding.agent_id)?.map(|head| head.same_incarnation(binding)))
}

pub(crate) fn discard_candidates_conn(
    conn: &Connection,
    agent: &str,
) -> rusqlite::Result<content::Candidates> {
    content::Candidates::for_agent(conn, agent)
}

#[cfg(test)]
mod tests;

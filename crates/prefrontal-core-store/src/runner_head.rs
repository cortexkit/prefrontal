//! Heads hosted by an llm-runner instead of core's OpenCode plugin.
//!
//! One row per agent. It records which runner hosts the head's session, the
//! plan core composed for it and the model the host started on, and when the
//! runner confirmed the host start and the adoption. Core reads the row to
//! decide that a head's deliveries go through the runner, and to repeat the
//! same host start and adopt after a restart: the runner answers an exact
//! repeat from its own record and writes nothing.
//!
//! Terminal agents keep their binding as history: `ask_session_agent` still
//! needs the native-session-to-agent mapping for attribution. Operational
//! readers exclude terminal agents instead of deleting that historical record.

use std::collections::HashMap;
use std::sync::Arc;

use prefrontal_core::manager::store::{BoardIdleTransition, ManagerStoreError};
use rusqlite::{params, OptionalExtension, Row};
use serde_json::Value;

use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(feature = "test-support")]
thread_local! {
    static BINDING_PAYLOAD_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(feature = "test-support")]
pub fn binding_payload_reads_on_this_thread() -> usize {
    BINDING_PAYLOAD_READS.get()
}

mod canary;
pub mod follow_newest;

pub mod move_wait;
#[cfg(test)]
mod observation_attribution_tests;
mod probe_sessions;
pub mod switch_harness;

pub(crate) fn retire_scenario_route_conn(
    c: &rusqlite::Connection,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let decision: Option<String> = c.query_row(
        "SELECT json_extract(routing_json,'$.decisionID') FROM scenario_route WHERE agent_id=?1",
        [agent], |r| r.get(0),
    ).optional()?;
    if let Some(decision) = decision {
        let end = serde_json::json!({"report":{"decision_id":decision,"outcome":"completed"},"retry_after_secs":null}).to_string();
        crate::routing_report::end_conn(
            c,
            &decision,
            &format!("scenario:{decision}"),
            agent,
            &end,
            now,
            0,
            false,
        )?;
        c.execute("DELETE FROM scenario_route WHERE agent_id=?1", [agent])?;
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub enum RunnerHeadAdmissionError {
    Backend(CoreStoreError),
    ConfigurationChanged,
}

impl std::fmt::Display for RunnerHeadAdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Backend(error) => error.fmt(f),
            Self::ConfigurationChanged => f.write_str("configuration_changed"),
        }
    }
}

impl std::error::Error for RunnerHeadAdmissionError {}

impl From<CoreStoreError> for RunnerHeadAdmissionError {
    fn from(error: CoreStoreError) -> Self {
        Self::Backend(error)
    }
}

/// A head's binding to the runner that hosts it.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunnerHeadBinding {
    pub agent_id: String,
    /// The runner module, for example `thalamus-harness`.
    pub runner_module: String,
    /// The harness the runner drives for this head, for example `opencode`.
    pub harness: String,
    /// The harness's own session id, byte for byte.
    pub native_session: String,
    pub project_root: String,
    /// Initial `{provider, model, variant?, service_tier?}` selection. The accepted
    /// plan's `model`, when present, supersedes this fallback; no tier means standard.
    pub model: Value,
    pub plan: Value,
    pub plan_identity: String,
    pub host_started_at_ms: Option<i64>,
    pub adopted_at_ms: Option<i64>,
}

impl RunnerHeadBinding {
    /// This binding for a holder that keeps it as long as the head lives. Of the
    /// plan, which takes megabytes once decoded, only the model stays, and
    /// `plan_identity` still tells two plans apart. Whoever needs the rest reads
    /// the binding again.
    pub fn without_plan_body(mut self) -> Self {
        let model = self.plan.get_mut("model").map(Value::take);
        self.plan = model.map_or_else(
            || serde_json::json!({}),
            |model| serde_json::json!({ "model": model }),
        );
        self
    }

    /// The session name that start reserves for a head on Broca. Broca refuses
    /// the name of a session that moved away for good, so a head that left this
    /// computer with the cut `departure` starts under another one.
    pub fn broca_start_session(agent_id: &str, departure: Option<&str>) -> String {
        match departure {
            Some(cut) => format!("alfonso:head:{agent_id}:after:{cut}"),
            None => format!("alfonso:head:{agent_id}"),
        }
    }

    /// The deterministic reservation made by start, not a session imported
    /// from Broca that may already hold messages.
    pub fn is_pending_broca_start(&self) -> bool {
        self.harness == "broca"
            && self.runner_module == "broca"
            && self
                .native_session
                .strip_prefix(&Self::broca_start_session(&self.agent_id, None))
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(":after:"))
            && self.host_started_at_ms.is_none()
            && self.adopted_at_ms.is_none()
    }
}

#[derive(Debug, PartialEq, Eq)]
struct RunnerHeadBindingRow {
    agent_id: String,
    runner_module: String,
    harness: String,
    native_session: String,
    project_root: String,
    model_json: String,
    plan_json: String,
    plan_identity: String,
    host_started_at_ms: Option<i64>,
    adopted_at_ms: Option<i64>,
}

impl RunnerHeadBindingRow {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            agent_id: row.get(0)?,
            runner_module: row.get(1)?,
            harness: row.get(2)?,
            native_session: row.get(3)?,
            project_root: row.get(4)?,
            model_json: row.get(5)?,
            plan_json: row.get(6)?,
            plan_identity: row.get(7)?,
            host_started_at_ms: row.get(8)?,
            adopted_at_ms: row.get(9)?,
        })
    }

    fn decode(self) -> Result<RunnerHeadBinding, CoreStoreError> {
        Ok(RunnerHeadBinding {
            model: serde_json::from_str(&self.model_json).map_err(store_error)?,
            plan: serde_json::from_str(&self.plan_json).map_err(store_error)?,
            agent_id: self.agent_id,
            runner_module: self.runner_module,
            harness: self.harness,
            native_session: self.native_session,
            project_root: self.project_root,
            plan_identity: self.plan_identity,
            host_started_at_ms: self.host_started_at_ms,
            adopted_at_ms: self.adopted_at_ms,
        })
    }
}

// Unary + removes the binding column's TEXT affinity without changing its
// value. This matches the parameterized session lookup and lets SQLite seek
// on the JSON expression in the residence index.
const LIVE_RUNNER_HEAD_BINDING_SQL: &str = concat!(
    "
    SELECT b.agent_id, b.runner_module, b.harness, b.native_session, b.project_root,
           b.model_json, b.plan_json, b.plan_identity, b.host_started_at_ms, b.adopted_at_ms
    FROM runner_head_binding b
    WHERE b.adopted_at_ms IS NOT NULL AND b.native_session<>''
      AND EXISTS (
          SELECT 1 FROM agent a WHERE a.agent_id=b.agent_id AND a.terminal_reason IS NULL
            AND a.residence_state='live' AND a.role IN ",
    crate::agent_registry::head_roles_sql!(),
    "
            AND a.residence_harness=b.harness
            AND json_extract(a.residence_address_json, '$.session')=+b.native_session)
      AND NOT EXISTS (SELECT 1 FROM entorhinal_residence er WHERE er.agent_id=b.agent_id AND er.status IN ('held_elsewhere','archived'))
      AND NOT EXISTS (SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=b.agent_id)
      AND NOT EXISTS (
          SELECT 1 FROM agent other
          WHERE other.residence_harness=b.harness AND json_extract(other.residence_address_json, '$.session')=+b.native_session
            AND other.terminal_reason IS NULL AND other.agent_id<>b.agent_id)
    ORDER BY b.agent_id"
);

// The readers below take only binding columns that the row stores after
// plan_json, a document of tens of kilobytes. Reading them from the row walks
// every overflow page of the plan, so they read the narrow index instead,
// named because SQLite would otherwise pick the primary-key index.

/// The stored observation of a head whose binding still matches the caller's
/// (`record_runner_head_observation`, on every save a streaming head makes).
/// `?1`..`?7` are the binding's agent, runner module, harness, native session,
/// adoption time, project root and plan identity. A binding in a restored store can have no
/// observation yet, which gives an empty text; a binding that doesn't match gives no row.
pub(crate) const RUNNER_HEAD_OBSERVATION_CURRENT_SQL: &str = "
    SELECT COALESCE((SELECT observation_json FROM runner_head_observation WHERE agent_id=?1),'')
      WHERE EXISTS (SELECT 1 FROM runner_head_binding b INDEXED BY runner_head_binding_narrow
        JOIN agent a ON a.agent_id=b.agent_id
        WHERE b.agent_id=?1 AND b.runner_module=?2 AND b.harness=?3
          AND b.native_session=?4 AND b.adopted_at_ms=?5 AND b.project_root=?6 AND b.plan_identity=?7
          AND a.terminal_reason IS NULL AND a.residence_state='live'
          AND a.residence_harness=b.harness
          AND json_extract(a.residence_address_json, '$.session')=b.native_session)";

/// The head's plan key (`read_runner_head_plan_key`).
pub(crate) const RUNNER_HEAD_PLAN_KEY_SQL: &str = "
    SELECT harness, native_session, plan_identity
    FROM runner_head_binding INDEXED BY runner_head_binding_narrow
    WHERE agent_id=?1 AND NOT EXISTS(
      SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NOT NULL)";

const RUNNER_HEAD_ROUTE_SQL: &str = "
    SELECT agent_id, runner_module, harness, native_session, project_root, plan_identity, adopted_at_ms
    FROM runner_head_binding INDEXED BY runner_head_binding_narrow
    WHERE agent_id=?1 AND NOT EXISTS(
      SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NOT NULL)";

/// The heads whose history diagnostics reads (`diagnostics_runner_head_bindings`).
pub(crate) const DIAGNOSTICS_RUNNER_HEADS_SQL: &str = "
    SELECT b.agent_id, b.runner_module, b.harness, b.native_session,
           b.project_root, b.plan_identity, b.adopted_at_ms
    FROM runner_head_binding b INDEXED BY runner_head_binding_narrow
    JOIN agent a ON a.agent_id=b.agent_id
    WHERE a.terminal_reason IS NULL AND b.adopted_at_ms IS NOT NULL
      AND b.runner_module IN ('thalamus-harness','thalamus-pi')
    ORDER BY b.agent_id";

/// Per agent, the plan identity and what [`carrier_policy`] keeps of its composition.
pub(crate) type CompositionCache = std::sync::Mutex<HashMap<String, (String, Arc<Value>)>>;
const COMPOSITION_CACHE_LIMIT: usize = 256;

/// The members of a plan's composition that the carrier check reads: the names
/// of core's own tools. A whole composition lists every provider's tools with
/// their schemas, megabytes once decoded, and one is kept for each agent.
fn carrier_policy(composition: &Value) -> Value {
    let list = |value: &Value| value.as_array().cloned().unwrap_or_default();
    let providers: Vec<Value> = list(&composition["providers"])
        .into_iter()
        .filter(|item| {
            item["provider"]
                .as_str()
                .is_some_and(prefrontal_core::is_self)
        })
        .map(|item| {
            let tools: Vec<Value> = list(&item["tools"])
                .iter()
                .map(|tool| serde_json::json!({ "name": tool["name"] }))
                .collect();
            serde_json::json!({ "provider": item["provider"], "tools": tools })
        })
        .collect();
    serde_json::json!({ "providers": providers })
}

fn read_runner_head_route(
    connection: &rusqlite::Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<RunnerHeadSubscriptionBinding>> {
    connection
        .prepare_cached(RUNNER_HEAD_ROUTE_SQL)?
        .query_row([agent_id], RunnerHeadSubscriptionBinding::from_row)
        .optional()
}

// This query and LIVE_RUNNER_HEAD_SUMMARY_SQL spell the head roles out instead of
// using `head_roles_sql!()`: the forced-index check plans each whole SQL literal
// that names an index, and a `concat!` would split it. A test pins both lists.
/// The live adopted bindings the subscription reconcile keeps subscribed, once a
/// second (`live_runner_head_subscription_bindings`). `?1` is the JSON array of
/// Thalamus runner-head harnesses.
pub(crate) const LIVE_RUNNER_HEAD_SUBSCRIPTION_SQL: &str = "
    SELECT b.agent_id, b.runner_module, b.harness, b.native_session,
           b.project_root, b.plan_identity, b.adopted_at_ms
    FROM runner_head_binding b INDEXED BY runner_head_binding_narrow
    JOIN agent a ON a.agent_id=b.agent_id
    WHERE b.adopted_at_ms IS NOT NULL AND a.terminal_reason IS NULL
      AND NOT EXISTS (SELECT 1 FROM entorhinal_residence er WHERE er.agent_id=a.agent_id AND er.status IN ('held_elsewhere','archived'))
      AND a.residence_state='live' AND a.role IN ('assistant','workspace_head','head','hiree')
      AND NOT EXISTS (SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=a.agent_id)
      AND (b.harness IN ('opencode', 'broca', 'pi')
           OR b.harness IN (SELECT value FROM json_each(?1))) AND b.native_session<>''
      AND a.residence_harness=b.harness
      AND json_extract(a.residence_address_json, '$.session')=b.native_session
      -- The app switch keeps the source in the registry until the destination
      -- is adopted. Past the point of no return the source cannot run again,
      -- even when the switch stops before adoption.
      AND NOT EXISTS (SELECT 1 FROM runner_head_harness_switch s
          WHERE s.agent_id=b.agent_id AND s.phase='open' AND s.origin='app'
            AND s.point_of_no_return_at_ms IS NOT NULL
            AND json_extract(s.source_binding_json, '$.harness')=b.harness
            AND json_extract(s.source_binding_json, '$.native_session')=b.native_session)
      AND NOT EXISTS (SELECT 1 FROM agent other WHERE other.agent_id<>a.agent_id
          AND other.terminal_reason IS NULL AND other.residence_harness=b.harness
          AND json_extract(other.residence_address_json, '$.session')=b.native_session)
    ORDER BY b.agent_id";

/// The live bindings of `LIVE_RUNNER_HEAD_BINDING_SQL`, without their plans
/// (`live_runner_head_binding_summaries`). The narrow index supplies every
/// column but `model_json`, which the row stores ahead of `plan_json`, so the
/// row lookup reads its leaf page and never the plan's overflow pages.
pub(crate) const LIVE_RUNNER_HEAD_SUMMARY_SQL: &str = "
    SELECT n.agent_id, n.runner_module, n.harness, n.native_session, n.project_root,
           b.model_json, n.plan_identity, n.adopted_at_ms
    FROM runner_head_binding n INDEXED BY runner_head_binding_narrow
    JOIN runner_head_binding b ON b.rowid=n.rowid
    WHERE n.adopted_at_ms IS NOT NULL AND n.native_session<>''
      AND EXISTS (
          SELECT 1 FROM agent a WHERE a.agent_id=n.agent_id AND a.terminal_reason IS NULL
            AND a.residence_state='live' AND a.role IN ('assistant','workspace_head','head','hiree')
            AND a.residence_harness=n.harness
            AND json_extract(a.residence_address_json, '$.session')=+n.native_session)
      AND NOT EXISTS (SELECT 1 FROM entorhinal_residence er WHERE er.agent_id=n.agent_id AND er.status IN ('held_elsewhere','archived'))
      AND NOT EXISTS (SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=n.agent_id)
      AND NOT EXISTS (
          SELECT 1 FROM agent other
          WHERE other.residence_harness=n.harness AND json_extract(other.residence_address_json, '$.session')=+n.native_session
            AND other.terminal_reason IS NULL AND other.agent_id<>n.agent_id)
    ORDER BY n.agent_id";

/// A live adopted binding without its plan: what a reader that runs often
/// needs to tell bindings apart and to know whether its decoded copy of the
/// whole binding is still current. `plan_identity` is the SHA-256 of the plan's
/// canonical bytes, so it changes whenever the plan does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerHeadBindingSummary {
    pub agent_id: String,
    pub runner_module: String,
    pub harness: String,
    pub native_session: String,
    pub project_root: String,
    /// The binding's start-time model, as stored.
    pub model_json: String,
    pub plan_identity: String,
    pub adopted_at_ms: Option<i64>,
}

impl RunnerHeadBindingSummary {
    /// Whether `binding` is this summary's binding, start-time model and plan
    /// identity included. The binding's host start time is not compared.
    pub fn summarizes(&self, binding: &RunnerHeadBinding) -> bool {
        self.agent_id == binding.agent_id
            && self.runner_module == binding.runner_module
            && self.harness == binding.harness
            && self.native_session == binding.native_session
            && self.project_root == binding.project_root
            && self.plan_identity == binding.plan_identity
            && self.adopted_at_ms == binding.adopted_at_ms
            && serde_json::from_str::<Value>(&self.model_json)
                .ok()
                .as_ref()
                == Some(&binding.model)
    }
}

/// Identifies the binding's plan without loading its model or plan body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerHeadPlanKey {
    pub harness: String,
    pub native_session: String,
    pub identity: String,
}
prefrontal_core::held_bytes!(RunnerHeadPlanKey {
    harness,
    native_session,
    identity
});

/// The head's plan key, `None` without a binding or once the head has ended.
/// It reads only the narrow binding index, never the row and its plan.
pub(crate) fn read_runner_head_plan_key(
    connection: &rusqlite::Connection,
    agent_id: &str,
) -> rusqlite::Result<Option<RunnerHeadPlanKey>> {
    connection
        .prepare_cached(RUNNER_HEAD_PLAN_KEY_SQL)?
        .query_row([agent_id], |row| {
            Ok(RunnerHeadPlanKey {
                harness: row.get(0)?,
                native_session: row.get(1)?,
                identity: row.get(2)?,
            })
        })
        .optional()
}

/// The plan and route root used by the send that creates a Broca session.
pub struct CreatingPlan {
    pub identity: String,
    pub project_root: String,
}

/// A runner head's routing and adoption identity, without the plan or model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerHeadSubscriptionBinding {
    pub agent_id: String,
    pub runner_module: String,
    pub harness: String,
    pub native_session: String,
    pub project_root: String,
    pub plan_identity: String,
    pub adopted_at_ms: Option<i64>,
}

impl RunnerHeadSubscriptionBinding {
    pub(crate) fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            agent_id: row.get(0)?,
            runner_module: row.get(1)?,
            harness: row.get(2)?,
            native_session: row.get(3)?,
            project_root: row.get(4)?,
            plan_identity: row.get(5)?,
            adopted_at_ms: row.get(6)?,
        })
    }
}

pub struct BoardRunnerLivenessInput {
    pub binding: RunnerHeadSubscriptionBinding,
    pub observation: Result<RunnerHeadObservation, CoreStoreError>,
    last_observed_idle: rusqlite::Result<Option<bool>>,
}

impl From<&RunnerHeadBinding> for RunnerHeadSubscriptionBinding {
    fn from(binding: &RunnerHeadBinding) -> Self {
        Self {
            agent_id: binding.agent_id.clone(),
            runner_module: binding.runner_module.clone(),
            harness: binding.harness.clone(),
            native_session: binding.native_session.clone(),
            project_root: binding.project_root.clone(),
            plan_identity: binding.plan_identity.clone(),
            adopted_at_ms: binding.adopted_at_ms,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct RunnerHeadLocation {
    pub runner_module: String,
    pub harness: String,
    pub session: String,
    pub residence_epoch: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunnerHeadLookup {
    NoHead,
    NotOnRunner,
    Located(RunnerHeadLocation),
}

/// Durable intake position and the most recent measured activity of a runner head.
/// An absent activity is unknown, not an idle or busy observation.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct RunnerHeadObservation {
    pub cursor: Option<Value>,
    pub busy: Option<bool>,
    pub current_run: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paused_run: Option<RunnerHeadPause>,
    /// Closed account-limit pauses and send waits count as time away when aging inbox items.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub account_pause_spans: Vec<(i64, i64)>,
    pub observed_at_ms: Option<i64>,
    pub primary_registered: bool,
    pub last_finished_run: Option<String>,
    /// Receipt time of the latest turn end, independent of tool and status reads.
    pub last_turn_end_ms: Option<i64>,
    /// Recent terminal identities fence live-attach replays without growing the row
    /// with the session's history. Oldest first; intake retains at most eight.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub recent_finished_runs: Vec<String>,
    /// The latest terminal snapshot whose effects have been observed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_end: Option<RunnerHeadTurnEnd>,
    /// The latest start fences a delayed finish from waking an already continued head.
    pub latest_started_run: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog_starts: Option<RunnerHeadCatalogStarts>,
    pub account_wait_ends: u32,
    pub last_account_wait_run: Option<String>,
    /// Reserve the clock before posting, so a restart reuses the same inbox notice.
    pub account_wait_continuation: Option<RunnerHeadAccountWait>,
    /// The outage of the model's provider that ended the latest turns.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outage: Option<RunnerHeadOutage>,
    /// Turns a restart cut off, saved before their prompt is posted so that core's
    /// own restart cannot post a second one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restart_cuts: Option<RunnerHeadRestartCuts>,
    /// The latest reply that a provider's safety filter blocked and that got a note.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub safety_note: Option<RunnerHeadSafetyNote>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub follow_newest: Option<follow_newest::Attempt>,
}

impl RunnerHeadObservation {
    pub fn observe_pause(&mut self, pause: Option<RunnerHeadPause>, now: i64) {
        if let (Some(previous), Some(current)) = (&self.paused_run, &pause) {
            if previous.run_id == current.run_id
                && previous.waiting_send == current.waiting_send
                && (previous.reason == current.reason || current.waiting_send.is_some())
            {
                self.paused_run = pause;
                return;
            }
        }
        if let Some(previous) = self.paused_run.take().filter(|pause| {
            pause.waiting_send.is_some()
                || pause.is_account_limit()
                || pause.spending_wait().is_some()
        }) {
            crate::head_availability::close_account_pause(
                &mut self.account_pause_spans,
                previous.since_ms,
                now,
            );
        }
        self.paused_run = pause;
    }

    /// Whether the two readings differ at most in their intake cursor.
    pub fn same_apart_from_cursor(&self, other: &Self) -> bool {
        // Destructured so a new field must be added to this comparison.
        let Self {
            cursor: _,
            busy,
            current_run,
            paused_run,
            account_pause_spans,
            observed_at_ms,
            primary_registered,
            last_finished_run,
            last_turn_end_ms,
            recent_finished_runs,
            turn_end,
            latest_started_run,
            catalog_starts,
            account_wait_ends,
            last_account_wait_run,
            account_wait_continuation,
            outage,
            restart_cuts,
            safety_note,
            follow_newest,
        } = self;
        *busy == other.busy
            && *current_run == other.current_run
            && *paused_run == other.paused_run
            && *account_pause_spans == other.account_pause_spans
            && *observed_at_ms == other.observed_at_ms
            && *primary_registered == other.primary_registered
            && *last_finished_run == other.last_finished_run
            && *last_turn_end_ms == other.last_turn_end_ms
            && *recent_finished_runs == other.recent_finished_runs
            && *turn_end == other.turn_end
            && *latest_started_run == other.latest_started_run
            && *catalog_starts == other.catalog_starts
            && *account_wait_ends == other.account_wait_ends
            && *last_account_wait_run == other.last_account_wait_run
            && *account_wait_continuation == other.account_wait_continuation
            && *outage == other.outage
            && *restart_cuts == other.restart_cuts
            && *safety_note == other.safety_note
            && *follow_newest == other.follow_newest
    }

    /// This reading with the stored marks of what Routing said about its account wait, or `None`
    /// when it needs no change. The head's subscription saves its whole reading from memory, and
    /// only the inbox writes the marks, so such a save would remove them.
    fn keeping_routing_marks(&self, stored: &Self) -> Option<Self> {
        let stored = stored.account_wait_continuation.as_ref()?;
        let own = self
            .account_wait_continuation
            .as_ref()
            .filter(|wait| wait.run_id == stored.run_id)?;
        let block_seen = own.routing_block_seen || stored.routing_block_seen;
        let supply_changed = own.supply_changed_at_ms.max(stored.supply_changed_at_ms);
        if (block_seen, supply_changed) == (own.routing_block_seen, own.supply_changed_at_ms) {
            return None;
        }
        let mut kept = self.clone();
        let wait = kept.account_wait_continuation.as_mut()?;
        wait.routing_block_seen = block_seen;
        wait.supply_changed_at_ms = supply_changed;
        Some(kept)
    }

    /// Each run the reading names, once, in attribution order: the current
    /// run, the latest start, the last finish, then the retained earlier ones.
    fn named_runs(&self) -> Vec<&str> {
        let mut runs: Vec<&str> = Vec::new();
        for run in self
            .current_run
            .iter()
            .chain(self.latest_started_run.iter())
            .chain(self.last_finished_run.iter())
            .chain(self.recent_finished_runs.iter())
        {
            if !runs.contains(&run.as_str()) {
                runs.push(run);
            }
        }
        runs
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunnerHeadPause {
    pub run_id: String,
    /// The waiting send's ID. A send that has not started has an empty `run_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_send: Option<String>,
    pub reason: String,
    pub since_ms: i64,
    pub next_ms: Option<i64>,
}

impl RunnerHeadPause {
    pub fn paused_run_id(&self) -> Option<&str> {
        (self.waiting_send.is_none() && !self.run_id.is_empty()).then_some(self.run_id.as_str())
    }

    pub fn is_account_limit(&self) -> bool {
        self.reason == "account_limit"
    }

    pub fn spending_wait(&self) -> Option<prefrontal_core::spending_wait::SpendingWait> {
        prefrontal_core::spending_wait::SpendingWait::from_reason(&self.reason)
    }
}

/// Start order for catalog recovery, independent of finish order and activity.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RunnerHeadCatalogStarts {
    pub effective_run: Option<String>,
    pub unresolved: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub overflowed: bool,
}

/// A send that may have started the run, without its body or delivery request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerHeadCatalogSend {
    pub attempt_id: String,
    pub send_id: String,
    pub submission_id: Option<String>,
    pub run_id: Option<String>,
    pub(crate) refusal_json: Option<String>,
}

impl RunnerHeadCatalogSend {
    pub fn queued_refusal(&self) -> Option<Value> {
        use crate::inbox::head_catalog::{HeadCatalogRefusal, HeadCatalogRefusalProof};
        let refusal: HeadCatalogRefusal =
            serde_json::from_str(self.refusal_json.as_deref()?).ok()?;
        match refusal.proof {
            HeadCatalogRefusalProof::Queued { receipt, .. } if refusal.send_id == self.send_id => {
                Some(receipt)
            }
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RunnerHeadTurnEnd {
    pub run_id: String,
    /// The head read can observe a success before its queued stream boundary.
    pub completed_from_head: bool,
    pub position: Option<RunnerHeadTurnPosition>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RunnerHeadTurnPosition {
    pub incarnation: String,
    pub wal_seq: u64,
    pub sub_index: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RunnerHeadSafetyNote {
    pub blocked_run: String,
    /// The turn that the note started. When it is blocked as well, no second note follows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_run: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct RunnerHeadRestartCuts {
    /// The latest cut turn core decided about, whether or not it got a prompt.
    pub last_run: Option<String>,
    /// The cut turns that got a prompt since a turn last completed, oldest first.
    pub prompted: Vec<RunnerHeadRestartCut>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RunnerHeadRestartCut {
    pub run_id: String,
    pub reason: String,
    /// The session's last activity as the runner reported it with the cut. No
    /// runner reports when a turn ended, only that it was not before this.
    pub active_at_ms: i64,
    pub due_at_ms: i64,
}

/// Turns in a row that ended because the model's provider was overloaded or out of reach.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RunnerHeadOutage {
    /// When the first of these turns ended.
    pub since_ms: i64,
    /// How many continuations were posted for them.
    pub tries: u32,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunnerHeadAccountWait {
    pub run_id: String,
    pub due_at_ms: i64,
    /// The account's own reset, if `due_at_ms` is an earlier check. Until then the head goes on
    /// only once a block that Routing reported has ended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_resets_at_ms: Option<i64>,
    pub provider_code: String,
    pub account_ref: Option<String>,
    /// Scheduling selection at reservation, not the identity of the failed account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_wait_model"
    )]
    pub model: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_session: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_identity: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub residence_epoch: Option<i64>,
    /// Routing has reported a block during this wait. Before `account_resets_at_ms` only the end
    /// of such a block lets the head go on, so it has to outlast a restart and a new plan.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub routing_block_seen: bool,
    /// When Routing last said, during this wait, that the providers and accounts it can use have
    /// changed. From then on the head is checked without waiting for `due_at_ms`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supply_changed_at_ms: Option<i64>,
    /// The turn ended on an outage of the model's provider, not for want of an account. Its
    /// continuation goes out at `due_at_ms` without asking Routing, and holds nothing else back.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub outage: bool,
}

// An explicit null is the malformed value the send would carry, not an omitted model.
fn deserialize_wait_model<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Value>, D::Error> {
    serde::Deserialize::deserialize(deserializer).map(Some)
}

fn store_error(error: impl std::fmt::Display) -> CoreStoreError {
    CoreStoreError::new(error.to_string())
}

fn decode_observation(text: Option<String>) -> Result<RunnerHeadObservation, CoreStoreError> {
    match text {
        Some(text) => serde_json::from_str(&text).map_err(store_error),
        None => Ok(RunnerHeadObservation::default()),
    }
}

/// Recheck scratch-room membership under the post's write transaction, so an
/// invitation between module admission and append cannot leak a probe's post.
pub(crate) fn check_probe_room_post(
    connection: &rusqlite::Connection,
    room_id: &str,
) -> prefrontal_core::rooms::RoomStoreResult<()> {
    use prefrontal_core::rooms::{RoomStoreError, RoomStoreErrorCode};
    if let Some(probe) = mixed_room_probe(connection, Some(room_id), &[]).map_err(|_| {
        RoomStoreError::new(
            RoomStoreErrorCode::Storage,
            "Core couldn't check this room's members, so the post wasn't made.",
        )
    })? {
        return Err(probe.refusal(
            "A scenario probe can only post in rooms whose members are all in its scratch workspace.",
        ));
    }
    Ok(())
}

pub(crate) type ProbeRoomSeat<'a> = (&'a prefrontal_core::rooms::RoomIdentity, Option<&'a str>);

pub(crate) fn check_probe_room_membership(
    connection: &rusqlite::Connection,
    room_id: Option<&str>,
    proposed: &[ProbeRoomSeat<'_>],
) -> prefrontal_core::rooms::RoomStoreResult<()> {
    use prefrontal_core::rooms::{RoomStoreError, RoomStoreErrorCode};
    if let Some(probe) = mixed_room_probe(connection, room_id, proposed).map_err(|_| {
        RoomStoreError::new(
            RoomStoreErrorCode::Storage,
            "Core couldn't check this room's members, so the membership change wasn't made.",
        )
    })? {
        return Err(probe.refusal(format!(
            "{} is a test probe, so it can share a room only with members of its own test workspace.",
            probe.name,
        )));
    }
    Ok(())
}

struct RoomProbe {
    id: String,
    name: String,
}

impl RoomProbe {
    fn refusal(&self, message: impl Into<String>) -> prefrontal_core::rooms::RoomStoreError {
        use prefrontal_core::rooms::{RoomStoreError, RoomStoreErrorCode};
        RoomStoreError::new(RoomStoreErrorCode::Forbidden, message).with_detail(serde_json::json!({
            "reason": "probe_room_mix",
            "probe": self.name,
            "probe_agent_id": self.id,
        }))
    }
}

fn mixed_room_probe(
    connection: &rusqlite::Connection,
    room_id: Option<&str>,
    proposed: &[ProbeRoomSeat<'_>],
) -> rusqlite::Result<Option<RoomProbe>> {
    let proposed = serde_json::Value::Array(
        proposed
            .iter()
            .map(|(identity, agent)| {
                serde_json::json!([agent, identity.harness, identity.session_id])
            })
            .collect(),
    )
    .to_string();
    // Both stored and proposed seats use the same registry resolution. Heads
    // take their project's placement, not the workspace on their own row.
    let mut statement = connection.prepare_cached(&format!(
        "WITH seats(agent_id,harness,session_id) AS (
            SELECT agent_id,harness,session_id FROM room_members WHERE room_id=?1
            UNION ALL
            SELECT json_extract(value,'$[0]'),json_extract(value,'$[1]'),json_extract(value,'$[2]')
              FROM json_each(?2)
         )
         SELECT a.agent_id,a.name,CASE WHEN a.terminal_reason IS NULL THEN {} ELSE NULL END,
                COALESCE(b.probe,EXISTS(SELECT 1 FROM runner_head_probe_retry r WHERE r.agent_id=a.agent_id))
         FROM seats m LEFT JOIN agent a ON a.agent_id=COALESCE(m.agent_id,
             (SELECT CASE WHEN COUNT(*)=1 THEN MIN(candidate.agent_id) END FROM agent candidate
              WHERE candidate.residence_harness=m.harness
                AND json_extract(candidate.residence_address_json,'$.session')=m.session_id
                AND candidate.terminal_reason IS NULL))
         LEFT JOIN runner_head_binding b ON b.agent_id=a.agent_id",
        crate::agent_identity_replica::placement_workspace_sql("a"),
    ))?;
    let members = statement
        .query_map(rusqlite::params![room_id, proposed], |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, bool>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let Some((Some(id), Some(name), workspace, _)) = members.iter().find(|(_, _, _, probe)| *probe)
    else {
        return Ok(None);
    };
    let mixed = workspace.is_none()
        || members
            .iter()
            .any(|(id, _, member_workspace, _)| id.is_none() || member_workspace != workspace);
    Ok(mixed.then(|| RoomProbe {
        id: id.clone(),
        name: name.clone(),
    }))
}

fn ensure_observation_row(conn: &rusqlite::Connection, agent_id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO runner_head_observation(agent_id) VALUES (?1)",
        [agent_id],
    )?;
    Ok(())
}

/// Per runner head, the binding under which this process last saved its
/// observation; see `record_runner_head_observation`.
pub(crate) type AttributedBindings = std::sync::Mutex<HashMap<String, String>>;

/// A fleet has tens of heads; past this many entries the map starts over, which
/// only makes each head's next save offer all its runs again.
const ATTRIBUTED_BINDINGS_LIMIT: usize = 4096;

/// The binding fields an observation save is checked against. A plan change,
/// a new runner or a new adoption gives a different key.
fn attributed_binding_key(binding: &RunnerHeadBinding) -> String {
    serde_json::json!([
        binding.runner_module,
        binding.harness,
        binding.native_session,
        binding.adopted_at_ms,
        binding.project_root,
        binding.plan_identity,
    ])
    .to_string()
}

impl AlfonsoCoreStore {
    /// A binding without a saved observation has no known activity or stream position.
    pub fn runner_head_observation(
        &self,
        agent_id: &str,
    ) -> Result<RunnerHeadObservation, CoreStoreError> {
        let text: Option<String> = self
            .with_read(|connection| {
                connection
                    .query_row(
                        "SELECT observation_json FROM runner_head_observation WHERE agent_id=?1",
                        [agent_id],
                        |row| row.get(0),
                    )
                    .optional()
            })
            .map_err(store_error)?;
        decode_observation(text)
    }

    /// A replaced or released binding cannot accept frames from its old stream.
    ///
    /// A save attributes only the runs it newly names. The intake cursor moves
    /// with every streamed frame, so most saves name exactly the runs the
    /// stored observation names, and recording those again would change no
    /// attribution fact. The stored observation's runs count as recorded only
    /// when this process saved it under the same binding: after a restart or a
    /// binding change, the first save offers every run it names, so runs carried
    /// over from an earlier runner are still attributed to the new session.
    pub fn record_runner_head_observation(
        &self,
        binding: &RunnerHeadBinding,
        observation: &RunnerHeadObservation,
    ) -> Result<bool, CoreStoreError> {
        let json = serde_json::to_string(observation)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        let current = |connection: &rusqlite::Connection| {
            connection
                .query_row(
                    RUNNER_HEAD_OBSERVATION_CURRENT_SQL,
                    params![
                        binding.agent_id,
                        binding.runner_module,
                        binding.harness,
                        binding.native_session,
                        binding.adopted_at_ms,
                        binding.project_root,
                        binding.plan_identity
                    ],
                    |row| row.get::<_, String>(0),
                )
                .optional()
        };
        match self.with_read(current)? {
            None => return Ok(false),
            Some(stored) if stored == json => return Ok(true),
            Some(_) => {}
        }
        let binding_key = attributed_binding_key(binding);
        let same_binding = self
            .runner_head_attributed_bindings
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&binding.agent_id)
            == Some(&binding_key);
        let saved = self
            .with_conn(|connection| {
                let tx = rusqlite::Transaction::new_unchecked(
                    connection,
                    rusqlite::TransactionBehavior::Immediate,
                )?;
                // Adoption and release can race the reader. Recheck the binding before
                // publishing, and accept a concurrent identical observation as a no-op.
                let Some(stored) = current(&tx)? else {
                    return Ok(None);
                };
                if stored == json {
                    tx.commit()?;
                    return Ok(Some((false, false)));
                }
                let stored_json = stored;
                if stored_json.is_empty() {
                    ensure_observation_row(&tx, &binding.agent_id)?;
                }
                let stored = serde_json::from_str::<RunnerHeadObservation>(&stored_json).ok();
                let mut kept = stored
                    .as_ref()
                    .and_then(|stored| observation.keeping_routing_marks(stored));
                // Only recovery changes this continuation; subscription readings can
                // be older than a bind, retry or completed adoption.
                if let Some(stored) = &stored {
                    if observation.follow_newest != stored.follow_newest {
                        kept.get_or_insert_with(|| observation.clone())
                            .follow_newest = stored.follow_newest.clone();
                    }
                }
                let observation = kept.as_ref().unwrap_or(observation);
                let kept_json = kept
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
                let json = kept_json.as_ref().unwrap_or(&json);
                if stored_json == *json {
                    tx.commit()?;
                    return Ok(Some((false, false)));
                }
                // The intake cursor moves with every streamed frame and no inbox rule
                // reads it. Any other field may change an inbox decision, so only those
                // changes count as inbox input; the table itself is not an inbox input.
                let wakes_inbox = stored
                    .as_ref()
                    .is_none_or(|stored| !stored.same_apart_from_cursor(observation));
                tx.execute(
                    "UPDATE runner_head_observation SET observation_json=?2 WHERE agent_id=?1",
                    params![binding.agent_id, json],
                )?;
                if let Some(run) = observation.latest_started_run.as_deref().filter(|run| {
                    !run.is_empty()
                        && stored
                            .as_ref()
                            .and_then(|old| old.latest_started_run.as_deref())
                            != Some(*run)
                }) {
                    // A fresh run is enough to lift a decline; don't wait for it to finish.
                    crate::inbox::release_spending_decline_on_start(&tx, &binding.agent_id, run)?;
                }
                let recorded = stored
                    .as_ref()
                    .filter(|_| same_binding)
                    .map(RunnerHeadObservation::named_runs)
                    .unwrap_or_default();
                let new_runs: Vec<String> = observation
                    .named_runs()
                    .into_iter()
                    .filter(|run| !recorded.contains(run))
                    .map(str::to_owned)
                    .collect();
                if !new_runs.is_empty() {
                    crate::attribution::record_head_runs(
                        &tx,
                        &binding.agent_id,
                        new_runs,
                        crate::now_ms(),
                    )?;
                }
                tx.commit()?;
                Ok(Some((true, wakes_inbox)))
            })
            .map_err(store_error)?;
        let Some((written, wakes_inbox)) = saved else {
            return Ok(false);
        };
        if written && !same_binding {
            let mut bindings = self
                .runner_head_attributed_bindings
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if bindings.len() >= ATTRIBUTED_BINDINGS_LIMIT
                && !bindings.contains_key(&binding.agent_id)
            {
                bindings.clear();
            }
            bindings.insert(binding.agent_id.clone(), binding_key);
        }
        if wakes_inbox {
            self.inbox_changed_for(&crate::inbox::InboxTarget::Head(binding.agent_id.clone()));
        }
        Ok(true)
    }

    /// Adopted Thalamus bindings for nonterminal heads, including temporarily
    /// offline heads, without their models and plans.
    pub fn diagnostics_runner_head_bindings(
        &self,
    ) -> Result<Vec<RunnerHeadSubscriptionBinding>, CoreStoreError> {
        self.with_read(|conn| {
            let mut statement = conn.prepare_cached(DIAGNOSTICS_RUNNER_HEADS_SQL)?;
            let rows = statement.query_map([], RunnerHeadSubscriptionBinding::from_row)?;
            rows.collect()
        })
        .map_err(store_error)
    }

    /// Adopted bindings whose nonretired agents still have the bound live residence.
    pub fn live_runner_head_subscription_bindings(
        &self,
    ) -> Result<Vec<RunnerHeadSubscriptionBinding>, CoreStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare_cached(LIVE_RUNNER_HEAD_SUBSCRIPTION_SQL)?;
            let harnesses =
                serde_json::json!(crate::agent_registry::THALAMUS_RUNNER_HEAD_HARNESSES)
                    .to_string();
            let rows = statement.query_map([harnesses], RunnerHeadSubscriptionBinding::from_row)?;
            rows.collect()
        })
        .map_err(store_error)
    }

    /// Read live adopted bindings, observations, and board idle bits from one snapshot.
    pub fn live_runner_head_board_liveness_inputs(
        &self,
    ) -> Result<Vec<BoardRunnerLivenessInput>, CoreStoreError> {
        let sql = format!(
            "WITH live AS ({LIVE_RUNNER_HEAD_SUBSCRIPTION_SQL})
             SELECT b.*, o.observation_json, i.last_observed_idle
             FROM live b LEFT JOIN runner_head_observation o ON o.agent_id=b.agent_id
             LEFT JOIN board_enforcement_state i ON i.session_id=b.native_session
             ORDER BY b.agent_id"
        );
        let rows = self.with_read(|conn| {
            let mut statement = conn.prepare_cached(&sql)?;
            let harnesses =
                serde_json::json!(crate::agent_registry::THALAMUS_RUNNER_HEAD_HARNESSES)
                    .to_string();
            let rows = statement.query_map([harnesses], |row| {
                Ok((
                    RunnerHeadSubscriptionBinding::from_row(row)?,
                    row.get::<_, Option<String>>(7),
                    row.get::<_, Option<bool>>(8),
                ))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        // Decode after returning the reader. A bad observation only affects its own head.
        Ok(rows
            .into_iter()
            .map(
                |(binding, text, last_observed_idle)| BoardRunnerLivenessInput {
                    binding,
                    observation: text.map_err(store_error).and_then(decode_observation),
                    last_observed_idle,
                },
            )
            .collect())
    }

    /// Skip a quiet head; recheck a possible transition or missing row under the writer.
    pub fn record_board_runner_idle(
        &self,
        input: &BoardRunnerLivenessInput,
        is_idle: bool,
        observed_at: i64,
    ) -> Result<Option<BoardIdleTransition>, ManagerStoreError> {
        let was_idle = input
            .last_observed_idle
            .as_ref()
            .map_err(|error| ManagerStoreError(error.to_string()))?;
        if *was_idle == Some(is_idle) {
            return Ok(None);
        }
        self.observe_board_idle_with_writer(&input.binding.native_session, is_idle, observed_at)
    }

    /// Adopted bindings whose nonretired agents still have the bound live residence.
    pub fn live_runner_head_bindings(&self) -> Result<Vec<RunnerHeadBinding>, CoreStoreError> {
        self.live_runner_head_binding_rows()?
            .into_iter()
            .map(RunnerHeadBindingRow::decode)
            .collect()
    }

    /// The bindings `live_runner_head_bindings` returns, without reading their
    /// plans: a pass that reads every live head often should load a whole
    /// binding only for a head it acts on.
    pub fn live_runner_head_binding_summaries(
        &self,
    ) -> Result<Vec<RunnerHeadBindingSummary>, CoreStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare_cached(LIVE_RUNNER_HEAD_SUMMARY_SQL)?;
            let rows = statement.query_map([], |row| {
                Ok(RunnerHeadBindingSummary {
                    agent_id: row.get(0)?,
                    runner_module: row.get(1)?,
                    harness: row.get(2)?,
                    native_session: row.get(3)?,
                    project_root: row.get(4)?,
                    model_json: row.get(5)?,
                    plan_identity: row.get(6)?,
                    adopted_at_ms: row.get(7)?,
                })
            })?;
            rows.filter(|row| {
                row.as_ref().map_or(true, |row| {
                    crate::agent_registry::ResidenceHarness::parse(&row.harness).is_some()
                })
            })
            .collect()
        })
        .map_err(store_error)
    }

    fn live_runner_head_binding_rows(&self) -> Result<Vec<RunnerHeadBindingRow>, CoreStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare_cached(LIVE_RUNNER_HEAD_BINDING_SQL)?;
            let rows = statement.query_map([], RunnerHeadBindingRow::read)?;
            rows.filter(|row| {
                row.as_ref().map_or(true, |row| {
                    crate::agent_registry::ResidenceHarness::parse(&row.harness).is_some()
                })
            })
            .collect()
        })
        .map_err(store_error)
    }

    /// Ownership survives later resets because the current binding may no
    /// longer name the session whose owner is being checked.
    pub fn runner_head_probe_broca_session_owner(
        &self,
        session: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT agent_id FROM runner_head_probe_broca_session WHERE native_session=?1",
                    [session],
                    |row| row.get(0),
                )
                .optional()
        })
        .map_err(store_error)
    }

    /// Record the plan core composed for a head. A new plan identity clears
    /// the host start and adoption marks, because the runner must confirm the
    /// new plan before core treats it as applied. A different runner, harness or
    /// session also needs fresh confirmations, even for the same plan bytes.
    /// A live head's board is registered in the binding transaction, before a
    /// runner's first turn or asynchronous adoption can need operator authority.
    pub fn record_runner_head_plan(
        &self,
        binding: &RunnerHeadBinding,
        now_ms: i64,
    ) -> Result<RunnerHeadBinding, CoreStoreError> {
        self.record_runner_head_plan_mode(binding, false, now_ms)
    }

    /// Probe mode is sticky across plan replacements, including session moves.
    pub fn record_runner_head_plan_mode(
        &self,
        binding: &RunnerHeadBinding,
        probe: bool,
        now_ms: i64,
    ) -> Result<RunnerHeadBinding, CoreStoreError> {
        self.record_typed_runner_head_plan_mode(binding, probe, now_ms)
            .map_err(store_error)
    }

    /// Admit the plan and its generation-zero journal entry in one transaction.
    pub fn record_typed_runner_head_plan_mode(
        &self,
        binding: &RunnerHeadBinding,
        probe: bool,
        now_ms: i64,
    ) -> Result<RunnerHeadBinding, RunnerHeadAdmissionError> {
        self.record_rechecked_runner_head_plan_mode(binding, probe, now_ms, None, None)
    }

    pub fn record_rechecked_runner_head_plan_mode(
        &self,
        binding: &RunnerHeadBinding,
        probe: bool,
        now_ms: i64,
        guard: Option<&crate::catalog_plan::Guard>,
        routes: Option<crate::runner_head_typed::RouteProjection>,
    ) -> Result<RunnerHeadBinding, RunnerHeadAdmissionError> {
        self.record_started_runner_head_plan(binding, probe, now_ms, guard, routes, None)
    }

    /// Like [`Self::record_rechecked_runner_head_plan_mode`], and in the same
    /// transaction the providers that a new session's plan goes without.
    pub fn record_started_runner_head_plan(
        &self,
        binding: &RunnerHeadBinding,
        probe: bool,
        now_ms: i64,
        guard: Option<&crate::catalog_plan::Guard>,
        routes: Option<crate::runner_head_typed::RouteProjection>,
        absences: Option<
            std::collections::BTreeMap<String, crate::runner_head_typed::ProviderAbsence>,
        >,
    ) -> Result<RunnerHeadBinding, RunnerHeadAdmissionError> {
        let plan =
            crate::runner_head_typed::PreparedPlan::new(&binding.plan_identity, &binding.plan)?
                .with_route_projection(routes)
                .with_absences(absences);
        self.record_runner_head_plan_mode_inner(binding, probe, now_ms, &plan, guard)
    }

    fn record_runner_head_plan_mode_inner(
        &self,
        binding: &RunnerHeadBinding,
        probe: bool,
        now_ms: i64,
        typed: &crate::runner_head_typed::PreparedPlan,
        guard: Option<&crate::catalog_plan::Guard>,
    ) -> Result<RunnerHeadBinding, RunnerHeadAdmissionError> {
        let model = serde_json::to_string(&binding.model).map_err(store_error)?;
        let inbox_changed = self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let projection = self.read_catalog_projection();
            if let Some(guard) = guard {
                if !self.check_catalog_plan(&tx, &binding.agent_id, guard, *projection)? {
                    return Ok(None);
                }
            }
            let inbox_changed =
                Self::record_runner_head_plan_tx(&tx, binding, probe, typed, &model, now_ms)?;
            if let Some(guard) = guard {
                crate::catalog_plan::apply(&tx, &binding.agent_id, 0, 0, guard, now_ms)?;
            }
            tx.commit()?;
            Ok(Some(inbox_changed))
        })?;
        let inbox_changed = inbox_changed.ok_or(RunnerHeadAdmissionError::ConfigurationChanged)?;
        if inbox_changed {
            self.inbox_changed_for(&crate::inbox::InboxTarget::Head(binding.agent_id.clone()));
        }
        self.runner_head_binding(&binding.agent_id)?
            .ok_or_else(|| store_error("runner head binding vanished after its write").into())
    }

    pub(crate) fn record_runner_head_plan_tx(
        tx: &rusqlite::Connection,
        binding: &RunnerHeadBinding,
        probe: bool,
        typed: &crate::runner_head_typed::PreparedPlan,
        model: &str,
        now_ms: i64,
    ) -> rusqlite::Result<bool> {
        crate::agent_move::refuse_released(tx, &binding.agent_id)?;
        if crate::agent_move::reserved(tx, &binding.agent_id)? {
            return Err(crate::StoreRefusal::AgentMoveFrozen.error());
        }
        let previous = crate::runner_head_typed::admission_incarnation_conn(tx, binding)?;
        let plan = typed.full_json();
        let old_selection = tx
            .query_row(
                "SELECT runner_module, harness, native_session, plan_identity,
                    CASE WHEN json_valid(plan_json) THEN
                        CASE WHEN json_type(plan_json, '$.model') IS NULL THEN model_json
                             ELSE plan_json -> '$.model' END
                    END
             FROM runner_head_binding WHERE agent_id=?1",
                [&binding.agent_id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, Option<String>>(4)?,
                    ))
                },
            )
            .optional()?;
        if let Some((runner, harness, session, _, _)) = &old_selection {
            let same_session = harness == &binding.harness && session == &binding.native_session;
            if !same_session || runner != &binding.runner_module {
                let old: Option<String> = tx
                    .query_row(
                        "SELECT observation_json FROM runner_head_observation WHERE agent_id=?1",
                        [&binding.agent_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                if let Some(old) = old {
                    // A chat replacement can recover from an unreadable old observation.
                    let mut old: RunnerHeadObservation =
                        serde_json::from_str(&old).unwrap_or_default();
                    old.observe_pause(None, now_ms);
                    // A different runner cannot reuse the stream position. For the same
                    // session, keep the head registered and don't repeat completed-run effects.
                    let reset = RunnerHeadObservation {
                        primary_registered: same_session && old.primary_registered,
                        last_finished_run: old.last_finished_run.filter(|_| same_session),
                        recent_finished_runs: if same_session {
                            old.recent_finished_runs
                        } else {
                            Vec::new()
                        },
                        account_pause_spans: old.account_pause_spans,
                        ..Default::default()
                    };
                    let json = serde_json::to_string(&reset).map_err(|error| {
                        rusqlite::Error::ToSqlConversionFailure(Box::new(error))
                    })?;
                    tx.execute(
                        "UPDATE runner_head_observation SET observation_json=?2 WHERE agent_id=?1",
                        params![binding.agent_id, json],
                    )?;
                }
            }
        }
        let inbox_changed =
            old_selection.is_none_or(|(runner, harness, session, identity, selected)| {
                runner != binding.runner_module
                    || harness != binding.harness
                    || session != binding.native_session
                    || identity != binding.plan_identity
                    || selected.and_then(|selected| serde_json::from_str::<Value>(&selected).ok())
                        != serde_json::from_str::<Value>(plan)
                            .ok()
                            .zip(serde_json::from_str::<Value>(model).ok())
                            .map(|(plan, model)| {
                                crate::runner_head_typed::plan_model(&plan, &model).clone()
                            })
            });
        tx.execute(
            "UPDATE head_reader_lease SET runner_cleanup_pending=0,
                        end_reason=CASE WHEN ended_at IS NULL THEN 'head_moved' ELSE end_reason END,
                        ended_at=COALESCE(ended_at,?4)
                    WHERE agent_id=?1 AND (runner_module<>?2 OR native_session<>?3)
                        AND (ended_at IS NULL OR runner_cleanup_pending=1)",
            params![
                binding.agent_id,
                binding.runner_module,
                binding.native_session,
                now_ms
            ],
        )?;
        tx.execute(
                "INSERT INTO runner_head_binding(agent_id, runner_module, harness, native_session,
                     project_root, model_json, plan_json, plan_identity, created_at_ms, updated_at_ms, probe,
                     system_append, auth_json, threads)
                  VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9,
                     MAX(?10, EXISTS(SELECT 1 FROM runner_head_probe_retry WHERE agent_id=?1)),
                     (SELECT system_append FROM runner_head_probe_retry WHERE agent_id=?1),
                     (SELECT auth_json FROM runner_head_probe_retry WHERE agent_id=?1),
                     COALESCE((SELECT threads FROM runner_head_probe_retry WHERE agent_id=?1), 0))
                  ON CONFLICT(agent_id) DO UPDATE SET
                     runner_module = excluded.runner_module,
                     harness = excluded.harness,
                     native_session = excluded.native_session,
                      project_root = excluded.project_root,
                      model_json = excluded.model_json,
                     plan_json = excluded.plan_json,
                     host_started_at_ms = CASE WHEN runner_module = excluded.runner_module
                         AND harness = excluded.harness AND native_session = excluded.native_session
                         AND plan_identity = excluded.plan_identity
                         THEN host_started_at_ms ELSE NULL END,
                     adopted_at_ms = CASE WHEN runner_module = excluded.runner_module
                         AND harness = excluded.harness AND native_session = excluded.native_session
                         AND plan_identity = excluded.plan_identity
                         THEN adopted_at_ms ELSE NULL END,
                      plan_identity = excluded.plan_identity,
                      probe = MAX(probe, excluded.probe),
                     updated_at_ms = excluded.updated_at_ms",
                params![
                    binding.agent_id,
                    binding.runner_module,
                    binding.harness,
                    binding.native_session,
                    binding.project_root,
                    model,
                    plan,
                    binding.plan_identity,
                    now_ms,
                    probe,
                ],
            )?;
        crate::runner_head_typed::initialize_admission_conn(
            tx,
            &binding.agent_id,
            previous,
            typed,
        )?;
        tx.execute(
            "DELETE FROM runner_head_probe_retry WHERE agent_id=?1",
            [&binding.agent_id],
        )?;
        ensure_observation_row(tx, &binding.agent_id)?;
        Ok(inbox_changed)
    }

    pub fn runner_head_is_probe(&self, agent_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT probe FROM runner_head_binding WHERE agent_id=?1
                     UNION ALL SELECT 1 FROM runner_head_probe_retry WHERE agent_id=?1 LIMIT 1",
                    [agent_id],
                    |row| row.get(0),
                )
                .optional()
        })
        .map(|value| value.unwrap_or(false))
        .map_err(store_error)
    }

    /// A refused probe start has no operational binding, but can be started again.
    pub fn runner_head_probe_retry_binding(
        &self,
        agent_id: &str,
    ) -> Result<Option<RunnerHeadBinding>, CoreStoreError> {
        let saved: Option<String> = self.with_read(|connection| {
            connection.query_row(
                "SELECT binding_json FROM runner_head_probe_retry WHERE agent_id=?1
                 AND NOT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NOT NULL)",
                [agent_id], |row| row.get(0),
            ).optional()
        }).map_err(store_error)?;
        saved
            .map(|json| serde_json::from_str(&json).map_err(store_error))
            .transpose()
    }

    pub fn runner_head_system_append(
        &self,
        agent_id: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT system_append FROM runner_head_binding WHERE agent_id=?1 AND probe=1
                     UNION ALL SELECT system_append FROM runner_head_probe_retry WHERE agent_id=?1 LIMIT 1",
                    [agent_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()
        })
        .map(Option::flatten)
        .map_err(store_error)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_runner_head_system_append(
        &self,
        agent_id: &str,
        system_append: Option<&str>,
    ) -> Result<(), CoreStoreError> {
        let changed = self
            .with_conn(|connection| {
                crate::agent_move::refuse_released(connection, agent_id)?;
                let changed = connection.execute(
                    "UPDATE runner_head_binding SET system_append=?2 WHERE agent_id=?1 AND probe=1",
                    params![agent_id, system_append],
                )?;
                if changed == 0 {
                    connection.execute(
                        "UPDATE runner_head_probe_retry SET system_append=?2 WHERE agent_id=?1",
                        params![agent_id, system_append],
                    )
                } else {
                    Ok(changed)
                }
            })
            .map_err(store_error)?;
        if changed != 1 {
            return Err(store_error(
                "only a scenario probe's runner binding can hold a system appendix, and this agent has none",
            ));
        }
        Ok(())
    }

    pub fn runner_head_threads(&self, agent_id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT threads FROM runner_head_binding WHERE agent_id=?1 AND probe=1
                     UNION ALL SELECT threads FROM runner_head_probe_retry WHERE agent_id=?1 LIMIT 1",
                    [agent_id],
                    |row| row.get(0),
                )
                .optional()
        })
        .map(|threads| threads.unwrap_or(false))
        .map_err(store_error)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_runner_head_threads(
        &self,
        agent_id: &str,
        threads: bool,
    ) -> Result<(), CoreStoreError> {
        let changed = self
            .with_conn(|connection| {
                crate::agent_move::refuse_released(connection, agent_id)?;
                let changed = connection.execute(
                    "UPDATE runner_head_binding SET threads=?2 WHERE agent_id=?1 AND probe=1",
                    params![agent_id, threads],
                )?;
                if changed == 0 {
                    connection.execute(
                        "UPDATE runner_head_probe_retry SET threads=?2 WHERE agent_id=?1",
                        params![agent_id, threads],
                    )
                } else {
                    Ok(changed)
                }
            })
            .map_err(store_error)?;
        if changed != 1 {
            return Err(store_error("threads requires a scenario probe binding"));
        }
        Ok(())
    }

    pub fn runner_head_auth(&self, agent_id: &str) -> Result<Option<Value>, CoreStoreError> {
        let auth = self
            .with_read(|connection| {
                connection
                    .query_row(
                        "SELECT auth_json FROM runner_head_binding WHERE agent_id=?1 AND probe=1
                         UNION ALL SELECT auth_json FROM runner_head_probe_retry WHERE agent_id=?1 LIMIT 1",
                        [agent_id],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .optional()
            })
            .map_err(store_error)?
            .flatten();
        auth.map(|json| serde_json::from_str(&json).map_err(store_error))
            .transpose()
    }

    pub fn scenario_route(&self, agent_id: &str) -> Result<Option<Value>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT routing_json FROM scenario_route WHERE agent_id=?1",
                [agent_id],
                |r| r.get::<_, String>(0),
            )
            .optional()
        })?
        .map(|raw| serde_json::from_str(&raw).map_err(store_error))
        .transpose()
    }

    /// Replacing a probe decision and queuing its final report are one write so
    /// a restart cannot lose the report or resume a decision already settled.
    pub fn replace_scenario_route(
        &self,
        agent_id: &str,
        route: Option<&Value>,
        previous_end: Option<&str>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let route = route
            .map(serde_json::to_string)
            .transpose()
            .map_err(store_error)?;
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            crate::agent_move::refuse_released(&tx, agent_id)?;
            let previous: Option<String> = tx.query_row("SELECT json_extract(routing_json,'$.decisionID') FROM scenario_route WHERE agent_id=?1", [agent_id], |r| r.get(0)).optional()?;
            if let Some(decision) = previous {
                let end = previous_end.ok_or(rusqlite::Error::InvalidQuery)?;
                crate::routing_report::end_conn(&tx, &decision, &format!("scenario:{decision}"), agent_id, end, now, 0, false)?;
            }
            if let Some(route) = route {
                tx.execute("INSERT INTO routing_report_decision(decision_id,project_id,selected_at_ms)
                    VALUES(json_extract(?1,'$.decisionID'),json_extract(?1,'$.project_id'),?2)
                    ON CONFLICT(decision_id) DO NOTHING", params![route,now])?;
                let changed = tx.execute("INSERT INTO scenario_route(agent_id,routing_json)
                    SELECT ?1,?2 WHERE EXISTS(SELECT 1 FROM runner_head_binding WHERE agent_id=?1 AND probe=1)
                    OR EXISTS(SELECT 1 FROM runner_head_probe_retry WHERE agent_id=?1)
                    ON CONFLICT(agent_id) DO UPDATE SET routing_json=excluded.routing_json", params![agent_id,route])?;
                if changed != 1 { return Err(rusqlite::Error::QueryReturnedNoRows); }
            } else {
                tx.execute("DELETE FROM scenario_route WHERE agent_id=?1", [agent_id])?;
            }
            tx.commit()
        }).map_err(store_error)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_runner_head_auth(
        &self,
        agent_id: &str,
        auth: Option<&Value>,
    ) -> Result<(), CoreStoreError> {
        let auth = auth
            .map(serde_json::to_string)
            .transpose()
            .map_err(store_error)?;
        let changed = self
            .with_conn(|connection| {
                crate::agent_move::refuse_released(connection, agent_id)?;
                let changed = connection.execute(
                    "UPDATE runner_head_binding SET auth_json=?2 WHERE agent_id=?1 AND probe=1",
                    params![agent_id, auth],
                )?;
                if changed == 0 {
                    connection.execute(
                        "UPDATE runner_head_probe_retry SET auth_json=?2 WHERE agent_id=?1",
                        params![agent_id, auth],
                    )
                } else {
                    Ok(changed)
                }
            })
            .map_err(store_error)?;
        if changed != 1 {
            return Err(store_error(
                "Only a scenario probe's runner binding can hold auth.",
            ));
        }
        Ok(())
    }

    pub fn record_runner_head_probe_call(
        &self,
        agent_id: &str,
        tool: &str,
        arguments: &Value,
        called_at_ms: i64,
    ) -> Result<i64, CoreStoreError> {
        let arguments = serde_json::to_string(arguments).map_err(store_error)?;
        self.with_conn(|connection| {
            connection.execute("INSERT INTO runner_head_probe_call(agent_id,tool,arguments_json,called_at_ms) SELECT agent_id,?2,?3,?4 FROM runner_head_binding WHERE agent_id=?1 AND probe=1", params![agent_id, tool, arguments, called_at_ms])?;
            if connection.changes() != 1 { return Err(rusqlite::Error::QueryReturnedNoRows); }
            Ok(connection.last_insert_rowid())
        }).map_err(store_error)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn runner_head_probe_calls(
        &self,
        agent_id: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<Value>, CoreStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare("SELECT seq,tool,arguments_json,called_at_ms FROM runner_head_probe_call WHERE agent_id=?1 AND seq>?2 ORDER BY seq LIMIT ?3")?;
            let calls = statement.query_map(params![agent_id, after, crate::sql_int::bind(limit.min(1000))?], |row| {
                let arguments: String = row.get(2)?;
                Ok(serde_json::json!({"seq":row.get::<_,i64>(0)?, "tool":row.get::<_,String>(1)?, "arguments":serde_json::from_str::<Value>(&arguments).map_err(|error| rusqlite::Error::FromSqlConversionFailure(2,rusqlite::types::Type::Text,Box::new(error)))?, "time":row.get::<_,i64>(3)?}))
            })?.collect();
            calls
        }).map_err(store_error)
    }

    /// Discard only the unconfirmed binding whose host start was refused.
    /// Per-session refresh evidence and observations cascade with the binding.
    /// Undo any temporary do-not-disturb setting installed for the start,
    /// unless the user has since changed it.
    ///
    /// Keep the residence, scope and board as a reusable session reservation:
    /// the runner created nothing, so the next start can compose a new plan
    /// for the same session without moving the head again or orphaning its board.
    /// Probe settings survive separately; they must not route deliveries to a
    /// session whose host start the runner refused.
    pub fn discard_refused_runner_head_start(
        &self,
        binding: &RunnerHeadBinding,
        hold_until_ms: Option<i64>,
        previous_hold_until_ms: Option<i64>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let model = serde_json::to_string(&binding.model).map_err(store_error)?;
        let saved_binding = serde_json::to_string(binding).map_err(store_error)?;
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            crate::agent_move::refuse_released(&tx, &binding.agent_id)?;
            if crate::agent_move::reserved(&tx, &binding.agent_id)? {
                return Err(crate::StoreRefusal::AgentMoveFrozen.error());
            }
            let settings = tx.query_row(
                "SELECT system_append, auth_json, threads FROM runner_head_binding WHERE agent_id=?1 AND probe=1",
                [&binding.agent_id], |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, bool>(2)?)),
            ).optional()?;
            let candidates = crate::runner_head_typed::discard_candidates_conn(&tx, &binding.agent_id)?;
            let deleted = tx.execute(
                "DELETE FROM runner_head_binding WHERE agent_id=?1 AND runner_module=?2
                 AND harness=?3 AND native_session=?4 AND plan_identity=?5
                 AND project_root=?6 AND model_json=?7
                 AND host_started_at_ms IS NULL AND adopted_at_ms IS NULL",
                params![binding.agent_id, binding.runner_module, binding.harness,
                    binding.native_session, binding.plan_identity, binding.project_root,
                    model],
            )? == 1;
            if deleted {
                candidates.collect(&tx)?;
                if let Some((system_append, auth, threads)) = settings {
                    tx.execute(
                        "INSERT OR REPLACE INTO runner_head_probe_retry(agent_id, binding_json, system_append, auth_json, threads) VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![binding.agent_id, saved_binding, system_append, auth, threads],
                    )?;
                }
                if let Some(until) = hold_until_ms {
                    let current: Option<i64> = tx.query_row(
                        "SELECT until_ms FROM inbox_dnd_layer WHERE layer='user_agent' AND agent_id=?1",
                        [&binding.agent_id], |row| row.get::<_, Option<i64>>(0),
                    ).optional()?.flatten();
                    if current == Some(until) {
                        let key = crate::inbox::DndLayerKey::UserAgent(binding.agent_id.clone());
                        let restored = match previous_hold_until_ms.filter(|previous| *previous > now) {
                            Some(previous) => Self::inbox_dnd_set_tx(&tx, &key, previous, now)?.is_ok(),
                            None => false,
                        };
                        if !restored {
                            Self::inbox_dnd_clear_tx(&tx, &key, now)?;
                        }
                    }
                }
            }
            tx.commit()?;
            Ok(deleted)
        }).map_err(store_error)
    }

    /// Mark that the runner confirmed the host start of `plan_identity`. A
    /// mark for a plan the row no longer holds changes nothing.
    pub fn mark_runner_head_host_started(
        &self,
        agent_id: &str,
        plan_identity: &str,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.mark_runner_head(agent_id, plan_identity, "host_started_at_ms", now_ms)
    }

    /// Mark that the runner confirmed core as the session's owner under
    /// `plan_identity`.
    pub fn mark_runner_head_adopted(
        &self,
        agent_id: &str,
        plan_identity: &str,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.mark_runner_head(agent_id, plan_identity, "adopted_at_ms", now_ms)
    }

    fn mark_runner_head(
        &self,
        agent_id: &str,
        plan_identity: &str,
        column: &'static str,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|connection| {
            let tx = crate::board_generations::transaction(connection)?;
            let changed = Self::mark_runner_head_tx(&tx, agent_id, plan_identity, column, now_ms)?;
            tx.commit()?;
            Ok(changed)
        })
        .map_err(store_error)
    }

    pub(crate) fn mark_runner_head_tx(
        tx: &rusqlite::Connection,
        agent_id: &str,
        plan_identity: &str,
        column: &'static str,
        now_ms: i64,
    ) -> rusqlite::Result<bool> {
        let changed = tx.execute(
            &format!(
                "UPDATE runner_head_binding SET {column} = COALESCE({column}, ?3), updated_at_ms = ?3
                 WHERE agent_id = ?1 AND plan_identity = ?2
                   AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=?1 AND a.terminal_reason IS NOT NULL)"
            ),
            params![agent_id, plan_identity, now_ms],
        )? == 1;
        if changed && column == "adopted_at_ms" {
            crate::attribution::record_head(tx, agent_id, now_ms)?;
        }
        Ok(changed)
    }

    pub fn runner_head_plan_key(
        &self,
        agent_id: &str,
    ) -> Result<Option<RunnerHeadPlanKey>, CoreStoreError> {
        self.with_read(|connection| read_runner_head_plan_key(connection, agent_id))
            .map_err(store_error)
    }

    /// Load only the plan named by the already sampled key. A concurrent move
    /// or plan replacement cannot supply a body for the old key.
    pub fn runner_head_plan_json_for_key(
        &self,
        agent_id: &str,
        key: &RunnerHeadPlanKey,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    "SELECT plan_json FROM runner_head_binding
                      WHERE agent_id=?1 AND harness=?2 AND native_session=?3 AND plan_identity=?4
                        AND NOT EXISTS(
                          SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IS NOT NULL)",
                    params![agent_id, key.harness, key.native_session, key.identity],
                    |row| row.get(0),
                )
                .optional()
        })
        .map_err(store_error)
    }

    /// The runner modules that a head's scope has to admit, without its startup plan: the one
    /// that hosts it and, while a move to another chat program is open, the destination's. The
    /// new session starts under the new scope before the move commits and replaces the binding.
    pub fn runner_head_carrier_modules(
        &self,
        agent_id: &str,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|connection| {
            let mut statement = connection.prepare_cached(
                "SELECT runner_module FROM (
                    SELECT runner_module FROM runner_head_binding INDEXED BY runner_head_binding_narrow
                     WHERE agent_id=?1
                    UNION
                    SELECT json_extract(destination_binding_json,'$.runner_module')
                      FROM runner_head_harness_switch INDEXED BY runner_head_harness_switch_open
                     WHERE agent_id=?1 AND phase='open' AND origin='app' AND scope_staged=1)
                 WHERE runner_module IS NOT NULL
                   AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=?1 AND a.terminal_reason IS NOT NULL)",
            )?;
            let modules = statement.query_map([agent_id], |row| row.get(0))?.collect();
            modules
        })
    }

    /// Operational routing lookup; terminal bindings are historical only.
    pub fn runner_head_route(
        &self,
        agent_id: &str,
    ) -> Result<Option<RunnerHeadSubscriptionBinding>, CoreStoreError> {
        self.with_read(|connection| read_runner_head_route(connection, agent_id))
    }

    /// Read the plan's carrier policy only for the head's own runner: its
    /// composition, reduced to the names of core's own tools. Sample the
    /// binding and load a cache miss in the same committed snapshot.
    pub fn runner_head_carrier_composition(
        &self,
        agent_id: &str,
        runner_module: &str,
    ) -> Result<Option<Arc<Value>>, CoreStoreError> {
        self.with_read(|connection| {
            let Some(binding) = read_runner_head_route(connection, agent_id)?
                .filter(|binding| binding.runner_module == runner_module)
            else {
                return Ok(None);
            };
            let cache = &self.runner_head_compositions;
            if let Some((_, composition)) = cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(agent_id)
                .filter(|(identity, _)| *identity == binding.plan_identity)
            {
                return Ok(Some(Arc::clone(composition)));
            }
            // SQLite extracts the single member; the rest of the plan never
            // becomes a Rust JSON tree, even on a cache miss.
            let raw: Option<String> = connection.prepare_cached(
                "SELECT plan_json -> '$.composition' FROM runner_head_binding WHERE agent_id=?1",
            )?.query_row([agent_id], |row| row.get(0))?;
            let composition = Arc::new(carrier_policy(
                &raw.as_deref()
                    .map(serde_json::from_str)
                    .transpose()
                    .map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            0,
                            rusqlite::types::Type::Text,
                            Box::new(error),
                        )
                    })?
                    .unwrap_or(Value::Null),
            ));
            let mut cache = cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if cache.len() >= COMPOSITION_CACHE_LIMIT && !cache.contains_key(agent_id) {
                cache.clear();
            }
            cache.insert(
                agent_id.to_owned(),
                (binding.plan_identity, Arc::clone(&composition)),
            );
            Ok(Some(composition))
        })
    }

    /// Operational lookup; terminal bindings remain in SQL for historical attribution only.
    pub fn runner_head_binding(
        &self,
        agent_id: &str,
    ) -> Result<Option<RunnerHeadBinding>, CoreStoreError> {
        let row = self
            .with_read(|connection| {
                connection
                    .query_row(
                        "SELECT agent_id, runner_module, harness, native_session, project_root,
                                model_json, plan_json, plan_identity, host_started_at_ms, adopted_at_ms
                         FROM runner_head_binding WHERE agent_id = ?1
                           AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=?1 AND a.terminal_reason IS NOT NULL)",
                        [agent_id],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, String>(2)?,
                                row.get::<_, String>(3)?,
                                row.get::<_, String>(4)?,
                                row.get::<_, String>(5)?,
                                row.get::<_, String>(6)?,
                                row.get::<_, String>(7)?,
                                row.get::<_, Option<i64>>(8)?,
                                row.get::<_, Option<i64>>(9)?,
                            ))
                        },
                    )
                    .optional()
            })
            .map_err(store_error)?;
        let Some((
            agent_id,
            runner_module,
            harness,
            native_session,
            project_root,
            model,
            plan,
            plan_identity,
            host_started_at_ms,
            adopted_at_ms,
        )) = row
        else {
            return Ok(None);
        };
        #[cfg(feature = "test-support")]
        BINDING_PAYLOAD_READS.set(BINDING_PAYLOAD_READS.get() + 1);
        Ok(Some(RunnerHeadBinding {
            agent_id,
            runner_module,
            harness,
            native_session,
            project_root,
            model: serde_json::from_str(&model).map_err(store_error)?,
            plan: serde_json::from_str(&plan).map_err(store_error)?,
            plan_identity,
            host_started_at_ms,
            adopted_at_ms,
        }))
    }

    /// Join the active residence and its adopted binding in one SQLite snapshot.
    /// A saved binding for a previous residence must never locate the old runner.
    pub fn locate_runner_head(&self, agent_id: &str) -> Result<RunnerHeadLookup, CoreStoreError> {
        self.with_read(|connection| {
            connection
                .query_row(
                    concat!(
                        "SELECT b.runner_module, a.residence_harness,
                        json_extract(a.residence_address_json, '$.session'), a.residence_epoch
                 FROM agent a LEFT JOIN runner_head_binding b
                   ON b.agent_id=a.agent_id AND b.adopted_at_ms IS NOT NULL
                  AND a.residence_state='live' AND b.harness=a.residence_harness
                  AND b.native_session=json_extract(a.residence_address_json, '$.session')
                 WHERE a.agent_id=?1 AND a.terminal_reason IS NULL
                   AND a.role IN ",
                        crate::agent_registry::head_roles_sql!()
                    ),
                    [agent_id],
                    |row| {
                        Ok(match row.get::<_, Option<String>>(0)? {
                            Some(runner_module) => RunnerHeadLookup::Located(RunnerHeadLocation {
                                runner_module,
                                harness: row.get(1)?,
                                session: row.get(2)?,
                                residence_epoch: row.get(3)?,
                            }),
                            None => RunnerHeadLookup::NotOnRunner,
                        })
                    },
                )
                .optional()
                .map(|row| row.unwrap_or(RunnerHeadLookup::NoHead))
        })
        .map_err(store_error)
    }

    /// Find a recorded send for a run or an in-flight send not yet correlated
    /// by its receipt. A settled attempt is a candidate, not delivery proof.
    /// `run` is one of the head's last runs, so a settled send for it is among
    /// the newest.
    pub fn runner_head_catalog_sends(
        &self,
        scope: &crate::inbox::head_catalog::HeadCatalogScope,
        harness: &str,
        project_root: &str,
        run: &str,
    ) -> Result<Vec<RunnerHeadCatalogSend>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(catalog_sends_sql(conn)?)?
                .query_map(
                    params![
                        scope.agent_id,
                        scope.residence_epoch,
                        crate::inbox::RUNNER_HEAD_ADAPTER,
                        scope.runner_module,
                        scope.native_session,
                        harness,
                        project_root,
                        run
                    ],
                    |row| {
                        Ok(RunnerHeadCatalogSend {
                            attempt_id: row.get(0)?,
                            send_id: row.get(1)?,
                            submission_id: row.get(2)?,
                            run_id: row.get(3)?,
                            refusal_json: row.get(4)?,
                        })
                    },
                )?
                .collect()
        })
    }

    /// Recognize the continuation carrier even if its hold was retired after
    /// the attempt was claimed. It must not fall through to ordinary routing.
    pub fn runner_head_catalog_continuation(&self, attempt: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM inbox_attempt_member m JOIN inbox_item i USING(item_id)
                           WHERE m.attempt_id=?1 AND m.kept=1 AND i.principal='core' AND i.family=?2)",
            params![attempt, crate::inbox::head_catalog::HEAD_CATALOG_CONTINUATION],
            |row| row.get(0),
        ))
    }
}

/// Heads keep tens of thousands of settled sends, and most runs have none of
/// them because the person started the run. So only the newest are looked at,
/// and the few that are still open, whatever their age.
const CATALOG_SENDS_SQL: &str = "SELECT attempt_id,
            CASE WHEN json_type(wire_request_json, '$._core_media.fallback_reason')='text'
                 THEN send_id || '-text' ELSE send_id END,
            runner_submission_id,runner_run_id,catalog_refusal_json
     FROM inbox_attempt
     WHERE attempt_id IN (
           SELECT attempt_id FROM (
               SELECT attempt_id FROM inbox_attempt INDEXED BY inbox_head_last_send_idx
               WHERE target_kind='head' AND target_id=?1 AND residence_epoch=?2 AND adapter=?3
                 AND sending_at_ms IS NOT NULL
               ORDER BY sending_at_ms DESC LIMIT 500)
           UNION ALL
           SELECT attempt_id FROM inbox_attempt INDEXED BY inbox_attempt_target
           WHERE target_kind='head' AND target_id=?1 AND phase='sending')
       AND residence_epoch=?2 AND adapter=?3
       AND sending_at_ms IS NOT NULL AND json_extract(address_json,'$.runner_module')=?4
       AND json_extract(address_json,'$.session')=?5 AND json_extract(address_json,'$.harness')=?6
       AND json_extract(address_json,'$.project_root')=?7
       AND (runner_run_id=?8 OR (phase='sending' AND runner_run_id IS NULL))
     ORDER BY sending_at_ms DESC, attempt_id DESC";

// Match the recorded run before fetching attempt rows. Keep the latest-500
// boundary in the original send-time order, independent of the run filter.
// The unary plus makes SQLite seek the run first instead of probing the run
// index once for each of the 500 attempt IDs. Both IDs are TEXT columns.
const CATALOG_SENDS_BY_RUN_SQL: &str = "SELECT attempt_id,
            CASE WHEN json_type(wire_request_json, '$._core_media.fallback_reason')='text'
                 THEN send_id || '-text' ELSE send_id END,
            runner_submission_id,runner_run_id,catalog_refusal_json
     FROM inbox_attempt
     WHERE attempt_id IN (
           SELECT attempt_id FROM inbox_attempt INDEXED BY inbox_head_catalog_run_idx
           WHERE target_kind='head' AND target_id=?1 AND residence_epoch=?2 AND adapter=?3
             AND sending_at_ms IS NOT NULL AND runner_run_id=?8 AND +attempt_id IN (
               SELECT attempt_id FROM inbox_attempt INDEXED BY inbox_head_last_send_idx
               WHERE target_kind='head' AND target_id=?1 AND residence_epoch=?2 AND adapter=?3
                 AND sending_at_ms IS NOT NULL
               ORDER BY sending_at_ms DESC LIMIT 500)
           UNION ALL
           SELECT attempt_id FROM inbox_attempt INDEXED BY inbox_attempt_target
           WHERE target_kind='head' AND target_id=?1 AND phase='sending')
       AND residence_epoch=?2 AND adapter=?3
       AND sending_at_ms IS NOT NULL AND json_extract(address_json,'$.runner_module')=?4
       AND json_extract(address_json,'$.session')=?5 AND json_extract(address_json,'$.harness')=?6
       AND json_extract(address_json,'$.project_root')=?7
       AND (runner_run_id=?8 OR (phase='sending' AND runner_run_id IS NULL))
     ORDER BY sending_at_ms DESC, attempt_id DESC";

fn catalog_sends_sql(conn: &rusqlite::Connection) -> rusqlite::Result<&'static str> {
    if crate::startup_indexes::HEAD_CATALOG_RUN.present(conn)? {
        Ok(CATALOG_SENDS_BY_RUN_SQL)
    } else {
        Ok(CATALOG_SENDS_SQL)
    }
}

#[cfg(test)]
mod catalog_sends_tests;

/// Whether `session` can name a runner-hosted head's session on `harness`.
/// OpenCode 2 names its sessions `ses_…`. Claude Code session names are opaque:
/// a chat moved in from another harness keeps the name the move gave it.
pub fn runner_session_name_ok(
    harness: crate::agent_registry::ResidenceHarness,
    session: &str,
) -> bool {
    match harness {
        crate::agent_registry::ResidenceHarness::OpenCode2 => {
            session.starts_with("ses_") && session.len() > 4
        }
        _ => !session.is_empty(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner_head_typed::{
        Acknowledgement, JournalEntry, Outcome, Policy, PreparedPlan, PreparedText, RefreshRequest,
        TypedHead,
    };
    use crate::{dev_descriptor, open_migrated_for_tests};
    use serde_json::json;

    #[test]
    fn runner_head_pause_observation_reads_old_and_new_rows() {
        #[derive(serde::Serialize, serde::Deserialize)]
        struct OldObservation {
            paused_run: OldPause,
        }

        #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
        struct OldPause {
            run_id: String,
            reason: String,
            since_ms: i64,
            next_ms: Option<i64>,
        }

        let old = OldObservation {
            paused_run: OldPause {
                run_id: "old-run".into(),
                reason: "account_limit".into(),
                since_ms: 10,
                next_ms: Some(20),
            },
        };
        let old_row = serde_json::to_string(&old).unwrap();
        let mut reading = decode_observation(Some(old_row)).unwrap();
        assert_eq!(
            serde_json::to_value(&reading).unwrap()["paused_run"],
            serde_json::to_value(&old.paused_run).unwrap()
        );
        let pause = reading.paused_run.as_mut().unwrap();
        assert_eq!(pause.paused_run_id(), Some("old-run"));
        assert_eq!(pause.waiting_send, None);

        pause.run_id.clear();
        pause.waiting_send = Some("person-send".into());
        let new_row = serde_json::to_string(&reading).unwrap();
        let new_with_old: OldObservation = serde_json::from_str(&new_row).unwrap();
        assert_eq!(
            new_with_old.paused_run,
            OldPause {
                run_id: String::new(),
                ..old.paused_run
            }
        );
        assert_eq!(decode_observation(Some(new_row)).unwrap(), reading);
    }

    #[test]
    fn account_wait_observation_round_trips_the_optional_selection() {
        let legacy = json!({
            "account_wait_continuation": {
                "run_id": "run", "due_at_ms": 600, "provider_code": "account_limit_exhausted",
                "account_ref": null,
            },
        });
        let observation: RunnerHeadObservation = serde_json::from_value(legacy.clone()).unwrap();
        let wait = observation.account_wait_continuation.unwrap();
        assert_eq!(wait.provider, None);
        assert_eq!(wait.model, None);
        assert_eq!(wait.native_session, None);
        assert_eq!(wait.plan_identity, None);
        assert_eq!(wait.residence_epoch, None);
        assert_eq!(
            serde_json::to_value(&wait).unwrap(),
            legacy["account_wait_continuation"]
        );

        for model in [
            json!({"provider":"p", "model":"m", "variant":"high"}),
            Value::Null,
        ] {
            let observation = RunnerHeadObservation {
                account_wait_continuation: Some(RunnerHeadAccountWait {
                    provider: Some("p".into()),
                    model: Some(model.clone()),
                    native_session: Some("native:session".into()),
                    plan_identity: Some("accepted-plan".into()),
                    residence_epoch: Some(5),
                    ..wait.clone()
                }),
                ..Default::default()
            };
            let encoded = serde_json::to_value(&observation).unwrap();
            assert_eq!(encoded["account_wait_continuation"]["model"], model);
            assert_eq!(
                serde_json::from_value::<RunnerHeadObservation>(encoded).unwrap(),
                observation
            );
        }
    }

    fn fresh_store() -> AlfonsoCoreStore {
        let scratch = crate::ScratchDir::new("prefrontal-runner-head");
        let root = scratch.path();
        open_migrated_for_tests(&dev_descriptor(
            "runner-head",
            root.join("core.sqlite").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch)
    }

    fn binding(plan_identity: &str) -> RunnerHeadBinding {
        RunnerHeadBinding {
            agent_id: "agent_head".into(),
            runner_module: "thalamus-harness".into(),
            harness: "opencode".into(),
            native_session: "ses_native".into(),
            project_root: "/work/project".into(),
            model: json!({"provider": "anthropic", "model": "claude", "variant": "high"}),
            plan: json!({"identity": plan_identity}),
            plan_identity: plan_identity.into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        }
    }

    #[test]
    fn wire_variants_under_one_identity_roundtrip_independently() {
        let store = fresh_store();
        let mut keys = Vec::new();
        for (agent, plan) in [
            ("integer", json!({"senders":[{"templates":[{"n":1}]}]})),
            ("float", json!({"senders":[{"templates":[{"n":1.0}]}]})),
        ] {
            let binding = RunnerHeadBinding {
                agent_id: agent.into(),
                native_session: agent.into(),
                plan: plan.clone(),
                ..binding("shared-identity")
            };
            store.record_runner_head_plan(&binding, 1).unwrap();
            let key = store
                .typed_runner_head_journal(agent, 0)
                .unwrap()
                .unwrap()
                .plan_key
                .unwrap();
            let expanded = store.expand_runner_head_plan(&key).unwrap().unwrap();
            assert_eq!(expanded.to_string(), plan.to_string());
            keys.push(key);
        }
        assert_ne!(keys[0], keys[1]);
    }

    #[test]
    fn runner_head_threads_is_probe_only_and_survives_plan_replacement() {
        let store = fresh_store();
        let mut binding = binding("threads-plan");
        store.record_runner_head_plan(&binding, 1).unwrap();
        assert!(!store.runner_head_threads(&binding.agent_id).unwrap());
        assert!(store
            .set_runner_head_threads(&binding.agent_id, true)
            .is_err());
        assert!(store
            .with_conn(|connection| connection.execute(
                "UPDATE runner_head_binding SET threads=1 WHERE agent_id=?1",
                [&binding.agent_id],
            ))
            .is_err());
        store
            .record_runner_head_plan_mode(&binding, true, 2)
            .unwrap();
        assert!(!store.runner_head_threads(&binding.agent_id).unwrap());
        store
            .set_runner_head_threads(&binding.agent_id, true)
            .unwrap();
        binding.native_session = "new-probe-session".into();
        binding.plan_identity = "new-threads-plan".into();
        store.record_runner_head_plan(&binding, 3).unwrap();
        assert!(store.runner_head_threads(&binding.agent_id).unwrap());
        store
            .set_runner_head_threads(&binding.agent_id, false)
            .unwrap();
        assert!(!store.runner_head_threads(&binding.agent_id).unwrap());
        assert!(!store.runner_head_threads("missing").unwrap());
        assert!(store.set_runner_head_threads("missing", true).is_err());
    }

    #[test]
    fn runner_head_auth_is_probe_only_and_survives_plan_replacement() {
        let store = fresh_store();
        let mut binding = binding("auth-plan");
        store.record_runner_head_plan(&binding, 1).unwrap();
        let auth = json!({"method":"apikey","account":"account","pool":"pool","credential_id":"credential"});
        assert_eq!(store.runner_head_auth(&binding.agent_id).unwrap(), None);
        assert!(store
            .set_runner_head_auth(&binding.agent_id, Some(&auth))
            .is_err());
        assert!(store
            .with_conn(|connection| connection.execute(
                "UPDATE runner_head_binding SET auth_json=?2 WHERE agent_id=?1",
                params![binding.agent_id, auth.to_string()],
            ))
            .is_err());
        store
            .record_runner_head_plan_mode(&binding, true, 2)
            .unwrap();
        store
            .set_runner_head_auth(&binding.agent_id, Some(&auth))
            .unwrap();
        binding.native_session = "new-probe-session".into();
        binding.plan_identity = "new-auth-plan".into();
        store.record_runner_head_plan(&binding, 3).unwrap();
        assert_eq!(
            store.runner_head_auth(&binding.agent_id).unwrap(),
            Some(auth)
        );
        store.set_runner_head_auth(&binding.agent_id, None).unwrap();
        assert_eq!(store.runner_head_auth(&binding.agent_id).unwrap(), None);
        assert!(store.set_runner_head_auth("missing", None).is_err());
    }

    #[test]
    fn inbox_terminal_bindings_are_history_not_operational_targets() {
        let store = fresh_store();
        let ended = binding("ended");
        let mut live = binding("live");
        live.agent_id = "agent_live".into();
        live.native_session = "session_live".into();
        for b in [&ended, &live] {
            store
                .register_inbox_test_head(
                    &b.agent_id,
                    "opencode",
                    &format!("plugin-{}", b.agent_id),
                )
                .unwrap();
            store.record_runner_head_plan(b, 1).unwrap();
            store
                .mark_runner_head_adopted(&b.agent_id, &b.plan_identity, 2)
                .unwrap();
        }
        assert_eq!(store.diagnostics_runner_head_bindings().unwrap().len(), 2);
        let expected = head(&store, &ended);
        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=3 WHERE agent_id=?1",
                    [&ended.agent_id],
                )
                .map(|_| ())
            })
            .unwrap();
        assert!(store
            .runner_head_binding(&ended.agent_id)
            .unwrap()
            .is_none());
        assert_eq!(
            store.runner_head_carrier_modules(&ended.agent_id).unwrap(),
            Vec::<String>::new()
        );
        assert!(store.typed_runner_head(&ended.agent_id).unwrap().is_none());
        assert_eq!(
            reserve_refresh_test(&store, &ended, &expected, None, 4).unwrap(),
            None
        );
        assert_eq!(
            store.locate_runner_head(&ended.agent_id).unwrap(),
            RunnerHeadLookup::NoHead
        );
        let diagnostic = store.diagnostics_runner_head_bindings().unwrap();
        assert_eq!(diagnostic.len(), 1);
        assert_eq!(diagnostic[0].agent_id, live.agent_id);
        assert!(store.runner_head_binding(&live.agent_id).unwrap().is_some());
        assert_eq!(
            store.runner_head_carrier_modules(&live.agent_id).unwrap(),
            vec![live.runner_module.clone()]
        );
        store
            .with_read(|c| {
                assert_eq!(
                    c.query_row(
                        "SELECT agent_id FROM runner_head_binding WHERE agent_id=?1",
                        [&ended.agent_id],
                        |r| r.get::<_, String>(0)
                    )?,
                    ended.agent_id
                );
                assert_eq!(
                    c.query_row(
                        "SELECT MIN(agent_id) FROM ask_session_agent WHERE session=?1",
                        [&ended.native_session],
                        |r| r.get::<_, String>(0)
                    )?,
                    ended.agent_id
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn runner_head_unchanged_app_server_skips_the_writer() {
        let store = fresh_store();
        let binding = binding("plan-a");
        store
            .register_inbox_test_head(&binding.agent_id, "opencode", &binding.native_session)
            .unwrap();
        store.record_runner_head_plan(&binding, 1).unwrap();
        let first = json!({"absent_since_ms":2});
        store
            .record_typed_runner_head_app_server(&binding, &first, 2)
            .unwrap();

        let writer_calls = store.writer_access_call_count();
        store
            .record_typed_runner_head_app_server(&binding, &first, 3)
            .unwrap();
        assert_eq!(store.writer_access_call_count() - writer_calls, 0);

        let next = json!({"absent_since_ms":null});
        store
            .record_typed_runner_head_app_server(&binding, &next, 4)
            .unwrap();
        assert_eq!(store.writer_access_call_count() - writer_calls, 1);
        assert_eq!(
            store.typed_runner_head_app_server(&binding).unwrap(),
            Some(next)
        );
    }

    fn reserve_refresh_test(
        store: &AlfonsoCoreStore,
        binding: &RunnerHeadBinding,
        expected: &TypedHead,
        observed: Option<i64>,
        now: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        let mut next = expected.state.clone();
        next.details.observed_generation = observed.or(next.details.observed_generation);
        store.reserve_typed_runner_head_refresh(
            binding,
            expected,
            &next,
            &PreparedPlan::new(&binding.plan_identity, &binding.plan)?,
            JournalEntry {
                request: Some(RefreshRequest::default()),
                policy: Some(Policy::Immediately),
                ..Default::default()
            },
            None,
            now,
        )
    }

    fn head(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding) -> TypedHead {
        store.typed_runner_head_for(binding).unwrap().unwrap()
    }

    #[test]
    fn runner_head_unchanged_refresh_does_not_update_its_binding() {
        let store = fresh_store();
        let binding = binding("plan-a");
        store.record_runner_head_plan(&binding, 1).unwrap();
        reserve_refresh_test(&store, &binding, &head(&store, &binding), None, 2)
            .unwrap()
            .unwrap();
        let state = head(&store, &binding).state;
        let change_before = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TEMP TRIGGER fail_binding_write BEFORE UPDATE ON runner_head_binding
             BEGIN SELECT RAISE(ABORT,'unchanged refresh rewrote its binding'); END;",
                )
            })
            .unwrap();
        store
            .record_typed_runner_head_state(&binding, &state, &state, None, 100)
            .unwrap();
        assert_eq!(
            store
                .runner_head_binding(&binding.agent_id)
                .unwrap()
                .unwrap(),
            change_before
        );
        assert_eq!(head(&store, &binding).state, state);
    }

    #[test]
    fn runner_head_refresh_archive_rolls_back_with_failed_successor_reservation() {
        let store = fresh_store();
        let binding = binding("plan-a");
        store.record_runner_head_plan(&binding, 1).unwrap();
        let original = head(&store, &binding);
        let items = [json!({"text":"recovered text"})];
        let text = PreparedText::new(&items).unwrap();
        let plan = PreparedPlan::new(&binding.plan_identity, &binding.plan).unwrap();
        let first = store
            .reserve_typed_runner_head_refresh(
                &binding,
                &original,
                &original.state,
                &plan,
                JournalEntry {
                    request: Some(RefreshRequest::default()),
                    policy: Some(Policy::Immediately),
                    snapshot: text.snapshot(),
                    ..Default::default()
                },
                Some(&text),
                2,
            )
            .unwrap()
            .unwrap();
        accept_refresh_test(&store, &binding, first, 2);
        let binding = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();
        let previous = head(&store, &binding);
        store
            .with_conn(|conn| {
                conn.execute_batch(
            "CREATE TEMP TRIGGER fail_refresh_reservation BEFORE UPDATE ON runner_head_binding
             WHEN new.refresh_generation<>old.refresh_generation
             BEGIN SELECT RAISE(ABORT,'reservation unavailable'); END;"
        )
            })
            .unwrap();
        assert!(reserve_refresh_test(&store, &binding, &previous, None, 3).is_err());
        assert!(store
            .typed_runner_head_journal(&binding.agent_id, first)
            .unwrap()
            .unwrap()
            .archived
            .is_none());
        assert_eq!(head(&store, &binding), previous);
        store
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_refresh_reservation"))
            .unwrap();
        assert_eq!(
            reserve_refresh_test(&store, &binding, &previous, None, 4).unwrap(),
            Some(2)
        );
        let archived = store
            .typed_runner_head_journal(&binding.agent_id, first)
            .unwrap()
            .unwrap()
            .archived
            .unwrap();
        assert_eq!(archived.policy, Some(Policy::Immediately));
        assert_eq!(
            store.read_runner_head_text(&archived.snapshot).unwrap(),
            Some(json!(items))
        );
    }
    fn accept_refresh_test(
        store: &AlfonsoCoreStore,
        binding: &RunnerHeadBinding,
        generation: i64,
        now: i64,
    ) {
        let same_plan = PreparedPlan::new(&binding.plan_identity, &binding.plan).unwrap();
        assert!(store
            .acknowledge_typed_runner_head_refresh(
                binding,
                generation,
                Acknowledgement {
                    outcome: Outcome::Accepted,
                    reply: None,
                    refused_runner_capabilities: None,
                    accepted_plan: Some(&same_plan),
                    head_change: None,
                },
                now,
            )
            .unwrap());
    }
    #[test]
    fn a_pi_runner_change_requires_fresh_adoption_and_progress_on_the_same_session() {
        let store = fresh_store();
        let mut old = binding("plan-a");
        old.runner_module = "thalamus-pi".into();
        old.harness = "pi".into();
        store
            .register_inbox_test_head(&old.agent_id, "pi", &old.native_session)
            .unwrap();
        store.record_runner_head_plan(&old, 1).unwrap();
        store
            .mark_runner_head_host_started(&old.agent_id, &old.plan_identity, 2)
            .unwrap();
        store
            .mark_runner_head_adopted(&old.agent_id, &old.plan_identity, 3)
            .unwrap();
        let old = store.runner_head_binding(&old.agent_id).unwrap().unwrap();
        let reading = RunnerHeadObservation {
            cursor: Some(json!({"position": 42})),
            busy: Some(true),
            current_run: Some("run-old".into()),
            observed_at_ms: Some(4),
            primary_registered: true,
            last_finished_run: Some("run-finished".into()),
            last_turn_end_ms: Some(3),
            recent_finished_runs: vec!["run-earlier".into()],
            ..Default::default()
        };
        assert!(store
            .record_runner_head_observation(&old, &reading)
            .unwrap());
        let generation = reserve_refresh_test(&store, &old, &head(&store, &old), None, 4)
            .unwrap()
            .unwrap();
        assert_eq!(generation, 1);
        accept_refresh_test(&store, &old, generation, 4);
        store
            .record_typed_runner_head_app_server(&old, &json!({"module":"occipital"}), 4)
            .unwrap();

        let mut replacement = old.clone();
        replacement.runner_module = "thalamus-harness".into();
        let new = store.record_runner_head_plan(&replacement, 5).unwrap();
        assert_eq!(new.runner_module, "thalamus-harness");
        assert_eq!(new.native_session, old.native_session);
        assert_eq!(new.model, old.model);
        assert_eq!(new.plan, old.plan);
        assert_eq!((new.host_started_at_ms, new.adopted_at_ms), (None, None));
        let reset = store.typed_runner_head_for(&new).unwrap().unwrap();
        assert_eq!(reset.state.applied_ref, Some(0));
        assert!(reset.state.reservation.is_none());
        assert!(store
            .typed_runner_head_app_server::<Value>(&new)
            .unwrap()
            .is_none());
        assert_eq!(
            store.runner_head_observation(&new.agent_id).unwrap(),
            RunnerHeadObservation {
                primary_registered: true,
                last_finished_run: Some("run-finished".into()),
                recent_finished_runs: vec!["run-earlier".into()],
                ..Default::default()
            }
        );
        assert!(!store
            .record_runner_head_observation(&old, &reading)
            .unwrap());
        assert_eq!(
            store.locate_runner_head(&new.agent_id).unwrap(),
            RunnerHeadLookup::NotOnRunner
        );
        assert!(store
            .live_runner_head_subscription_bindings()
            .unwrap()
            .is_empty());

        store
            .mark_runner_head_host_started(&new.agent_id, &new.plan_identity, 6)
            .unwrap();
        store
            .mark_runner_head_adopted(&new.agent_id, &new.plan_identity, 7)
            .unwrap();
        let adopted = store.runner_head_binding(&new.agent_id).unwrap().unwrap();
        assert_eq!(
            (adopted.host_started_at_ms, adopted.adopted_at_ms),
            (Some(6), Some(7))
        );
        let RunnerHeadLookup::Located(location) = store.locate_runner_head(&new.agent_id).unwrap()
        else {
            panic!("the new runner must be located after adoption")
        };
        assert_eq!(location.runner_module, "thalamus-harness");
        assert_eq!(location.session, old.native_session);
        assert_eq!(
            store.live_runner_head_subscription_bindings().unwrap(),
            vec![RunnerHeadSubscriptionBinding::from(&adopted)]
        );
        assert_eq!(
            reserve_refresh_test(&store, &new, &head(&store, &new), None, 8).unwrap(),
            Some(2)
        );
    }

    #[test]
    fn runner_binding_does_not_create_a_board_for_its_current_live_head() {
        for harness in ["opencode2", "claude-code", "broca", "pi"] {
            let store = fresh_store();
            store
                .register_inbox_test_head("agent_head", harness, "ses_native")
                .unwrap();
            let mut binding = binding("plan-a");
            binding.harness = harness.into();
            binding.native_session = "ses_stale".into();
            store.record_runner_head_plan(&binding, 1).unwrap();
            binding.native_session = "ses_native".into();
            store.record_runner_head_plan(&binding, 3).unwrap();
            let (_, state) = store
                .board_agent_state_with_change_seq("agent_head", 3)
                .unwrap();
            assert!(state.blocks.is_empty());
            assert_eq!(state.served_seq, 0);
            assert!(store.board_agent_watch_ids().unwrap().is_empty());
        }
    }

    #[test]
    fn native_board_survives_runner_plan_rebinding() {
        use prefrontal_core::rooms::{BoardPostInput, RoomIdentity};
        let store = fresh_store();
        store
            .register_inbox_test_head("agent_head", "opencode2", "ses_native")
            .unwrap();
        let mut binding = binding("plan-a");
        binding.harness = "opencode2".into();
        binding.native_session = "ses_previous".into();
        store.record_runner_head_plan(&binding, 1).unwrap();
        let owner = RoomIdentity::new("opencode2", "ses_native");
        let input: BoardPostInput = serde_json::from_value(
            json!({"lane":"status", "kind":"status", "blockId":"status.main", "props":{"text":"Working"}, "sendId":"seed", "now":2}),
        )
        .unwrap();
        store.board_owner_post(&owner, &input).unwrap();
        let before = store
            .board_agent_state_with_change_seq("agent_head", 3)
            .unwrap();
        assert_eq!(before.1.blocks[0].props["text"], "Working");
        binding.native_session = "ses_native".into();
        store.record_runner_head_plan(&binding, 3).unwrap();
        assert_eq!(
            store
                .board_agent_state_with_change_seq("agent_head", 3)
                .unwrap(),
            before
        );
        assert_eq!(store.board_agent_watch_ids().unwrap(), ["agent_head"]);
    }
    #[test]
    fn refresh_generations_strictly_increase_across_restarts() {
        let scratch = crate::ScratchDir::new("runner-refresh-restart");
        let descriptor = dev_descriptor(
            "runner-refresh",
            scratch.path().join("core.sqlite").to_string_lossy(),
        );
        let binding = binding("plan-a");
        {
            let store = open_migrated_for_tests(&descriptor).unwrap();
            store.record_runner_head_plan(&binding, 1).unwrap();
            assert_eq!(
                reserve_refresh_test(&store, &binding, &head(&store, &binding), None, 2).unwrap(),
                Some(1)
            );
        }
        let store = open_migrated_for_tests(&descriptor).unwrap();
        assert_eq!(head(&store, &binding).generation, 1);
        assert_eq!(
            reserve_refresh_test(&store, &binding, &head(&store, &binding), None, 3).unwrap(),
            Some(2)
        );
        assert_eq!(
            reserve_refresh_test(&store, &binding, &head(&store, &binding), Some(9), 4).unwrap(),
            Some(10)
        );
    }

    #[test]
    fn app_server_evidence_is_session_bound_and_keeps_refresh_generation() {
        let store = fresh_store();
        let old = binding("plan-a");
        store.record_runner_head_plan(&old, 1).unwrap();
        let generation = reserve_refresh_test(&store, &old, &head(&store, &old), None, 2)
            .unwrap()
            .unwrap();
        accept_refresh_test(&store, &old, generation, 2);
        let evidence = json!({"module":"occipital", "absent_since_ms":3});
        store
            .record_typed_runner_head_app_server(&old, &evidence, 3)
            .unwrap();
        let stored = head(&store, &old);
        assert_eq!(stored.generation, 1);
        assert_eq!(stored.state.reservation.unwrap().outcome, Outcome::Accepted);
        assert_eq!(
            store.typed_runner_head_app_server(&old).unwrap(),
            Some(evidence.clone())
        );
        let mut new = binding("plan-b");
        new.native_session = "ses_new".into();
        store.record_runner_head_plan(&new, 4).unwrap();
        store
            .record_typed_runner_head_app_server(&old, &evidence, 5)
            .unwrap();
        assert!(store
            .typed_runner_head_app_server::<Value>(&new)
            .unwrap()
            .is_none());
        store
            .record_typed_runner_head_app_server(&new, &json!({"module":"other-app"}), 6)
            .unwrap();
        assert_eq!(
            store
                .typed_runner_head_app_server::<Value>(&new)
                .unwrap()
                .unwrap()["module"],
            "other-app"
        );
        assert_eq!(
            reserve_refresh_test(&store, &new, &head(&store, &new), None, 7).unwrap(),
            Some(2)
        );
    }

    #[test]
    fn live_runner_head_bindings_excludes_unadopted_heads() {
        let store = fresh_store();
        store
            .register_inbox_test_head("agent_head", "opencode", "ses_native")
            .unwrap();
        store
            .record_runner_head_plan(&binding("plan-a"), 1)
            .unwrap();
        assert!(store.live_runner_head_bindings().unwrap().is_empty());
        store
            .mark_runner_head_adopted("agent_head", "plan-a", 2)
            .unwrap();
        assert_eq!(store.live_runner_head_bindings().unwrap().len(), 1);
    }

    /// A hired Alfonso on a runner is a full head: the plan watcher, the
    /// status-line pass and the subscription reconcile each list it, and the
    /// summary still describes the same binding as the full read.

    #[test]
    fn forced_index_queries_spell_out_the_shared_head_roles() {
        let roles = concat!("a.role IN ", crate::agent_registry::head_roles_sql!());
        assert!(super::LIVE_RUNNER_HEAD_SUBSCRIPTION_SQL.contains(roles));
        assert!(super::LIVE_RUNNER_HEAD_SUMMARY_SQL.contains(roles));
    }

    #[test]
    fn live_runner_head_reads_include_an_adopted_hired_head() {
        let store = fresh_store();
        let binding = binding("plan-a");
        store
            .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
            .unwrap();
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE agent SET role='hiree' WHERE agent_id=?1",
                    [&binding.agent_id],
                )
            })
            .unwrap();
        store.record_runner_head_plan(&binding, 1).unwrap();
        assert!(store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
            .unwrap());
        let bindings = store.live_runner_head_bindings().unwrap();
        assert_eq!(bindings.len(), 1, "the plan watcher's list");
        assert_eq!(bindings[0].agent_id, binding.agent_id);
        let summaries = store.live_runner_head_binding_summaries().unwrap();
        assert_eq!(summaries.len(), 1, "the status pass's list");
        assert!(summaries[0].summarizes(&bindings[0]), "{summaries:?}");
        let subscriptions = store.live_runner_head_subscription_bindings().unwrap();
        assert_eq!(subscriptions.len(), 1, "the subscription list");
        assert_eq!(subscriptions[0].agent_id, binding.agent_id);
    }

    /// A hired head's reader, code programs and `runner_head.locate` find its
    /// runner session the same way a project head's do.
    #[test]
    fn locate_runner_head_finds_an_adopted_hired_head() {
        let store = fresh_store();
        let binding = binding("plan-a");
        store
            .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
            .unwrap();
        store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE agent SET role='hiree' WHERE agent_id=?1",
                    [&binding.agent_id],
                )
            })
            .unwrap();
        store.record_runner_head_plan(&binding, 1).unwrap();
        assert!(store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
            .unwrap());
        let RunnerHeadLookup::Located(location) =
            store.locate_runner_head(&binding.agent_id).unwrap()
        else {
            panic!("a hired head on a runner is not located");
        };
        assert_eq!(location.runner_module, binding.runner_module);
        assert_eq!(location.session, binding.native_session);
    }

    fn assert_live_bindings_seek_session_index(store: &AlfonsoCoreStore, index: &str) {
        store
            .with_read(|conn| {
                let mut stmt = conn.prepare(&format!(
                    "EXPLAIN QUERY PLAN {LIVE_RUNNER_HEAD_BINDING_SQL}"
                ))?;
                let details = stmt
                    .query_map([], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    details.iter().any(|line| line.contains("SEARCH")
                        && line.contains(index)
                        && line.contains("<expr>=?")),
                    "{details:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn live_runner_head_bindings_seek_the_cut_schema_session_index() {
        let scratch = crate::ScratchDir::new("runner-head-cut-bindings");
        let descriptor = dev_descriptor(
            "runner-head-cut-bindings",
            scratch.join("store.db").to_string_lossy(),
        );
        let store = crate::open_cut_migrated_for_tests(&descriptor).unwrap();
        assert!(store.is_agent_identity_cut());
        assert_live_bindings_seek_session_index(&store, "agent_residence_session");
    }

    #[test]
    fn live_runner_head_bindings_use_indexed_ownership_and_exact_payloads() {
        let store = fresh_store();
        assert_live_bindings_seek_session_index(&store, "agent_residence_session");

        let binding = binding("plan-a");
        store
            .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
            .unwrap();
        store.record_runner_head_plan(&binding, 1).unwrap();
        assert!(store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
            .unwrap());
        let live = store.live_runner_head_bindings().unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].plan, binding.plan);
        assert_eq!(live[0].adopted_at_ms, Some(2));
    }

    /// The cache holds one entry per agent for as long as the process runs.
    #[test]
    fn carrier_composition_keeps_only_the_names_of_cores_own_tools() {
        let store = fresh_store();
        let mut binding = binding("plan-a");
        let tool =
            |name: &str| serde_json::json!({"name": name, "description": "long", "schema": {}});
        binding.plan["composition"] = serde_json::json!({
            "text": "long",
            "providers": [
                {"provider": "aft", "tools": [tool("read")]},
                {"provider": prefrontal_core::MODULE_ID, "tools": [tool("say"), tool("board_read")]},
            ],
        });
        store
            .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
            .unwrap();
        store.record_runner_head_plan(&binding, 1).unwrap();
        let read = || {
            store
                .runner_head_carrier_composition(&binding.agent_id, &binding.runner_module)
                .unwrap()
                .unwrap()
        };
        let policy = read();
        assert_eq!(
            *policy,
            serde_json::json!({"providers": [{
                "provider": prefrontal_core::MODULE_ID,
                "tools": [{"name": "say"}, {"name": "board_read"}],
            }]})
        );
        assert!(Arc::ptr_eq(&policy, &read()));
    }

    /// The summary read takes nothing the row stores from `plan_json` on: the
    /// narrow index supplies the plan's identity, and the row only `model_json`.
    fn assert_summaries_never_read_the_plan(store: &AlfonsoCoreStore) {
        store
            .with_read(|conn| {
                let details = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {LIVE_RUNNER_HEAD_SUMMARY_SQL}"))?
                    .query_map([], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    details
                        .iter()
                        .any(|line| line == "SCAN n USING COVERING INDEX runner_head_binding_narrow"),
                    "{details:?}"
                );
                assert!(
                    details
                        .iter()
                        .any(|line| line == "SEARCH b USING INTEGER PRIMARY KEY (rowid=?)"),
                    "{details:?}"
                );
                let plan_column: i64 = conn.query_row(
                    "SELECT cid FROM pragma_table_info('runner_head_binding') WHERE name='plan_json'",
                    [],
                    |row| row.get(0),
                )?;
                let root: i64 = conn.query_row(
                    "SELECT rootpage FROM sqlite_schema WHERE type='table' AND name='runner_head_binding'",
                    [],
                    |row| row.get(0),
                )?;
                // EXPLAIN rows: opcode, then p1 (the cursor) and p2 (the root page
                // for OpenRead, the column number for Column).
                let program = conn
                    .prepare(&format!("EXPLAIN {LIVE_RUNNER_HEAD_SUMMARY_SQL}"))?
                    .query_map([], |row| {
                        Ok((
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, i64>(3)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let rows: Vec<i64> = program
                    .iter()
                    .filter(|(op, _, page)| op == "OpenRead" && *page == root)
                    .map(|(_, cursor, _)| *cursor)
                    .collect();
                assert_eq!(rows.len(), 1, "{program:?}");
                let columns: Vec<i64> = program
                    .iter()
                    .filter(|(op, cursor, _)| op == "Column" && rows.contains(cursor))
                    .map(|(_, _, column)| *column)
                    .collect();
                assert!(!columns.is_empty(), "{program:?}");
                assert!(
                    columns.iter().all(|column| *column < plan_column),
                    "the row read reaches plan_json (column {plan_column}): {columns:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn live_binding_summaries_match_the_bindings_without_reading_plans() {
        let store = fresh_store();
        assert_summaries_never_read_the_plan(&store);
        let binding = binding("plan-a");
        store
            .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
            .unwrap();
        store.record_runner_head_plan(&binding, 1).unwrap();
        assert!(
            store
                .live_runner_head_binding_summaries()
                .unwrap()
                .is_empty(),
            "an unadopted head is not live"
        );
        assert!(store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
            .unwrap());
        let bindings = store.live_runner_head_bindings().unwrap();
        let summaries = store.live_runner_head_binding_summaries().unwrap();
        assert_eq!(bindings.len(), 1);
        assert_eq!(summaries.len(), 1);
        assert!(summaries[0].summarizes(&bindings[0]), "{summaries:?}");
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE runner_head_binding SET model_json=?2 WHERE agent_id=?1",
                    params![
                        binding.agent_id,
                        r#"{"provider":"other","model":"changed"}"#
                    ],
                )
            })
            .unwrap();
        let changed = store.live_runner_head_binding_summaries().unwrap();
        assert_ne!(changed, summaries);
        assert!(
            !changed[0].summarizes(&bindings[0]),
            "a new start-time model makes the decoded binding stale"
        );
        assert!(changed[0].summarizes(&store.live_runner_head_bindings().unwrap()[0]));
    }

    #[test]
    fn live_binding_summaries_never_read_the_plan_on_the_cut_schema() {
        let scratch = crate::ScratchDir::new("runner-head-cut-summaries");
        let descriptor = dev_descriptor(
            "runner-head-cut-summaries",
            scratch.join("store.db").to_string_lossy(),
        );
        let store = crate::open_cut_migrated_for_tests(&descriptor).unwrap();
        assert!(store.is_agent_identity_cut());
        assert_summaries_never_read_the_plan(&store);
    }

    #[test]
    fn broca_awaiting_first_send_routes_core_inbox_without_claiming_a_planned_session() {
        use crate::inbox::{InboxTarget, RUNNER_HEAD_ADAPTER};
        let store = fresh_store();
        let mut binding = binding("plan-broca");
        binding.harness = "broca".into();
        binding.runner_module = "broca".into();
        binding.native_session = "alfonso:head:agent_head".into();
        store
            .register_inbox_test_head("agent_head", "broca", &binding.native_session)
            .unwrap();
        store.record_runner_head_plan(&binding, 1).unwrap();
        let target = InboxTarget::Head("agent_head".into());
        assert_eq!(
            store
                .inbox_target_residence(&target)
                .unwrap()
                .unwrap()
                .harness,
            "broca"
        );
        store
            .await_typed_runner_head_first_send(&binding, 2)
            .unwrap();
        assert_eq!(
            store
                .inbox_target_residence(&target)
                .unwrap()
                .unwrap()
                .harness,
            RUNNER_HEAD_ADAPTER
        );
        assert!(store.live_runner_head_bindings().unwrap().is_empty());
        assert!(store
            .live_runner_head_subscription_bindings()
            .unwrap()
            .is_empty());
        let request = json!({"send_id":"first", "prompt":"Hello", "plan":binding.plan});
        let prepared =
            crate::runner_head_typed::PreparedFirstSend::new(&binding.plan_identity, &request)
                .unwrap();
        assert!(store
            .record_typed_runner_head_first_send(&binding, &prepared)
            .unwrap());
        let other = crate::runner_head_typed::PreparedFirstSend::new(
            &binding.plan_identity,
            &json!({"send_id":"wrong", "plan":binding.plan}),
        )
        .unwrap();
        assert!(!store
            .record_typed_runner_head_first_send(&binding, &other)
            .unwrap());
        assert_eq!(
            store
                .replay_typed_runner_head_first_send(&binding, "first")
                .unwrap(),
            Some(request.clone())
        );
        assert!(store
            .accept_typed_runner_head_first_send(&binding, "first", 3)
            .unwrap());
        assert_eq!(store.live_runner_head_bindings().unwrap().len(), 1);
        assert_eq!(
            store
                .live_runner_head_subscription_bindings()
                .unwrap()
                .len(),
            1
        );
        assert!(store
            .typed_runner_head_first_send(&binding)
            .unwrap()
            .unwrap()
            .awaited_identity
            .is_none());
        let generation = reserve_refresh_test(&store, &binding, &head(&store, &binding), None, 4)
            .unwrap()
            .unwrap();
        accept_refresh_test(&store, &binding, generation, 5);
        assert_eq!(
            store
                .replay_typed_runner_head_first_send(&binding, "first")
                .unwrap(),
            Some(request)
        );
    }

    #[test]
    fn runner_session_names_are_opaque_on_claude_code_only() {
        use crate::agent_registry::{
            validate_residence_address, AgentRegistryError, InvalidResidenceReason,
            ResidenceHarness,
        };
        let moved = r#"{"session":"fa4e0000-0000-4000-8000-000000000015"}"#;
        assert!(validate_residence_address(ResidenceHarness::ClaudeCode, moved).is_ok());
        assert_eq!(
            validate_residence_address(ResidenceHarness::OpenCode2, moved),
            Err(AgentRegistryError::InvalidResidence {
                reason: InvalidResidenceReason::InvalidAddressIdentifier
            })
        );
        for harness in [ResidenceHarness::OpenCode2, ResidenceHarness::ClaudeCode] {
            assert!(validate_residence_address(harness, r#"{"session":"ses_a1"}"#).is_ok());
            assert!(validate_residence_address(harness, r#"{"session":""}"#).is_err());
            assert!(validate_residence_address(harness, r#"{"session":" s"}"#).is_err());
        }
    }

    #[test]
    fn broca_runner_residence_accepts_session_and_project_root_but_stays_closed() {
        use crate::agent_registry::{validate_residence_address, ResidenceHarness};
        assert!(validate_residence_address(
            ResidenceHarness::Broca,
            r#"{"session":"alfonso:head:agent_head","project_root":"/repo"}"#
        )
        .is_ok());
        for address in [
            r#"{"session":""}"#,
            r#"{"session":"s","extra":true}"#,
            r#"{"session":"s","project_root":""}"#,
            r#"{"session":"s","lineage":"old","version":1}"#,
        ] {
            assert!(
                validate_residence_address(ResidenceHarness::Broca, address).is_err(),
                "{address}"
            );
        }
        assert!(validate_residence_address(
            ResidenceHarness::Broca,
            r#"{"lineage":"legacy","version":1}"#
        )
        .is_ok());
    }

    #[test]
    fn runner_head_subscription_projection_keeps_ambiguous_residences_ineligible() {
        let store = fresh_store();
        store
            .register_inbox_test_head("agent_head", "opencode", "ses_native")
            .unwrap();
        store
            .create_agent_row(&crate::agent_registry::CreateAgentRow {
                name: "other-assistant".into(),
                tag: "test".into(),
                role: crate::agent_registry::AgentRole::Assistant,
                project_id: None,
                workspace_id: None,
                persona_ref: None,
                residence: store
                    .get_agent_row("agent_head")
                    .unwrap()
                    .unwrap()
                    .residence
                    .unwrap(),
                created_at_ms: 1,
            })
            .unwrap();
        let binding = binding("plan-a");
        store.record_runner_head_plan(&binding, 1).unwrap();
        assert!(store
            .room_metadata(&prefrontal_core::rooms::types::board_room_id(
                &prefrontal_core::rooms::types::RoomIdentity::new("opencode", "ses_native"),
            ))
            .unwrap()
            .is_none());
        store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
            .unwrap();
        assert!(store.live_runner_head_bindings().unwrap().is_empty());
        assert!(store
            .live_runner_head_subscription_bindings()
            .unwrap()
            .is_empty());
    }

    #[test]
    fn runner_head_subscription_projection_does_not_parse_model_or_plan_json() {
        let store = fresh_store();
        store
            .register_inbox_test_head("agent_head", "opencode", "ses_native")
            .unwrap();
        let binding = binding("plan-a");
        store.record_runner_head_plan(&binding, 1).unwrap();
        assert!(store
            .live_runner_head_subscription_bindings()
            .unwrap()
            .is_empty());
        store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
            .unwrap();
        let binding = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE runner_head_binding SET model_json='invalid',plan_json='invalid'",
                    [],
                )
                .map(|_| ())
            })
            .unwrap();
        let before = store.connection_access_call_count();
        assert_eq!(
            store.live_runner_head_subscription_bindings().unwrap(),
            vec![(&binding).into()]
        );
        assert_eq!(store.connection_access_call_count() - before, 1);
        store
            .with_conn(|conn| {
                conn.execute("UPDATE runner_head_binding SET native_session='moved'", [])
                    .map(|_| ())
            })
            .unwrap();
        assert!(store
            .live_runner_head_subscription_bindings()
            .unwrap()
            .is_empty());
    }

    #[test]
    fn board_liveness_inputs_use_one_reader_for_live_adopted_heads() {
        use prefrontal_core::manager::store::ManagerTaskStore;

        let store = fresh_store();
        for i in 0..46 {
            let mut binding = binding("liveness-plan");
            binding.agent_id = format!("agent_head_{i:02}");
            binding.native_session = format!("ses_liveness_{i:02}");
            store
                .register_inbox_test_head(
                    &binding.agent_id,
                    &binding.harness,
                    &binding.native_session,
                )
                .unwrap();
            store.record_runner_head_plan(&binding, 1).unwrap();
            if i == 45 {
                continue;
            }
            store
                .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
                .unwrap();
            if i < 41 {
                let binding = store
                    .runner_head_binding(&binding.agent_id)
                    .unwrap()
                    .unwrap();
                let busy = i % 4 == 0;
                store
                    .record_runner_head_observation(
                        &binding,
                        &RunnerHeadObservation {
                            busy: Some(busy),
                            observed_at_ms: Some(90),
                            last_turn_end_ms: Some(95),
                            ..Default::default()
                        },
                    )
                    .unwrap();
                store
                    .observe_board_idle(&binding.native_session, !busy, 90)
                    .unwrap();
            }
        }
        store.with_conn(|conn| {
            conn.execute_batch(
                r#"UPDATE runner_head_observation SET observation_json='{"busy":"bad"}' WHERE agent_id='agent_head_43';
                 DELETE FROM runner_head_observation WHERE agent_id='agent_head_44';"#,
            )
        }).unwrap();

        let reads_before = store.connection_access_call_count();
        let writes_before = store.writer_access_call_count();
        let heads = store.live_runner_head_board_liveness_inputs().unwrap();
        for head in &heads {
            if let Ok(reading) = &head.observation {
                if let (Some(busy), Some(at)) = (reading.busy, reading.observed_at_ms) {
                    assert!(store
                        .record_board_runner_idle(head, !busy, at)
                        .unwrap()
                        .is_none());
                }
            }
        }
        assert_eq!(store.connection_access_call_count() - reads_before, 1);
        assert_eq!(store.writer_access_call_count() - writes_before, 0);
        assert_eq!(heads.len(), 45);
        assert!(heads[43].observation.is_err());
        assert_eq!(
            *heads[44].observation.as_ref().unwrap(),
            RunnerHeadObservation::default()
        );
        let expected = store.live_runner_head_subscription_bindings().unwrap();
        for (head, binding) in heads.iter().zip(expected) {
            assert_eq!(head.binding, binding);
            match store.runner_head_observation(&head.binding.agent_id) {
                Ok(reading) => assert_eq!(*head.observation.as_ref().unwrap(), reading),
                Err(_) => assert!(head.observation.is_err()),
            }
        }

        let first = &heads[0];
        store
            .observe_board_idle(&first.binding.native_session, true, 95)
            .unwrap();
        store
            .observe_board_idle(&first.binding.native_session, false, 100)
            .unwrap();
        let transition = store
            .record_board_runner_idle(first, true, 110)
            .unwrap()
            .unwrap();
        assert_eq!(transition.previous_idle_at, Some(100));
        assert_eq!(transition.idle_at, 110);
        assert!(
            store
                .record_board_runner_idle(first, true, 120)
                .unwrap()
                .is_none(),
            "a stale snapshot must not reapply a completed transition"
        );
    }

    #[test]
    fn only_non_cursor_observation_changes_count_as_inbox_input() {
        use crate::background_pass::PassOwner;
        let store = fresh_store();
        store
            .register_inbox_test_head("agent_head", "opencode", "ses_native")
            .unwrap();
        let binding = binding("plan-a");
        store.record_runner_head_plan(&binding, 1).unwrap();
        store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
            .unwrap();
        let binding = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();
        let revision = || {
            store
                .background_pass_checkpoint(PassOwner::Inbox)
                .unwrap()
                .revision
        };
        let mut reading = RunnerHeadObservation {
            cursor: Some(json!({"position":1})),
            busy: Some(true),
            observed_at_ms: Some(10),
            ..Default::default()
        };
        let before = revision();
        assert!(store
            .record_runner_head_observation(&binding, &reading)
            .unwrap());
        assert!(revision() > before, "a busy reading is inbox input");
        let before = revision();
        for position in 2..20 {
            reading.cursor = Some(json!({"position":position}));
            assert!(store
                .record_runner_head_observation(&binding, &reading)
                .unwrap());
        }
        assert_eq!(
            store.runner_head_observation(&binding.agent_id).unwrap(),
            reading
        );
        assert_eq!(revision(), before, "streamed frames only move the cursor");
        reading.busy = Some(false);
        reading.observed_at_ms = Some(20);
        assert!(store
            .record_runner_head_observation(&binding, &reading)
            .unwrap());
        assert!(revision() > before, "the idle transition is inbox input");
    }

    #[test]
    fn runner_head_observation_current_run_round_trips_and_defaults_for_old_rows() {
        let old = json!({"cursor":{"wal_seq":52,"sub_index":1},"busy":true,
            "observed_at_ms":123,"primary_registered":true,"last_finished_run":"run-a"});
        let mut reading: RunnerHeadObservation = serde_json::from_value(old).unwrap();
        assert_eq!(reading.current_run, None);
        reading.current_run = Some("run-b".into());
        let encoded = serde_json::to_value(&reading).unwrap();
        assert_eq!(encoded["current_run"], "run-b");
        assert_eq!(
            serde_json::from_value::<RunnerHeadObservation>(encoded).unwrap(),
            reading
        );
    }

    #[test]
    fn runner_head_observation_defaults_when_its_row_is_missing() {
        let store = fresh_store();
        let binding = binding("plan-a");
        store
            .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
            .unwrap();
        store.record_runner_head_plan(&binding, 1).unwrap();
        assert_eq!(
            store
                .with_conn(|c| c.execute(
                    "DELETE FROM runner_head_observation WHERE agent_id=?1",
                    [&binding.agent_id],
                ))
                .unwrap(),
            1
        );
        assert_eq!(
            store.runner_head_observation(&binding.agent_id).unwrap(),
            RunnerHeadObservation::default()
        );

        // A restore leaves the binding without a row, and the runner's stream goes on.
        store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
            .unwrap();
        let binding = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();
        store
            .with_conn(|c| c.execute("DELETE FROM runner_head_observation", []))
            .unwrap();
        let busy = RunnerHeadObservation {
            busy: Some(true),
            ..Default::default()
        };
        let mut replaced = binding.clone();
        replaced.native_session = "ses_other".into();
        assert!(!store
            .record_runner_head_observation(&replaced, &busy)
            .unwrap());
        assert!(store
            .record_runner_head_observation(&binding, &busy)
            .unwrap());
        assert_eq!(
            store.runner_head_observation(&binding.agent_id).unwrap(),
            busy
        );
    }

    #[test]
    fn runner_head_observation_writes_leave_the_wide_binding_untouched() {
        let store = fresh_store();
        store
            .register_inbox_test_head("agent_head", "opencode", "ses_native")
            .unwrap();
        let mut binding = binding("plan-a");
        binding.plan = json!({"payload":"x".repeat(50_000)});
        store.record_runner_head_plan(&binding, 1).unwrap();
        store
            .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 2)
            .unwrap();
        binding = store
            .runner_head_binding(&binding.agent_id)
            .unwrap()
            .unwrap();
        store.with_conn(|conn| conn.execute_batch("CREATE TRIGGER reject_wide_observation_write
            BEFORE UPDATE OF observation_json ON runner_head_binding BEGIN SELECT RAISE(ABORT, 'wide observation write'); END;")).unwrap();
        let reading = RunnerHeadObservation {
            cursor: Some(json!({"position":1})),
            busy: Some(true),
            current_run: Some("run-b".into()),
            ..Default::default()
        };
        assert!(store
            .record_runner_head_observation(&binding, &reading)
            .unwrap());
        assert_eq!(
            store.runner_head_observation(&binding.agent_id).unwrap(),
            reading
        );
        assert_eq!(
            store
                .runner_head_binding(&binding.agent_id)
                .unwrap()
                .unwrap(),
            binding
        );
        let writers = store.writer_access_call_count();
        assert!(store
            .record_runner_head_observation(&binding, &reading)
            .unwrap());
        assert_eq!(
            store.writer_access_call_count(),
            writers,
            "identical observations stay on the reader"
        );
        store.inbox_test_mark_not_live(&binding.agent_id).unwrap();
        assert!(!store
            .record_runner_head_observation(&binding, &reading)
            .unwrap());
    }

    #[test]
    fn runner_head_observation_resets_for_a_different_session_and_rejects_stale_frames() {
        let store = fresh_store();
        store
            .register_inbox_test_head("agent_head", "opencode", "ses_native")
            .unwrap();
        let original = binding("plan-a");
        store.record_runner_head_plan(&original, 1).unwrap();
        store
            .mark_runner_head_adopted(&original.agent_id, &original.plan_identity, 2)
            .unwrap();
        let original = store
            .runner_head_binding(&original.agent_id)
            .unwrap()
            .unwrap();
        let reading = RunnerHeadObservation {
            cursor: Some(json!({"runner_cursor": 42})),
            busy: Some(true),
            current_run: Some("run-b".into()),
            paused_run: Some(RunnerHeadPause {
                waiting_send: None,
                run_id: "run-b".into(),
                reason: "account_limit".into(),
                since_ms: 3,
                next_ms: Some(60_000),
            }),
            observed_at_ms: Some(3),
            primary_registered: true,
            last_finished_run: Some("run-a".into()),
            last_turn_end_ms: Some(3),
            recent_finished_runs: vec!["run-before-a".into()],
            ..Default::default()
        };
        assert!(store
            .record_runner_head_observation(&original, &reading)
            .unwrap());
        assert_eq!(
            store.runner_head_observation(&original.agent_id).unwrap(),
            reading
        );
        store.record_runner_head_plan(&original, 4).unwrap();
        assert_eq!(
            store.runner_head_observation(&original.agent_id).unwrap(),
            reading
        );
        let mut replacement = original.clone();
        replacement.native_session = "ses_replacement".into();
        store.record_runner_head_plan(&replacement, 5).unwrap();
        assert_eq!(
            store.runner_head_observation(&original.agent_id).unwrap(),
            RunnerHeadObservation {
                account_pause_spans: vec![(3, 5)],
                ..Default::default()
            }
        );
        assert!(!store
            .record_runner_head_observation(&original, &reading)
            .unwrap());
    }

    #[test]
    fn refused_runner_head_start_cleans_evidence_and_only_its_notice_hold() {
        for changed_until in [None, Some(300)] {
            let store = fresh_store();
            let rejected = binding("plan-a");
            store
                .register_inbox_test_head(&rejected.agent_id, "opencode", &rejected.native_session)
                .unwrap();
            store.record_runner_head_plan(&rejected, 1).unwrap();
            store
                .record_typed_runner_head_app_server(&rejected, &json!({"module":"occipital"}), 2)
                .unwrap();
            let key = crate::inbox::DndLayerKey::UserAgent(rejected.agent_id.clone());
            store.inbox_dnd_set(&key, 200, 3).unwrap().unwrap();
            if let Some(until) = changed_until {
                store.inbox_dnd_set(&key, until, 4).unwrap().unwrap();
            }
            assert!(store
                .discard_refused_runner_head_start(&rejected, Some(200), Some(100), 5)
                .unwrap());
            assert!(store
                .runner_head_binding(&rejected.agent_id)
                .unwrap()
                .is_none());
            assert!(store
                .typed_runner_head(&rejected.agent_id)
                .unwrap()
                .is_none());
            assert!(!store
                .with_read(|c| c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM runner_head_observation WHERE agent_id=?1)",
                    [&rejected.agent_id],
                    |row| row.get::<_, bool>(0),
                ))
                .unwrap());
            let layers = store.inbox_dnd_layers_for(&rejected.agent_id).unwrap();
            assert_eq!(layers.len(), 1);
            assert_eq!(layers[0].until_ms, Some(changed_until.unwrap_or(100)));
        }
    }

    #[test]
    fn refused_runner_head_start_cannot_discard_a_replaced_or_confirmed_binding() {
        let store = fresh_store();
        let rejected = binding("plan-a");
        for replacement in [
            binding("plan-b"),
            RunnerHeadBinding {
                native_session: "ses_other".into(),
                ..rejected.clone()
            },
            RunnerHeadBinding {
                model: json!({"provider":"other", "model":"other"}),
                ..rejected.clone()
            },
        ] {
            store.record_runner_head_plan(&replacement, 1).unwrap();
            assert!(!store
                .discard_refused_runner_head_start(&rejected, None, None, 2)
                .unwrap());
            assert_eq!(
                store
                    .runner_head_binding(&rejected.agent_id)
                    .unwrap()
                    .unwrap(),
                replacement
            );
        }
        store.record_runner_head_plan(&rejected, 3).unwrap();
        store
            .mark_runner_head_host_started(&rejected.agent_id, &rejected.plan_identity, 4)
            .unwrap();
        assert!(!store
            .discard_refused_runner_head_start(&rejected, None, None, 5)
            .unwrap());
        store
            .record_runner_head_plan(&binding("plan-b"), 6)
            .unwrap();
        store.record_runner_head_plan(&rejected, 7).unwrap();
        store
            .mark_runner_head_adopted(&rejected.agent_id, &rejected.plan_identity, 8)
            .unwrap();
        assert!(!store
            .discard_refused_runner_head_start(&rejected, None, None, 9)
            .unwrap());
    }

    #[test]
    fn refused_runner_head_start_rolls_back_binding_cleanup_when_hold_cleanup_fails() {
        let store = fresh_store();
        let rejected = binding("plan-a");
        store
            .register_inbox_test_head(&rejected.agent_id, "opencode", &rejected.native_session)
            .unwrap();
        store.record_runner_head_plan(&rejected, 1).unwrap();
        let key = crate::inbox::DndLayerKey::UserAgent(rejected.agent_id.clone());
        store.inbox_dnd_set(&key, 200, 2).unwrap().unwrap();
        store
            .with_conn(|connection| {
                connection.execute_batch(
                    "CREATE TRIGGER refuse_hold_cleanup BEFORE DELETE ON inbox_dnd_layer
             BEGIN SELECT RAISE(ABORT, 'injected hold cleanup failure'); END;",
                )
            })
            .unwrap();
        assert!(store
            .discard_refused_runner_head_start(&rejected, Some(200), None, 3)
            .is_err());
        assert_eq!(
            store
                .runner_head_binding(&rejected.agent_id)
                .unwrap()
                .unwrap(),
            rejected
        );
        assert!(store.runner_head_observation(&rejected.agent_id).is_ok());
        assert_eq!(
            store.inbox_dnd_layers_for(&rejected.agent_id).unwrap()[0].until_ms,
            Some(200)
        );
    }

    #[test]
    fn a_new_plan_clears_the_runner_confirmations_and_the_same_plan_keeps_them() {
        let store = fresh_store();
        store
            .record_runner_head_plan(&binding("plan-a"), 10)
            .unwrap();
        assert!(store
            .mark_runner_head_host_started("agent_head", "plan-a", 11)
            .unwrap());
        assert!(store
            .mark_runner_head_adopted("agent_head", "plan-a", 12)
            .unwrap());
        // A mark for a plan the row does not hold changes nothing.
        assert!(!store
            .mark_runner_head_adopted("agent_head", "plan-b", 13)
            .unwrap());

        let same = store
            .record_runner_head_plan(&binding("plan-a"), 14)
            .unwrap();
        assert_eq!(
            (same.host_started_at_ms, same.adopted_at_ms),
            (Some(11), Some(12))
        );

        let replaced = store
            .record_runner_head_plan(&binding("plan-b"), 15)
            .unwrap();
        assert_eq!(replaced.plan_identity, "plan-b");
        assert_eq!(
            (replaced.host_started_at_ms, replaced.adopted_at_ms),
            (None, None)
        );
    }

    /// An inbox item for a head goes to its runner only once the runner has
    /// adopted the head: before that the head keeps its OpenCode residence and
    /// its claim keeps the OpenCode mode.
    #[test]
    fn an_adopted_head_is_claimed_for_the_runner_queue_and_an_unadopted_one_is_not() {
        use crate::inbox::*;
        let store = fresh_store();
        store
            .register_inbox_test_head("agent_head", "opencode", "ses_native")
            .unwrap();
        let head = InboxTarget::Head("agent_head".into());
        let residence =
            |store: &AlfonsoCoreStore| store.inbox_target_residence(&head).unwrap().unwrap();
        assert_eq!(residence(&store).harness, "opencode");

        // A plan the host started but the runner has not adopted moves nothing.
        store
            .record_runner_head_plan(&binding("plan-a"), 10)
            .unwrap();
        assert!(store
            .mark_runner_head_host_started("agent_head", "plan-a", 11)
            .unwrap());
        assert_eq!(residence(&store).harness, "opencode");

        assert!(store
            .mark_runner_head_adopted("agent_head", "plan-a", 12)
            .unwrap());
        let adopted = residence(&store);
        assert_eq!(adopted.harness, RUNNER_HEAD_ADAPTER);
        assert_eq!(adopted.address["runner_module"], "thalamus-harness");
        assert_eq!(adopted.address["session"], "ses_native");
        assert_eq!(adopted.address["plan_identity"], "plan-a");

        store
            .inbox_record_user_message(
                "effect-runner",
                "ses_native",
                &json!({"parts":[{"type":"text","text":"hello"}]}).to_string(),
                20,
            )
            .unwrap();
        let item = store
            .inbox_core_item_by_source("user_message", "key", "effect-runner")
            .unwrap()
            .unwrap();
        // Core holds no activity reading for a runner head; it claims as busy.
        let reply = store
            .inbox_claim(&InboxClaim {
                target: head.clone(),
                candidate_ids: vec![item.item_id.clone()],
                trigger: ClaimTrigger::UserInput,
                expected_residence_epoch: adopted.epoch,
                observation: ActivityObservation {
                    boot_id: "test".into(),
                    sequence: 0,
                    idle: false,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: 30,
            })
            .unwrap();
        let ClaimReply::Claimed(claimed) = reply else {
            panic!("the adopted head's item is claimable: {reply:?}")
        };
        assert_eq!(claimed.attempt.adapter, RUNNER_HEAD_ADAPTER);
        assert_eq!(claimed.attempt.delivery_mode, RUNNER_HEAD_QUEUE);
        assert_eq!(claimed.attempt.address["session"], "ses_native");
    }

    #[test]
    fn scenario_probe_broca_session_ownership_survives_binding_replacement() {
        let store = fresh_store();
        let mut first = binding("owned-first");
        first.runner_module = "broca".into();
        first.harness = "broca".into();
        first.native_session = "ses_owned_first".into();
        store.record_runner_head_plan_mode(&first, true, 1).unwrap();
        store.await_typed_runner_head_first_send(&first, 2).unwrap();
        let mut next = first.clone();
        next.native_session = "ses_owned_next".into();
        next.plan_identity = "owned-next".into();
        store.record_runner_head_plan(&next, 3).unwrap();
        store.await_typed_runner_head_first_send(&next, 4).unwrap();
        for session in [&first.native_session, &next.native_session] {
            assert_eq!(
                store
                    .runner_head_probe_broca_session_owner(session)
                    .unwrap(),
                Some(first.agent_id.clone())
            );
        }
        assert_eq!(
            store
                .runner_head_probe_broca_session_owner("ses_unknown")
                .unwrap(),
            None
        );
    }

    /// `agent` is a view, so a foreign key to it makes PRAGMA foreign_key_check
    /// fail with "foreign key mismatch", which core's boot check treats as a
    /// broken store. The table must carry a bare agent_id.
    #[test]
    fn scenario_route_rows_pass_the_boot_foreign_key_check() {
        let store = fresh_store();
        store
            .with_conn(|c| {
                c.execute(
                    "INSERT INTO scenario_route(agent_id,routing_json) VALUES('agent_probe','{}')",
                    [],
                )?;
                let violations: i64 =
                    c.query_row("SELECT COUNT(*) FROM pragma_foreign_key_check", [], |r| {
                        r.get(0)
                    })?;
                assert_eq!(violations, 0);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn scenario_probe_refused_start_restores_retry_settings_only_on_replacement() {
        let store = fresh_store();
        let first = binding("refused-probe-plan");
        let agent = first.agent_id.as_str();
        store.record_runner_head_plan_mode(&first, true, 1).unwrap();
        store
            .set_runner_head_system_append(agent, Some("Probe appendix"))
            .unwrap();
        store.set_runner_head_threads(agent, true).unwrap();
        let auth = serde_json::json!({"method":"apikey","account":"probe"});
        store.set_runner_head_auth(agent, Some(&auth)).unwrap();
        assert!(store
            .discard_refused_runner_head_start(&first, None, None, 2)
            .unwrap());
        assert!(store.runner_head_binding(agent).unwrap().is_none());
        assert_eq!(
            store.runner_head_probe_retry_binding(agent).unwrap(),
            Some(first.clone())
        );
        assert!(store.runner_head_is_probe(agent).unwrap());
        assert!(store.live_runner_head_bindings().unwrap().is_empty());
        assert!(store
            .live_runner_head_subscription_bindings()
            .unwrap()
            .is_empty());
        assert!(store.runner_head_threads(agent).unwrap());
        assert_eq!(store.runner_head_auth(agent).unwrap(), Some(auth));

        store.set_runner_head_threads(agent, false).unwrap();
        store.set_runner_head_auth(agent, None).unwrap();
        store.set_runner_head_system_append(agent, None).unwrap();
        let mut replacement = first.clone();
        replacement.native_session = "ses_retry".into();
        replacement.plan_identity = "retry-plan".into();
        store.record_runner_head_plan(&replacement, 3).unwrap();
        assert!(store
            .runner_head_probe_retry_binding(agent)
            .unwrap()
            .is_none());
        assert!(store.runner_head_is_probe(agent).unwrap());
        assert!(!store.runner_head_threads(agent).unwrap());
        assert_eq!(store.runner_head_auth(agent).unwrap(), None);
        assert_eq!(store.runner_head_system_append(agent).unwrap(), None);
        assert_eq!(store.runner_head_binding(agent).unwrap(), Some(replacement));
    }
}
